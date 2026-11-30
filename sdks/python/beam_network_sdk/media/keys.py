"""beam-media-keys/v1 documents (docs/media-delivery.md 7.3, 7.6): the customer key provider.

``MediaKeyIssuer`` is the backend side (a Python customer backend): it derives base keys from a
32-byte master secret and gives each document the next value ``c`` of a per-session counter,
``sender_index = c >> 16``, ``sender_slot = c & 0xffff``, so no two encryptors share a KID.
``CustomerKeyProvider`` is the participant side: it POSTs the app's key URL with the media token.

Restarts: a counter that loses its state hands out pairs already used. Whenever the counter store
is lost or reset (a restart with the in-memory store, a restored backup), move every session to a
new epoch before issuing documents again: a new epoch gives new KIDs.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Awaitable, Callable
from typing import Any, Protocol, TypedDict

import httpx

from beam_network_sdk.media.sframe import SFRAME_CIPHER_SUITE, derive_customer_base_key

KEYS_SCHEMA = "beam-media-keys/v1"
MAX_SENDER_COUNTER = 0xFFFF_FFFF
_BASE_KEY = re.compile(r"^[0-9a-f]{32}\Z")


class EpochKey(TypedDict):
    epoch: int
    base_key: str


class MediaKeys(TypedDict):
    schema_version: str
    session_id: str
    cipher_suite: int
    sender_index: int
    sender_slot: int
    current_epoch: int
    keys: list[EpochKey]
    refresh_after_ms: int


class KeyDocumentError(ValueError):
    """A key document that breaks spec 7.6."""


def _int(value: object, low: int, high: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high


def validate_media_keys(document: Any, session_id: str | None = None) -> MediaKeys:
    """Check a key document strictly (fields, ranges, current epoch present) and return it."""
    expected = {
        "schema_version",
        "session_id",
        "cipher_suite",
        "sender_index",
        "sender_slot",
        "current_epoch",
        "keys",
        "refresh_after_ms",
    }
    if not isinstance(document, dict) or set(document) != expected:
        raise KeyDocumentError("fields")
    if document["schema_version"] != KEYS_SCHEMA or document["cipher_suite"] != SFRAME_CIPHER_SUITE:
        raise KeyDocumentError("schema_version or cipher_suite")
    if not isinstance(document["session_id"], str) or (
        session_id is not None and document["session_id"] != session_id
    ):
        raise KeyDocumentError("session_id")
    if not _int(document["sender_index"], 0, 0xFFFF) or not _int(
        document["sender_slot"], 0, 0xFFFF
    ):
        raise KeyDocumentError("sender pair")
    if not _int(document["current_epoch"], 0, 2**53 - 1) or not _int(
        document["refresh_after_ms"], 1_000, 3_600_000
    ):
        raise KeyDocumentError("current_epoch or refresh_after_ms")
    keys = document["keys"]
    if not isinstance(keys, list) or not 1 <= len(keys) <= 4:
        raise KeyDocumentError("keys")
    for key in keys:
        if (
            not isinstance(key, dict)
            or set(key) != {"epoch", "base_key"}
            or not _int(key["epoch"], 0, 2**53 - 1)
            or not isinstance(key["base_key"], str)
            or not _BASE_KEY.match(key["base_key"])
        ):
            raise KeyDocumentError("keys entry")
    if not any(key["epoch"] == document["current_epoch"] for key in keys):
        raise KeyDocumentError("keys misses current_epoch")
    return document  # type: ignore[return-value]


class SenderCounterStore(Protocol):
    """An atomic per-session counter shared by every backend instance, starting at 0."""

    async def next(self, session_id: str) -> int: ...


class MemorySenderCounterStore:
    """In-process counters: one backend process only (tests, demos), lost on restart. The issuer
    takes it only with ``unsafe_in_memory=True``."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, int] = {}

    async def next(self, session_id: str) -> int:
        with self._lock:
            value = self._counters.get(session_id, 0)
            self._counters[session_id] = value + 1
            return value


class MediaKeyIssuer:
    """Issues key documents for a customer backend written in Python."""

    def __init__(
        self,
        *,
        master_secret: bytes | Callable[[str], Awaitable[bytes]],
        epoch: Callable[[str], Awaitable[int]],
        counters: SenderCounterStore | None = None,
        unsafe_in_memory: bool = False,
        previous_epochs: int = 1,
        refresh_after_ms: int = 30_000,
    ) -> None:
        """``counters`` is required: an atomic counter shared by every backend instance and kept
        across restarts. Omit it only with ``unsafe_in_memory=True`` (one process, demos, tests)."""
        if not 0 <= previous_epochs <= 3 or not 1_000 <= refresh_after_ms <= 3_600_000:
            raise ValueError("previous_epochs 0-3, refresh_after_ms 1000-3600000")
        if counters is None and not unsafe_in_memory:
            raise ValueError(
                "a shared, durable counters store is required (or unsafe_in_memory=True for one process)"
            )
        self._master = master_secret
        self._epoch = epoch
        self._counters: SenderCounterStore = counters or MemorySenderCounterStore()
        self._previous = previous_epochs
        self._refresh = refresh_after_ms

    async def issue(self, session_id: str) -> MediaKeys:
        master = self._master if isinstance(self._master, bytes) else await self._master(session_id)
        if len(master) != 32:
            raise ValueError("the master secret is 32 bytes")
        epoch = await self._epoch(session_id)
        counter = await self._counters.next(session_id)
        if not 0 <= counter <= MAX_SENDER_COUNTER:
            raise ValueError("the sender counter of the session is exhausted")
        keys: list[EpochKey] = [
            {"epoch": value, "base_key": derive_customer_base_key(master, session_id, value).hex()}
            for value in range(epoch, max(-1, epoch - self._previous - 1), -1)
        ]
        return validate_media_keys(
            {
                "schema_version": KEYS_SCHEMA,
                "session_id": session_id,
                "cipher_suite": SFRAME_CIPHER_SUITE,
                "sender_index": counter >> 16,
                "sender_slot": counter & 0xFFFF,
                "current_epoch": epoch,
                "keys": keys,
                "refresh_after_ms": self._refresh,
            },
            session_id,
        )


class KeyProvider(Protocol):
    """Returns key documents for an e2ee session (participant side)."""

    async def fetch_keys(self, session_id: str, known_epoch: int | None) -> MediaKeys: ...


class CustomerKeyProvider:
    """POSTs the app's key URL with ``Authorization: Bearer <media token>`` and
    ``{"session_id", "known_epoch"}`` (spec 7.6)."""

    def __init__(
        self, key_url: str, token: Callable[[], Awaitable[str]], *, timeout: float = 10.0
    ) -> None:
        self._url, self._token, self._timeout = key_url, token, timeout

    async def fetch_keys(self, session_id: str, known_epoch: int | None) -> MediaKeys:
        bearer = await self._token()
        async with httpx.AsyncClient(timeout=self._timeout) as client:
            response = await client.post(
                self._url,
                json={"session_id": session_id, "known_epoch": known_epoch},
                headers={"Authorization": f"Bearer {bearer}"},
            )
        if response.status_code != 200:
            raise KeyDocumentError(
                f"key URL answered {response.status_code}: {response.text[:200]}"
            )
        return validate_media_keys(response.json(), session_id)


class CallbackKeyProvider:
    """Adapts an app callback (for example a call into your backend's RPC) to KeyProvider."""

    def __init__(self, callback: Callable[[str, int | None], Awaitable[dict[str, Any]]]) -> None:
        self._callback = callback

    async def fetch_keys(self, session_id: str, known_epoch: int | None) -> MediaKeys:
        return validate_media_keys(await self._callback(session_id, known_epoch), session_id)
