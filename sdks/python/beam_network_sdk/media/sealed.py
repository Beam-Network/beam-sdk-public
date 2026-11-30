"""Sealed key documents (``beam-media-sealed-keys/v1``, docs/media-bots.md).

An e2ee session's keys are made where the key URL's server cannot read them (in the
participants' browsers, say) and sealed for one bot. The bot holds an X25519 private key, its
seal key; the participants seal to its public key, which they learn from each other, never from
the server. The server hands out the sealed keys and the bot's sender pair; the bot opens them
into an ordinary ``beam-media-keys/v1`` document::

    plaintext = {"current_epoch": n, "keys": [{"epoch": n, "base_key": "<32 hex>"}, ...],
                 "sealed_at_ms": <unix ms>}
    sealed    = base64url(HPKE base mode, DHKEM(X25519, HKDF-SHA256), HKDF-SHA256,
                AES-128-GCM (RFC 9180): enc || ciphertext; info = "beam-media-sealed-keys/v1",
                aad = session_id)

A document sealed longer ago than ``SEALED_KEYS_MAX_AGE_S`` is refused: a server cannot hand a
starting bot keys of an epoch the session left long ago.

``SealedKeyProvider`` is the participant side: it POSTs the key URL like
``CustomerKeyProvider``, with ``"sealed": true``, and opens the answer.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import re
import time
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from beam_network_sdk.media._encoding import hkdf_expand, hkdf_extract
from beam_network_sdk.media.keys import (
    KEYS_SCHEMA,
    EpochKey,
    KeyDocumentError,
    MediaKeys,
    validate_media_keys,
)
from beam_network_sdk.media.sframe import SFRAME_CIPHER_SUITE

SEALED_KEYS_SCHEMA = "beam-media-sealed-keys/v1"
SEALED_KEYS_MAX_AGE_S = 600.0
_B64URL = re.compile(r"^[A-Za-z0-9_-]*\Z")

# HPKE (RFC 9180) base mode, single shot: DHKEM(X25519, HKDF-SHA256) 0x0020, HKDF-SHA256
# 0x0001, AES-128-GCM 0x0001.
_KEM_SUITE = b"KEM\x00\x20"
_HPKE_SUITE = b"HPKE\x00\x20\x00\x01\x00\x01"
_ENC = 32


def _b64decode(text: str) -> bytes:
    if not _B64URL.match(text) or len(text) % 4 == 1:
        raise ValueError("not base64url without padding")
    data = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    if _b64encode(data) != text:  # unused bits set: not the canonical form
        raise ValueError("not canonical base64url")
    return data


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _labeled_extract(suite: bytes, salt: bytes, label: bytes, ikm: bytes) -> bytes:
    return hkdf_extract(salt, b"HPKE-v1" + suite + label + ikm)


def _labeled_expand(suite: bytes, prk: bytes, label: bytes, info: bytes, length: int) -> bytes:
    return hkdf_expand(prk, length.to_bytes(2, "big") + b"HPKE-v1" + suite + label + info, length)


def _hpke_context(dh: bytes, enc: bytes, recipient: bytes, info: bytes) -> tuple[AESGCM, bytes]:
    eae_prk = _labeled_extract(_KEM_SUITE, b"", b"eae_prk", dh)
    shared = _labeled_expand(_KEM_SUITE, eae_prk, b"shared_secret", enc + recipient, 32)
    psk_id_hash = _labeled_extract(_HPKE_SUITE, b"", b"psk_id_hash", b"")
    info_hash = _labeled_extract(_HPKE_SUITE, b"", b"info_hash", info)
    context = b"\x00" + psk_id_hash + info_hash
    secret = _labeled_extract(_HPKE_SUITE, shared, b"secret", b"")
    key = _labeled_expand(_HPKE_SUITE, secret, b"key", context, 16)
    nonce = _labeled_expand(_HPKE_SUITE, secret, b"base_nonce", context, 12)
    return AESGCM(key), nonce


def _raw(public: X25519PublicKey) -> bytes:
    return public.public_bytes(Encoding.Raw, PublicFormat.Raw)


def hpke_seal(
    recipient: bytes, info: bytes, aad: bytes, plaintext: bytes, *, ephemeral: bytes | None = None
) -> bytes:
    """HPKE base mode single shot: ``enc || ciphertext``. ``ephemeral`` is for vectors only."""
    key = (
        X25519PrivateKey.generate()
        if ephemeral is None
        else X25519PrivateKey.from_private_bytes(ephemeral)
    )
    dh = key.exchange(X25519PublicKey.from_public_bytes(recipient))
    enc = _raw(key.public_key())
    aead, nonce = _hpke_context(dh, enc, recipient, info)
    return enc + aead.encrypt(nonce, plaintext, aad)


def hpke_open(private_key: bytes, info: bytes, aad: bytes, sealed: bytes) -> bytes:
    if len(sealed) < _ENC + 16:
        raise InvalidTag()
    key = X25519PrivateKey.from_private_bytes(private_key)
    enc = sealed[:_ENC]
    try:
        dh = key.exchange(X25519PublicKey.from_public_bytes(enc))
    except ValueError as error:  # a small-order point: an all-zero shared secret
        raise InvalidTag() from error
    aead, nonce = _hpke_context(dh, enc, _raw(key.public_key()), info)
    return aead.decrypt(nonce, sealed[_ENC:], aad)


def parse_seal_key(text: str) -> bytes:
    """Decode a seal key: an X25519 private key, 32 bytes, base64url without padding."""
    try:
        key = _b64decode(text)
    except (ValueError, binascii.Error) as error:
        raise ValueError("a seal key is 32 bytes, base64url without padding") from error
    if len(key) != 32 or len(text) != 43:
        raise ValueError("a seal key is 32 bytes, base64url without padding")
    return key


def seal_public_key(seal_key: bytes) -> bytes:
    """The X25519 public key participants seal to for the holder of ``seal_key``."""
    return _raw(X25519PrivateKey.from_private_bytes(seal_key).public_key())


def seal_keys(
    public_key: bytes,
    session_id: str,
    current_epoch: int,
    keys: list[EpochKey],
    *,
    sealed_at_ms: int | None = None,
    ephemeral: bytes | None = None,
) -> str:
    """Seal epochs to a bot's X25519 public key; ``ephemeral`` is for test vectors only."""
    plaintext = json.dumps(
        {
            "current_epoch": current_epoch,
            "keys": [{"epoch": key["epoch"], "base_key": key["base_key"]} for key in keys],
            "sealed_at_ms": int(time.time() * 1000) if sealed_at_ms is None else sealed_at_ms,
        },
        separators=(",", ":"),
    ).encode()
    sealed = hpke_seal(
        public_key, SEALED_KEYS_SCHEMA.encode(), session_id.encode(), plaintext, ephemeral=ephemeral
    )
    return _b64encode(sealed)


def open_sealed_keys(
    document: Any, seal_key: bytes, session_id: str, *, now: float | None = None
) -> MediaKeys:
    """Check a sealed key document for ``session_id``, open it and return the validated
    ``beam-media-keys/v1`` document it stands for. ``now`` (unix seconds) judges its age."""
    expected = {
        "schema_version",
        "session_id",
        "sender_index",
        "sender_slot",
        "refresh_after_ms",
        "sealed",
    }
    if not isinstance(document, dict) or set(document) != expected:
        raise KeyDocumentError("sealed key document fields")
    if document["schema_version"] != SEALED_KEYS_SCHEMA:
        raise KeyDocumentError("sealed key document schema_version")
    if document["session_id"] != session_id:
        raise KeyDocumentError("sealed key document for another session")
    sealed = document["sealed"]
    try:
        data = _b64decode(sealed) if isinstance(sealed, str) else b""
    except (ValueError, binascii.Error) as error:
        raise KeyDocumentError("sealed key document: sealed is not base64url") from error
    try:
        plaintext = hpke_open(seal_key, SEALED_KEYS_SCHEMA.encode(), session_id.encode(), data)
    except InvalidTag as error:
        raise KeyDocumentError("sealed key document does not open with this seal key") from error
    try:
        epochs = json.loads(plaintext)
    except ValueError as error:
        raise KeyDocumentError("sealed key document plaintext") from error
    if not isinstance(epochs, dict) or set(epochs) != {"current_epoch", "keys", "sealed_at_ms"}:
        raise KeyDocumentError("sealed key document plaintext fields")
    sealed_at = epochs["sealed_at_ms"]
    if not isinstance(sealed_at, int) or isinstance(sealed_at, bool):
        raise KeyDocumentError("sealed key document sealed_at_ms")
    age = (time.time() if now is None else now) - sealed_at / 1000
    if abs(age) > SEALED_KEYS_MAX_AGE_S:
        raise KeyDocumentError(
            f"sealed key document sealed {age:.0f} s ago (at most {SEALED_KEYS_MAX_AGE_S:.0f} s)"
        )
    return validate_media_keys(
        {
            "schema_version": KEYS_SCHEMA,
            "session_id": session_id,
            "cipher_suite": SFRAME_CIPHER_SUITE,
            "sender_index": document["sender_index"],
            "sender_slot": document["sender_slot"],
            "current_epoch": epochs["current_epoch"],
            "keys": epochs["keys"],
            "refresh_after_ms": document["refresh_after_ms"],
        },
        session_id,
    )


class SealedKeyProvider:
    """The sealed key provider: POSTs the key URL with ``Authorization: Bearer <media token>``
    and ``{"session_id", "known_epoch", "sealed": true}``, and opens the answer with the seal
    key (the bot's X25519 private key). While nobody has sealed keys for the bot yet (409
    ``keys_pending``), or the key URL asks to slow down (429), it asks again every second, up
    to ``wait`` seconds."""

    def __init__(
        self,
        key_url: str,
        token: Callable[[], Awaitable[str]],
        seal_key: bytes,
        *,
        timeout: float = 10.0,
        wait: float = 60.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if len(seal_key) != 32:
            raise ValueError("a seal key is 32 bytes")
        self._url, self._token, self._key = key_url, token, bytes(seal_key)
        self._timeout, self._wait, self._transport = timeout, wait, transport
        # One client for the bot's life: it asks every couple of seconds.
        self._client: httpx.AsyncClient | None = None

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def fetch_keys(self, session_id: str, known_epoch: int | None) -> MediaKeys:
        deadline = time.monotonic() + self._wait
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(timeout=self._timeout, transport=self._transport)
        client = self._client
        while True:
            bearer = await self._token()
            response = await client.post(
                self._url,
                json={"session_id": session_id, "known_epoch": known_epoch, "sealed": True},
                headers={"Authorization": f"Bearer {bearer}"},
            )
            if response.status_code == 429 or (
                response.status_code == 409 and '"keys_pending"' in response.text
            ):
                if time.monotonic() >= deadline:
                    raise KeyDocumentError(
                        "nobody sealed the session's keys for this bot "
                        "(is a member in the session?)"
                    )
                await asyncio.sleep(1)
                continue
            if response.status_code != 200:
                raise KeyDocumentError(
                    f"key URL answered {response.status_code}: {response.text[:200]}"
                )
            try:
                document = response.json()
            except ValueError as error:
                raise KeyDocumentError("key URL answered something else than JSON") from error
            return open_sealed_keys(document, self._key, session_id)
