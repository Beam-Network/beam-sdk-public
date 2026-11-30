"""Delivery receipts of a client (docs/media-delivery.md 8.1, 8.2, 11.5 and 11.7, S68).

A participant generates one Ed25519 key in memory and joins with its public half; a directory with a
grant key answers a receipt grant, which the participant gives to nodes beside its token. For each
connection whose node bound it, the participant signs every interval how long it was connected and the
media bytes it received (a publication: sent). Keys, grants and receipts are never logged.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from beam_network_sdk.media._encoding import b64url, decode_b64url
from beam_network_sdk.media.token import TokenError, parse_token_unverified

RECEIPT_GRANT_PREFIX = "brg1."
RECEIPT_PREFIX = "bmr1."
RECEIPT_GRANT_QUERY_PARAMETER = "receipt_grant"
RECEIPT_CONNECTION_HEADER = "Beam-Receipt-Connection"
RECEIPT_GRANT_MAX_LENGTH = 1_024
RECEIPT_INTERVAL_MS = 20_000
#: A node takes at most one receipt of a connection in this time.
RECEIPT_MIN_INTERVAL_MS = 5_000

_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}\Z")
_NODE_ID = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}\Z")
_NONCE = re.compile(r"^[A-Za-z0-9_-]{16,64}\Z")
_CONNECTION_ID = re.compile(r"^c_[A-Za-z0-9_-]{16,40}\Z")
_MAX_INTEGER = 2**53 - 1


@dataclass(frozen=True)
class Receipt:
    """What a client signs for one connection: totals since the connection started, never reset."""

    session: str
    node: str
    connection: str
    nonce: str
    #: From 1, increasing.
    sequence: int
    connected_ms: int
    media_bytes: int

    def signing_input(self) -> str:
        """``bmr1.`` B64URL(canonical JSON): these keys in this order, compact, plain integers."""
        counts = (self.sequence, self.connected_ms, self.media_bytes)
        if (
            not _ID.match(self.session)
            or not _NODE_ID.match(self.node)
            or not _CONNECTION_ID.match(self.connection)
            or not _NONCE.match(self.nonce)
            or self.sequence < 1
            or any(not 0 <= count <= _MAX_INTEGER for count in counts)
        ):
            raise ValueError("invalid receipt")
        payload = {
            "session": self.session,
            "node": self.node,
            "connection": self.connection,
            "nonce": self.nonce,
            "sequence": self.sequence,
            "connected_ms": self.connected_ms,
            "media_bytes": self.media_bytes,
        }
        return RECEIPT_PREFIX + b64url(json.dumps(payload, separators=(",", ":")).encode("ascii"))


def sign_receipt(receipt: Receipt, key: Ed25519PrivateKey) -> str:
    signed = receipt.signing_input()
    return f"{signed}.{b64url(key.sign(signed.encode('ascii')))}"


@dataclass(frozen=True)
class ReceiptGrant:
    """The grant of a join, usable with this client's key."""

    value: str
    session: str
    #: The nonce of the token it was minted for: the only one it may be presented with.
    nonce: str
    interval: float


class ReceiptKey:
    """The receipt key of one participant: in memory only, kept across its re-joins."""

    def __init__(self) -> None:
        self._private = Ed25519PrivateKey.generate()
        self.public = b64url(
            self._private.public_key().public_bytes(
                serialization.Encoding.Raw, serialization.PublicFormat.Raw
            )
        )

    def sign(self, receipt: Receipt) -> str:
        return sign_receipt(receipt, self._private)

    def grant_of(self, join: Mapping[str, Any]) -> ReceiptGrant | None:
        """The grant of a join response made with this key, or None: the directory offers none, or
        one that is not for this client."""
        offered = join.get("receipts")
        if not isinstance(offered, dict):
            return None
        value, interval = offered.get("grant"), offered.get("interval_ms")
        grant = _grant_claims(value)
        if (
            grant is None
            or grant.get("key") != self.public
            or grant.get("session") != join.get("session_id")
            or not isinstance(interval, int)
        ):
            return None
        return ReceiptGrant(
            value=str(value),
            session=str(grant["session"]),
            nonce=str(grant.get("nonce")),
            interval=max(RECEIPT_MIN_INTERVAL_MS, interval) / 1000,
        )


def _grant_claims(value: Any) -> dict[str, Any] | None:
    """The claims of a grant (the node checks its signature), None when it is not one."""
    if not isinstance(value, str) or len(value) > RECEIPT_GRANT_MAX_LENGTH:
        return None
    parts = value.split(".")
    if len(parts) != 3 or f"{parts[0]}." != RECEIPT_GRANT_PREFIX:
        return None
    payload = decode_b64url(parts[1])
    try:
        claims = json.loads(payload.decode("utf-8")) if payload else None
    except ValueError:
        return None
    return claims if isinstance(claims, dict) else None


def grant_for_token(grant: ReceiptGrant | None, token: str) -> ReceiptGrant | None:
    """The grant to present with ``token``: only with the token it names."""
    if grant is None:
        return None
    try:
        return grant if parse_token_unverified(token).nonce == grant.nonce else None
    except TokenError:
        return None


def with_receipt_grant(url: str, grant: ReceiptGrant | None) -> str:
    """The endpoint of a POST with the grant: a query parameter, which nodes from before S68 ignore."""
    if grant is None:
        return url
    parts = urlsplit(url)
    query = [*parse_qsl(parts.query, keep_blank_values=True)]
    query.append((RECEIPT_GRANT_QUERY_PARAMETER, grant.value))
    return urlunsplit(parts._replace(query=urlencode(query)))


def receipt_connection_id(header: str | None) -> str | None:
    """The connection a node answers when it bound the grant, or None."""
    return header if header is not None and _CONNECTION_ID.match(header) else None


class _RedactGrants(logging.Filter):
    """httpx logs the URL of every request: the grant is taken out of it."""

    _GRANT = re.compile(rf"({RECEIPT_GRANT_QUERY_PARAMETER}=)[^&\s\"']+")

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple):
            record.args = tuple(
                self._GRANT.sub(r"\1…", str(arg))
                if RECEIPT_GRANT_QUERY_PARAMETER in str(arg)
                else arg
                for arg in record.args
            )
        return True


logging.getLogger("httpx").addFilter(_RedactGrants())


# ---- what is counted ----


class ConnectedClock:
    """Adds up the time a connection was connected, on the monotonic clock: holes are left out, but
    for time in which media arrived, which is connected whatever the state says (11.7)."""

    def __init__(self, now: Callable[[], float] = time.monotonic) -> None:
        self._now = now
        self._total = 0.0
        self._since: float | None = None
        self._first: float | None = None
        #: The last sample: when, and the total then.
        self._mark: tuple[float, float] | None = None

    @property
    def started(self) -> bool:
        """Whether the connection was ever connected."""
        return self._first is not None

    def set(self, connected: bool) -> None:
        if connected == (self._since is not None):
            return
        now = self._now()
        if self._first is None and connected:
            self._first = now
        if self._since is not None:
            self._total += max(0.0, now - self._since)
        self._since = now if connected else None

    def sample(self, arrived: bool) -> None:
        """A reading of the bytes; ``arrived``: media came since the last one, so that time was
        connected."""
        if self._first is None:
            return
        now = self._now()
        at, total = self._mark or (self._first, 0.0)
        if arrived:
            self._total += max(0.0, now - at - (self._sum(now) - total))
        self._mark = (now, self._sum(now))

    def _sum(self, now: float) -> float:
        return self._total + (0.0 if self._since is None else max(0.0, now - self._since))

    def total_ms(self) -> int:
        return int(round(self._sum(self._now()) * 1000, 3))


def rtp_media_bytes(packet: bytes) -> int:
    """The media bytes of one RTP packet before SRTP (11.5): header, CSRCs, header extensions and
    payload, without padding; 0 for a packet that is padding only or is not RTP."""
    if len(packet) < 12 or packet[0] >> 6 != 2:
        return 0
    header = 12 + 4 * (packet[0] & 0x0F)
    if packet[0] & 0x10:
        if len(packet) < header + 4:
            return 0
        header += 4 + 4 * int.from_bytes(packet[header + 2 : header + 4], "big")
    if len(packet) < header:
        return 0
    padding = packet[-1] if packet[0] & 0x20 else 0
    if packet[0] & 0x20 and not 0 < padding <= len(packet) - header:
        return 0
    return len(packet) - padding if len(packet) - header - padding > 0 else 0


class MediaByteCounter:
    """Counts each RTP packet of one direction the first time: a sequence number seen again (a
    retransmission without RTX), RTX packets and padding are not media."""

    WINDOW = 1_024

    def __init__(self) -> None:
        self.total = 0
        self._seen: dict[int, dict[int, None]] = {}

    def add(self, packet: bytes, rtx: bool) -> int:
        """The media bytes ``packet`` adds."""
        size = 0 if rtx else rtp_media_bytes(packet)
        if size == 0:
            return 0
        sequence = int.from_bytes(packet[2:4], "big")
        seen = self._seen.setdefault(int.from_bytes(packet[8:12], "big"), {})
        if sequence in seen:
            return 0
        seen[sequence] = None
        if len(seen) > self.WINDOW:
            del seen[next(iter(seen))]
        self.total += size
        return size


def rtc_client_media_bytes(streams: Iterable[Mapping[str, Any]]) -> int:
    """Media bytes from RTP statistics, summed over the streams (11.7): payload and headers, without
    retransmissions and FEC."""
    return sum(
        max(
            0,
            stream["bytes"]
            + stream.get("header_bytes", 0)
            - stream.get("retransmitted_bytes", 0)
            - stream.get("fec_bytes", 0),
        )
        for stream in streams
    )


class RtcClientMediaTotal:
    """A client's running total from RTP statistics: a stream that leaves them keeps its part, one
    whose counter restarts adds its new value, and the total never goes down. (aiortc's statistics
    carry no bytes: the participant counts packets with MediaByteCounter instead.)"""

    def __init__(self) -> None:
        self._streams: dict[str, tuple[int, int]] = {}
        self._total = 0

    def update(self, streams: Iterable[Mapping[str, Any]]) -> int:
        for stream in streams:
            media = rtc_client_media_bytes([stream])
            last = self._streams.get(stream["id"])
            if last is None or stream["bytes"] < last[0]:
                self._total += media
            else:
                self._total += max(0, media - last[1])
            self._streams[stream["id"]] = (stream["bytes"], media)
        return self._total
