"""Byte helpers of the media contracts: strict base64 and hexadecimal (docs/media-delivery.md)."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import re

_B64URL = re.compile(r"^[A-Za-z0-9_-]*$")
_B64STD = re.compile(r"^[A-Za-z0-9+/]*={0,2}$")
_HEX = re.compile(r"^(?:[0-9a-f]{2})*$")


def b64url(data: bytes) -> str:
    """Unpadded base64url (RFC 4648 section 5)."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def decode_b64url(text: str) -> bytes | None:
    """Strict unpadded base64url: no padding, alphabet only, canonical trailing bits."""
    if not _B64URL.match(text) or len(text) % 4 == 1:
        return None
    try:
        decoded = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except (binascii.Error, ValueError):
        return None
    return decoded if b64url(decoded) == text else None


def b64std(data: bytes) -> str:
    """Standard padded base64 (RFC 4648 section 4)."""
    return base64.b64encode(data).decode("ascii")


def decode_b64std(text: str) -> bytes | None:
    """Strict standard padded base64."""
    if len(text) % 4 != 0 or not _B64STD.match(text):
        return None
    try:
        decoded = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        return None
    return decoded if b64std(decoded) == text else None


def from_hex(text: str) -> bytes:
    """Lowercase hexadecimal only."""
    if not _HEX.match(text):
        raise ValueError("expected lowercase hex")
    return bytes.fromhex(text)


def hkdf_extract(salt: bytes, ikm: bytes) -> bytes:
    """HKDF-SHA256 Extract (RFC 5869)."""
    return hmac.new(salt or b"\x00" * 32, ikm, hashlib.sha256).digest()


def hkdf_expand(prk: bytes, info: bytes, length: int) -> bytes:
    """HKDF-SHA256 Expand (RFC 5869)."""
    if length < 1 or length > 255 * 32:
        raise ValueError("hkdf: length out of range")
    out = b""
    block = b""
    counter = 1
    while len(out) < length:
        block = hmac.new(prk, block + info + bytes([counter]), hashlib.sha256).digest()
        out += block
        counter += 1
    return out[:length]
