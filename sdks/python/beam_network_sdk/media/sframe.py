"""beam-sframe-v1 (docs/media-delivery.md section 7): RFC 9605 SFrame, cipher suite
AES_128_GCM_SHA256_128 (0x0004), per encoded frame with a codec clear prefix.

A protected frame is ``clear_prefix || SFrame header || ciphertext || tag``; the clear prefix is the
SFrame metadata (authenticated). Senders reserve a counter per KID before encrypting; receivers keep
a replay window per KID that moves only after a frame authenticates, with bounded per-KID state.
"""

from __future__ import annotations

import hashlib
import os
import threading
from collections import OrderedDict, deque
from collections.abc import Callable
from dataclasses import dataclass

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from beam_network_sdk.media._encoding import hkdf_expand, hkdf_extract

SFRAME_SCHEME = "beam-sframe-v1"
SFRAME_CIPHER_SUITE = 0x0004
SFRAME_KEY_BYTES = 16
SFRAME_NONCE_BYTES = 12
SFRAME_TAG_BYTES = 16
SFRAME_REPLAY_WINDOW = 1024
# Receiver bounds (spec 7.5): live KIDs with state, tombstones of evicted KIDs, removed epochs kept.
SFRAME_RECEIVER_MAX_KIDS = 256
SFRAME_RECEIVER_MAX_TOMBSTONES = 4096
SFRAME_RECEIVER_REMOVED_EPOCHS = 64
SFRAME_MLS_EXPORTER_LABEL = "SFrame 1.0 Base Key"
SFRAME_CUSTOMER_KEY_SALT = "beam-sframe-v1 customer key"
SFRAME_SENDER_SWITCH_DELAY_MS = 1000
SFRAME_PREVIOUS_EPOCH_GRACE_MS = 5000
SFRAME_CODECS = ("opus", "vp8")
_MAX_U64 = (1 << 64) - 1


class SFrameError(Exception):
    """``authentication_failed``, ``no_key``, ``header_invalid``, ``frame_invalid``, ``replay``,
    ``counter_exhausted`` or ``kid_limit``."""

    def __init__(self, code: str) -> None:
        super().__init__(f"sframe: {code}")
        self.code = code


def _minimal(value: int) -> bytes:
    return value.to_bytes(max(1, (value.bit_length() + 7) // 8), "big")


def encode_sframe_header(kid: int, ctr: int) -> bytes:
    """RFC 9605 section 4.3 header with minimal field lengths."""
    if not 0 <= kid <= _MAX_U64 or not 0 <= ctr <= _MAX_U64:
        raise ValueError("sframe: KID and CTR are 64-bit unsigned")
    config = 0
    kid_bytes = ctr_bytes = b""
    if kid < 8:
        config |= kid << 4
    else:
        kid_bytes = _minimal(kid)
        config |= 0x80 | ((len(kid_bytes) - 1) << 4)
    if ctr < 8:
        config |= ctr
    else:
        ctr_bytes = _minimal(ctr)
        config |= 0x08 | (len(ctr_bytes) - 1)
    return bytes([config]) + kid_bytes + ctr_bytes


def decode_sframe_header(data: bytes) -> tuple[int, int, int]:
    """Parse the header at the start of ``data``: (kid, ctr, length). Extended fields must be minimal."""
    if not data:
        raise SFrameError("header_invalid")
    config = data[0]
    offset = 1

    def field(extended: bool, value: int) -> int:
        nonlocal offset
        if not extended:
            return value
        size = value + 1
        if len(data) < offset + size:
            raise SFrameError("header_invalid")
        result = int.from_bytes(data[offset : offset + size], "big")
        if result < 8 or len(_minimal(result)) != size:
            raise SFrameError("header_invalid")
        offset += size
        return result

    kid = field(bool(config & 0x80), (config >> 4) & 0x07)
    ctr = field(bool(config & 0x08), config & 0x07)
    return kid, ctr, offset


def derive_sframe_key_salt(kid: int, base_key: bytes) -> tuple[bytes, bytes]:
    """RFC 9605 section 4.4.2 for cipher suite 0x0004: (key, salt)."""
    secret = hkdf_extract(b"", base_key)
    suffix = kid.to_bytes(8, "big") + SFRAME_CIPHER_SUITE.to_bytes(2, "big")
    key = hkdf_expand(secret, b"SFrame 1.0 Secret key " + suffix, SFRAME_KEY_BYTES)
    salt = hkdf_expand(secret, b"SFrame 1.0 Secret salt " + suffix, SFRAME_NONCE_BYTES)
    return key, salt


def _nonce(salt: bytes, ctr: int) -> bytes:
    return bytes(a ^ b for a, b in zip(ctr.to_bytes(SFRAME_NONCE_BYTES, "big"), salt, strict=True))


def sframe_encrypt(base_key: bytes, kid: int, ctr: int, metadata: bytes, plaintext: bytes) -> bytes:
    """RFC 9605 section 4.4.3: header || ciphertext || tag."""
    if len(base_key) != SFRAME_KEY_BYTES:
        raise ValueError("sframe: base key must be 16 bytes")
    key, salt = derive_sframe_key_salt(kid, base_key)
    header = encode_sframe_header(kid, ctr)
    return header + AESGCM(key).encrypt(_nonce(salt, ctr), plaintext, header + metadata)


KeyLookup = Callable[[int], "bytes | None"]


def sframe_decrypt(
    key_for: KeyLookup, metadata: bytes, ciphertext: bytes
) -> tuple[bytes, int, int]:
    """RFC 9605 section 4.4.4: (plaintext, kid, ctr). Raises SFrameError."""
    kid, ctr, length = decode_sframe_header(ciphertext)
    base_key = key_for(kid)
    if not base_key or len(base_key) != SFRAME_KEY_BYTES:
        raise SFrameError("no_key")
    if len(ciphertext) - length < SFRAME_TAG_BYTES:
        raise SFrameError("authentication_failed")
    key, salt = derive_sframe_key_salt(kid, base_key)
    try:
        plaintext = AESGCM(key).decrypt(
            _nonce(salt, ctr), ciphertext[length:], ciphertext[:length] + metadata
        )
    except InvalidTag:
        raise SFrameError("authentication_failed") from None
    return plaintext, kid, ctr


def sframe_kid(sender_slot: int, instance: int, sender_index: int, epoch: int) -> int:
    """KID = sender slot (16) | instance (24) | sender index (16) | epoch low 8 bits (spec 7.3)."""
    if (
        not 0 <= sender_slot <= 0xFFFF
        or not 0 <= instance <= 0xFFFFFF
        or not 0 <= sender_index <= 0xFFFF
    ):
        raise ValueError("sframe: KID field out of range")
    return (sender_slot << 48) | (instance << 24) | (sender_index << 8) | (epoch & 0xFF)


def split_sframe_kid(kid: int) -> tuple[int, int, int, int]:
    """(sender_slot, instance, sender_index, epoch_bits)."""
    return (kid >> 48) & 0xFFFF, (kid >> 24) & 0xFFFFFF, (kid >> 8) & 0xFFFF, kid & 0xFF


def random_sframe_instance() -> int:
    """A random 24-bit instance start, drawn once per process; add the track number (spec 7.3)."""
    return int.from_bytes(os.urandom(3), "big")


def _mls_varint(length: int) -> bytes:
    if length < 1 << 6:
        return bytes([length])
    if length < 1 << 14:
        return bytes([0x40 | (length >> 8), length & 0xFF])
    return bytes(
        [0x80 | (length >> 24), (length >> 16) & 0xFF, (length >> 8) & 0xFF, length & 0xFF]
    )


def _mls_expand_with_label(secret: bytes, label: bytes, context: bytes, length: int) -> bytes:
    full = b"MLS 1.0 " + label
    info = (
        length.to_bytes(2, "big")
        + _mls_varint(len(full))
        + full
        + _mls_varint(len(context))
        + context
    )
    return hkdf_expand(secret, info, length)


def mls_exporter(exporter_secret: bytes, label: bytes, context: bytes, length: int) -> bytes:
    """RFC 9420 section 8.5 MLS-Exporter for SHA-256 MLS cipher suites."""
    if not 1 <= length <= 255 * 32:
        raise ValueError("mls exporter: length out of range")
    derived = _mls_expand_with_label(exporter_secret, label, b"", 32)
    return _mls_expand_with_label(derived, b"exported", hashlib.sha256(context).digest(), length)


def sframe_base_key_from_mls(exporter_secret: bytes) -> bytes:
    """The base key of an MLS epoch: MLS-Exporter("SFrame 1.0 Base Key", "", 16)."""
    return mls_exporter(exporter_secret, SFRAME_MLS_EXPORTER_LABEL.encode(), b"", SFRAME_KEY_BYTES)


def derive_customer_base_key(master_secret: bytes, session_id: str, epoch: int) -> bytes:
    """The recommended customer-backend base key of a session epoch (spec 7.6)."""
    info = session_id.encode("utf-8") + b"\x00" + epoch.to_bytes(8, "big")
    return hkdf_expand(
        hkdf_extract(SFRAME_CUSTOMER_KEY_SALT.encode(), master_secret), info, SFRAME_KEY_BYTES
    )


def sframe_clear_prefix_length(codec: str, frame: bytes) -> int:
    """Leading bytes of an encoded frame left in clear (spec 7.4)."""
    if not frame:
        raise SFrameError("frame_invalid")
    if codec == "opus":
        return 0
    if codec == "vp8":
        prefix = 10 if frame[0] & 0x01 == 0 else 3
        if len(frame) < prefix:
            raise SFrameError("frame_invalid")
        return prefix
    raise SFrameError("frame_invalid")


def sframe_protect_frame(codec: str, base_key: bytes, kid: int, ctr: int, frame: bytes) -> bytes:
    """Encrypt one encoded frame: clear prefix || header || ciphertext || tag."""
    prefix = sframe_clear_prefix_length(codec, frame)
    clear = frame[:prefix]
    return clear + sframe_encrypt(base_key, kid, ctr, clear, frame[prefix:])


def sframe_unprotect_frame(
    codec: str, key_for: KeyLookup, protected: bytes
) -> tuple[bytes, int, int]:
    """Reverse sframe_protect_frame: (frame, kid, ctr)."""
    prefix = sframe_clear_prefix_length(codec, protected)
    clear = protected[:prefix]
    plaintext, kid, ctr = sframe_decrypt(key_for, clear, protected[prefix:])
    return clear + plaintext, kid, ctr


class _KeyCache:
    def __init__(self) -> None:
        self._entries: dict[int, tuple[bytes, AESGCM, bytes]] = {}

    def get(self, kid: int, base_key: bytes) -> tuple[AESGCM, bytes]:
        cached = self._entries.get(kid)
        if cached is not None and cached[0] == base_key:
            return cached[1], cached[2]
        key, salt = derive_sframe_key_salt(kid, base_key)
        entry = (bytes(base_key), AESGCM(key), salt)
        self._entries[kid] = entry
        return entry[1], entry[2]


class SFrameSender:
    """One encryptor instance (one outbound track). Thread-safe: counters are reserved under a lock."""

    def __init__(
        self, codec: str, sender_index: int, sender_slot: int, instance: int | None = None
    ) -> None:
        self.codec = codec
        self.sender_index, self.sender_slot = sender_index, sender_slot
        self.instance = (random_sframe_instance() if instance is None else instance) & 0xFFFFFF
        sframe_kid(sender_slot, self.instance, sender_index, 0)
        self._lock = threading.Lock()
        self._counters: dict[int, int] = {}
        self._keys = _KeyCache()

    def protect(self, epoch: int, base_key: bytes, frame: bytes) -> bytes:
        if len(base_key) != SFRAME_KEY_BYTES:
            raise ValueError("sframe: base key must be 16 bytes")
        prefix = sframe_clear_prefix_length(self.codec, frame)
        kid = sframe_kid(self.sender_slot, self.instance, self.sender_index, epoch)
        with self._lock:
            ctr = self._counters.get(kid, 0)
            if ctr > _MAX_U64:
                raise SFrameError("counter_exhausted")
            self._counters[kid] = ctr + 1
            aead, salt = self._keys.get(kid, base_key)
        clear = frame[:prefix]
        header = encode_sframe_header(kid, ctr)
        return clear + header + aead.encrypt(_nonce(salt, ctr), frame[prefix:], header + clear)


class _ReplayWindow:
    """The highest counter seen and the counters seen within the window. A window revived from a
    tombstone refuses every counter at or below ``floor``."""

    def __init__(self, floor: int = -1) -> None:
        self.floor = floor
        self.highest = -1
        self.seen: set[int] = set()

    @property
    def top(self) -> int:
        """The highest authenticated counter (or the floor): what a tombstone keeps."""
        return self.highest if self.highest > self.floor else self.floor

    def accept(self, ctr: int) -> bool:
        if ctr <= self.floor:
            return False
        if self.highest >= 0 and (ctr + SFRAME_REPLAY_WINDOW <= self.highest or ctr in self.seen):
            return False
        self.seen.add(ctr)
        if ctr > self.highest:
            self.highest = ctr
            self.seen = {old for old in self.seen if old + SFRAME_REPLAY_WINDOW > self.highest}
        return True


@dataclass
class _Epoch:
    epoch: int
    base_key: bytes


@dataclass
class _KidState:
    """What a receiver keeps per KID once a frame of it authenticated."""

    base_key: bytes
    aead: AESGCM
    salt: bytes
    window: _ReplayWindow


class SFrameReceiver:
    """Decrypts the frames of one inbound track or receive slot (rotating speakers included):
    base keys by epoch (one per low 8 bits), and per KID a derived key and a replay window
    (spec 7.5). Thread-safe.

    - Per-KID state is created only after a frame of that KID authenticates: forged frames with
      arbitrary KIDs cost CPU, never memory.
    - At most ``max_kids`` live KIDs (256): beyond, the least recently used one is evicted into a
      tombstone (KID -> highest authenticated CTR), so when it returns only counters above it are
      accepted. A new KID is refused (``kid_limit``) only when ``max_tombstones`` (4,096)
      tombstones are held.
    - Removing or replacing an epoch drops its KIDs and tombstones, and the receiver never installs
      that epoch again (the last 64 removed epochs are remembered, older ones fall below a floor).
      A new session uses a new receiver; a reconnect within the session keeps it (one receiver per
      session key context and codec: SFrameSessionReceivers).
    """

    def __init__(
        self,
        codec: str,
        *,
        max_kids: int = SFRAME_RECEIVER_MAX_KIDS,
        max_tombstones: int = SFRAME_RECEIVER_MAX_TOMBSTONES,
    ) -> None:
        self.codec = codec
        # Like the reference implementations: a bound that is not a positive integer falls back.
        self.max_kids = max_kids if max_kids > 0 else SFRAME_RECEIVER_MAX_KIDS
        self.max_tombstones = (
            max_tombstones if max_tombstones > 0 else SFRAME_RECEIVER_MAX_TOMBSTONES
        )
        self._lock = threading.Lock()
        self._epochs: dict[int, _Epoch] = {}
        # Live KIDs in least-recently-used order (insertion order, refreshed on every accepted frame).
        self._kids: OrderedDict[int, _KidState] = OrderedDict()
        self._tombstones: dict[int, int] = {}
        self._removed: deque[int] = deque()
        self._removed_floor = -1

    @property
    def kid_count(self) -> int:
        """Live KIDs with state (for tests and metrics)."""
        with self._lock:
            return len(self._kids)

    @property
    def tombstone_count(self) -> int:
        """Tombstones of evicted KIDs (for tests and metrics)."""
        with self._lock:
            return len(self._tombstones)

    def set_epoch(self, epoch: int, base_key: bytes) -> None:
        """Install an epoch's key. Reinstalling the held epoch changes nothing; an older epoch with
        the same low 8 bits is replaced (and remembered as removed). An epoch this receiver removed
        or replaced, or older than the one it holds for those low bits, is ignored (spec 7.5)."""
        bits = epoch & 0xFF
        with self._lock:
            if self._was_removed(epoch):
                return
            current = self._epochs.get(bits)
            if current is not None and current.epoch > epoch:
                return
            if current is not None and current.epoch == epoch and current.base_key == base_key:
                return
            self._epochs[bits] = _Epoch(epoch, bytes(base_key))
            if current is not None and current.epoch != epoch:
                self._mark_removed(current.epoch)
                self._drop_kids(bits)

    def remove_epoch(self, epoch: int) -> None:
        """Drop an epoch's key and its KIDs' state; it is never installed again."""
        with self._lock:
            current = self._epochs.get(epoch & 0xFF)
            if current is None or current.epoch != epoch:
                return
            del self._epochs[epoch & 0xFF]
            self._drop_kids(epoch & 0xFF)
            self._mark_removed(epoch)

    def _was_removed(self, epoch: int) -> bool:
        return epoch <= self._removed_floor or epoch in self._removed

    def _mark_removed(self, epoch: int) -> None:
        if epoch in self._removed:
            return
        self._removed.append(epoch)
        if len(self._removed) > SFRAME_RECEIVER_REMOVED_EPOCHS:
            oldest = self._removed.popleft()
            self._removed_floor = max(self._removed_floor, oldest)

    def _drop_kids(self, bits: int) -> None:
        for kid in [kid for kid in self._kids if kid & 0xFF == bits]:
            del self._kids[kid]
        for kid in [kid for kid in self._tombstones if kid & 0xFF == bits]:
            del self._tombstones[kid]

    def unprotect(self, protected: bytes) -> tuple[bytes, int, int]:
        """Decrypt one protected frame: (frame, kid, ctr). Raises SFrameError (``kid_limit`` when
        the receiver's KIDs and tombstones are full)."""
        prefix = sframe_clear_prefix_length(self.codec, protected)
        kid, ctr, length = decode_sframe_header(protected[prefix:])
        with self._lock:
            epoch = self._epochs.get(kid & 0xFF)
            if epoch is None:
                raise SFrameError("no_key")
            body = protected[prefix + length :]
            if len(body) < SFRAME_TAG_BYTES:
                raise SFrameError("authentication_failed")
            state = self._kids.get(kid)
            if state is not None and state.base_key == epoch.base_key:
                aead, salt = state.aead, state.salt
            else:
                # Derived without being kept until the frame authenticates.
                key, salt = derive_sframe_key_salt(kid, epoch.base_key)
                aead = AESGCM(key)
            clear = protected[:prefix]
            try:
                plaintext = aead.decrypt(
                    _nonce(salt, ctr), body, protected[prefix : prefix + length] + clear
                )
            except InvalidTag:
                raise SFrameError("authentication_failed") from None
            if state is None:
                tombstone = self._tombstones.get(kid)
                if tombstone is not None and ctr <= tombstone:
                    raise SFrameError("replay")
                if len(self._kids) >= self.max_kids:
                    held = len(self._tombstones) - (1 if tombstone is not None else 0)
                    if held >= self.max_tombstones:
                        raise SFrameError("kid_limit")
                    lru_kid, lru = self._kids.popitem(last=False)
                    self._tombstones[lru_kid] = lru.window.top
                self._tombstones.pop(kid, None)
                state = _KidState(
                    epoch.base_key,
                    aead,
                    salt,
                    _ReplayWindow(-1 if tombstone is None else tombstone),
                )
                self._kids[kid] = state
            else:
                state.base_key, state.aead, state.salt = epoch.base_key, aead, salt
            if not state.window.accept(ctr):
                raise SFrameError("replay")
            self._kids.move_to_end(kid)
        return clear + plaintext, kid, ctr


class SFrameSessionReceivers:
    """The SFrame receive state of one session key context (spec 7.5 "Receiver lifetime", S40): one
    bounded receiver per codec, shared by every receive slot and connection of the session and kept
    across reconnects. Mirrors the reference ``SFrameSessionReceivers`` of the media contracts.

    Receiver state belongs to the session's key context, not to a connection: a receiver made per
    connection would start with empty replay windows after a reconnect that an untrusted SFU can
    force, and accept again every frame of the current epoch. Create it when the session's key
    context starts, install and remove epochs through it, and hand ``receiver(codec)`` to every
    receive slot of every connection of that session. Reinstalling the held epochs after a
    reconnect changes nothing, and an epoch removed before it stays removed. A new session or key
    context uses a new instance.
    """

    def __init__(
        self,
        session_id: str,
        *,
        max_kids: int = SFRAME_RECEIVER_MAX_KIDS,
        max_tombstones: int = SFRAME_RECEIVER_MAX_TOMBSTONES,
    ) -> None:
        self.session_id = session_id
        self._receivers = {
            codec: SFrameReceiver(codec, max_kids=max_kids, max_tombstones=max_tombstones)
            for codec in SFRAME_CODECS
        }

    def receiver(self, codec: str) -> SFrameReceiver | None:
        """The receiver every slot of this session uses for ``codec`` (the same object on every
        call); None for a codec beam-sframe-v1 does not allow."""
        return self._receivers.get(codec)

    def set_epoch(self, epoch: int, base_key: bytes) -> None:
        """Install an epoch's key in every codec's receiver (SFrameReceiver.set_epoch)."""
        for receiver in self._receivers.values():
            receiver.set_epoch(epoch, base_key)

    def remove_epoch(self, epoch: int) -> None:
        """Remove an epoch from every codec's receiver; it is never installed again."""
        for receiver in self._receivers.values():
            receiver.remove_epoch(epoch)

    def unprotect(self, codec: str, protected: bytes) -> tuple[bytes, int, int]:
        """Decrypt one frame of ``codec`` with the session's receiver for it."""
        receiver = self._receivers.get(codec)
        if receiver is None:
            raise SFrameError("frame_invalid")
        return receiver.unprotect(protected)
