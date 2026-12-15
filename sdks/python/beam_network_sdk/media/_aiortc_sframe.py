"""Encoded-frame hooks for aiortc on server participants: beam-sframe-v1 and audio levels.

aiortc has no encoded-transform API. SFrame must wrap the whole encoded frame, before
packetisation on send and after reassembly on receive, so these hooks sit exactly there:

- sender: the instance's ``_next_encoded_frame`` (encoder output, already packetised for VP8) is
  wrapped: the VP8 payload descriptors are removed, the frame is protected, then packetised again
  with the same picture id. Opus frames are one payload each.
- receiver: the queue between the jitter buffer and the decoder thread is replaced by one that
  unprotects each reassembled frame, hands it to the encoded-frame callback and forwards it to the
  decoder (or drops it when decoding is off).
- audio level: aiortc measures the RFC 6464 level only of raw frames it encodes, so a
  pre-encoded audio frame gets the level its writer gave (``AudioPublisher.write_opus``), which
  the sender writes as ``ssrc-audio-level``. The SFU finds active speakers from that extension.

Both touch private aiortc attributes; a release without them is refused with a clear error.
"""

from __future__ import annotations

import queue
from collections.abc import Callable
from typing import Any

import aiortc
from aiortc import RTCPeerConnection, RTCRtpReceiver, RTCRtpSender
from aiortc.codecs import is_rtx
from aiortc.codecs.vpx import Vp8Encoder, VpxPayloadDescriptor, vp8_depayload

_QUEUE_ATTRIBUTE = "_RTCRtpReceiver__decoder_queue"
_CODECS_ATTRIBUTE = "_RTCRtpReceiver__codecs"
_RTX_TYPE_ATTRIBUTE = "_RTCRtpSender__rtx_payload_type"
_METERED = "_beam_metered"

# frame bytes -> protected bytes, or None to drop the frame
Protect = Callable[[str, bytes], "bytes | None"]
# (codec, frame bytes, rtp timestamp) -> plaintext, or None to drop the frame
Unprotect = Callable[[str, bytes, int], "bytes | None"]


# The hooks rely on aiortc internals checked against this minor release only.
TESTED_AIORTC = (1, 16)
_UNSUPPORTED = (
    f"aiortc {aiortc.__version__} is not supported by the encoded-frame hooks: install aiortc>=1.16,<1.17 "
    "(the release they were checked against)"
)


def _check_version() -> None:
    parts = tuple(int(part) for part in aiortc.__version__.split(".")[:2] if part.isdigit())
    if parts != TESTED_AIORTC:
        raise RuntimeError(_UNSUPPORTED)


class _TransformQueue(queue.Queue):  # type: ignore[type-arg]
    """The decoder queue of one receiver: transform, report, then decode or drop."""

    def __init__(self, unprotect: Unprotect, decode: Callable[[], bool]) -> None:
        super().__init__()
        self._unprotect = unprotect
        self._decode = decode

    def put(self, item: Any, block: bool = True, timeout: float | None = None) -> None:
        if item is None:
            super().put(item, block, timeout)
            return
        codec, encoded_frame = item
        data = self._unprotect(
            codec.name.lower(), bytes(encoded_frame.data), int(encoded_frame.timestamp)
        )
        if data is None:
            return
        encoded_frame.data = data
        if self._decode():
            super().put((codec, encoded_frame), block, timeout)


def hook_receiver(
    receiver: RTCRtpReceiver, unprotect: Unprotect, decode: Callable[[], bool]
) -> None:
    """Install the transform before the receiver starts (before setRemoteDescription)."""
    _check_version()
    if not hasattr(receiver, _QUEUE_ATTRIBUTE):
        raise RuntimeError(_UNSUPPORTED)
    setattr(receiver, _QUEUE_ATTRIBUTE, _TransformQueue(unprotect, decode))


def meter_connection(
    pc: RTCPeerConnection,
    received: Callable[[bytes, bool], object],
    sent: Callable[[bytes, bool], object],
) -> None:
    """Call ``received`` and ``sent`` with every RTP packet of the connection before SRTP, as on the
    wire, and whether it is a retransmission stream's (RTX). aiortc 1.16 has no byte counts in its RTP
    statistics. Call it after setRemoteDescription (the media sections then share their transport);
    it hooks a transport once."""
    _check_version()

    def rtx_types() -> set[int]:
        types: set[int] = set()
        for transceiver in pc.getTransceivers():
            codecs = getattr(transceiver.receiver, _CODECS_ATTRIBUTE, {})
            types |= {payload_type for payload_type, codec in codecs.items() if is_rtx(codec)}
            own = getattr(transceiver.sender, _RTX_TYPE_ATTRIBUTE, None)
            if own is not None:
                types.add(own)
        return types

    known: dict[int, bool] = {}

    def rtx(packet: bytes) -> bool:
        payload_type = packet[1] & 0x7F
        if payload_type not in known:
            # Looked up at its first packet: a renegotiation only adds types.
            known[payload_type] = payload_type in rtx_types()
        return known[payload_type]

    for transport in {transceiver.receiver.transport for transceiver in pc.getTransceivers()}:
        if getattr(transport, _METERED, False):
            continue
        if not hasattr(transport, "_handle_rtp_data") or not hasattr(transport, "_send_rtp"):
            raise RuntimeError(_UNSUPPORTED)
        _meter_transport(transport, rtx, received, sent)
        setattr(transport, _METERED, True)


def _meter_transport(
    transport: Any,
    rtx: Callable[[bytes], bool],
    received: Callable[[bytes, bool], object],
    sent: Callable[[bytes, bool], object],
) -> None:
    handle, send = transport._handle_rtp_data, transport._send_rtp

    async def handle_rtp_data(data: bytes, arrival_time_ms: int) -> None:
        if len(data) >= 12:
            received(data, rtx(data))
        await handle(data, arrival_time_ms=arrival_time_ms)

    async def send_rtp(data: bytes) -> None:
        await send(data)
        # RTCP goes through here too (RFC 5761).
        if len(data) >= 12 and not 192 <= data[1] <= 223:
            sent(data, rtx(data))

    transport._handle_rtp_data = handle_rtp_data
    transport._send_rtp = send_rtp


def hook_sender(sender: RTCRtpSender, protect: Protect) -> None:
    """Protect every encoded frame of a sender (Opus and VP8 only)."""
    _check_version()
    if not hasattr(sender, "_next_encoded_frame"):
        raise RuntimeError(_UNSUPPORTED)
    original = sender._next_encoded_frame

    async def next_encoded_frame(codec: Any) -> Any:
        encoded = await original(codec)
        if encoded is None:
            return None
        name = codec.name.lower()
        if name == "opus":
            payloads = []
            for payload in encoded.payloads:
                protected = protect("opus", bytes(payload))
                if protected is None:
                    return None
                payloads.append(protected)
            encoded.payloads = payloads
            return encoded
        if name == "vp8":
            descriptor, _ = VpxPayloadDescriptor.parse(encoded.payloads[0])
            frame = b"".join(vp8_depayload(payload) for payload in encoded.payloads)
            protected = protect("vp8", frame)
            if protected is None:
                return None
            encoded.payloads = Vp8Encoder._packetize(protected, descriptor.picture_id or 0)
            return encoded
        return None  # e2ee sessions carry Opus and VP8 only (spec 7.4)

    sender._next_encoded_frame = next_encoded_frame  # type: ignore[method-assign]


def hook_audio_level(sender: RTCRtpSender, level: Callable[[], int | None]) -> None:
    """Give every pre-encoded audio frame of a sender the RFC 6464 level ``level`` returns for it
    (0 loudest … 127 silence; None sends none)."""
    _check_version()
    if not hasattr(sender, "_next_encoded_frame"):
        raise RuntimeError(_UNSUPPORTED)
    original = sender._next_encoded_frame

    async def next_encoded_frame(codec: Any) -> Any:
        encoded = await original(codec)
        current = level()
        if encoded is not None and current is not None:
            encoded.audio_level = -current  # aiortc keeps dBov, 0 … -127
        return encoded

    sender._next_encoded_frame = next_encoded_frame  # type: ignore[method-assign]
