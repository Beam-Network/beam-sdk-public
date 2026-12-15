"""Server-side participant of Beam calls and stages on aiortc (docs/media-delivery.md D14, 7, 8).

A bot joins exactly like a browser: it asks the edge directory for endpoints with a media token
(platform ``server-python``), receives over one WHEP connection with receive slots and the
``beam.events.v1`` channel, and publishes over WHIP. In ``e2ee`` sessions every frame is
SFrame-protected (beam-sframe-v1) with keys from a customer key provider.

Example::

    participant = await Participant.connect(ParticipantConfig(
        directory_url=os.environ["BEAM_MEDIA_DIRECTORY_URL"], token=fetch_bot_token))

    @participant.on("audio_frame")
    async def heard(frame: AudioFrameData) -> None:
        transcriber.feed(frame.info.participant["identity"], frame.pcm, frame.sample_rate, frame.channels)

    participant.subscribe_all(SubscriptionFilter(kinds=("audio",)))
    speaker = (await participant.publish(audio=AudioOptions())).audio
    await speaker.write_pcm(pcm_bytes, sample_rate=24000, channels=1)
"""

from __future__ import annotations

import array
import asyncio
import contextlib
import fractions
import inspect
import itertools
import json
import logging
import math
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import av
import httpx
from aiortc import (
    MediaStreamTrack,
    RTCConfiguration,
    RTCDataChannel,
    RTCIceServer,
    RTCPeerConnection,
    RTCRtpReceiver,
    RTCRtpSender,
    RTCRtpTransceiver,
    RTCSessionDescription,
)
from aiortc.mediastreams import MediaStreamError

from beam_network_sdk.media._aiortc_sframe import (
    hook_audio_level,
    hook_receiver,
    hook_sender,
    meter_connection,
)
from beam_network_sdk.media._exclusions import NodeExclusions
from beam_network_sdk.media._sdp import spread_bundle_candidates
from beam_network_sdk.media._shapes import valid_server_event
from beam_network_sdk.media.directory import (
    JOIN_WAIT_CODES,
    ICEServer,
    MediaRequestError,
    fetch_ice,
    join,
    join_retry_delay,
    node_base_url,
    send_beacon,
)
from beam_network_sdk.media.keys import KeyProvider, MediaKeys
from beam_network_sdk.media.receipts import (
    RECEIPT_CONNECTION_HEADER,
    RECEIPT_MIN_INTERVAL_MS,
    ConnectedClock,
    MediaByteCounter,
    Receipt,
    ReceiptGrant,
    ReceiptKey,
    grant_for_token,
    receipt_connection_id,
    with_receipt_grant,
)
from beam_network_sdk.media.sframe import (
    SFRAME_PREVIOUS_EPOCH_GRACE_MS,
    SFRAME_SENDER_SWITCH_DELAY_MS,
    SFrameError,
    SFrameReceiver,
    SFrameSender,
    SFrameSessionReceivers,
    random_sframe_instance,
)
from beam_network_sdk.media.version import CLIENT

logger = logging.getLogger("beam_network_sdk.media.participant")

EVENTS_CHANNEL_LABEL = "beam.events.v1"
TRACK_SOURCES_HEADER = "Beam-Track-Sources"
EVENT_MESSAGE_MAX_BYTES = 262_144

#: A receipt waits this long for its answer (seconds); the last one of a leave, this long.
_RECEIPT_TIMEOUT = 10.0
_RECEIPT_FINAL_WAIT = 0.3
#: How often a connection's bytes are read (seconds): time in which media arrived is connected.
_RECEIPT_SAMPLE = 5.0
#: Directories from before S68: receipt_key is not sent to them again by this process (spec 8.1).
_receipt_key_refused: set[str] = set()

TokenSource = Callable[[], Awaitable[str]]
Handler = Callable[..., Any]

_INSTANCE_START = random_sframe_instance()
# Track numbers of spec 7.3 for the first encryptor of a source; other encryptors take 4 upward.
_TRACK_NUMBERS = {"camera": 0, "microphone": 1, "screen": 2, "screen_audio": 3}
_MAX_TRACK_NUMBERS = 1 << 24
# Participant activities (S65).
ACTIVITIES = ("recording", "transcribing", "translating", "assisting")


def static_token(token: str) -> TokenSource:
    """A TokenSource returning one token (enough for sessions shorter than its lifetime)."""

    async def source() -> str:
        return token

    return source


class ParticipantError(Exception):
    """A participant failure; ``code`` is a media error code when the node or directory gave one."""

    def __init__(self, message: str, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


@dataclass
class SubscriptionFilter:
    """Selects tracks (kinds, sources) and steers the forwarded layer."""

    kinds: tuple[str, ...] | None = None
    sources: tuple[str, ...] | None = None
    max_spatial: int | None = None
    max_temporal: int | None = None
    width: int | None = None
    height: int | None = None

    def matches(self, track: dict[str, Any]) -> bool:
        return (not self.kinds or track.get("kind") in self.kinds) and (
            not self.sources or track.get("source") in self.sources
        )


@dataclass(frozen=True)
class TrackInfo:
    """The participant (event-channel participant object) and track a frame belongs to."""

    participant: dict[str, Any]
    track: dict[str, Any]
    mid: str

    @property
    def identity(self) -> str:
        return str(self.participant.get("identity", ""))


@dataclass
class EncodedFrameData:
    info: TrackInfo
    codec: str
    data: bytes
    keyframe: bool
    rtp_timestamp: int


@dataclass
class AudioFrameData:
    """Decoded PCM: signed 16-bit little-endian, interleaved."""

    info: TrackInfo
    pcm: bytes
    sample_rate: int
    channels: int
    samples: int
    av_frame: Any


@dataclass
class VideoFrameData:
    """A decoded picture in I420 (planar YUV 4:2:0) with its plane strides."""

    info: TrackInfo
    width: int
    height: int
    y: bytes
    u: bytes
    v: bytes
    stride_y: int
    stride_u: int
    stride_v: int
    av_frame: Any


@dataclass
class ParticipantConfig:
    directory_url: str
    token: TokenSource | str
    #: Required for e2ee sessions with key_provider "customer" (server participants never hold MLS state).
    key_provider: KeyProvider | None = None
    audio_slots: int = 8
    video_slots: int = 3
    rtt_hints: list[dict[str, Any]] | None = None
    decode_audio: bool = True
    decode_video: bool = True
    auto_reconnect: bool = True
    send_beacons: bool = True
    ice_servers: list[ICEServer] = field(default_factory=list)
    #: Bounds opening the connection once the directory answered with endpoints (seconds).
    connect_timeout: float = 20.0
    #: Longest a join keeps asking the directory again while it answers ``topology_pending``,
    #: ``no_capacity`` or ``rate_limited`` (the first participant of a new session waits for its
    #: nodes), honouring ``retry_after_ms`` (seconds; 0: no retry).
    join_max_wait: float = 30.0


@dataclass
class AudioOptions:
    #: microphone (default), screen_audio, custom or music (S64: the SFU negotiates stereo Opus
    #: without DTX and never counts the track as an active speaker)
    source: str = "microphone"
    #: Send silence while no PCM is queued, so the track keeps its timing (default True).
    send_silence: bool = True


@dataclass
class VideoOptions:
    #: camera (default), screen or custom
    source: str = "camera"
    fps: int = 30


# ---- keys ----


class _KeyManager:
    """SFrame keys of one e2ee session: receivers get every epoch at once, senders switch 1,000 ms
    after a new epoch, older epochs go 5,000 ms later (spec 7.5). Keeps the first sender pair.

    It is the session's key context and owns its receive state (spec 7.5 "Receiver lifetime",
    S40): one bounded receiver per codec (SFrameSessionReceivers), shared by every receive slot of
    every subscriber connection and kept across reconnects, so a frame received before a reconnect
    is refused as a replay after it. Only a new session (a new key manager) starts fresh."""

    def __init__(self, provider: KeyProvider, session_id: str) -> None:
        self.provider, self.session_id = provider, session_id
        self.sender_pair: tuple[int, int] | None = None
        self.base_keys: dict[int, bytes] = {}
        self.receive = SFrameSessionReceivers(session_id)
        self.current: int | None = None
        self.send_epoch: int | None = None
        self.refresh = 30.0
        self.last_fetch = 0.0
        self.wake = asyncio.Event()
        self.handles: set[asyncio.TimerHandle] = set()
        self.tracks: set[int] = set()
        self.next_track = 4

    async def fetch(self) -> None:
        self.last_fetch = time.monotonic()
        self.apply(await self.provider.fetch_keys(self.session_id, self.current))

    def apply(self, document: MediaKeys) -> None:
        loop = asyncio.get_running_loop()
        if self.sender_pair is None:
            self.sender_pair = (document["sender_index"], document["sender_slot"])
        self.refresh = document["refresh_after_ms"] / 1000
        for key in document["keys"]:
            epoch, base_key = key["epoch"], bytes.fromhex(key["base_key"])
            if self.base_keys.get(epoch) == base_key or (
                self.current is not None and epoch + 1 < self.current
            ):
                continue
            self.base_keys[epoch] = base_key
            # A removed epoch is never installed again (a document fetched after a reconnect).
            self.receive.set_epoch(epoch, base_key)
        epoch = document["current_epoch"]
        if self.current is not None and epoch <= self.current:
            return
        self.current = epoch
        if self.send_epoch is None:
            self.send_epoch = epoch
        else:

            def switch(epoch: int = epoch) -> None:
                if self.current == epoch and (self.send_epoch or 0) < epoch:
                    self.send_epoch = epoch

            self._schedule(loop, SFRAME_SENDER_SWITCH_DELAY_MS / 1000, switch)

        def drop_old(epoch: int = epoch) -> None:
            for held in [
                held for held in self.base_keys if held < epoch and held < (self.send_epoch or 0)
            ]:
                del self.base_keys[held]
                self.receive.remove_epoch(held)

        self._schedule(loop, SFRAME_PREVIOUS_EPOCH_GRACE_MS / 1000, drop_old)

    def _schedule(
        self, loop: asyncio.AbstractEventLoop, delay: float, callback: Callable[[], None]
    ) -> None:
        """call_later whose handle leaves the set once it fired (no growth over a long session)."""
        holder: list[asyncio.TimerHandle] = []

        def fire() -> None:
            self.handles.discard(holder[0])
            callback()

        holder.append(loop.call_later(delay, fire))
        self.handles.add(holder[0])

    def receiver(self, codec: str) -> SFrameReceiver | None:
        """The session's receiver for ``codec``, the same for every receive slot and subscriber
        connection (the ones opened after a reconnect included); None for a codec beam-sframe-v1
        does not allow."""
        return self.receive.receiver(codec)

    def new_sender(self, codec: str, source: str) -> SFrameSender:
        """An encryptor with its own track number (never reused for this sender pair), so no two
        encryptors share a KID: a second track of a source, a re-publication or a custom audio and
        video pair each take a new number. Publications keep their encryptors across reconnects."""
        if self.sender_pair is None:
            raise ParticipantError("no key document yet")
        track = _TRACK_NUMBERS.get(source)
        if track is None or track in self.tracks:
            while self.next_track in self.tracks:
                self.next_track += 1
            if self.next_track >= _MAX_TRACK_NUMBERS:
                raise ParticipantError(
                    "encryptor instances of this sender pair exhausted; connect again"
                )
            track = self.next_track
            self.next_track += 1
        self.tracks.add(track)
        instance = (_INSTANCE_START + track) & 0xFFFFFF
        return SFrameSender(codec, self.sender_pair[0], self.sender_pair[1], instance)

    def send_key(self) -> tuple[int, bytes] | None:
        if self.send_epoch is None or self.send_epoch not in self.base_keys:
            return None
        return self.send_epoch, self.base_keys[self.send_epoch]

    def poke(self) -> None:
        self.wake.set()

    async def run(self) -> None:
        backoff = 1.0
        while True:
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=self.refresh)
                self.wake.clear()
                if time.monotonic() - self.last_fetch < 0.5:
                    continue
            except asyncio.TimeoutError:
                pass
            try:
                await self.fetch()
                backoff = 1.0
            except Exception as error:  # noqa: BLE001 - keep the session alive, retry
                logger.warning("media keys: fetch failed: %s", error)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                self.poke()

    def close(self) -> None:
        for handle in self.handles:
            handle.cancel()
        self.handles.clear()


# ---- outbound tracks ----


class _PcmAudioTrack(MediaStreamTrack):
    """Queued PCM paced in real time as 20 ms frames (silence when idle, if asked)."""

    kind = "audio"

    def __init__(self, send_silence: bool) -> None:
        super().__init__()
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._send_silence = send_silence
        self._start: float | None = None
        self._pts = 0
        self._layout_rate = (1, 48000)

    def enqueue(self, pcm: bytes, sample_rate: int, channels: int) -> float:
        """Split PCM into 20 ms frames; returns the queued duration in seconds."""
        self._layout_rate = (channels, sample_rate)
        step = sample_rate // 50 * channels * 2
        for offset in range(0, len(pcm), step):
            chunk = pcm[offset : offset + step]
            if len(chunk) < step:
                chunk += b"\x00" * (step - len(chunk))
            self._queue.put_nowait((chunk, sample_rate, channels))
        return len(pcm) / (sample_rate * channels * 2)

    def clear(self) -> None:
        while not self._queue.empty():
            self._queue.get_nowait()

    @property
    def pending_seconds(self) -> float:
        return self._queue.qsize() * 0.02

    async def recv(self) -> Any:
        if self.readyState != "live":
            raise MediaStreamError
        if self._start is None:
            self._start = time.monotonic()
        else:
            wait = self._start + self._pts / 48000 - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
        while True:
            try:
                chunk, rate, channels = self._queue.get_nowait()
                break
            except asyncio.QueueEmpty:
                if self._send_silence:
                    channels, rate = self._layout_rate
                    chunk = b"\x00" * (rate // 50 * channels * 2)
                    break
                await asyncio.sleep(0.02)
                self._start = time.monotonic() - self._pts / 48000
        samples = len(chunk) // (2 * channels)
        frame = av.AudioFrame(
            format="s16", layout="mono" if channels == 1 else "stereo", samples=samples
        )
        frame.planes[0].update(chunk)
        frame.sample_rate = rate
        frame.pts = self._pts * rate // 48000
        frame.time_base = fractions.Fraction(1, rate)
        self._pts += 960
        return frame


class _EncodedTrack(MediaStreamTrack):
    """Pre-encoded packets (Opus or VP8) handed to aiortc's packetiser as av.Packet, each audio
    packet with the RFC 6464 level its writer gave (aiortc measures only frames it encodes)."""

    def __init__(self, kind: str) -> None:
        super().__init__()
        self.kind = kind
        self._queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=256)
        self._level: int | None = None

    def put(
        self, data: bytes, pts: int, time_base: fractions.Fraction, level: int | None = None
    ) -> None:
        packet = av.Packet(data)
        packet.pts = pts
        packet.time_base = time_base
        if self._queue.full():
            # Nothing drains the queue yet (connecting, or recovering): keep the newest frames.
            self._queue.get_nowait()
        self._queue.put_nowait((packet, level))

    async def recv(self) -> Any:
        if self.readyState != "live":
            raise MediaStreamError
        packet, self._level = await self._queue.get()
        return packet

    def level(self) -> int | None:
        """The level of the packet ``recv`` returned last: the sender sends it with that packet."""
        return self._level


class _I420VideoTrack(MediaStreamTrack):
    """Raw I420 pictures, encoded to VP8 by aiortc."""

    kind = "video"

    def __init__(self, fps: int) -> None:
        super().__init__()
        self._queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=8)
        self._fps = fps
        self._pts = 0

    def put(
        self,
        width: int,
        height: int,
        y: bytes,
        u: bytes,
        v: bytes,
        stride_y: int,
        stride_u: int,
        stride_v: int,
    ) -> None:
        frame = av.VideoFrame(width, height, "yuv420p")
        for plane, data, stride, rows, row in (
            (0, y, stride_y, height, width),
            (1, u, stride_u, (height + 1) // 2, (width + 1) // 2),
            (2, v, stride_v, (height + 1) // 2, (width + 1) // 2),
        ):
            target = frame.planes[plane]
            view = memoryview(target).cast("B")
            line = target.line_size
            for index in range(rows):
                view[index * line : index * line + row] = data[
                    index * stride : index * stride + row
                ]
        frame.pts = self._pts
        frame.time_base = fractions.Fraction(1, 90000)
        self._pts += 90000 // self._fps
        if self._queue.full():
            self._queue.get_nowait()
        self._queue.put_nowait(frame)

    async def recv(self) -> Any:
        if self.readyState != "live":
            raise MediaStreamError
        return await self._queue.get()


def audio_level(pcm: bytes) -> int:
    """The RFC 6464 audio level of s16le PCM: -dBov of its RMS, 0 (loudest) to 127 (silence), as
    the Go kit's ``AudioLevel``. Pass it with the Opus frame encoded from that PCM
    (``AudioPublisher.write_opus``)."""
    samples = array.array("h", pcm[: len(pcm) - len(pcm) % 2])
    if sys.byteorder == "big":
        samples.byteswap()
    if not samples:
        return 127
    rms = math.sqrt(math.fsum(sample * sample for sample in samples) / len(samples)) / 32768
    if rms <= 0:
        return 127
    return max(0, min(127, math.floor(-20 * math.log10(rms) + 0.5)))


class AudioPublisher:
    """An outbound audio track: raw PCM (encoded by aiortc) or pre-encoded Opus frames."""

    def __init__(self, source: str, send_silence: bool) -> None:
        self.source = source
        self._pcm = _PcmAudioTrack(send_silence)
        self._encoded: _EncodedTrack | None = None
        self._encoded_pts = 0

    @property
    def track(self) -> MediaStreamTrack:
        return self._encoded or self._pcm

    def use_encoded(self) -> None:
        """Switch to pre-encoded Opus (call before publishing)."""
        self._encoded = _EncodedTrack("audio")

    async def write_pcm(self, pcm: bytes, *, sample_rate: int = 48000, channels: int = 1) -> float:
        """Queue PCM (s16le, interleaved); it is sent in real time. Returns the queued seconds."""
        if self._encoded is not None:
            raise ParticipantError("this publisher sends pre-encoded Opus")
        return self._pcm.enqueue(pcm, sample_rate, channels)

    def write_opus(self, frame: bytes, duration_ms: int = 20, *, level: int | None = None) -> None:
        """Send one encoded Opus frame (after use_encoded). ``level`` is the RFC 6464 audio level
        of the PCM it encodes (``audio_level``: 0 loudest, 127 silence), sent with the frame
        (``ssrc-audio-level``): the session finds its active speakers from it, so frames sent
        without one never make this participant a speaker."""
        if self._encoded is None:
            raise ParticipantError("call use_encoded() before publishing to send Opus frames")
        self._encoded.put(frame, self._encoded_pts, fractions.Fraction(1, 48000), level)
        self._encoded_pts += duration_ms * 48

    def interrupt(self) -> None:
        """Drop the queued PCM (barge-in: a user started speaking)."""
        self._pcm.clear()

    @property
    def pending_seconds(self) -> float:
        return self._pcm.pending_seconds


class VideoPublisher:
    """An outbound video track: raw I420 (encoded to VP8 by aiortc) or pre-encoded VP8 frames."""

    def __init__(self, source: str, fps: int) -> None:
        self.source = source
        self._raw = _I420VideoTrack(fps)
        self._encoded: _EncodedTrack | None = None
        self._encoded_pts = 0

    @property
    def track(self) -> MediaStreamTrack:
        return self._encoded or self._raw

    def use_encoded(self) -> None:
        self._encoded = _EncodedTrack("video")

    def write_i420(
        self,
        width: int,
        height: int,
        y: bytes,
        u: bytes,
        v: bytes,
        *,
        stride_y: int | None = None,
        stride_u: int | None = None,
        stride_v: int | None = None,
    ) -> None:
        if self._encoded is not None:
            raise ParticipantError("this publisher sends pre-encoded VP8")
        chroma = (width + 1) // 2
        self._raw.put(
            width, height, y, u, v, stride_y or width, stride_u or chroma, stride_v or chroma
        )

    def write_vp8(self, frame: bytes, duration_ms: int = 33) -> None:
        if self._encoded is None:
            raise ParticipantError("call use_encoded() before publishing to send VP8 frames")
        self._encoded.put(frame, self._encoded_pts, fractions.Fraction(1, 90000))
        self._encoded_pts += duration_ms * 90


class _ConnectionReceipts:
    """Signs for one connection whose node bound the grant (S68): cumulative totals from the
    connection's start, one receipt at a time, never in the way of the media. A failure is counted and
    forgotten: the next receipt carries the whole totals."""

    def __init__(
        self,
        participant: Participant,
        grant: ReceiptGrant,
        node: dict[str, Any],
        connection: str,
        resource: str | None,
        token: str,
        clock: ConnectedClock,
        counter: MediaByteCounter,
        inbound: bool,
    ) -> None:
        self._participant, self._grant, self._node = participant, grant, node
        self.connection, self._resource, self._token = connection, resource, token
        self._clock, self._counter, self._inbound = clock, counter, inbound
        self._sequence = self._last_read = 0
        self._last_sent = time.monotonic()
        self._busy = False
        self.stopped = False
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.ensure_future(self._run())

    async def _run(self) -> None:
        while not self.stopped:
            await asyncio.sleep(_RECEIPT_SAMPLE)
            await self.sign()

    async def sign(self, last: bool = False) -> None:
        """Read the bytes and, when the interval has passed (``last``: when 5 s have), send a receipt of
        the totals. Nothing is signed before the connection was connected: the node may not know it."""
        # A publication's holes are ICE's alone (11.5).
        self._clock.sample(self._inbound and self._counter.total > self._last_read)
        self._last_read = self._counter.total
        now = time.monotonic()
        # The interval less half a sample: a turn does not wait for one more because it was early.
        due = RECEIPT_MIN_INTERVAL_MS / 1000
        if not last:
            due = max(due, self._grant.interval - _RECEIPT_SAMPLE / 2)
        if self.stopped or self._busy or not self._clock.started or now - self._last_sent < due:
            return
        self._busy = True
        self._sequence += 1
        self._last_sent = now
        counters = self._participant._receipt_counters
        try:
            receipt = self._participant._receipt_key.sign(
                Receipt(
                    session=self._grant.session,
                    node=str(self._node["node_id"]),
                    connection=self.connection,
                    nonce=self._grant.nonce,
                    sequence=self._sequence,
                    connected_ms=self._clock.total_ms(),
                    media_bytes=self._counter.total,
                )
            )
            await self._participant._send_receipt(self._node, self._resource, self._token, receipt)
            counters["accepted"] += 1
        except Exception as error:  # noqa: BLE001 - receipts never disturb the session
            counters["failed"] += 1
            # Not receipt-bound, or it ended. Anything else, a node that does not know the connection
            # yet included, is tried again at the next interval.
            if getattr(error, "code", None) in ("receipt_unbound", "resource_gone"):
                self.stop()
        finally:
            self._busy = False

    async def finish(self) -> None:
        """Sign the last totals before the connection is closed, for a moment at most."""
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self.sign(last=True), _RECEIPT_FINAL_WAIT)

    def stop(self) -> None:
        self.stopped = True
        if self._task is not None and self._task is not asyncio.current_task():
            self._task.cancel()


class Publication:
    """One WHIP resource (a group of tracks). It is published again after a reconnect."""

    def __init__(
        self, participant: Participant, audio: AudioPublisher | None, video: VideoPublisher | None
    ) -> None:
        self._participant = participant
        self.audio, self.video = audio, video
        self._pc: RTCPeerConnection | None = None
        self._resource: str | None = None
        self._token: str | None = None
        self._senders: dict[str, SFrameSender] = {}
        self._recovering = False
        self._node_id: str | None = None
        self._epoch = 0  # topology_epoch of the join _node_id came from (S56 exclusions)
        self._receipts: _ConnectionReceipts | None = None
        self.closed = False
        #: Why the publication ended on its own (None while it runs or after close()).
        self.error: BaseException | None = None

    async def _connect(self, rejoin: bool = False) -> None:
        participant = self._participant
        endpoint, token, epoch, offered = await participant._publish_target(rejoin)
        ice = await participant._ice(endpoint["url"], token)
        pc = RTCPeerConnection(RTCConfiguration(iceServers=ice))
        e2ee = participant._keys is not None
        clock, counter = ConnectedClock(), MediaByteCounter()
        sources: list[tuple[RTCRtpTransceiver, str]] = []
        for publisher, kind in ((self.audio, "audio"), (self.video, "video")):
            if publisher is None:
                continue
            track = publisher.track
            transceiver = pc.addTransceiver(track, direction="sendonly")
            _prefer_codecs(transceiver, kind, e2ee)
            if kind == "audio" and isinstance(track, _EncodedTrack):
                hook_audio_level(transceiver.sender, track.level)
            if e2ee:
                codec = "opus" if kind == "audio" else "vp8"
                if codec not in self._senders:
                    assert participant._keys is not None
                    self._senders[codec] = participant._keys.new_sender(codec, publisher.source)
                hook_sender(transceiver.sender, self._protect)
            sources.append((transceiver, publisher.source))

        @pc.on("connectionstatechange")
        async def on_state() -> None:
            clock.set(pc.connectionState == "connected")
            if pc.connectionState == "failed" and self._pc is pc and not self.closed:
                participant._counters["ice_failed"] += 1
                participant._spawn(self._recover())

        await pc.setLocalDescription(await pc.createOffer())
        header = ",".join(f"{transceiver.mid}={source}" for transceiver, source in sources)
        grant = grant_for_token(offered, token)
        answer, resource, connection = await participant._post_sdp(
            with_receipt_grant(endpoint["url"], grant),
            token,
            pc.localDescription.sdp,
            {TRACK_SOURCES_HEADER: header},
        )
        await pc.setRemoteDescription(
            RTCSessionDescription(sdp=spread_bundle_candidates(answer), type="answer")
        )
        meter_connection(pc, lambda *_: None, counter.add)
        receipts = participant._bind_receipts(
            grant, endpoint, connection, resource, token, clock, counter, inbound=False
        )
        old, old_resource, old_token = self._pc, self._resource, self._token
        self._pc, self._resource, self._token = pc, resource, token
        self._node_id = str(endpoint.get("node_id", ""))
        self._epoch = epoch
        if self._receipts is not None:
            self._receipts.stop()
        self._receipts = receipts
        if old is not None:
            await old.close()
            await participant._delete_resource(old_resource, old_token)

    async def _recover(self, refused: bool = False) -> None:
        """A failed publish connection: the failed node is excluded and the same tracks and
        encryptors are published again through a new join (other nodes first). aiortc has no ICE
        restart, so spec 8.6's first step (PATCH with the same token) is not available on Python
        participants. When recovery fails, the publication is closed and ``publication_failed``
        is emitted. ``refused``: its node closed it for its receipts (11.7) and did not fail."""
        participant = self._participant
        if self._recovering or self.closed:
            return
        if not participant.config.auto_reconnect:
            await self._fail(ParticipantError("publish connection failed"))
            return
        self._recovering = True
        try:
            if (
                not refused
                and self._node_id
                and not participant._serves_events(self._node_id, self._epoch)
            ):
                participant._exclude(self._node_id, self._epoch)
            backoff = 0.5
            last: BaseException | None = None
            for attempt in range(9):
                if self.closed or participant.closed:
                    return
                try:
                    await self._connect(rejoin=True)
                    return
                except Exception as error:  # noqa: BLE001
                    last = error
                    logger.warning(
                        "participant: republish attempt %d failed: %s", attempt + 1, error
                    )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10.0)
            await self._fail(ParticipantError(f"publication not recovered: {last}"))
        finally:
            self._recovering = False

    async def _fail(self, error: BaseException) -> None:
        if self.closed:
            return
        self.error = error
        logger.error("participant: publication failed: %s", error)
        await self.close()
        self._participant._emit("publication_failed", self, error)

    def _protect(self, codec: str, frame: bytes) -> bytes | None:
        keys = self._participant._keys
        sender = self._senders.get(codec)
        if keys is None or sender is None:
            return None
        key = keys.send_key()
        if key is None:
            return None
        try:
            return sender.protect(key[0], key[1], frame)
        except (SFrameError, ValueError):
            return None

    async def close(self) -> None:
        """Unpublish the group (WHIP DELETE)."""
        if self.closed:
            return
        self.closed = True
        with contextlib.suppress(ValueError):
            self._participant._publications.remove(self)
        if self._receipts is not None:
            if self._pc is not None and self._pc.connectionState == "connected":
                await self._receipts.finish()
            self._receipts.stop()
        if self._pc is not None:
            await self._pc.close()
        await self._participant._delete_resource(self._resource, self._token)


def _prefer_codecs(transceiver: RTCRtpTransceiver, kind: str, e2ee: bool) -> None:
    """e2ee sessions negotiate Opus and VP8 only (spec 7.4); otherwise Opus and VP8 come first."""
    codecs = RTCRtpSender.getCapabilities(kind).codecs
    preferred = "audio/opus" if kind == "audio" else "video/vp8"
    first = [codec for codec in codecs if codec.mimeType.lower() == preferred]
    rtx = [codec for codec in codecs if codec.mimeType.lower().endswith("/rtx")]
    rest = [] if e2ee else [codec for codec in codecs if codec not in first and codec not in rtx]
    transceiver.setCodecPreferences(first + rtx + rest)


# ---- receive connection ----


@dataclass
class _Slot:
    track_id: str
    codec: str
    sframe: SFrameReceiver | None


def event_connection_serves(
    sub_node: str, sub_epoch: int, sub_connected: bool, node_id: str, epoch: int
) -> bool:
    """The rule of ``Participant._serves_events``: the same node at the same epoch, connected."""
    return sub_connected and sub_node == node_id and sub_epoch == epoch


class _Subscriber:
    def __init__(self, participant: Participant, node: dict[str, Any], token: str) -> None:
        self.participant, self.node, self.token = participant, node, token
        #: topology_epoch of the join the node came from (S56 exclusions).
        self.epoch = 0
        self.pc: RTCPeerConnection | None = None
        self.channel: RTCDataChannel | None = None
        self.resource: str | None = None
        #: The grant of the join the node came from.
        self.grant: ReceiptGrant | None = None
        self.receipts: _ConnectionReceipts | None = None
        self.welcomed = asyncio.Event()
        # Each slot uses the key manager's receiver for its codec (spec 7.5): one per session key
        # context and codec, kept across speaker rotations and reconnects, so no replay window is
        # ever reopened.
        self.slots: dict[str, _Slot] = {}
        self.readers: set[str] = set()
        self.tasks: list[asyncio.Task[None]] = []
        self.closed = False

    async def open(self) -> None:
        participant = self.participant
        ice = await participant._ice(self.node["url"], self.token)
        pc = RTCPeerConnection(RTCConfiguration(iceServers=ice))
        self.pc = pc
        clock, counter = ConnectedClock(), MediaByteCounter()
        self.channel = pc.createDataChannel(EVENTS_CHANNEL_LABEL, ordered=True)

        @self.channel.on("message")
        def on_message(message: Any) -> None:
            if isinstance(message, str):
                participant._handle_event(self, message)

        @self.channel.on("close")
        def on_close() -> None:
            if participant._sub is self and not self.closed:
                participant._trigger_reconnect("event channel closed", failed=True)

        for kind, count in (
            ("audio", participant.config.audio_slots),
            ("video", participant.config.video_slots),
        ):
            for _ in range(max(0, count)):
                self.add_slot(kind)

        @pc.on("track")
        def on_track(track: MediaStreamTrack) -> None:
            for transceiver in pc.getTransceivers():
                if transceiver.receiver.track is track and transceiver.mid is not None:
                    self.readers.add(transceiver.mid)
                    self.tasks.append(asyncio.ensure_future(self.read(track, transceiver.mid)))

        @pc.on("connectionstatechange")
        async def on_state() -> None:
            clock.set(pc.connectionState == "connected")
            if pc.connectionState == "failed" and participant._sub is self and not self.closed:
                participant._counters["ice_failed"] += 1
                participant._trigger_reconnect("ice failed", failed=True)

        await pc.setLocalDescription(await pc.createOffer())
        grant = grant_for_token(self.grant, self.token)
        answer, self.resource, connection = await participant._post_sdp(
            with_receipt_grant(self.node["url"], grant), self.token, pc.localDescription.sdp, {}
        )
        await pc.setRemoteDescription(
            RTCSessionDescription(sdp=spread_bundle_candidates(answer), type="answer")
        )
        self.meter(counter)
        self.receipts = participant._bind_receipts(
            grant,
            self.node,
            connection,
            self.resource,
            self.token,
            clock,
            counter,
            inbound=True,
        )

    def meter(self, counter: MediaByteCounter) -> None:
        """Count the media this connection receives, for its receipts and the beacons."""
        assert self.pc is not None

        def received(packet: bytes, rtx: bool) -> None:
            self.participant._counters["bytes_received"] += counter.add(packet, rtx)

        meter_connection(self.pc, received, lambda *_: None)

    def add_slot(self, kind: str) -> RTCRtpTransceiver:
        assert self.pc is not None
        transceiver = self.pc.addTransceiver(kind, direction="recvonly")
        _prefer_codecs(transceiver, kind, self.participant._keys is not None)
        receiver: RTCRtpReceiver = transceiver.receiver

        def unprotect(
            codec: str, data: bytes, timestamp: int, transceiver: RTCRtpTransceiver = transceiver
        ) -> bytes | None:
            mid = transceiver.mid
            return self.transform(mid, codec, data, timestamp) if mid is not None else None

        def decoding(transceiver: RTCRtpTransceiver = transceiver) -> bool:
            # Frames go to the decoder only when a reader drains it and someone wants them.
            return transceiver.mid in self.readers and self.participant._decoding(kind)

        hook_receiver(receiver, unprotect, decoding)
        return transceiver

    def transform(self, mid: str, codec: str, data: bytes, timestamp: int) -> bytes | None:
        participant = self.participant
        info = participant._state.slot(mid)
        if info is None or self.closed:
            return None
        slot = self.slots.get(mid)
        if slot is None or slot.track_id != info.track.get("track_id") or slot.codec != codec:
            keys = participant._keys
            receiver = keys.receiver(codec) if keys is not None else None
            slot = _Slot(track_id=str(info.track.get("track_id")), codec=codec, sframe=receiver)
            self.slots[mid] = slot
        if participant._keys is not None:
            if slot.sframe is None:
                return None  # e2ee sessions carry Opus and VP8 only
            try:
                data = slot.sframe.unprotect(data)[0]
            except SFrameError as error:
                if error.code == "kid_limit":
                    participant._counters["kid_limit"] += 1  # spec 7.5, 9.7: sframe_kid_limit
                    return None
                if error.code == "replay":
                    # A frame seen already (the session's receivers outlive connections, so the
                    # overlap of an old and a new connection during a reconnect delivers some
                    # frames twice): counted on its own, never as a decrypt failure.
                    participant._counters["replay"] += 1
                    return None
                participant._counters["decrypt_failed"] += 1
                if error.code == "no_key":
                    participant._keys.poke()
                return None
        participant._counters["frames_received"] += 1
        if participant._has("encoded_frame"):
            keyframe = codec == "vp8" and bool(data) and data[0] & 0x01 == 0
            participant._emit(
                "encoded_frame",
                EncodedFrameData(
                    info=info, codec=codec, data=data, keyframe=keyframe, rtp_timestamp=timestamp
                ),
            )
        return data

    async def read(self, track: MediaStreamTrack, mid: str) -> None:
        participant = self.participant
        while not self.closed:
            try:
                frame: Any = await track.recv()
            except MediaStreamError:
                return
            info = participant._state.slot(mid)
            if info is None:
                continue
            participant._counters["frames_decoded"] += 1
            if track.kind == "audio":
                channels = len(frame.layout.channels)
                pcm = bytes(frame.planes[0])[: frame.samples * channels * 2]
                participant._emit(
                    "audio_frame",
                    AudioFrameData(
                        info=info,
                        pcm=pcm,
                        sample_rate=frame.sample_rate,
                        channels=channels,
                        samples=frame.samples,
                        av_frame=frame,
                    ),
                )
            else:
                image = (
                    frame if frame.format.name == "yuv420p" else frame.reformat(format="yuv420p")
                )
                planes = image.planes
                participant._emit(
                    "video_frame",
                    VideoFrameData(
                        info=info,
                        width=image.width,
                        height=image.height,
                        y=bytes(planes[0]),
                        u=bytes(planes[1]),
                        v=bytes(planes[2]),
                        stride_y=planes[0].line_size,
                        stride_u=planes[1].line_size,
                        stride_v=planes[2].line_size,
                        av_frame=image,
                    ),
                )

    async def close(self, delete: bool) -> None:
        if self.closed:
            return
        self.closed = True
        if self.receipts is not None:
            self.receipts.stop()
        for task in self.tasks:
            task.cancel()
        # The SFrame receivers belong to the session's key manager and outlive this connection.
        if self.pc is not None:
            await self.pc.close()
        if delete:
            await self.participant._delete_resource(self.resource, self.token)


# ---- session state ----


class _State:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.me: dict[str, Any] = {}
        self.node_id = ""
        self.members: dict[str, dict[str, Any]] = {}
        self.tracks: dict[str, dict[str, Any]] = {}
        self.slots: dict[str, str] = {}
        self.welcomed = False

    def slot(self, mid: str) -> TrackInfo | None:
        track_id = self.slots.get(mid)
        track = self.tracks.get(track_id or "")
        if track is None:
            return None
        return TrackInfo(
            participant=self.members.get(
                track["participant_id"], {"participant_id": track["participant_id"]}
            ),
            track=track,
            mid=mid,
        )


# ---- participant ----


class Participant:
    """A server-side participant. Create it with ``await Participant.connect(config)``.

    Events (``participant.on(name, handler)``; handlers may be sync or async): ``connected``,
    ``participant_joined``, ``participant_left``, ``participant_updated``, ``track_published``,
    ``track_unpublished``, ``track_muted``, ``track_state`` (S54: a track detached while its
    publisher reconnects, or live again), ``listener_count``, ``active_speakers``,
    ``layer_changed``, ``kicked``, ``publication_failed``, ``reconnecting``, ``disconnected``, ``encoded_frame``,
    ``audio_frame``, ``video_frame``, ``subscription_failed``.
    """

    def __init__(self, config: ParticipantConfig) -> None:
        self.config = config
        self._token_source: TokenSource = (
            static_token(config.token) if isinstance(config.token, str) else config.token
        )
        self._http = httpx.AsyncClient(timeout=config.connect_timeout)
        self._handlers: dict[str, list[Handler]] = {}
        self._state = _State()
        self._join: dict[str, Any] = {}
        self._token = ""
        self._sub: _Subscriber | None = None
        self._keys: _KeyManager | None = None
        self._keys_task: asyncio.Task[None] | None = None
        self._publications: list[Publication] = []
        self._excluded = NodeExclusions()
        self._receipt_key = ReceiptKey()
        self._receipt_counters = {"accepted": 0, "failed": 0}
        self._by_identity: dict[str, SubscriptionFilter] = {}
        self._all: SubscriptionFilter | None = None
        self._by_track: dict[str, SubscriptionFilter] = {}
        self._requested: set[str] = set()
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._ids = itertools.count(1)
        self._renegotiate = asyncio.Lock()
        self._reconnecting = False
        self._reconnects = 0
        self._tasks: set[asyncio.Task[Any]] = set()
        self._counters = {
            "bytes_received": 0,
            "frames_received": 0,
            "frames_decoded": 0,
            "decrypt_failed": 0,
            "kid_limit": 0,
            "replay": 0,
            "ice_failed": 0,
        }
        self.closed = False
        self.done = asyncio.Event()
        self.error: BaseException | None = None

    @classmethod
    async def connect(cls, config: ParticipantConfig) -> Participant:
        participant = cls(config)
        try:
            await participant._connect()
        except BaseException:
            await participant._teardown()
            raise
        if config.send_beacons:
            participant._spawn(participant._beacon_loop())
        return participant

    # -- events --

    def on(self, event: str, handler: Handler | None = None) -> Any:
        """Register a handler; usable as a decorator."""

        def register(function: Handler) -> Handler:
            self._handlers.setdefault(event, []).append(function)
            return function

        return register(handler) if handler is not None else register

    def _has(self, event: str) -> bool:
        return bool(self._handlers.get(event))

    def _emit(self, event: str, *args: Any) -> None:
        for handler in self._handlers.get(event, []):
            try:
                result = handler(*args)
                if inspect.isawaitable(result):
                    self._spawn(result)
            except Exception:  # noqa: BLE001 - a failing handler must not stop the session
                logger.exception("participant: %s handler failed", event)

    def _spawn(self, awaitable: Awaitable[Any]) -> None:
        task = asyncio.ensure_future(awaitable)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _decoding(self, kind: str) -> bool:
        if kind == "audio":
            return self.config.decode_audio and self._has("audio_frame")
        return self.config.decode_video and self._has("video_frame")

    # -- state --

    @property
    def self_participant(self) -> dict[str, Any]:
        return dict(self._state.me)

    @property
    def participants(self) -> list[dict[str, Any]]:
        return list(self._state.members.values())

    @property
    def tracks(self) -> list[dict[str, Any]]:
        return list(self._state.tracks.values())

    @property
    def session_id(self) -> str:
        return str(self._join.get("session_id", ""))

    def participant_by_identity(self, identity: str) -> dict[str, Any] | None:
        return next(
            (
                member
                for member in self._state.members.values()
                if member.get("identity") == identity
            ),
            None,
        )

    # -- connection --

    async def _connect(self) -> None:
        """Join the directory (waiting out ``topology_pending`` up to ``join_max_wait``), then
        open the event connection within ``connect_timeout``."""
        wait = max(0.0, self.config.join_max_wait)
        token, response = await asyncio.wait_for(
            self._join_directory(wait), timeout=wait + self.config.connect_timeout
        )
        await asyncio.wait_for(self._open(token, response), timeout=self.config.connect_timeout)

    async def _join_directory(self, max_wait: float) -> tuple[str, dict[str, Any]]:
        """``POST /v1/media/join``, asked again after ``retry_after_ms`` while the directory
        answers a wait code (spec 8.2, 8.3), until ``max_wait`` seconds have passed."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max_wait
        attempt = 0
        while True:
            token = await self._token_source()
            excluded, exclude_epoch = self._excluded.request()
            try:
                response = await join(
                    self.config.directory_url,
                    token,
                    transport="rtc",
                    rtt_hints=self.config.rtt_hints,
                    exclude_node_ids=excluded,
                    exclude_epoch=exclude_epoch,
                    receipt_key=None
                    if self.config.directory_url in _receipt_key_refused
                    else self._receipt_key.public,
                    http=self._http,
                )
                return token, response
            except MediaRequestError as error:
                if (
                    error.code == "unknown_field"
                    and error.field == "receipt_key"
                    and self.config.directory_url not in _receipt_key_refused
                ):
                    # A directory from before S68: again at once without the key, and never with it.
                    _receipt_key_refused.add(self.config.directory_url)
                    continue
                if error.code not in JOIN_WAIT_CODES or self.closed:
                    raise
                delay = join_retry_delay(attempt, error.retry_after_ms)
                if loop.time() + delay > deadline:
                    raise
                logger.info(
                    "participant: the directory asked to wait (%s), %.1f s", error.code, delay
                )
                await asyncio.sleep(delay)
                attempt += 1

    async def _open(self, token: str, response: dict[str, Any]) -> None:
        epoch = int(response.get("topology_epoch") or 0)
        self._excluded.observe(epoch)
        rtc = response.get("rtc")
        if not rtc or not rtc.get("subscribe"):
            raise ParticipantError(
                "no WebRTC endpoint in the join response (broadcasts are played over HLS)"
            )
        protection = response.get("protection") or {}
        if protection.get("mode") == "e2ee":
            if protection.get("key_provider") == "mls":
                raise ParticipantError(
                    "the session uses MLS keys (room members only)", "e2ee_members_only"
                )
            if self.config.key_provider is None:
                raise ParticipantError(
                    "the session is e2ee: ParticipantConfig.key_provider is required"
                )
            if self._keys is None:
                keys = _KeyManager(self.config.key_provider, response["session_id"])
                await keys.fetch()
                self._keys = keys
                self._keys_task = asyncio.ensure_future(keys.run())
        self._join, self._token = response, token
        last: BaseException | None = None
        for node in rtc["subscribe"]:
            sub = _Subscriber(self, node, token)
            sub.epoch = epoch
            sub.grant = self._receipt_key.grant_of(response)
            try:
                await sub.open()
            except (MediaRequestError, ParticipantError, OSError, ValueError) as error:
                last = error
                await sub.close(delete=True)
                if not (
                    isinstance(error, MediaRequestError)
                    and error.code in ("session_full", "draining")
                ):
                    # A full or draining node did not fail: it is only skipped for this attempt.
                    self._exclude(node["node_id"], epoch)
                if isinstance(error, MediaRequestError) and error.code.startswith("token_"):
                    raise
                logger.warning("participant: endpoint %s failed: %s", node["node_id"], error)
                continue
            self._sub = sub
            await sub.welcomed.wait()
            self._ensure_subscriptions()
            return
        raise last or ParticipantError("no endpoint accepted the connection")

    def _serves_events(self, node_id: str, epoch: int) -> bool:
        """Whether the event (WHEP) connection is connected to the placement ``node_id`` at ``epoch``.

        A publish connection failing there says nothing about the node: excluding it at the current
        epoch would leave the publication no origin (``topology_pending``) until Core re-places a node
        that did not fail."""
        sub = self._sub
        if sub is None or sub.pc is None:
            return False
        return event_connection_serves(
            str(sub.node.get("node_id", "")),
            sub.epoch,
            sub.pc.connectionState == "connected",
            node_id,
            epoch,
        )

    def _exclude(self, node_id: str, epoch: int) -> None:
        """Leaves a node that failed in a join of ``topology_epoch`` ``epoch`` out of the next joins
        (spec 8.6, S56)."""
        self._excluded.add(node_id, epoch)

    async def _ice(self, endpoint_url: str, token: str) -> list[RTCIceServer]:
        servers: list[ICEServer] = list((self._join.get("rtc") or {}).get("ice_servers") or [])
        try:
            servers += await fetch_ice(
                endpoint_url, str(self._join["session_id"]), token, self._http
            )
        except MediaRequestError as error:
            if error.code.startswith("token_"):
                raise
            logger.warning("participant: node ICE servers unavailable, STUN only: %s", error)
        servers += self.config.ice_servers
        return [
            RTCIceServer(
                urls=server["urls"],
                username=server.get("username"),
                credential=server.get("credential"),
            )
            for server in servers
        ]

    async def _post_sdp(
        self, url: str, token: str, offer: str, headers: dict[str, str]
    ) -> tuple[str, str | None, str | None]:
        """The node's answer, the resource URL and the connection to sign receipts for (S68)."""
        try:
            response = await self._http.post(
                url,
                content=offer.encode(),
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/sdp",
                    "Accept": "application/sdp",
                    **headers,
                },
            )
        except httpx.HTTPError as error:
            raise MediaRequestError(0, "network_error", str(error)) from error
        if response.status_code not in (200, 201):
            try:
                body = response.json()
            except ValueError:
                body = {}
            if not isinstance(body, dict):
                body = {}
            retry = body.get("retry_after_ms")
            field = body.get("field")
            raise MediaRequestError(
                response.status_code,
                str(body.get("error") or f"http_{response.status_code}"),
                body.get("detail"),
                retry if isinstance(retry, int) else None,
                field if isinstance(field, str) and field else None,
            )
        location = response.headers.get("location")
        return (
            response.text,
            str(httpx.URL(url).join(location)) if location else None,
            receipt_connection_id(response.headers.get(RECEIPT_CONNECTION_HEADER)),
        )

    async def _delete_resource(self, resource: str | None, token: str | None) -> None:
        if not resource or not token:
            return
        with contextlib.suppress(httpx.HTTPError):
            await self._http.delete(
                resource, headers={"Authorization": f"Bearer {token}"}, timeout=5.0
            )

    # -- delivery receipts (S68) --

    def _bind_receipts(
        self,
        grant: ReceiptGrant | None,
        node: dict[str, Any],
        connection: str | None,
        resource: str | None,
        token: str,
        clock: ConnectedClock,
        counter: MediaByteCounter,
        *,
        inbound: bool,
    ) -> _ConnectionReceipts | None:
        if grant is None or connection is None:
            return None
        receipts = _ConnectionReceipts(
            self, grant, node, connection, resource, token, clock, counter, inbound
        )
        receipts.start()
        return receipts

    async def _send_receipt(
        self, node: dict[str, Any], resource: str | None, token: str, receipt: str
    ) -> None:
        """Over the event channel when there is one open on that node (the same placement), else to
        the resource (spec 8.5)."""
        sub = self._sub
        if (
            sub is not None
            and sub.channel is not None
            and sub.channel.readyState == "open"
            and sub.node.get("node_id") == node.get("node_id")
            and node_base_url(sub.node["url"]) == node_base_url(node["url"])
        ):
            await self._command({"type": "receipt", "receipt": receipt}, timeout=_RECEIPT_TIMEOUT)
            return
        if not resource:
            raise ParticipantError("no resource to send a receipt to")
        response = await self._http.post(
            f"{resource}/receipt",
            json={"receipt": receipt},
            headers={"Authorization": f"Bearer {token}"},
            timeout=_RECEIPT_TIMEOUT,
        )
        if not 200 <= response.status_code < 300:
            try:
                body = response.json()
            except ValueError:
                body = None
            code = body.get("error") if isinstance(body, dict) else None
            raise MediaRequestError(
                response.status_code, str(code or f"http_{response.status_code}")
            )

    async def _sign_last(self) -> None:
        """The last receipt of every connection, together and for a moment at most."""
        sub = self._sub
        candidates = [(sub.receipts, sub.pc)] if sub is not None else []
        candidates += [(item._receipts, item._pc) for item in self._publications]
        await asyncio.gather(
            *(
                receipts.finish()
                for receipts, pc in candidates
                if receipts is not None and pc is not None and pc.connectionState == "connected"
            )
        )

    def _closed_elsewhere(self, sub: _Subscriber | None, connection: str | None) -> bool:
        """Whether a ``connection_closed`` names another connection than the event channel's (8.4): the
        publication it names is opened again, alone; a connection replaced since is ignored. Without
        an id, or with its own, it is the event connection."""
        own = sub.receipts.connection if sub is not None and sub.receipts is not None else None
        if connection is None or connection == own:
            return False
        for publication in list(self._publications):
            if publication._receipts is not None and publication._receipts.connection == connection:
                self._spawn(publication._recover(refused=True))
                return True
        # Holding no receipts for the event connection, its id is not known here: it may be this one.
        return own is not None

    # -- subscriptions --

    def subscribe_identity(self, identity: str, filter: SubscriptionFilter | None = None) -> None:
        """Receive the tracks of an identity, now and later."""
        self._by_identity[identity] = filter or SubscriptionFilter()
        self._ensure_subscriptions()

    def unsubscribe_identity(self, identity: str) -> None:
        self._by_identity.pop(identity, None)
        for track in list(self._state.tracks.values()):
            owner = self._state.members.get(track["participant_id"], {})
            if owner.get("identity") == identity:
                self._unsubscribe(track["track_id"])

    def subscribe_all(self, filter: SubscriptionFilter | None = None) -> None:
        """Receive every matching track, now and later."""
        self._all = filter or SubscriptionFilter()
        self._ensure_subscriptions()

    def subscribe_track(self, track_id: str, filter: SubscriptionFilter | None = None) -> None:
        self._by_track[track_id] = filter or SubscriptionFilter()
        self._ensure_subscriptions()

    def unsubscribe_track(self, track_id: str) -> None:
        self._by_track.pop(track_id, None)
        self._unsubscribe(track_id)

    def _unsubscribe(self, track_id: str) -> None:
        if track_id in self._requested:
            self._requested.discard(track_id)
            self._spawn(self._command({"type": "unsubscribe", "track_id": track_id}, quiet=True))

    def _wanted(self, track: dict[str, Any]) -> SubscriptionFilter | None:
        if track.get("participant_id") == self._state.me.get("participant_id"):
            return None
        if track["track_id"] in self._by_track:
            return self._by_track[track["track_id"]]
        owner = self._state.members.get(track["participant_id"], {})
        by_identity = self._by_identity.get(str(owner.get("identity")))
        if by_identity is not None and by_identity.matches(track):
            return by_identity
        if self._all is not None and self._all.matches(track):
            return self._all
        return None

    def _ensure_subscriptions(self) -> None:
        if self._sub is None or not self._state.welcomed:
            return
        for track in list(self._state.tracks.values()):
            wanted = self._wanted(track)
            if wanted is not None and track["track_id"] not in self._requested:
                self._requested.add(track["track_id"])
                self._spawn(self._subscribe(track, wanted))

    async def _subscribe(self, track: dict[str, Any], wanted: SubscriptionFilter) -> None:
        command = {
            "type": "subscribe",
            "track_id": track["track_id"],
            "mid": None,
            "max_spatial": wanted.max_spatial,
            "max_temporal": wanted.max_temporal,
            "width": wanted.width,
            "height": wanted.height,
            "rid": None,
        }
        for attempt in range(2):
            try:
                await self._command(command)
                return
            except ParticipantError as error:
                if attempt == 0 and error.code == "no_slot":
                    try:
                        await self._add_slots(track["kind"], 2)
                        continue
                    except Exception as slot_error:  # noqa: BLE001
                        logger.warning("participant: adding receive slots failed: %s", slot_error)
                self._requested.discard(track["track_id"])
                if not self.closed:
                    logger.warning("participant: subscribe %s failed: %s", track["track_id"], error)
                    self._emit("subscription_failed", track, error)
                return

    async def _add_slots(self, kind: str, count: int) -> None:
        """Renegotiate the WHEP connection over the event channel with more receive slots."""
        async with self._renegotiate:
            sub = self._sub
            if sub is None or sub.pc is None:
                raise ParticipantError("not connected")
            for _ in range(count):
                sub.add_slot(kind)
            await sub.pc.setLocalDescription(await sub.pc.createOffer())
            reply = await self._command({"type": "offer", "sdp": sub.pc.localDescription.sdp})
            if reply.get("type") != "answer":
                raise ParticipantError("the node acknowledged the offer without an answer")
            await sub.pc.setRemoteDescription(
                RTCSessionDescription(sdp=spread_bundle_candidates(reply["sdp"]), type="answer")
            )

    # -- commands --

    async def _command(
        self, command: dict[str, Any], *, quiet: bool = False, timeout: float = 15.0
    ) -> dict[str, Any]:
        sub = self._sub
        if sub is None or sub.channel is None or self.closed:
            raise ParticipantError("not connected")
        command_id = f"c-{next(self._ids)}"
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[command_id] = future
        try:
            sub.channel.send(json.dumps({**command, "id": command_id}, separators=(",", ":")))
            return await asyncio.wait_for(future, timeout)
        except ParticipantError:
            if quiet:
                return {}
            raise
        except asyncio.TimeoutError:
            if quiet:
                return {}
            raise ParticipantError(f"{command['type']}: no answer", "timeout") from None
        finally:
            self._pending.pop(command_id, None)

    async def kick(self, participant_id: str, reason: str | None = None) -> None:
        """Remove a participant (admin tokens); Core denies its identity until its token expires."""
        await self._command({"type": "kick", "participant_id": participant_id, "reason": reason})

    async def mute_participant(self, participant_id: str, track_id: str | None = None) -> None:
        await self._command(
            {"type": "mute_participant", "participant_id": participant_id, "track_id": track_id}
        )

    async def set_activities(self, activities: Sequence[str]) -> None:
        """Announce what this participant does with the media, for consent badges (S65): up to 4 of
        ``recording``, ``transcribing``, ``translating``, ``assisting``; the list replaces the set
        (empty clears it). Only ``bot`` participants may set ``recording`` or ``transcribing``
        (``forbidden`` otherwise)."""
        values = list(dict.fromkeys(activities))
        if len(values) > len(ACTIVITIES) or any(value not in ACTIVITIES for value in values):
            raise ParticipantError(f"invalid activities {values!r}", "invalid_command")
        await self._command({"type": "set_activities", "activities": values})

    async def mute(self, source: str, muted: bool) -> None:
        """Mute or unmute one of this participant's own tracks by source."""
        me = self._state.me.get("participant_id")
        for track in self._state.tracks.values():
            if track["participant_id"] == me and track["source"] == source:
                await self._command({"type": "mute", "track_id": track["track_id"], "muted": muted})
                return
        raise ParticipantError(f"no published {source} track")

    # -- publishing --

    async def publish(
        self,
        *,
        audio: AudioOptions | None = None,
        video: VideoOptions | None = None,
        encoded_audio: bool = False,
        encoded_video: bool = False,
    ) -> Publication:
        """Open a WHIP resource for a group of tracks. The token needs the publish role; a promoted
        stage listener gets a new publish token for the same identity from the token source."""
        if audio is None and video is None:
            raise ParticipantError("publish at least one track")
        audio_publisher = AudioPublisher(audio.source, audio.send_silence) if audio else None
        video_publisher = VideoPublisher(video.source, video.fps) if video else None
        if audio_publisher and encoded_audio:
            audio_publisher.use_encoded()
        if video_publisher and encoded_video:
            video_publisher.use_encoded()
        publication = Publication(self, audio_publisher, video_publisher)
        await publication._connect()
        self._publications.append(publication)
        return publication

    async def _publish_target(
        self, rejoin: bool = False
    ) -> tuple[dict[str, Any], str, int, ReceiptGrant | None]:
        """A WHIP endpoint, its token, the join's topology_epoch and its receipt grant; a new join (leaving out failed
        placements) when ``rejoin``, when the token changed (stage promotion) or when the join has
        no publish endpoint."""
        token = await self._token_source()
        response = self._join
        if rejoin or token != self._token or not (response.get("rtc") or {}).get("publish"):
            # Same wait as the first join: a re-placed origin answers topology_pending a while.
            wait = max(0.0, self.config.join_max_wait)
            token, response = await asyncio.wait_for(
                self._join_directory(wait), timeout=wait + self.config.connect_timeout
            )
            self._excluded.observe(int(response.get("topology_epoch") or 0))
        if response.get("role") not in ("publish", "admin"):
            raise ParticipantError("the token cannot publish", "token_role_forbidden")
        publish = (response.get("rtc") or {}).get("publish") or []
        if not publish:
            raise ParticipantError("the join response has no publish endpoint")
        return (
            publish[0],
            token,
            int(response.get("topology_epoch") or 0),
            self._receipt_key.grant_of(response),
        )

    # -- events of beam.events.v1 --

    def _handle_event(self, sub: _Subscriber, text: str) -> None:
        if len(text.encode()) > EVENT_MESSAGE_MAX_BYTES:
            return
        try:
            event = json.loads(text)
        except ValueError:
            return
        if not valid_server_event(event):
            logger.warning("participant: invalid event dropped: %.200s", text)
            return
        kind = event.get("type")
        state = self._state
        if kind == "welcome":
            state.me = {
                "participant_id": event["participant_id"],
                "identity": event["identity"],
                "role": event["role"],
            }
            state.node_id = event["node_id"]
            self._absorb(event)
            if event.get("snapshot_complete"):
                self._snapshot_done(sub)
        elif kind == "snapshot":
            self._absorb(event)
            if event.get("complete"):
                self._snapshot_done(sub)
        elif kind == "listener_count":
            self._emit("listener_count", event["listeners"])
        elif kind in ("participant_joined", "participant_updated"):
            member = event["participant"]
            state.members[member["participant_id"]] = member
            if member["participant_id"] == state.me.get("participant_id"):
                state.me = member
            self._emit(kind, member)
            self._ensure_subscriptions()
        elif kind == "participant_left":
            member = state.members.pop(
                event["participant_id"], {"participant_id": event["participant_id"]}
            )
            for track_id in [
                track_id
                for track_id, track in state.tracks.items()
                if track["participant_id"] == event["participant_id"]
            ]:
                del state.tracks[track_id]
                self._requested.discard(track_id)
            if self._keys is not None:
                self._keys.poke()  # spec 7.5: re-fetch keys after every participant_left
            self._emit("participant_left", member, event["reason"])
        elif kind == "track_published":
            track = event["track"]
            state.tracks[track["track_id"]] = track
            self._emit("track_published", state.members.get(track["participant_id"], {}), track)
            self._ensure_subscriptions()
        elif kind == "track_unpublished":
            track = state.tracks.pop(event["track_id"], {"track_id": event["track_id"]})
            self._requested.discard(event["track_id"])
            self._emit("track_unpublished", state.members.get(event["participant_id"], {}), track)
        elif kind == "track_muted":
            track = state.tracks.get(event["track_id"])
            if track is not None:
                track["muted"] = event["muted"]
            self._emit(
                "track_muted", state.members.get(event["participant_id"], {}), track, event["muted"]
            )
        elif kind == "track_state":
            # S54: the publisher lost its connection (detached until grace_until_ms) or came back.
            track = state.tracks.get(event["track_id"])
            if track is not None:
                track.pop("state", None)
                track.pop("grace_until_ms", None)
                if event["state"] == "detached":
                    track["state"] = "detached"
                    track["grace_until_ms"] = event["grace_until_ms"]
                self._emit("track_state", state.members.get(event["participant_id"], {}), track)
        elif kind == "active_speakers":
            speakers = [
                {**speaker, "participant": state.members.get(speaker["participant_id"], {})}
                for speaker in event["speakers"]
            ]
            dominant = state.members.get(event["dominant_id"]) if event.get("dominant_id") else None
            self._emit("active_speakers", speakers, dominant)
        elif kind == "slot_assigned":
            state.slots[event["mid"]] = event["track_id"]
        elif kind == "slot_released":
            state.slots.pop(event["mid"], None)
        elif kind == "layer_changed":
            self._emit(
                "layer_changed",
                state.tracks.get(event["track_id"], {}),
                event["layer"],
                event["reason"],
            )
        elif kind == "migrate":
            asyncio.get_running_loop().call_later(
                event["after_ms"] / 2000,
                self._trigger_reconnect,
                f"migrate: {event['reason']}",
                False,
            )
        elif kind == "kicked":
            self._emit("kicked", event["reason"])
            self._spawn(self._finish(ParticipantError(f"kicked: {event['reason']}", "kicked")))
        elif kind == "connection_closed":
            reason = event["reason"]
            if self._closed_elsewhere(sub, event.get("connection_id")):
                return
            if reason == "draining":
                self._trigger_reconnect("draining", failed=False)
            elif reason in ("receipt_missing", "receipt_mismatch"):
                # The node ended the event connection for its receipts; it did not fail.
                self._trigger_reconnect(reason, failed=False)
            else:
                self._spawn(self._finish(ParticipantError(f"connection closed: {reason}", reason)))
        elif kind in ("ack", "answer"):
            future = self._pending.get(str(event.get("id")))
            if future is not None and not future.done():
                future.set_result(event)
        elif kind == "error":
            future = self._pending.get(str(event.get("id")))
            if future is not None and not future.done():
                future.set_exception(
                    ParticipantError(event.get("detail") or event["code"], event["code"])
                )
            elif event.get("id") is None:
                logger.warning("participant: node error %s", event.get("code"))

    def _absorb(self, event: dict[str, Any]) -> None:
        for member in event.get("participants", []):
            self._state.members[member["participant_id"]] = member
            if member["participant_id"] == self._state.me.get("participant_id"):
                self._state.me = member
        for track in event.get("tracks", []):
            self._state.tracks[track["track_id"]] = track

    def _snapshot_done(self, sub: _Subscriber) -> None:
        self._state.welcomed = True
        sub.welcomed.set()
        self._emit("connected", dict(self._state.me))
        self._ensure_subscriptions()

    # -- reconnect and close --

    def _trigger_reconnect(self, reason: str, failed: bool = True) -> None:
        if self.closed:
            return
        if not self.config.auto_reconnect:
            self._spawn(self._finish(ParticipantError(f"disconnected: {reason}")))
            return
        if not self._reconnecting:
            self._reconnecting = True
            self._spawn(self._reconnect(reason, failed))

    async def _reconnect(self, reason: str, failed: bool) -> None:
        """Re-join and re-subscribe (spec 8.6). A failed node is skipped until the topology epoch
        moves (S56: Core re-placed it) or for a minute; a node that asked to move (migrate,
        draining) is not excluded. aiortc has no ICE restart, so the PATCH step of spec 8.6 is
        skipped. Publications recover on their own when their connection fails."""
        try:
            self._reconnects += 1
            logger.info("participant: reconnecting (%s)", reason)
            self._emit("reconnecting", reason)
            old, self._sub = self._sub, None
            if old is not None:
                if failed:
                    self._exclude(str(old.node["node_id"]), old.epoch)
                await old.close(delete=not failed)
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(ParticipantError("reconnecting"))
            self._requested.clear()
            self._state.reset()
            backoff = 0.5
            for attempt in range(9):
                if self.closed:
                    return
                try:
                    await self._connect()
                    break
                except Exception as error:  # noqa: BLE001
                    code = getattr(error, "code", None)
                    if (
                        code
                        in (
                            "session_ended",
                            "session_not_found",
                            "token_revoked",
                            "e2ee_members_only",
                        )
                        or attempt == 8
                    ):
                        await self._finish(error)
                        return
                    logger.warning(
                        "participant: reconnect attempt %d failed: %s", attempt + 1, error
                    )
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 10.0)
        finally:
            self._reconnecting = False

    async def _finish(self, error: BaseException | None) -> None:
        if self.closed:
            return
        self.error = error
        await self._teardown()
        if error is not None:
            self._emit("disconnected", error)

    async def _teardown(self) -> None:
        self.closed = True
        for publication in list(self._publications):
            await publication.close()
        if self._sub is not None:
            await self._sub.close(delete=True)
            self._sub = None
        if self._keys is not None:
            self._keys.close()
        if self._keys_task is not None:
            self._keys_task.cancel()
        for future in self._pending.values():
            if not future.done():
                future.set_exception(ParticipantError("closed"))
        for task in list(self._tasks):
            if task is not asyncio.current_task():
                task.cancel()
        await self._http.aclose()
        self.done.set()

    async def close(self) -> None:
        """Leave the session: end every publication and the receive connection."""
        if not self.closed:
            await self._sign_last()
        await self._finish(None)

    async def wait_closed(self) -> BaseException | None:
        await self.done.wait()
        return self.error

    # -- QoE beacons --

    async def _beacon_loop(self) -> None:
        last: dict[str, float] = {}
        counted: _Subscriber | None = None
        period_start = time.time()
        while not self.closed:
            interval = max(
                5.0, float((self._join.get("beacon") or {}).get("interval_ms", 10_000)) / 1000
            )
            await asyncio.sleep(interval)
            sub, beacon_url = self._sub, (self._join.get("beacon") or {}).get("url")
            if sub is None or sub.pc is None or not beacon_url:
                period_start = time.time()
                continue
            # A silent participant or one that only publishes is connected too (spec 9.7): its
            # beacon covers the period whatever it received.
            if sub.pc.connectionState != "connected":
                period_start = time.time()
                continue
            received = lost = 0
            jitter = 0.0
            for stats in (await sub.pc.getStats()).values():
                if getattr(stats, "type", "") == "inbound-rtp":
                    received += int(getattr(stats, "packetsReceived", 0) or 0)
                    lost += int(getattr(stats, "packetsLost", 0) or 0)
                    jitter = max(jitter, float(getattr(stats, "jitter", 0) or 0))
            now = time.time()
            if counted is not sub:
                # The packet statistics restart with each receive connection, not when one
                # recovers (ICE restart).
                counted, last["received"], last["lost"] = sub, 0, 0
            bytes_received = self._counters["bytes_received"]
            delta_bytes = bytes_received - int(last.get("bytes", 0))
            delta_received = received - int(last.get("received", 0))
            delta_lost = lost - int(last.get("lost", 0))
            period_ms = max(1, int((now - period_start) * 1000))
            errors = []
            for counter, code in (
                ("decrypt_failed", "sframe_decrypt_failed"),
                ("kid_limit", "sframe_kid_limit"),
                ("replay", "sframe_replay"),
                ("ice_failed", "ice_failed"),
            ):
                count = self._counters[counter] - int(last.get(counter, 0))
                if count > 0:
                    errors.append({"code": code, "count": count})
            beacon = {
                "session_id": self.session_id,
                "node_id": sub.node["node_id"],
                "transport": "rtc",
                "period_start_ms": int(period_start * 1000),
                "period_end_ms": int(now * 1000),
                "bytes_received": delta_bytes,
                "media_ms": period_ms,
                "stalls": 0,
                "stall_ms": 0,
                "rtt_ms": None,
                "jitter_ms": int(jitter * 1000) if jitter else None,
                "packet_loss_ppm": (delta_lost * 1_000_000 // (delta_received + delta_lost))
                if delta_received + delta_lost > 0 and delta_lost >= 0
                else None,
                "latency_ms": None,
                "frames_decoded": self._counters["frames_decoded"] - int(last.get("decoded", 0)),
                "frames_dropped": None,
                "bitrate_bps": delta_bytes * 8 * 1000 // period_ms if delta_bytes else None,
                "rendition_id": None,
                "edge_switches": self._reconnects - int(last.get("reconnects", 0)),
                "errors": errors,
                "client": dict(CLIENT),
            }
            last = {
                "bytes": bytes_received,
                "received": received,
                "lost": lost,
                "decoded": self._counters["frames_decoded"],
                "reconnects": self._reconnects,
                **{
                    key: self._counters[key]
                    for key in ("decrypt_failed", "kid_limit", "replay", "ice_failed")
                },
            }
            period_start = now
            try:
                await send_beacon(str(beacon_url), self._token, beacon, self._http)
            except MediaRequestError as error:
                logger.debug("participant: beacon failed: %s", error)


async def connect(config: ParticipantConfig) -> Participant:
    """Shorthand for ``await Participant.connect(config)``."""
    return await Participant.connect(config)


__all__: Sequence[str] = (
    "AudioFrameData",
    "AudioOptions",
    "AudioPublisher",
    "EncodedFrameData",
    "Participant",
    "ParticipantConfig",
    "ParticipantError",
    "Publication",
    "SubscriptionFilter",
    "TrackInfo",
    "VideoFrameData",
    "VideoOptions",
    "VideoPublisher",
    "audio_level",
    "connect",
    "static_token",
)
