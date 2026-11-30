"""audio_in: per-speaker PCM streams of a call with their participant, ``listen`` = everyone or
listed identities, receive-slot sizing (D-B4), resampling, and a local mix of all speakers.

    audio = AudioIn(bot.participant, listen="all", sample_rate=16_000)
    audio.on_audio(lambda chunk: segmenter.feed(chunk.identity, chunk.pcm, chunk.at_ms))
    audio.start()

Slots (D-B4): every participant may hold 32 receive slots on its WHEP connection, audio and
video together (``WHEP_RECEIVE_SLOTS_MAX``; the SFU refuses a larger offer with ``400``). A bot
that needs every voice and no video asks 32 audio slots (``audio_slots("all")``); one that also
receives video asks 32 minus its video slots. A call with more voices than that needs the mixed
program (not available yet).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from beam_network_sdk.media.bot._pcm import Resampler, to_float, to_s16
from beam_network_sdk.media.participant import AudioFrameData, Participant, SubscriptionFilter

logger = logging.getLogger("beam_network_sdk.media.bot.audio_in")

#: The receive slots every participant may hold on its WHEP connection, audio and video together
#: (spec 8.5 ``WHEP_RECEIVE_SLOTS_MAX``, the same for every kind).
MAX_RECEIVE_SLOTS = 32
#: D-B4: the most audio receive slots a participant asks (all of them when it receives no video).
MAX_AUDIO_SLOTS = MAX_RECEIVE_SLOTS
MAX_BOT_AUDIO_SLOTS = MAX_AUDIO_SLOTS
#: Sources carrying people's voices; ``music`` (S64) and ``custom`` are left out by default.
VOICE_SOURCES = ("microphone", "screen_audio")

Listen = str | Sequence[str]

__all__ = [
    "MAX_BOT_AUDIO_SLOTS",
    "MAX_RECEIVE_SLOTS",
    "VOICE_SOURCES",
    "AudioIn",
    "Listen",
    "LocalMix",
    "SpeakerAudio",
    "audio_slots",
    "parse_listen",
]


def parse_listen(value: Listen | None) -> Listen:
    """``"all"``/``"*"``/empty means everyone; a comma-separated string or a list of identities."""
    if value is None:
        return "all"
    if isinstance(value, str):
        if value.strip() in ("", "all", "*"):
            return "all"
        return [item.strip() for item in value.split(",") if item.strip()]
    items = [item for item in value if item]
    return items if items else "all"


def audio_slots(listen: Listen, kind: str = "bot", video_slots: int = 0) -> int:
    """Audio receive slots to ask for ``listen`` (D-B4) next to ``video_slots`` video slots: the
    32 slots of a connection count audio and video together, so everyone gets ``32 -
    video_slots``, listed identities one each up to that. ``kind`` is accepted for symmetry with
    the Go kit and does not change the count. At least one audio slot is asked whenever
    ``video_slots`` leaves room for it; with every slot taken by video it is 0."""
    limit = MAX_RECEIVE_SLOTS - max(0, video_slots)
    if limit <= 0:
        return 0
    listen = parse_listen(listen)
    if listen == "all":
        return limit
    return max(1, min(limit, len(listen)))


@dataclass
class SpeakerAudio:
    """One decoded chunk of a speaker: s16le PCM at the AudioIn format, stamped in stream ms
    (milliseconds since the AudioIn was created)."""

    identity: str
    track_id: str
    source: str
    pcm: bytes
    sample_rate: int
    channels: int
    at_ms: int
    participant: dict[str, Any] = field(default_factory=dict)

    @property
    def duration_ms(self) -> int:
        return len(self.pcm) * 1000 // (2 * self.channels * self.sample_rate)


class LocalMix:
    """Sums every speaker into one stream of ``frame_ms`` frames.

    Chunks are placed at their stream time; a frame is released once ``delay_ms`` have passed
    after its end, so speakers whose audio arrives a little late are still mixed in. Audio older
    than the released frames is dropped."""

    def __init__(
        self, sample_rate: int, channels: int, frame_ms: int = 20, delay_ms: int = 100
    ) -> None:
        self.sample_rate, self.channels = sample_rate, channels
        self.frame_ms, self.delay_ms = frame_ms, delay_ms
        self.frame_samples = sample_rate * frame_ms // 1000
        self._frames: dict[int, np.ndarray[Any, np.dtype[np.float32]]] = {}
        self._next: int | None = None

    def add(self, pcm: bytes, at_ms: int) -> None:
        frames = to_float(pcm, self.channels)
        start = at_ms * self.sample_rate // 1000
        offset = 0
        while offset < len(frames):
            position = start + offset
            index, inner = divmod(position, self.frame_samples)
            take = min(self.frame_samples - inner, len(frames) - offset)
            if self._next is None or index >= self._next:
                frame = self._frames.get(index)
                if frame is None:
                    frame = np.zeros((self.frame_samples, self.channels), dtype=np.float32)
                    self._frames[index] = frame
                frame[inner : inner + take] += frames[offset : offset + take]
            offset += take

    def pop(self, now_ms: int) -> list[tuple[int, bytes]]:
        """Frames (start_ms, s16le PCM) whose end is at least ``delay_ms`` before ``now_ms``."""
        if not self._frames and self._next is None:
            return []
        if self._next is None:
            self._next = min(self._frames)
        last = (now_ms - self.delay_ms) * self.sample_rate // 1000 // self.frame_samples
        out: list[tuple[int, bytes]] = []
        while self._next < last:
            frame = self._frames.pop(self._next, None)
            if frame is None:
                frame = np.zeros((self.frame_samples, self.channels), dtype=np.float32)
            out.append((self._next * self.frame_ms, to_s16(frame)))
            self._next += 1
        for stale in [index for index in self._frames if index < self._next]:
            del self._frames[stale]
        return out


AudioHandler = Callable[[SpeakerAudio], Any]
TrackEndHandler = Callable[[str, int], Any]
MixHandler = Callable[[int, bytes], Any]


class AudioIn:
    """Subscribes to the voices of a call and hands each speaker's audio over in one format.

    ``listen`` is ``"all"`` or a list of identities; ``sources`` filters track sources. Chunks
    are stamped with a per-track stream clock in ms (``at_ms``) that follows wall time, so the
    segmenter, the local mix and captures line speakers up."""

    def __init__(
        self,
        participant: Participant,
        *,
        listen: Listen = "all",
        sample_rate: int = 16_000,
        channels: int = 1,
        sources: Sequence[str] | None = VOICE_SOURCES,
        mix: bool = False,
        mix_delay_ms: int = 100,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.participant = participant
        self.listen = parse_listen(listen)
        self.sample_rate, self.channels = sample_rate, channels
        self.sources = tuple(sources) if sources else None
        self._clock = clock
        self._origin = clock()
        self._resamplers: dict[str, Resampler] = {}
        self._next_ms: dict[str, int] = {}
        self._handlers: list[AudioHandler] = []
        self._mix_handlers: list[MixHandler] = []
        self._end_handlers: list[TrackEndHandler] = []
        self.mix = LocalMix(sample_rate, channels, delay_ms=mix_delay_ms) if mix else None
        self._started = False
        self.closed = False

    def now_ms(self) -> int:
        """Stream time: milliseconds since this AudioIn was created."""
        return int((self._clock() - self._origin) * 1000)

    def on_audio(self, handler: AudioHandler) -> AudioHandler:
        """Register a per-speaker handler (sync; called on the event loop for every chunk)."""
        self._handlers.append(handler)
        return handler

    def on_mix(self, handler: MixHandler) -> MixHandler:
        """Register a handler of the local mix: (start_ms, s16le PCM) every 20 ms frame."""
        if self.mix is None:
            self.mix = LocalMix(self.sample_rate, self.channels)
        self._mix_handlers.append(handler)
        return handler

    def on_track_end(self, handler: TrackEndHandler) -> TrackEndHandler:
        """Register a handler of (track_id, at_ms) when a received voice track ends or stops
        sending (unpublished, its participant left, muted, or detached while its publisher
        reconnects); the per-track state is dropped then (a track sending again starts anew)."""
        self._end_handlers.append(handler)
        return handler

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        self.participant.on("audio_frame", self._frame)
        self.participant.on("participant_left", self._left)
        self.participant.on("track_unpublished", self._unpublished)
        self.participant.on("track_muted", self._muted)
        self.participant.on("track_state", self._track_state)
        audio = SubscriptionFilter(kinds=("audio",), sources=self.sources)
        if self.listen == "all":
            self.participant.subscribe_all(audio)
        else:
            for identity in self.listen:
                self.participant.subscribe_identity(identity, audio)

    def _stamp(self, track_id: str, duration_ms: int) -> int:
        """Stream time of a chunk: continuous while frames keep coming, wall time after a gap."""
        now = self.now_ms()
        start = max(0, now - duration_ms)
        expected = self._next_ms.get(track_id)
        if expected is not None and abs(expected - start) <= 200:
            start = expected
        self._next_ms[track_id] = start + duration_ms
        return start

    def _frame(self, frame: AudioFrameData) -> None:
        if self.closed:
            return
        track_id = str(frame.info.track.get("track_id", ""))
        resampler = self._resamplers.get(track_id)
        if resampler is None:
            resampler = self._resamplers[track_id] = Resampler(self.sample_rate, self.channels)
        pcm = resampler.convert_frame(frame.av_frame)
        if not pcm:
            return
        self.deliver(
            SpeakerAudio(
                identity=frame.info.identity,
                track_id=track_id,
                source=str(frame.info.track.get("source", "")),
                pcm=pcm,
                sample_rate=self.sample_rate,
                channels=self.channels,
                at_ms=-1,
                participant=dict(frame.info.participant),
            )
        )

    def deliver(self, chunk: SpeakerAudio) -> None:
        """Hand a chunk to the handlers (stamping it when ``at_ms`` is negative); tests and
        custom sources may call it directly."""
        if chunk.at_ms < 0:
            chunk.at_ms = self._stamp(chunk.track_id, chunk.duration_ms)
        for handler in self._handlers:
            try:
                handler(chunk)
            except Exception:  # noqa: BLE001 - one failing handler must not stop the audio path
                logger.exception("audio handler failed")
        if self.mix is not None:
            self.mix.add(chunk.pcm, chunk.at_ms)
            for start_ms, pcm in self.mix.pop(self.now_ms()):
                for mix_handler in self._mix_handlers:
                    try:
                        mix_handler(start_ms, pcm)
                    except Exception:  # noqa: BLE001
                        logger.exception("mix handler failed")

    def _end_track(self, track_id: str) -> None:
        known = track_id in self._next_ms or track_id in self._resamplers
        self._next_ms.pop(track_id, None)
        self._resamplers.pop(track_id, None)
        if not known:
            return
        at_ms = self.now_ms()
        for handler in self._end_handlers:
            try:
                handler(track_id, at_ms)
            except Exception:  # noqa: BLE001
                logger.exception("track end handler failed")

    def _unpublished(self, _member: dict[str, Any], track: dict[str, Any]) -> None:
        self._end_track(str(track.get("track_id", "")))

    def _muted(self, _member: dict[str, Any], track: dict[str, Any], muted: bool) -> None:
        # A muted publisher sends nothing more: its utterance in progress ends now.
        if muted:
            self._end_track(str(track.get("track_id", "")))

    def _track_state(self, _member: dict[str, Any], track: dict[str, Any]) -> None:
        if track.get("state") == "detached":
            self._end_track(str(track.get("track_id", "")))

    def _left(self, member: dict[str, Any], reason: str) -> None:
        live = {str(track.get("track_id")) for track in self.participant.tracks}
        for track_id in [track_id for track_id in self._resamplers if track_id not in live]:
            self._end_track(track_id)

    def close(self) -> None:
        self.closed = True
