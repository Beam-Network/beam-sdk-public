"""segmentation: voice activity detection that cuts each speaker's stream into utterances, a
speaker timeline, and speech-start / partial-speech events (for barge-in and live captions).

The detector is energy based (RMS against a threshold, with hangover and a short pre-roll so
the first syllable is kept). Times are stream milliseconds given by the caller (``AudioIn``
stamps every chunk), so the same audio always gives the same cuts.

Speech also ends when a speaker stops sending: a publisher using DTX, fully muted, or a browser
sending no packets during silence delivers no silent frames to end on. ``Segmenter.tick``
(called every 100 ms by ``Listener``) ends an utterance once no chunk of its track has arrived
for ``silence_ms``, and ``AudioIn`` ends a track's utterance when it is muted, detached or
unpublished.

    segmenter = Segmenter(sample_rate=16_000, partial_every_ms=1_000)
    for event in segmenter.feed("user-42", pcm, at_ms):
        ...  # SpeechStarted, PartialSpeech, Utterance
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from beam_network_sdk.media.bot._pcm import rms, wav_bytes

logger = logging.getLogger("beam_network_sdk.media.bot.segmentation")

__all__ = [
    "Listener",
    "PartialSpeech",
    "Segment",
    "SegmentEvent",
    "Segmenter",
    "SpeakerTimeline",
    "SpeechStarted",
    "Utterance",
    "VoiceActivity",
    "rms",
    "wav_bytes",
]


@dataclass
class Utterance:
    """One cut of a speaker's speech: s16le mono PCM at ``sample_rate``."""

    identity: str
    start_ms: int
    end_ms: int
    pcm: bytes
    sample_rate: int = 16_000
    participant: dict[str, Any] = field(default_factory=dict)

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def wav(self) -> bytes:
        return wav_bytes(self.pcm, self.sample_rate, 1)


@dataclass
class SpeechStarted:
    """A speaker started talking (the barge-in trigger)."""

    identity: str
    at_ms: int
    participant: dict[str, Any] = field(default_factory=dict)


@dataclass
class PartialSpeech:
    """The speech so far of an utterance that has not ended (live captions)."""

    identity: str
    start_ms: int
    at_ms: int
    pcm: bytes
    sample_rate: int = 16_000
    participant: dict[str, Any] = field(default_factory=dict)


SegmentEvent = SpeechStarted | PartialSpeech | Utterance


@dataclass
class VoiceActivity:
    """Cuts one speaker's s16le mono stream into utterances.

    Speech starts on a chunk whose RMS (0-1) is at least ``threshold`` and ends after
    ``silence_ms`` below it; ``max_ms`` bounds an utterance (it is cut and a new one starts if
    the speaker goes on); utterances shorter than ``min_ms`` of speech are dropped;
    ``preroll_ms`` of audio before the onset is kept."""

    sample_rate: int = 16_000
    threshold: float = 0.012
    silence_ms: int = 700
    min_ms: int = 300
    max_ms: int = 15_000
    preroll_ms: int = 200
    _buffer: bytearray = field(default_factory=bytearray)
    _preroll: bytearray = field(default_factory=bytearray)
    _speaking: bool = False
    _quiet_ms: float = 0.0
    _start_ms: int = 0
    #: Stream time of the end of the last chunk.
    _end_ms: int = 0
    #: Stream time of the end of the last loud chunk, and when it arrived (``feed``'s
    #: ``arrived_ms``).
    _loud_end_ms: int = 0
    _loud_arrived_ms: int = 0
    #: Stream time without audio inside ``_quiet_ms`` (gaps between chunks: DTX, packet loss).
    _gap_ms: float = 0.0

    def _ms(self, size: int) -> float:
        return size / 2 / self.sample_rate * 1000

    @property
    def speaking(self) -> bool:
        return self._speaking

    @property
    def start_ms(self) -> int:
        return self._start_ms

    @property
    def pending(self) -> bytes:
        return bytes(self._buffer)

    @property
    def last_speech_ms(self) -> int:
        """Stream time of the end of the last loud chunk."""
        return self._loud_end_ms

    def feed(
        self, pcm: bytes, at_ms: int, arrived_ms: int | None = None
    ) -> tuple[bool, tuple[int, int, bytes] | None]:
        """Feed a chunk that starts at ``at_ms`` and arrived at ``arrived_ms`` (the clock of
        ``expire``; default: its end in stream time). Returns (speech started on this chunk,
        (start_ms, end_ms, pcm) of an utterance that ended on it, or None).

        Stream time between the previous chunk's end and ``at_ms`` (``AudioIn`` re-anchors a
        chunk on wall time after a gap) counts as quiet: with DTX a publisher sends a
        comfort-noise frame every few hundred milliseconds during silence, and those gaps are
        the silence."""
        loud = rms(pcm) >= self.threshold
        chunk_ms = self._ms(len(pcm))
        gap = max(0, at_ms - self._end_ms)
        self._end_ms = at_ms + round(chunk_ms)
        arrived = arrived_ms if arrived_ms is not None else self._end_ms
        if loud:
            self._loud_end_ms, self._loud_arrived_ms = self._end_ms, arrived
        if not self._speaking:
            if not loud:
                self._preroll += pcm
                keep = int(self.preroll_ms * self.sample_rate / 1000) * 2
                if len(self._preroll) > keep:
                    del self._preroll[: len(self._preroll) - keep]
                return False, None
            self._speaking, self._quiet_ms, self._gap_ms = True, 0.0, 0.0
            self._start_ms = at_ms - round(self._ms(len(self._preroll)))
            self._buffer = self._preroll + pcm
            self._preroll = bytearray()
            return True, None
        self._buffer += pcm
        if loud:
            self._quiet_ms, self._gap_ms = 0.0, 0.0
        else:
            self._quiet_ms += gap + chunk_ms
            self._gap_ms += gap
        length_ms = self._ms(len(self._buffer))
        if self._quiet_ms >= self.silence_ms or length_ms >= self.max_ms:
            return False, self._cut(at_ms + round(chunk_ms))
        return False, None

    def _cut(self, end_ms: int) -> tuple[int, int, bytes] | None:
        self._speaking = False
        # Quiet audio in the buffer (gaps carry no audio) is not speech.
        pcm, quiet = bytes(self._buffer), self._quiet_ms - self._gap_ms
        self._buffer, self._quiet_ms, self._gap_ms = bytearray(), 0.0, 0.0
        if self._ms(len(pcm)) - quiet < self.min_ms:
            return None
        return self._start_ms, end_ms, pcm

    def flush(self, at_ms: int) -> tuple[int, int, bytes] | None:
        """End the current utterance (the speaker left, the bot stops)."""
        if not self._speaking:
            return None
        return self._cut(at_ms)

    def expire(self, now_ms: int) -> tuple[int, int, bytes] | None:
        """End the current utterance at the end of its last loud chunk when no loud chunk has
        arrived for ``silence_ms`` at ``now_ms`` (same clock as ``feed``'s ``arrived_ms``): the
        speaker stopped sending (muted, no packets during silence) or sends only DTX comfort
        noise, a frame every few hundred milliseconds, instead of continuous silence."""
        if not self._speaking or now_ms - self._loud_arrived_ms < self.silence_ms:
            return None
        return self._cut(self._loud_end_ms)


@dataclass
class Segment:
    identity: str
    start_ms: int
    end_ms: int | None = None


class SpeakerTimeline:
    """Who spoke when: closed segments plus the speakers talking now."""

    def __init__(self, keep: int = 10_000) -> None:
        self._segments: list[Segment] = []
        self._open: dict[str, Segment] = {}
        self._keep = keep

    def start(self, identity: str, at_ms: int, key: str | None = None) -> None:
        """``key`` tells apart several voice tracks of one identity (microphone and screen
        audio); it defaults to the identity."""
        key = key or identity
        if key not in self._open:
            segment = Segment(identity, at_ms)
            self._open[key] = segment
            self._segments.append(segment)
            if len(self._segments) > self._keep:
                del self._segments[: len(self._segments) - self._keep]

    def end(self, key: str, at_ms: int) -> None:
        segment = self._open.pop(key, None)
        if segment is not None:
            segment.end_ms = at_ms

    @property
    def speaking(self) -> set[str]:
        return {segment.identity for segment in self._open.values()}

    def is_open(self, key: str) -> bool:
        return key in self._open

    @property
    def segments(self) -> list[Segment]:
        return list(self._segments)

    def speakers_at(self, at_ms: int) -> list[str]:
        return [
            segment.identity
            for segment in self._segments
            if segment.start_ms <= at_ms and (segment.end_ms is None or at_ms < segment.end_ms)
        ]

    def talk_time_ms(self, now_ms: int) -> dict[str, int]:
        totals: dict[str, int] = {}
        for segment in self._segments:
            end = segment.end_ms if segment.end_ms is not None else now_ms
            totals[segment.identity] = totals.get(segment.identity, 0) + max(
                0, end - segment.start_ms
            )
        return totals


class Segmenter:
    """One VoiceActivity per voice track, a shared timeline and the events of every speaker.

    Tracks are keyed by ``key`` (the track id; the identity when absent), so the microphone and
    the screen audio of one person are cut separately; events carry the identity.
    ``partial_every_ms`` > 0 emits PartialSpeech that often while someone speaks."""

    def __init__(
        self,
        *,
        sample_rate: int = 16_000,
        threshold: float = 0.012,
        silence_ms: int = 700,
        min_ms: int = 300,
        max_ms: int = 15_000,
        partial_every_ms: int = 0,
    ) -> None:
        self.sample_rate = sample_rate
        self.threshold, self.silence_ms = threshold, silence_ms
        self.min_ms, self.max_ms = min_ms, max_ms
        self.partial_every_ms = partial_every_ms
        self._detectors: dict[str, VoiceActivity] = {}
        self._owners: dict[str, tuple[str, dict[str, Any]]] = {}
        self._last_partial: dict[str, int] = {}
        self.timeline = SpeakerTimeline()

    def detector(self, key: str) -> VoiceActivity:
        detector = self._detectors.get(key)
        if detector is None:
            detector = VoiceActivity(
                sample_rate=self.sample_rate,
                threshold=self.threshold,
                silence_ms=self.silence_ms,
                min_ms=self.min_ms,
                max_ms=self.max_ms,
            )
            self._detectors[key] = detector
        return detector

    @property
    def speaking(self) -> set[str]:
        """Identities speaking now."""
        return {
            self._owners.get(key, (key, {}))[0]
            for key, vad in self._detectors.items()
            if vad.speaking
        }

    def feed(
        self,
        identity: str,
        pcm: bytes,
        at_ms: int,
        participant: dict[str, Any] | None = None,
        key: str | None = None,
        arrived_ms: int | None = None,
    ) -> list[SegmentEvent]:
        """Feed one chunk of s16le mono PCM at ``sample_rate`` starting at ``at_ms``;
        ``arrived_ms`` is when it arrived on the clock ``tick`` is called with (default: its end
        in stream time)."""
        key = key or identity
        member = participant or {"identity": identity}
        self._owners[key] = (identity, member)
        detector = self.detector(key)
        started, cut = detector.feed(pcm, at_ms, arrived_ms)
        events: list[SegmentEvent] = []
        if started:
            self.timeline.start(identity, detector.start_ms, key)
            self._last_partial[key] = at_ms
            events.append(SpeechStarted(identity, detector.start_ms, member))
        elif detector.speaking and self.partial_every_ms > 0:
            end = at_ms + round(len(pcm) / 2 / self.sample_rate * 1000)
            if end - self._last_partial.get(key, at_ms) >= self.partial_every_ms:
                self._last_partial[key] = end
                events.append(
                    PartialSpeech(
                        identity,
                        detector.start_ms,
                        end,
                        detector.pending,
                        self.sample_rate,
                        member,
                    )
                )
        if cut is not None or (not detector.speaking and self.timeline.is_open(key)):
            self.timeline.end(key, cut[1] if cut is not None else at_ms)
        if cut is not None:
            start_ms, end_ms, data = cut
            events.append(Utterance(identity, start_ms, end_ms, data, self.sample_rate, member))
        return events

    def flush(self, key: str | None, at_ms: int) -> list[SegmentEvent]:
        """End the utterances in progress (of one track, or all with None)."""
        events: list[SegmentEvent] = []
        for name in [key] if key is not None else list(self._detectors):
            detector = self._detectors.get(name)
            if detector is None:
                continue
            identity, member = self._owners.get(name, (name, {"identity": name}))
            cut = detector.flush(at_ms)
            self.timeline.end(name, at_ms)
            if cut is not None:
                events.append(Utterance(identity, cut[0], cut[1], cut[2], self.sample_rate, member))
        return events

    def tick(self, now_ms: int) -> list[SegmentEvent]:
        """End the utterances of tracks that sent no speech for ``silence_ms`` at ``now_ms`` (a
        publisher that stopped sending, or sends only DTX comfort noise)."""
        events: list[SegmentEvent] = []
        for name, detector in list(self._detectors.items()):
            if not detector.speaking:
                continue
            cut = detector.expire(now_ms)
            if detector.speaking:
                continue
            # Ended: close the timeline segment even when the speech was too short to keep.
            self.timeline.end(name, cut[1] if cut is not None else detector.last_speech_ms)
            if cut is None:
                continue
            identity, member = self._owners.get(name, (name, {"identity": name}))
            events.append(Utterance(identity, cut[0], cut[1], cut[2], self.sample_rate, member))
        return events

    def forget(self, key: str) -> None:
        self._detectors.pop(key, None)
        self._owners.pop(key, None)
        self._last_partial.pop(key, None)


UtteranceHandler = Callable[[Utterance], Awaitable[None]]
EventHandler = Callable[[SegmentEvent], Any]


class Listener:
    """Glue between AudioIn and a Segmenter: speech-start and partial events are handed over at
    once (barge-in must not wait), utterances go to ``on_utterance`` one at a time, in order, so
    slow model calls never block the audio path. Every ``tick_ms`` it ends the utterances of
    speakers who stopped sending (``Segmenter.tick`` on the AudioIn's clock).

        listener = Listener(audio_in, Segmenter(), on_utterance=heard, on_event=barge_in)
    """

    def __init__(
        self,
        audio_in: Any,
        segmenter: Segmenter,
        *,
        on_utterance: UtteranceHandler,
        on_event: EventHandler | None = None,
        max_queued: int = 32,
        tick_ms: int = 100,
    ) -> None:
        self.segmenter = segmenter
        self._on_utterance = on_utterance
        self._on_event = on_event
        self._queue: asyncio.Queue[Utterance] = asyncio.Queue(maxsize=max_queued)
        self._tasks: set[asyncio.Task[Any]] = set()
        self._worker = asyncio.ensure_future(self._work())
        #: The clock of arrivals and ticks: the AudioIn's stream clock when it has one.
        self._now: Callable[[], int] | None = getattr(audio_in, "now_ms", None)
        self._ticker: asyncio.Task[None] | None = (
            asyncio.ensure_future(self._tick_loop(tick_ms / 1000))
            if self._now is not None and tick_ms > 0
            else None
        )
        audio_in.on_audio(self._audio)
        if hasattr(audio_in, "on_track_end"):
            audio_in.on_track_end(self._track_end)

    def _audio(self, chunk: Any) -> None:
        for event in self.segmenter.feed(
            chunk.identity,
            chunk.pcm,
            chunk.at_ms,
            chunk.participant,
            chunk.track_id,
            arrived_ms=self._now() if self._now is not None else None,
        ):
            self.dispatch(event)

    def tick(self) -> None:
        """End the utterances of speakers who stopped sending (run every ``tick_ms``)."""
        if self._now is None:
            return
        for event in self.segmenter.tick(self._now()):
            self.dispatch(event)

    async def _tick_loop(self, interval: float) -> None:
        while True:
            await asyncio.sleep(interval)
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - the ticker must outlive one failure
                logger.exception("segmentation tick failed")

    def _track_end(self, track_id: str, at_ms: int) -> None:
        """A voice track ended: its utterance in progress is cut and its state dropped."""
        for event in self.segmenter.flush(track_id, at_ms):
            self.dispatch(event)
        self.segmenter.forget(track_id)

    def dispatch(self, event: SegmentEvent) -> None:
        if self._on_event is not None:
            try:
                result = self._on_event(event)
                if inspect.isawaitable(result):
                    task = asyncio.ensure_future(result)
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
            except Exception:  # noqa: BLE001 - one failing handler must not stop the audio path
                logger.exception("speech event handler failed")
        if isinstance(event, Utterance):
            if self._queue.full():
                dropped = self._queue.get_nowait()
                self._queue.task_done()
                logger.warning("utterance of %s dropped: handler too slow", dropped.identity)
            self._queue.put_nowait(event)

    async def _work(self) -> None:
        while True:
            utterance = await self._queue.get()
            try:
                await self._on_utterance(utterance)
            except Exception:  # noqa: BLE001 - one failed model call must not stop the bot
                logger.exception("utterance of %s failed", utterance.identity)
            finally:
                self._queue.task_done()

    async def drain(self, at_ms: int) -> None:
        """Flush the utterances in progress and wait until every queued one is handled."""
        for event in self.segmenter.flush(None, at_ms):
            self.dispatch(event)
        await self._queue.join()

    def close(self) -> None:
        self._worker.cancel()
        if self._ticker is not None:
            self._ticker.cancel()
