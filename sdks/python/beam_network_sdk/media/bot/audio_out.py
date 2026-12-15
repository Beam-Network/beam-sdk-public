"""audio_out: what a bot plays into the call.

- Profiles: ``voice`` (mono, Opus ``voip``, 32 kbit/s, track source ``microphone``) and ``music``
  (D-B2/S64: stereo, Opus ``audio`` application, 96-128 kbit/s, no DTX, track source ``music``).
- ``OpusEncoder``: libopus through PyAV. aiortc's built-in encoder is fixed (stereo, ``voip``,
  96 kbit/s, no option), so the kit encodes every 20 ms frame itself and publishes the packets
  on the participant's pre-encoded Opus path (``write_opus``), each with its audio level so the
  session sees the bot speak (``active_speakers``); SFrame protection (e2ee) still applies on that
  path.
- ``Mixer``: several sources at once with per-source volume, ducking (music inputs lowered while
  someone in the call speaks or the bot talks) and ``cancel`` for barge-in.
- ``Player``: a queue of sources played one after the other (play, pause, resume, skip).
- ``AudioOutput``: the publication and its real-time 20 ms clock.

    out = await AudioOutput.open(bot.participant, MUSIC)
    player = Player()
    out.mixer.add(player, name="music", kind="music")
    player.enqueue(MediaSource("https://example.com/song.mp3"))
    await out.say(tts_pcm, sample_rate=24_000)  # ducks the music while the bot talks
"""

from __future__ import annotations

import asyncio
import contextlib
import fractions
import logging
import time
from collections import deque
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field, replace
from typing import Any, Protocol

import av
import numpy as np

from beam_network_sdk.media.bot._pcm import (
    FRAME_MS,
    FRAME_SAMPLES,
    OUTPUT_RATE,
    Frames,
    Resampler,
    convert_channels,
    silence,
    to_float,
    to_s16,
)
from beam_network_sdk.media.participant import (
    AudioOptions,
    AudioPublisher,
    Participant,
    audio_level,
)

logger = logging.getLogger("beam_network_sdk.media.bot.audio_out")

__all__ = [
    "MUSIC",
    "VOICE",
    "AudioOutput",
    "Clip",
    "Mixer",
    "MixerInput",
    "OpusEncoder",
    "OutputProfile",
    "PcmSource",
    "Player",
    "Source",
    "duck_on_active_speakers",
    "profile",
    "soft_limit",
]


@dataclass(frozen=True)
class OutputProfile:
    """How an output track is encoded and announced."""

    name: str
    source: str
    channels: int
    application: str
    bitrate: int
    dtx: bool = False
    fec: bool = False
    vbr: str = "on"


VOICE = OutputProfile("voice", "microphone", 1, "voip", 32_000, dtx=False, fec=True)
# Track source "music" (S64): stereo Opus without DTX, never an active speaker.
MUSIC = OutputProfile("music", "music", 2, "audio", 128_000, dtx=False, fec=False)
MUSIC_BITRATES = (96_000, 128_000)


def profile(name: str, *, bitrate: int | None = None, source: str | None = None) -> OutputProfile:
    """``voice`` or ``music``, optionally with another bitrate (music: 96-128 kbit/s) or track
    source (for example ``custom`` towards an SFU that predates ``music``)."""
    base = {"voice": VOICE, "music": MUSIC}.get(name)
    if base is None:
        raise ValueError(f"unknown output profile {name!r} (voice, music)")
    if bitrate is not None:
        if base.name == "music" and not MUSIC_BITRATES[0] <= bitrate <= MUSIC_BITRATES[1]:
            raise ValueError("the music profile encodes at 96,000-128,000 bit/s")
        base = replace(base, bitrate=bitrate)
    if source is not None:
        base = replace(base, source=source)
    return base


class OpusEncoder:
    """20 ms frames of s16le PCM at 48 kHz in, Opus packets out (libopus through PyAV)."""

    def __init__(self, output: OutputProfile) -> None:
        self.profile = output
        context: Any = av.CodecContext.create("libopus", "w")
        context.sample_rate = OUTPUT_RATE
        context.layout = "mono" if output.channels == 1 else "stereo"
        context.format = "s16"
        context.bit_rate = output.bitrate
        context.time_base = fractions.Fraction(1, OUTPUT_RATE)
        context.options = {
            "application": output.application,
            "frame_duration": str(FRAME_MS),
            "vbr": output.vbr,
            "dtx": "1" if output.dtx else "0",
            "fec": "1" if output.fec else "0",
            "packet_loss": "10" if output.fec else "0",
        }
        context.open()
        # Options libopus did not consume stay in the dict: an FFmpeg without them cannot honour
        # the profile, which must not pass silently.
        required = ("application", "dtx") if output.dtx else ("application",)
        unknown = {key for key in context.options if key in required}
        if unknown:
            raise RuntimeError(f"this FFmpeg's libopus lacks the options {sorted(unknown)}")
        self._context = context
        self._pts = 0

    def encode(self, pcm: bytes) -> list[bytes]:
        """Encode one 20 ms frame (960 samples per channel); returns 0 or more packets."""
        array = np.frombuffer(pcm, dtype="<i2").reshape(1, -1)
        frame = av.AudioFrame.from_ndarray(
            array, format="s16", layout="mono" if self.profile.channels == 1 else "stereo"
        )
        frame.sample_rate = OUTPUT_RATE
        frame.pts = self._pts
        frame.time_base = fractions.Fraction(1, OUTPUT_RATE)
        self._pts += FRAME_SAMPLES
        return [bytes(packet) for packet in self._context.encode(frame)]


class Source(Protocol):
    """Audio a mixer input plays: float frames (samples, 2) at 48 kHz.

    ``read`` returns up to ``samples`` rows; fewer rows (or None) mean the source has ended.
    A source that is only starved (live, buffering) returns silence instead."""

    def read(self, samples: int) -> Frames | None: ...

    def close(self) -> None: ...


class PcmSource:
    """PCM pushed by the bot (text to speech, effects) converted to 48 kHz stereo.

    With ``keep_open`` the source never ends (silence while empty); otherwise it ends once
    everything pushed is played."""

    def __init__(self, *, keep_open: bool = False) -> None:
        self._chunks: deque[Frames] = deque()
        # Mono stays mono through the resampler (swresample's mono-to-stereo matrix lowers the
        # level by 3 dB); both channels are filled after.
        self._resamplers = {1: Resampler(OUTPUT_RATE, 1), 2: Resampler(OUTPUT_RATE, 2)}
        self.keep_open = keep_open
        self.cancelled = False

    def push(self, pcm: bytes, *, sample_rate: int = OUTPUT_RATE, channels: int = 1) -> float:
        """Queue PCM (s16le, interleaved); returns its duration in seconds."""
        width = 1 if channels == 1 else 2
        converted = self._resamplers[width].convert(pcm, sample_rate, channels)
        if converted:
            self._chunks.append(convert_channels(to_float(converted, width), 2))
        return len(pcm) / (2 * channels * sample_rate)

    def end(self) -> None:
        """No more PCM: push the resamplers' tail so the clip plays to its last sample, and let
        the source end once it is played (even when created with ``keep_open``)."""
        self.keep_open = False
        for width, resampler in self._resamplers.items():
            tail = resampler.flush()
            if tail:
                self._chunks.append(convert_channels(to_float(tail, width), 2))

    def push_frames(self, frames: Frames) -> None:
        self._chunks.append(convert_channels(frames.astype(np.float32, copy=False), 2))

    @property
    def pending_seconds(self) -> float:
        return sum(len(chunk) for chunk in self._chunks) / OUTPUT_RATE

    def read(self, samples: int) -> Frames | None:
        if self.cancelled:
            return None
        parts: list[Frames] = []
        needed = samples
        while needed > 0 and self._chunks:
            chunk = self._chunks[0]
            if len(chunk) <= needed:
                parts.append(chunk)
                self._chunks.popleft()
                needed -= len(chunk)
            else:
                parts.append(chunk[:needed])
                self._chunks[0] = chunk[needed:]
                needed = 0
        if needed and self.keep_open:
            parts.append(silence(needed, 2))
        if not parts:
            return None
        return np.concatenate(parts) if len(parts) > 1 else parts[0]

    def cancel(self) -> None:
        """Drop what is queued and end the source (barge-in); ``cancelled`` tells it apart from
        a source that played to its end."""
        self._chunks.clear()
        self.cancelled = True

    def close(self) -> None:
        self._chunks.clear()
        self.keep_open = False


@dataclass
class MixerInput:
    """One source in the mixer."""

    name: str
    source: Source
    kind: str = "music"
    volume: float = 1.0
    done: asyncio.Event = field(default_factory=asyncio.Event)
    #: Whether the last mixed frame of this input carried sound from its source.
    playing: bool = False


class Mixer:
    """Mixes its inputs into 20 ms frames of ``channels`` channels.

    Inputs of kind ``music`` are ducked to ``duck_level`` (attack ``attack_ms``, release
    ``release_ms``) while ``speech_active`` (someone in the call speaks) or while a ``voice``
    input plays (the bot talks). ``cancel("voice")`` drops every voice input (barge-in)."""

    def __init__(
        self,
        channels: int = 2,
        *,
        duck_level: float = 0.25,
        attack_ms: int = 80,
        release_ms: int = 600,
        master: float = 1.0,
    ) -> None:
        self.channels = channels
        self.duck_level, self.attack_ms, self.release_ms = duck_level, attack_ms, release_ms
        self.master = master
        self._inputs: dict[str, MixerInput] = {}
        self._duck_gain = 1.0
        self._voice_now = False
        self.speech_active = False
        self._counter = 0

    # -- inputs --

    def add(
        self, source: Source, *, name: str | None = None, kind: str = "music", volume: float = 1.0
    ) -> MixerInput:
        if kind not in ("music", "voice", "effect"):
            raise ValueError("kind is music, voice or effect")
        if name is None:
            self._counter += 1
            name = f"{kind}-{self._counter}"
        old = self._inputs.pop(name, None)
        if old is not None:
            old.done.set()
        entry = MixerInput(name, source, kind, _volume(volume))
        self._inputs[name] = entry
        return entry

    def remove(self, name: str) -> None:
        entry = self._inputs.pop(name, None)
        if entry is not None:
            entry.source.close()
            entry.done.set()

    def input(self, name: str) -> MixerInput | None:
        return self._inputs.get(name)

    @property
    def inputs(self) -> list[MixerInput]:
        return list(self._inputs.values())

    def set_volume(self, name: str, volume: float) -> None:
        entry = self._inputs.get(name)
        if entry is None:
            raise KeyError(name)
        entry.volume = _volume(volume)

    def cancel(self, kind: str = "voice") -> int:
        """Drop every input of ``kind`` (barge-in); returns how many were dropped."""
        names = [name for name, entry in self._inputs.items() if entry.kind == kind]
        for name in names:
            cancel = getattr(self._inputs[name].source, "cancel", None)
            if callable(cancel):
                cancel()
            self.remove(name)
        return len(names)

    def set_speech_active(self, active: bool) -> None:
        self.speech_active = active

    @property
    def bot_talking(self) -> bool:
        """Whether the last mixed frame carried the bot's speech (a voice input)."""
        return self._voice_now

    @property
    def duck_gain(self) -> float:
        return self._duck_gain

    # -- mixing --

    def _ducking_ramp(self, samples: int) -> Frames:
        target = self.duck_level if (self.speech_active or self._voice_now) else 1.0
        start = self._duck_gain
        span_ms = self.attack_ms if target < start else self.release_ms
        step = (1.0 - self.duck_level) * (samples * 1000 / OUTPUT_RATE) / max(1, span_ms)
        end = max(target, start - step) if target < start else min(target, start + step)
        self._duck_gain = end
        ramp = np.linspace(start, end, samples, endpoint=False, dtype=np.float32)
        return ramp.reshape(-1, 1)

    def mix(self, samples: int = FRAME_SAMPLES) -> Frames:
        """The next ``samples`` of the mix as float frames (samples, channels)."""
        total = silence(samples, 2)
        voice_playing = False
        music = silence(samples, 2)
        for name, entry in list(self._inputs.items()):
            try:
                frames = entry.source.read(samples)
            except Exception:  # noqa: BLE001 - a broken source ends, the mix goes on
                logger.exception("mixer input %s failed", name)
                frames = None
            if frames is None or len(frames) == 0:
                entry.playing = False
                if self._inputs.get(name) is entry:
                    del self._inputs[name]
                entry.source.close()
                entry.done.set()
                continue
            frames = convert_channels(frames[:samples], 2)
            entry.playing = bool(np.any(frames))
            if entry.kind == "voice" and entry.playing:
                voice_playing = True
            target = music if entry.kind == "music" else total
            target[: len(frames)] += frames * entry.volume
            if len(frames) < samples:
                entry.playing = False
                if self._inputs.get(name) is entry:
                    del self._inputs[name]
                entry.source.close()
                entry.done.set()
        # Ducking follows the bot's own speech from this very frame on.
        self._voice_now = voice_playing
        total += music * self._ducking_ramp(samples)
        return soft_limit(convert_channels(total * self.master, self.channels))

    def next_frame(self) -> bytes:
        """The next 20 ms as s16le interleaved PCM."""
        return to_s16(self.mix(FRAME_SAMPLES))


LIMIT_KNEE = 0.89  # -1 dBFS


def soft_limit(frames: Frames, knee: float = LIMIT_KNEE) -> Frames:
    """Leave samples below ``knee`` untouched and bend louder ones smoothly towards full scale
    (tanh), so summed sources do not clip harshly."""
    magnitude = np.abs(frames)
    over = magnitude > knee
    if not over.any():
        return frames
    headroom = 1.0 - knee
    bent = knee + headroom * np.tanh((magnitude - knee) / headroom)
    return np.where(over, np.sign(frames) * bent, frames).astype(np.float32)


def _volume(value: float) -> float:
    if not 0.0 <= value <= 2.0:
        raise ValueError("volume is 0.0-2.0")
    return float(value)


@dataclass
class _QueueItem:
    source: Source
    title: str | None = None
    id: str = ""


class Player:
    """A queue of sources played one after the other with its own ``volume`` (0-2); itself a
    never-ending Source (silence while idle or paused), added to a Mixer as one input."""

    def __init__(
        self, on_change: Callable[[Player], Any] | None = None, volume: float = 1.0
    ) -> None:
        self._queue: deque[_QueueItem] = deque()
        self._current: _QueueItem | None = None
        self.paused = False
        self._volume = _volume(volume)
        self._on_change = on_change
        self._ids = 0

    @property
    def volume(self) -> float:
        return self._volume

    @volume.setter
    def volume(self, value: float) -> None:
        self._volume = _volume(value)
        self._changed()

    def _item(self, source: Source, title: str | None, item_id: str | None) -> _QueueItem:
        self._ids += 1
        title = title or getattr(source, "title", None)
        return _QueueItem(source, title, item_id or f"item-{self._ids}")

    def enqueue(self, source: Source, title: str | None = None, item_id: str | None = None) -> None:
        self._queue.append(self._item(source, title, item_id))
        self._changed()

    def play_now(
        self, source: Source, title: str | None = None, item_id: str | None = None
    ) -> None:
        """Stop the current item and play ``source`` at once (the rest of the queue stays)."""
        self._queue.appendleft(self._item(source, title, item_id))
        self.skip()

    def skip(self) -> None:
        if self._current is not None:
            self._current.source.close()
            self._current = None
        self.paused = False
        self._changed()

    def pause(self) -> None:
        self.paused = True
        self._changed()

    def resume(self) -> None:
        self.paused = False
        self._changed()

    def stop(self) -> None:
        """Clear the queue and stop the current item."""
        for item in self._queue:
            item.source.close()
        self._queue.clear()
        self.skip()

    @property
    def now_playing(self) -> str | None:
        if self._current is None:
            return None
        return self._current.title or "untitled"

    @property
    def queued(self) -> list[str]:
        return [item.title or "untitled" for item in self._queue]

    @property
    def idle(self) -> bool:
        return self._current is None and not self._queue

    def status(self) -> dict[str, Any]:
        """``{paused, volume, queue: [{id, title}], current: {id, title} | null}`` (the answer of
        the player commands, as in the Go kit)."""
        current = self._current
        return {
            "paused": self.paused,
            "volume": self._volume,
            "queue": [{"id": item.id, "title": item.title or ""} for item in self._queue],
            "current": {"id": current.id, "title": current.title or ""} if current else None,
        }

    def _changed(self) -> None:
        if self._on_change is not None:
            try:
                self._on_change(self)
            except Exception:  # noqa: BLE001
                logger.exception("player change handler failed")

    def read(self, samples: int) -> Frames | None:
        if self.paused:
            return silence(samples, 2)
        parts: list[Frames] = []
        needed = samples
        while needed > 0:
            if self._current is None:
                if not self._queue:
                    break
                self._current = self._queue.popleft()
                self._changed()
            frames = self._current.source.read(needed)
            if frames is not None and len(frames) > needed:
                frames = frames[:needed]  # a source returning more than asked
            got = 0 if frames is None else len(frames)
            if frames is not None and got:
                parts.append(convert_channels(frames, 2))
            ended = got < needed
            needed -= got
            if ended:
                # The item ended: the next one continues in the same frame (no gap).
                self._current.source.close()
                self._current = None
                self._changed()
        if needed:
            parts.append(silence(needed, 2))
        out = np.concatenate(parts) if len(parts) > 1 else parts[0]
        return out * self._volume if self._volume != 1.0 else out

    def close(self) -> None:
        self.stop()


@dataclass
class Clip:
    """Speech queued with ``AudioOutput.say``; ``done`` is set when it ends or is cancelled."""

    source: PcmSource
    input: MixerInput

    @property
    def cancelled(self) -> bool:
        return self.source.cancelled

    async def wait(self) -> bool:
        """Wait until the clip has played; False when it was cancelled (barge-in)."""
        await self.input.done.wait()
        return not self.source.cancelled


class AudioOutput:
    """An audio publication fed by a Mixer on a real-time 20 ms clock."""

    def __init__(
        self,
        participant: Participant,
        output: OutputProfile = VOICE,
        *,
        mixer: Mixer | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.participant = participant
        self.profile = output
        self.mixer = mixer or Mixer(output.channels)
        self.mixer.channels = output.channels
        self.encoder = OpusEncoder(output)
        self.publisher: AudioPublisher | None = None
        self._clock = clock
        self._task: asyncio.Task[None] | None = None
        self.frames_sent = 0
        self.late_resets = 0

    @classmethod
    async def open(
        cls, participant: Participant, output: OutputProfile = VOICE, *, mixer: Mixer | None = None
    ) -> AudioOutput:
        out = cls(participant, output, mixer=mixer)
        await out.start()
        return out

    async def start(self) -> None:
        publication = await self.participant.publish(
            audio=AudioOptions(source=self.profile.source, send_silence=False), encoded_audio=True
        )
        self.publisher = publication.audio
        self._task = asyncio.ensure_future(self._run())

    def tick(self) -> int:
        """Mix, encode and send one 20 ms frame with its audio level; returns the packets sent."""
        pcm = self.mixer.next_frame()
        level = audio_level(pcm)
        packets = self.encoder.encode(pcm)
        if self.publisher is not None:
            for packet in packets:
                self.publisher.write_opus(packet, FRAME_MS, level=level)
        self.frames_sent += 1
        return len(packets)

    async def _run(self) -> None:
        period = FRAME_MS / 1000
        deadline = self._clock()
        while True:
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - keep the clock running
                logger.exception("audio output frame failed")
            deadline += period
            delay = deadline - self._clock()
            if delay < -0.2:
                # The loop was blocked: restart the clock rather than bursting old frames.
                self.late_resets += 1
                deadline = self._clock()
                delay = 0
            await asyncio.sleep(max(0.0, delay))

    async def say(self, pcm: bytes, *, sample_rate: int = 24_000, channels: int = 1) -> Clip:
        """Queue speech on a new voice input; the music inputs duck while it plays."""
        source = PcmSource()
        source.push(pcm, sample_rate=sample_rate, channels=channels)
        source.end()
        entry = self.mixer.add(source, kind="voice")
        return Clip(source, entry)

    def speech(self) -> tuple[PcmSource, MixerInput]:
        """A voice input for streamed text to speech: push chunks as they arrive, then let it
        end (it ends once everything pushed has played)."""
        source = PcmSource(keep_open=True)
        return source, self.mixer.add(source, kind="voice")

    @contextlib.asynccontextmanager
    async def speaking(self) -> AsyncIterator[PcmSource]:
        """A voice input for streamed speech: push PCM into the yielded source. On a normal exit
        the input plays to its end (awaited); on an error or a cancellation (barge-in, a failed
        text to speech) it is cancelled at once, so it never stays open in the mixer."""
        source, entry = self.speech()
        try:
            yield source
        except BaseException:
            source.cancel()
            self.mixer.remove(entry.name)
            raise
        source.end()
        await entry.done.wait()

    def interrupt(self) -> int:
        """Barge-in: stop the bot's speech at once."""
        return self.mixer.cancel("voice")

    @property
    def talking(self) -> bool:
        return self.mixer.bot_talking or any(entry.kind == "voice" for entry in self.mixer.inputs)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task


def duck_on_active_speakers(participant: Participant, mixer: Mixer) -> None:
    """Duck the music while the SFU reports active speakers (no decoding needed). ``music``
    tracks are never active speakers (S64), so the bot's own music does not duck itself."""
    me = participant.self_participant.get("participant_id")

    def speakers(active: list[dict[str, Any]], _dominant: Any) -> None:
        mixer.set_speech_active(any(item.get("participant_id") != me for item in active))

    participant.on("active_speakers", speakers)
