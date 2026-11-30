"""PCM helpers shared by the bricks: s16le bytes and float32 frames, channel conversion,
resampling (PyAV's swresample), levels and WAV."""

from __future__ import annotations

import io
import wave
from typing import Any

import av
import numpy as np
import numpy.typing as npt

#: Float samples, shape (samples, channels), values in [-1, 1].
Frames = npt.NDArray[np.float32]

OUTPUT_RATE = 48_000
FRAME_MS = 20
FRAME_SAMPLES = OUTPUT_RATE * FRAME_MS // 1000


def to_float(pcm: bytes, channels: int) -> Frames:
    """Interleaved s16le PCM to float frames of shape (samples, channels)."""
    usable = len(pcm) - len(pcm) % (2 * channels)
    samples = np.frombuffer(pcm[:usable], dtype="<i2").astype(np.float32) / 32768.0
    return samples.reshape(-1, channels)


def to_s16(frames: Frames) -> bytes:
    """Float frames to interleaved s16le PCM (clipped)."""
    clipped = np.clip(frames, -1.0, 32767 / 32768)
    return (clipped * 32768.0).astype("<i2").tobytes()


def silence(samples: int, channels: int) -> Frames:
    return np.zeros((samples, channels), dtype=np.float32)


def convert_channels(frames: Frames, channels: int) -> Frames:
    """Mono to stereo duplicates the channel; more channels to mono averages them."""
    have = frames.shape[1]
    if have == channels:
        return frames
    if channels == 1:
        return frames.mean(axis=1, keepdims=True, dtype=np.float32)
    if have == 1:
        return np.repeat(frames, channels, axis=1)
    return convert_channels(convert_channels(frames, 1), channels)


def rms(pcm: bytes) -> float:
    """Root mean square level of s16le PCM, 0-1."""
    usable = len(pcm) - len(pcm) % 2
    if usable == 0:
        return 0.0
    samples = np.frombuffer(pcm[:usable], dtype="<i2").astype(np.float64)
    return float(np.sqrt(np.mean(samples * samples)) / 32768.0)


def wav_bytes(pcm: bytes, sample_rate: int, channels: int = 1) -> bytes:
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as writer:
        writer.setnchannels(channels)
        writer.setsampwidth(2)
        writer.setframerate(sample_rate)
        writer.writeframes(pcm)
    return buffer.getvalue()


def _layout(channels: int) -> str:
    return "mono" if channels == 1 else "stereo"


class Resampler:
    """s16le PCM (or decoded PyAV frames) at any rate and layout to ``rate`` and ``channels``.

    One swresample context per input format, so speakers or clips with different formats can
    share one instance; the state of each context keeps a continuous stream seamless."""

    def __init__(self, rate: int, channels: int) -> None:
        if channels not in (1, 2):
            raise ValueError("channels must be 1 or 2")
        self.rate, self.channels = rate, channels
        self._contexts: dict[tuple[int, str, str], Any] = {}

    def _context(self, rate: int, layout: str, fmt: str) -> Any:
        key = (rate, layout, fmt)
        context = self._contexts.get(key)
        if context is None:
            context = av.AudioResampler(format="s16", layout=_layout(self.channels), rate=self.rate)
            self._contexts[key] = context
        return context

    def convert_frame(self, frame: Any) -> bytes:
        """A decoded av.AudioFrame to s16le PCM at the target format."""
        frame.pts = None
        context = self._context(frame.sample_rate, frame.layout.name, frame.format.name)
        width = 2 * self.channels
        return b"".join(
            bytes(out.planes[0])[: out.samples * width] for out in context.resample(frame)
        )

    def convert(self, pcm: bytes, sample_rate: int, channels: int) -> bytes:
        """Interleaved s16le PCM to the target format."""
        if sample_rate == self.rate and channels == self.channels:
            return pcm
        usable = len(pcm) - len(pcm) % (2 * channels)
        if usable == 0:
            return b""
        array = np.frombuffer(pcm[:usable], dtype="<i2").reshape(1, -1)
        frame = av.AudioFrame.from_ndarray(array, format="s16", layout=_layout(channels))
        frame.sample_rate = sample_rate
        return self.convert_frame(frame)

    def flush(self) -> bytes:
        """The samples still held by the contexts (end of a clip)."""
        width = 2 * self.channels
        out = b""
        for context in self._contexts.values():
            out += b"".join(
                bytes(frame.planes[0])[: frame.samples * width] for frame in context.resample(None)
            )
        self._contexts.clear()
        return out
