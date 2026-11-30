"""capture: keep the last N seconds of audio per track and of the mix, write them as WAV or
Ogg/Opus (and encoded VP8 frames as IVF), and upload a file to a PUT URL (a presigned bucket
URL from the customer's backend).

    capture = Capture(seconds=60)
    capture.attach(audio_in)               # every speaker, and the local mix
    clip = capture.snapshot()              # the mix: s16le PCM of the last 60 s
    await upload(put_url, ogg_opus_bytes(clip, 16_000, 1), "audio/ogg")
"""

from __future__ import annotations

import asyncio
import fractions
import io
import struct
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import av
import httpx
import numpy as np

from beam_network_sdk.media.bot._pcm import wav_bytes

__all__ = [
    "Capture",
    "recording_data",
    "RollingBuffer",
    "ivf_bytes",
    "ogg_opus_bytes",
    "upload",
    "wav_bytes",
]


class RollingBuffer:
    """The last ``seconds`` of s16le PCM of one stream (a ring of int16 samples)."""

    def __init__(self, seconds: float, sample_rate: int, channels: int = 1) -> None:
        if seconds <= 0:
            raise ValueError("seconds must be positive")
        self.seconds, self.sample_rate, self.channels = seconds, sample_rate, channels
        self._capacity = int(seconds * sample_rate)
        self._ring = np.zeros((self._capacity, channels), dtype=np.int16)
        self._write = 0
        self._filled = 0
        self.total_samples = 0

    def write(self, pcm: bytes) -> None:
        usable = len(pcm) - len(pcm) % (2 * self.channels)
        samples = np.frombuffer(pcm[:usable], dtype="<i2").reshape(-1, self.channels)
        self.total_samples += len(samples)
        if len(samples) >= self._capacity:
            self._ring[:] = samples[-self._capacity :]
            self._write, self._filled = 0, self._capacity
            return
        end = self._write + len(samples)
        if end <= self._capacity:
            self._ring[self._write : end] = samples
        else:
            first = self._capacity - self._write
            self._ring[self._write :] = samples[:first]
            self._ring[: end - self._capacity] = samples[first:]
        self._write = end % self._capacity
        self._filled = min(self._capacity, self._filled + len(samples))

    @property
    def duration_ms(self) -> int:
        return self._filled * 1000 // self.sample_rate

    def snapshot(self, seconds: float | None = None) -> bytes:
        """The buffered PCM, oldest first (the last ``seconds`` when given)."""
        if self._filled < self._capacity:
            data = self._ring[: self._filled]
        else:
            data = np.concatenate((self._ring[self._write :], self._ring[: self._write]))
        if seconds is not None:
            data = data[-int(seconds * self.sample_rate) :] if seconds > 0 else data[:0]
        return data.astype("<i2").tobytes()

    def clear(self) -> None:
        self._write = self._filled = 0


class Capture:
    """Rolling buffers per track (``track_id``) and of the local mix."""

    def __init__(self, seconds: float = 60.0) -> None:
        self.seconds = seconds
        self.tracks: dict[str, RollingBuffer] = {}
        self.identities: dict[str, str] = {}
        self.mixed: RollingBuffer | None = None

    def write_track(
        self, track_id: str, pcm: bytes, sample_rate: int, channels: int, identity: str = ""
    ) -> None:
        buffer = self.tracks.get(track_id)
        if buffer is None:
            buffer = self.tracks[track_id] = RollingBuffer(self.seconds, sample_rate, channels)
        if identity:
            self.identities[track_id] = identity
        buffer.write(pcm)

    def write_mix(self, pcm: bytes, sample_rate: int, channels: int) -> None:
        if self.mixed is None:
            self.mixed = RollingBuffer(self.seconds, sample_rate, channels)
        self.mixed.write(pcm)

    def attach(self, audio_in: Any, *, mix: bool = True) -> None:
        """Feed from an AudioIn: every speaker's chunks and (``mix``) its local mix."""
        audio_in.on_audio(
            lambda chunk: self.write_track(
                chunk.track_id, chunk.pcm, chunk.sample_rate, chunk.channels, chunk.identity
            )
        )
        if mix:
            audio_in.on_mix(
                lambda _start, pcm: self.write_mix(pcm, audio_in.sample_rate, audio_in.channels)
            )

    def snapshot(self, track_id: str | None = None, seconds: float | None = None) -> bytes:
        """PCM of one track, or of the mix when ``track_id`` is None."""
        buffer = self.mixed if track_id is None else self.tracks.get(track_id)
        return buffer.snapshot(seconds) if buffer is not None else b""

    def by_identity(self, identity: str) -> list[str]:
        return [track for track, owner in self.identities.items() if owner == identity]


def ogg_opus_bytes(pcm: bytes, sample_rate: int, channels: int = 1, bitrate: int = 64_000) -> bytes:
    """s16le PCM as an Ogg/Opus file (libopus through PyAV; resampled to 48 kHz)."""
    output = io.BytesIO()
    container: Any = av.open(output, mode="w", format="ogg")
    layout = "mono" if channels == 1 else "stereo"
    stream: Any = container.add_stream("libopus", rate=48_000)
    stream.layout = layout
    stream.bit_rate = bitrate
    resampler = av.AudioResampler(format="s16", layout=layout, rate=48_000, frame_size=960)
    array = np.frombuffer(pcm[: len(pcm) - len(pcm) % (2 * channels)], dtype="<i2")
    if len(array):
        frame = av.AudioFrame.from_ndarray(array.reshape(1, -1), format="s16", layout=layout)
        frame.sample_rate = sample_rate
        pts = 0
        for chunk in [*resampler.resample(frame), *resampler.resample(None)]:
            chunk.pts = pts
            chunk.time_base = fractions.Fraction(1, 48_000)
            pts += chunk.samples
            for packet in stream.encode(chunk):
                container.mux(packet)
    for packet in stream.encode(None):
        container.mux(packet)
    container.close()
    return output.getvalue()


def ivf_bytes(
    frames: Sequence[bytes],
    *,
    width: int,
    height: int,
    fps: int = 30,
    fourcc: bytes = b"VP80",
    timestamps: Sequence[int] | None = None,
) -> bytes:
    """Encoded video frames (VP8 by default) as an IVF file; ``timestamps`` in 1/fps units."""
    header = struct.pack(
        "<4sHH4sHHIIII", b"DKIF", 0, 32, fourcc, width, height, fps, 1, len(frames), 0
    )
    parts = [header]
    for index, frame in enumerate(frames):
        timestamp = timestamps[index] if timestamps is not None else index
        parts.append(struct.pack("<IQ", len(frame), timestamp))
        parts.append(frame)
    return b"".join(parts)


async def upload(
    url: str,
    data: bytes,
    content_type: str,
    *,
    headers: Mapping[str, str] | None = None,
    retries: int = 3,
    client: httpx.AsyncClient | None = None,
) -> int:
    """PUT ``data`` to ``url`` (a presigned URL); retried on network errors and 5xx. Returns the
    status; raises httpx.HTTPStatusError on a final failure."""
    own = client is None
    http = client or httpx.AsyncClient(timeout=120.0)
    try:
        delay = 1.0
        for attempt in range(retries + 1):
            try:
                response = await http.put(
                    url, content=data, headers={"content-type": content_type, **(headers or {})}
                )
                if response.status_code < 500 or attempt == retries:
                    response.raise_for_status()
                    return response.status_code
            except httpx.TransportError:
                if attempt == retries:
                    raise
            await asyncio.sleep(delay)
            delay *= 2
        raise RuntimeError("unreachable")
    finally:
        if own:
            await http.aclose()


def recording_data(
    url: str,
    data: bytes,
    *,
    format: str,
    duration_ms: int,
    track_id: str | None = None,
    identity: str | None = None,
) -> dict[str, Any]:
    """The ``data`` of a ``bot.recording`` delivery (``text_out.EVENT_RECORDING``) for a capture
    uploaded to ``url``: its location is the URL without the query (a presigned URL's signature
    never leaves the bot)."""
    parts = urlsplit(url)
    value: dict[str, Any] = {
        "format": format,
        "bytes": len(data),
        "duration_ms": duration_ms,
        "location": urlunsplit((parts.scheme, parts.netloc, parts.path, "", "")),
    }
    if track_id is not None:
        value["track_id"] = track_id
    if identity is not None:
        value["identity"] = identity
    return value
