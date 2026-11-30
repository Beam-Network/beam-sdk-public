"""capture brick: rolling buffer, Ogg/WAV/IVF writers, PUT upload."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import io
import struct
import unittest
import wave

import av
import httpx
import numpy as np

from beam_network_sdk.media.bot.audio_in import SpeakerAudio
from beam_network_sdk.media.bot.capture import (
    Capture,
    RollingBuffer,
    ivf_bytes,
    ogg_opus_bytes,
    recording_data,
    upload,
    wav_bytes,
)


def ramp(start: int, count: int, channels: int = 1) -> bytes:
    values = np.arange(start, start + count, dtype=np.int64) % 30000
    return np.repeat(values, channels).astype("<i2").tobytes()


class RollingBufferTest(unittest.TestCase):
    def test_keeps_the_last_seconds_in_order(self) -> None:
        buffer = RollingBuffer(1.0, 1000)
        for start in range(0, 2500, 300):
            buffer.write(ramp(start, 300))
        out = np.frombuffer(buffer.snapshot(), dtype="<i2")
        self.assertEqual(len(out), 1000)
        self.assertEqual(list(out[:3]), [1700, 1701, 1702])
        self.assertEqual(int(out[-1]), 2699)
        self.assertEqual(buffer.duration_ms, 1000)
        self.assertEqual(len(buffer.snapshot(0.25)), 250 * 2)
        self.assertEqual(buffer.total_samples, 2700)

    def test_partial_fill_and_big_write_and_stereo(self) -> None:
        buffer = RollingBuffer(1.0, 100, channels=2)
        buffer.write(ramp(0, 30, 2))
        self.assertEqual(len(buffer.snapshot()), 30 * 4)
        buffer.write(ramp(100, 500, 2))
        out = np.frombuffer(buffer.snapshot(), dtype="<i2").reshape(-1, 2)
        self.assertEqual(out.shape, (100, 2))
        self.assertEqual(int(out[0, 0]), 500)

    def test_capture_attaches_to_audio_in(self) -> None:
        handlers: dict[str, list] = {"audio": [], "mix": []}

        class Audio:
            sample_rate, channels = 16_000, 1

            def on_audio(self, handler):  # noqa: ANN001, ANN202
                handlers["audio"].append(handler)

            def on_mix(self, handler):  # noqa: ANN001, ANN202
                handlers["mix"].append(handler)

        capture = Capture(seconds=2)
        capture.attach(Audio())
        handlers["audio"][0](SpeakerAudio("ann", "t_1", "microphone", ramp(0, 320), 16_000, 1, 0))
        handlers["mix"][0](0, ramp(0, 320))
        self.assertEqual(len(capture.snapshot("t_1")), 640)
        self.assertEqual(len(capture.snapshot()), 640)
        self.assertEqual(capture.by_identity("ann"), ["t_1"])


class WritersTest(unittest.TestCase):
    def test_wav(self) -> None:
        with wave.open(io.BytesIO(wav_bytes(ramp(0, 1600), 16_000)), "rb") as reader:
            self.assertEqual(
                (reader.getframerate(), reader.getnchannels(), reader.getnframes()),
                (16_000, 1, 1600),
            )

    def test_ogg_opus_round_trip(self) -> None:
        t = np.arange(16_000) / 16_000
        pcm = (0.3 * np.sin(2 * np.pi * 300 * t) * 32767).astype("<i2").tobytes()
        data = ogg_opus_bytes(pcm, 16_000, 1)
        self.assertTrue(data.startswith(b"OggS"))
        with av.open(io.BytesIO(data)) as container:
            stream = container.streams.audio[0]
            self.assertEqual(stream.codec_context.name, "opus")
            samples = sum(frame.samples for frame in container.decode(stream))
        self.assertAlmostEqual(samples, 48_000, delta=1500)

    def test_ivf_header_and_frames(self) -> None:
        data = ivf_bytes([b"\x10" * 5, b"\x11" * 3], width=640, height=360, fps=30)
        self.assertEqual(data[:4], b"DKIF")
        self.assertEqual(
            struct.unpack("<HH4sHHIII", data[4:28]), (0, 32, b"VP80", 640, 360, 30, 1, 2)
        )
        self.assertEqual(struct.unpack("<IQ", data[32:44]), (5, 0))
        self.assertEqual(len(data), 32 + 12 + 5 + 12 + 3)


class RecordingDataTest(unittest.TestCase):
    def test_location_has_no_query(self) -> None:
        data = recording_data(
            "https://bucket.example/r/clip.ogg?X-Amz-Signature=abc",
            b"1234",
            format="ogg",
            duration_ms=60_000,
            identity="ann",
        )
        self.assertEqual(
            data,
            {
                "format": "ogg",
                "bytes": 4,
                "duration_ms": 60_000,
                "location": "https://bucket.example/r/clip.ogg",
                "identity": "ann",
            },
        )


class UploadTest(unittest.IsolatedAsyncioTestCase):
    async def test_put_with_retry_on_5xx(self) -> None:
        statuses = [503, 200]
        seen: list[tuple[str, bytes, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append((request.method, request.content, request.headers["content-type"]))
            return httpx.Response(statuses.pop(0))

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        status = await upload(
            "https://bucket.example/clip.ogg?sig=1",
            b"OggS...",
            "audio/ogg",
            client=client,
            retries=2,
        )
        self.assertEqual(status, 200)
        self.assertEqual(seen[0], ("PUT", b"OggS...", "audio/ogg"))
        self.assertEqual(len(seen), 2)

    async def test_4xx_fails_at_once(self) -> None:
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda request: httpx.Response(403))
        )
        with self.assertRaises(httpx.HTTPStatusError):
            await upload("https://bucket.example/x", b"x", "audio/wav", client=client)


if __name__ == "__main__":
    unittest.main()
