"""audio_out brick: profiles and Opus encoding, mixer volumes, ducking, barge-in cancel, player."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import asyncio
import fractions
import unittest

import av
import numpy as np
from aiortc.rtcrtpparameters import RTCRtpHeaderExtensionParameters, RTCRtpParameters
from aiortc.rtcrtpsender import RTCEncodedFrame
from aiortc.rtp import HeaderExtensionsMap, RtpPacket
from media_bot_fakes import FakeParticipant

from beam_network_sdk.media._aiortc_sframe import hook_audio_level

from beam_network_sdk.media.bot._pcm import FRAME_SAMPLES, to_float
from beam_network_sdk.media.bot.audio_out import (
    MUSIC,
    VOICE,
    AudioOutput,
    Mixer,
    OpusEncoder,
    PcmSource,
    Player,
    duck_on_active_speakers,
    profile,
    soft_limit,
)
from beam_network_sdk.media.bot.sources import ArraySource
from beam_network_sdk.media.participant import AudioPublisher, audio_level


def constant(level: float, seconds: float = 2.0) -> ArraySource:
    return ArraySource(np.full((int(48_000 * seconds), 2), level, dtype=np.float32))


def toc(packet: bytes) -> tuple[int, bool]:
    """Opus TOC byte (RFC 6716 3.1): configuration number and the stereo flag."""
    return packet[0] >> 3, bool(packet[0] & 0x04)


class ProfileTest(unittest.TestCase):
    def test_music_profile(self) -> None:
        self.assertEqual((MUSIC.source, MUSIC.channels, MUSIC.application), ("music", 2, "audio"))
        self.assertFalse(MUSIC.dtx)
        self.assertTrue(96_000 <= MUSIC.bitrate <= 128_000)
        self.assertEqual(profile("music", bitrate=96_000).bitrate, 96_000)
        self.assertEqual(profile("music", source="custom").source, "custom")
        with self.assertRaises(ValueError):
            profile("music", bitrate=64_000)
        with self.assertRaises(ValueError):
            profile("disco")

    def test_music_encoder_is_stereo_fullband_at_its_bitrate(self) -> None:
        encoder = OpusEncoder(MUSIC)
        rng = np.random.default_rng(7)
        packets: list[bytes] = []
        for _ in range(250):  # 5 s
            frame = (rng.standard_normal((FRAME_SAMPLES, 2)) * 3000).astype("<i2").tobytes()
            packets += encoder.encode(frame)
        self.assertEqual(len(packets), 250)
        configs = {toc(packet) for packet in packets}
        # CELT fullband 20 ms (config 31), stereo: what the audio application gives for music.
        self.assertEqual(configs, {(31, True)})
        kbps = sum(map(len, packets)) * 8 / 5 / 1000
        self.assertTrue(90 <= kbps <= 135, kbps)
        # No DTX: silence still produces a normal packet every 20 ms.
        silent = [encoder.encode(b"\x00" * FRAME_SAMPLES * 4) for _ in range(50)]
        self.assertTrue(all(len(out) == 1 and len(out[0]) > 2 for out in silent))

    def test_music_packets_decode_to_distinct_channels(self) -> None:
        encoder = OpusEncoder(MUSIC)
        t = np.arange(FRAME_SAMPLES * 50) / 48_000
        left = 0.3 * np.sin(2 * np.pi * 440 * t)
        stereo = np.stack([left, np.zeros_like(left)], axis=1)
        pcm = (stereo * 32767).astype("<i2").tobytes()
        decoder = av.CodecContext.create("libopus", "r")
        decoder.sample_rate, decoder.layout, decoder.format = 48_000, "stereo", "s16"
        decoded = []
        step = FRAME_SAMPLES * 4
        for index, offset in enumerate(range(0, len(pcm), step)):
            for packet in encoder.encode(pcm[offset : offset + step]):
                av_packet = av.Packet(packet)
                av_packet.pts = index * FRAME_SAMPLES
                av_packet.time_base = fractions.Fraction(1, 48_000)
                for frame in decoder.decode(av_packet):
                    decoded.append(frame.to_ndarray().reshape(-1, 2))
        audio = np.concatenate(decoded)[4800:]
        self.assertGreater(np.abs(audio[:, 0]).mean(), 20 * max(1.0, np.abs(audio[:, 1]).mean()))

    def test_voice_encoder_is_mono(self) -> None:
        encoder = OpusEncoder(VOICE)
        packets = encoder.encode(b"\x01\x00" * FRAME_SAMPLES)
        self.assertEqual(len(packets), 1)
        self.assertFalse(toc(packets[0])[1])


class MixerTest(unittest.TestCase):
    def test_per_source_volume_and_sum(self) -> None:
        mixer = Mixer(2, duck_level=1.0)
        mixer.add(constant(0.2), name="a", kind="effect", volume=0.5)
        mixer.add(constant(0.1), name="b", kind="effect", volume=1.0)
        frame = mixer.mix()
        self.assertTrue(np.allclose(frame, 0.2, atol=1e-6))
        mixer.set_volume("a", 0.0)
        self.assertTrue(np.allclose(mixer.mix(), 0.1, atol=1e-6))
        with self.assertRaises(ValueError):
            mixer.set_volume("b", 3.0)

    def test_music_ducks_while_someone_speaks_then_recovers(self) -> None:
        mixer = Mixer(2, duck_level=0.25, attack_ms=80, release_ms=400)
        mixer.add(constant(0.4, 5), name="music", kind="music")
        self.assertAlmostEqual(float(mixer.mix()[-1, 0]), 0.4, places=5)
        mixer.set_speech_active(True)
        for _ in range(4):  # 80 ms attack
            mixer.mix()
        self.assertAlmostEqual(mixer.duck_gain, 0.25, places=5)
        self.assertAlmostEqual(float(mixer.mix()[-1, 0]), 0.1, places=5)
        mixer.set_speech_active(False)
        mixer.mix()
        self.assertTrue(0.25 < mixer.duck_gain < 1.0)  # released gradually, no jump
        for _ in range(25):
            mixer.mix()
        self.assertAlmostEqual(mixer.duck_gain, 1.0, places=5)

    def test_bot_speech_ducks_music_and_barge_in_cancels_it(self) -> None:
        mixer = Mixer(2, duck_level=0.25, attack_ms=20, release_ms=400)
        mixer.add(constant(0.4, 5), name="music", kind="music")
        speech = PcmSource()
        speech.push((np.full(48_000, 8000, dtype="<i2")).tobytes(), sample_rate=48_000, channels=1)
        entry = mixer.add(speech, kind="voice")
        mixer.mix()
        self.assertTrue(mixer.bot_talking)
        frame = mixer.mix()
        # music ducked to 0.1 + speech 8000/32768
        self.assertAlmostEqual(float(frame[-1, 0]), 0.1 + 8000 / 32768, places=3)
        self.assertEqual(mixer.cancel("voice"), 1)
        self.assertTrue(entry.done.is_set())
        self.assertTrue(speech.cancelled)
        mixer.mix()
        self.assertFalse(mixer.bot_talking)
        self.assertEqual([item.name for item in mixer.inputs], ["music"])

    def test_ended_source_leaves_the_mix(self) -> None:
        mixer = Mixer(1)
        entry = mixer.add(constant(0.1, 0.03), kind="effect")
        mixer.mix()
        mixer.mix()
        self.assertTrue(entry.done.is_set())
        self.assertEqual(mixer.inputs, [])
        self.assertEqual(mixer.mix().shape, (FRAME_SAMPLES, 1))


class LimiterTest(unittest.TestCase):
    def test_soft_limit_keeps_quiet_samples_and_bends_loud_ones(self) -> None:
        frames = np.array([[0.5, -0.5], [0.95, -1.4], [3.0, -3.0]], dtype=np.float32)
        out = soft_limit(frames)
        self.assertTrue(np.allclose(out[0], frames[0]))
        self.assertTrue(np.all(np.abs(out) <= 1.0))
        self.assertTrue(0.89 < out[1, 0] < out[2, 0] <= 1.0)  # monotonic, at most full scale
        self.assertTrue(-1.0 <= out[1, 1] < -0.89)

    def test_mixer_sum_is_limited_and_long_reads_are_cut(self) -> None:
        class Greedy:
            def read(self, samples: int) -> np.ndarray:
                return np.full((samples * 2, 2), 0.7, dtype=np.float32)

            def close(self) -> None:
                pass

        mixer = Mixer(2)
        mixer.add(Greedy(), kind="effect")  # type: ignore[arg-type]
        mixer.add(Greedy(), kind="effect")  # type: ignore[arg-type]
        frame = mixer.mix()
        self.assertEqual(frame.shape, (FRAME_SAMPLES, 2))
        self.assertTrue(np.all(frame <= 1.0) and np.all(frame > 0.89))


class PlayerTest(unittest.TestCase):
    def test_queue_gapless_skip_pause(self) -> None:
        changes: list[str | None] = []
        player = Player(on_change=lambda p: changes.append(p.now_playing))
        player.enqueue(constant(0.1, 0.01), title="one")  # 480 samples
        player.enqueue(constant(0.2, 1.0), title="two")
        frame = player.read(FRAME_SAMPLES)
        assert frame is not None
        self.assertTrue(np.allclose(frame[:480], 0.1))
        self.assertTrue(np.allclose(frame[480:], 0.2))  # no gap between items
        self.assertEqual(player.now_playing, "two")
        player.pause()
        self.assertTrue(np.allclose(player.read(FRAME_SAMPLES), 0.0))
        player.resume()
        self.assertTrue(np.allclose(player.read(FRAME_SAMPLES), 0.2))
        self.assertEqual(player.status()["current"], {"id": "item-2", "title": "two"})
        player.volume = 0.5
        self.assertTrue(np.allclose(player.read(FRAME_SAMPLES), 0.1))
        with self.assertRaises(ValueError):
            player.volume = 2.5
        player.skip()
        self.assertTrue(player.idle)
        self.assertEqual(
            player.status(), {"paused": False, "volume": 0.5, "queue": [], "current": None}
        )
        self.assertTrue(np.allclose(player.read(FRAME_SAMPLES), 0.0))
        self.assertIn("one", changes)


class AudioOutputTest(unittest.IsolatedAsyncioTestCase):
    async def test_publishes_music_preencoded_and_says_over_it(self) -> None:
        participant = FakeParticipant()
        out = AudioOutput(participant, MUSIC)  # type: ignore[arg-type]
        await out.start()
        await out.close()  # stop the real-time loop; frames are driven by tick() below
        options = participant.published[0]
        self.assertEqual(options["audio"].source, "music")
        self.assertFalse(options["audio"].send_silence)
        self.assertTrue(options["encoded_audio"])
        player = Player()
        out.mixer.add(player, name="music", kind="music")
        player.enqueue(constant(0.3, 1.0))
        for _ in range(5):
            out.tick()
        self.assertEqual(len(participant.publisher.packets), 5)
        self.assertTrue(all(duration == 20 for _, duration in participant.publisher.packets))
        self.assertTrue(all(toc(packet)[1] for packet, _ in participant.publisher.packets))
        # Each frame goes out with its level: 0.3 of full scale is -10 dBov.
        self.assertEqual(participant.publisher.levels, [10] * 5)
        clip = await out.say(b"\x10\x27" * 2400, sample_rate=24_000)  # 100 ms
        out.tick()
        self.assertTrue(out.talking)
        self.assertLess(out.mixer.duck_gain, 1.0)
        self.assertEqual(out.interrupt(), 1)
        self.assertFalse(await clip.wait())

    async def test_speaking_cancels_on_failure_and_plays_to_the_end_otherwise(self) -> None:
        out = AudioOutput(FakeParticipant(), VOICE)  # type: ignore[arg-type]
        with self.assertRaises(RuntimeError):
            async with out.speaking() as source:
                source.push(b"\x00\x10" * 480, sample_rate=24_000)
                raise RuntimeError("text to speech failed")
        self.assertTrue(source.cancelled)
        self.assertEqual(out.mixer.inputs, [])

        async def drive() -> None:
            while True:
                out.mixer.mix()
                await asyncio.sleep(0)

        driver = asyncio.ensure_future(drive())
        async with out.speaking() as source:
            source.push(b"\x00\x10" * 4800, sample_rate=24_000)
        driver.cancel()
        self.assertFalse(source.cancelled)
        self.assertEqual(out.mixer.inputs, [])

    async def test_active_speakers_duck(self) -> None:
        participant = FakeParticipant()
        mixer = Mixer()
        duck_on_active_speakers(participant, mixer)  # type: ignore[arg-type]
        participant.emit("active_speakers", [{"participant_id": "p_7"}], None)
        self.assertTrue(mixer.speech_active)
        participant.emit("active_speakers", [], None)
        self.assertFalse(mixer.speech_active)


class AudioLevelTest(unittest.TestCase):
    """RFC 6464 levels of s16le PCM, as the Go kit's AudioLevel computes them."""

    @staticmethod
    def square(amplitude: int, samples: int = 960) -> bytes:
        return np.tile(np.array([amplitude, -amplitude], dtype="<i2"), samples // 2).tobytes()

    def test_levels_from_full_scale_to_silence(self) -> None:
        self.assertEqual(audio_level(self.square(32767)), 0)
        self.assertEqual(audio_level(self.square(16384)), 6)
        self.assertEqual(audio_level(self.square(328)), 40)
        self.assertEqual(audio_level(self.square(1)), 90)
        self.assertEqual(audio_level(bytes(1920)), 127)
        self.assertEqual(audio_level(b""), 127)


class EncodedAudioLevelTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_written_level_goes_out_as_the_audio_level_extension(self) -> None:
        publisher = AudioPublisher("microphone", send_silence=False)
        publisher.use_encoded()
        track = publisher.track

        class Sender:
            """aiortc's RTCRtpSender: each encoded frame comes from one packet of its track, and
            a pre-encoded one has no level of its own."""

            async def _next_encoded_frame(self, codec: object) -> RTCEncodedFrame:
                packet = await track.recv()
                return RTCEncodedFrame([bytes(packet)], 0, None)

        sender = Sender()
        hook_audio_level(sender, track.level)  # type: ignore[arg-type, attr-defined]
        publisher.write_opus(b"\xf8\xff\xfe", level=30)
        publisher.write_opus(b"\xf8\xff\xfe")
        first = await sender._next_encoded_frame(None)
        second = await sender._next_encoded_frame(None)
        self.assertEqual(first.audio_level, -30)
        self.assertIsNone(second.audio_level)

        # On the wire as aiortc's send loop writes it: ssrc-audio-level carries 30.
        ids = HeaderExtensionsMap()
        uri = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"
        ids.configure(RTCRtpParameters(headerExtensions=[RTCRtpHeaderExtensionParameters(2, uri)]))
        packet = RtpPacket(payload_type=111, sequence_number=1, timestamp=0)
        packet.extensions.audio_level = (False, -first.audio_level)
        self.assertEqual(RtpPacket.parse(packet.serialize(ids), ids).extensions.audio_level, (False, 30))


class PcmSourceTest(unittest.TestCase):
    def test_resamples_and_ends(self) -> None:
        source = PcmSource()
        source.push(b"\x00\x10" * 24_000, sample_rate=24_000, channels=1)  # 1 s
        source.end()
        total = 0
        while (frames := source.read(FRAME_SAMPLES)) is not None:
            self.assertEqual(frames.shape[1], 2)
            total += len(frames)
            if len(frames) < FRAME_SAMPLES:
                break
        self.assertAlmostEqual(total, 48_000, delta=64)
        self.assertTrue(np.allclose(to_float(b"\x00\x10", 1), 4096 / 32768))


if __name__ == "__main__":
    unittest.main()
