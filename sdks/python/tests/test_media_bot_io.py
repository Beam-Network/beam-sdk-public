"""audio_in brick (slots, listen, stamping, local mix) and sources brick (decoding, seek, pause)."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import os
import tempfile
import time
import unittest

import av
import numpy as np
from media_bot_fakes import FakeParticipant, tone

from beam_network_sdk.media.bot._pcm import Resampler, to_float
from beam_network_sdk.media.bot.audio_in import (
    MAX_BOT_AUDIO_SLOTS,
    MAX_RECEIVE_SLOTS,
    AudioIn,
    LocalMix,
    SpeakerAudio,
    audio_slots,
    parse_listen,
)
from beam_network_sdk.media.bot.audio_out import Player
from beam_network_sdk.media.bot.capture import wav_bytes
from beam_network_sdk.media.bot.sources import (
    LocationPolicy,
    LocationRefused,
    MediaSource,
    ToneSource,
    is_live_location,
    private_address,
)


class SlotsTest(unittest.TestCase):
    def test_listen_and_slots(self) -> None:
        self.assertEqual(MAX_BOT_AUDIO_SLOTS, 32)
        self.assertEqual(parse_listen(None), "all")
        self.assertEqual(parse_listen(" * "), "all")
        self.assertEqual(parse_listen("ann, bob,"), ["ann", "bob"])
        self.assertEqual(audio_slots("all"), 32)
        self.assertEqual(audio_slots("all", "human"), 32)
        self.assertEqual(audio_slots(["ann", "bob"]), 2)
        self.assertEqual(audio_slots([f"u{i}" for i in range(50)]), 32)

    def test_audio_and_video_share_one_total_of_32(self) -> None:
        self.assertEqual(MAX_RECEIVE_SLOTS, 32)
        self.assertEqual(audio_slots("all", video_slots=3), 29)
        self.assertEqual(audio_slots("all", video_slots=3) + 3, MAX_RECEIVE_SLOTS)
        self.assertEqual(audio_slots([f"u{i}" for i in range(50)], video_slots=3), 29)
        self.assertEqual(audio_slots(["ann", "bob"], video_slots=3), 2)
        self.assertEqual(audio_slots("all", video_slots=-1), 32)
        self.assertEqual(audio_slots("all", video_slots=32), 0)
        self.assertEqual(audio_slots(["ann"], video_slots=40), 0)


class LocalMixTest(unittest.TestCase):
    def test_aligns_speakers_and_releases_after_delay(self) -> None:
        mix = LocalMix(1000, 1, frame_ms=20, delay_ms=40)
        a = (np.full(40, 1000, dtype="<i2")).tobytes()  # 40 ms
        b = (np.full(20, 500, dtype="<i2")).tobytes()  # 20 ms
        mix.add(a, 0)
        mix.add(b, 10)
        self.assertEqual(mix.pop(50), [])  # frame 0 ends at 20 ms, released after 60 ms
        frames = mix.pop(80)
        self.assertEqual([start for start, _ in frames], [0, 20])
        first = np.frombuffer(frames[0][1], dtype="<i2")
        self.assertEqual((int(first[0]), int(first[15])), (1000, 1500))
        second = np.frombuffer(frames[1][1], dtype="<i2")
        self.assertEqual((int(second[5]), int(second[15])), (1500, 1000))
        mix.add(a, 0)  # late audio for released frames is dropped
        self.assertEqual(mix.pop(200)[0][0], 40)


class AudioInTest(unittest.TestCase):
    def test_subscribes_and_stamps_continuously(self) -> None:
        participant = FakeParticipant()
        now = [10.0]
        audio = AudioIn(participant, listen=["ann"], clock=lambda: now[0], mix=True)  # type: ignore[arg-type]
        audio.start()
        self.assertIn("ann", participant.subscribed)
        self.assertEqual(participant.subscribed["ann"].sources, ("microphone", "screen_audio"))
        got: list[SpeakerAudio] = []
        mixed: list[int] = []
        audio.on_audio(got.append)
        audio.on_mix(lambda start, pcm: mixed.append(start))
        pcm = tone(20)
        for step in range(3):
            now[0] = 10.02 + step * 0.021  # jitter
            audio.deliver(SpeakerAudio("ann", "t_1", "microphone", pcm, 16_000, 1, -1))
        self.assertEqual([chunk.at_ms for chunk in got], [0, 20, 40])  # since the AudioIn started
        now[0] = 12.0  # after a gap the clock follows wall time again
        audio.deliver(SpeakerAudio("ann", "t_1", "microphone", pcm, 16_000, 1, -1))
        self.assertEqual(got[-1].at_ms, 1_980)
        self.assertTrue(mixed)

    def test_unpublished_track_state_is_dropped(self) -> None:
        participant = FakeParticipant()
        audio = AudioIn(participant)  # type: ignore[arg-type]
        audio.start()
        ended: list[str] = []
        audio.on_track_end(lambda track_id, at_ms: ended.append(track_id))
        audio.deliver(SpeakerAudio("ann", "t_1", "microphone", tone(20), 16_000, 1, -1))
        participant.emit("track_unpublished", {}, {"track_id": "t_1"})
        participant.emit("track_unpublished", {}, {"track_id": "t_unknown"})
        self.assertEqual(ended, ["t_1"])

    def test_everyone_subscribes_all(self) -> None:
        participant = FakeParticipant()
        AudioIn(participant).start()  # type: ignore[arg-type]
        self.assertIsNotNone(participant.subscribed_all)

    def test_resampler_formats(self) -> None:
        resampler = Resampler(16_000, 1)
        out = resampler.convert(tone(100, rate=48_000) * 1, 48_000, 1)
        out += resampler.flush()
        self.assertAlmostEqual(len(out) / 2, 1600, delta=32)
        stereo = Resampler(48_000, 2).convert(tone(100, rate=24_000), 24_000, 1)
        self.assertEqual(to_float(stereo, 2).shape[1], 2)


class SourcesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "two-seconds.wav")
        with open(self.path, "wb") as handle:
            handle.write(wav_bytes(tone(2000, rate=44_100, level=0.5), 44_100, 1))

    def tearDown(self) -> None:
        self.dir.cleanup()

    def drain(self, source: MediaSource, limit: int = 400) -> int:
        total = 0
        for _ in range(limit):
            frames = source.read(960)
            if frames is None:
                break
            total += len(frames)
            if len(frames) < 960 and source._ended:
                break
        return total

    def wait_buffered(self, source: MediaSource) -> None:
        source.read(0)
        for _ in range(200):
            if source._chunks.qsize() > 5 or source._ended:
                return
            import time

            time.sleep(0.01)

    def test_file_decodes_to_48k_stereo(self) -> None:
        source = MediaSource(self.path)
        self.wait_buffered(source)
        frames = source.read(960)
        assert frames is not None
        self.assertEqual(frames.shape, (960, 2))
        total = 960 + self.drain_until_end(source)
        self.assertAlmostEqual(total, 96_000, delta=1200)
        self.assertAlmostEqual(source.duration_s or 0, 2.0, places=1)
        source.close()

    def drain_until_end(self, source: MediaSource) -> int:
        import time

        total = 0
        for _ in range(2000):
            frames = source.read(960)
            if frames is None:
                return total
            total += (
                int(np.count_nonzero(np.any(frames != 0, axis=1))) if source._ended else len(frames)
            )
            if source._ended and len(frames) < 960:
                return total
            time.sleep(0.0005)
        return total

    def test_seek_and_pause(self) -> None:
        source = MediaSource(self.path, start_s=1.5)
        self.wait_buffered(source)
        self.assertAlmostEqual(self.drain_until_end(source), 24_000, delta=2000)
        source.seek(1.0)
        self.assertAlmostEqual(source.position_s, 1.0)
        source.pause()
        paused = source.read(960)
        assert paused is not None
        self.assertFalse(paused.any())
        self.assertAlmostEqual(source.position_s, 1.0)
        source.resume()
        self.wait_buffered(source)
        self.assertAlmostEqual(self.drain_until_end(source), 48_000, delta=2500)
        source.close()

    def test_missing_file_with_a_start_offset_ends(self) -> None:
        source = MediaSource(os.path.join(self.dir.name, "missing.mp3"), start_s=10)
        ended = False
        for _ in range(200):
            if source.read(960) is None:
                ended = True
                break
            time.sleep(0.005)
        self.assertTrue(ended)
        assert source._thread is not None
        source._thread.join(1.0)
        self.assertFalse(source._thread.is_alive())  # no retry loop
        self.assertIsInstance(source.error, av.error.FileNotFoundError)

    def test_seek_after_the_end_plays_again(self) -> None:
        source = MediaSource(self.path)
        self.wait_buffered(source)
        self.drain_until_end(source)
        self.assertIsNone(source.read(960))  # ended
        source.seek(1.9)
        self.wait_buffered(source)
        self.assertAlmostEqual(self.drain_until_end(source), 4800, delta=1500)
        self.assertIsNone(source.read(960))  # and ends again
        source.close()

    def test_location_policy(self) -> None:
        trusted = MediaSource(self.path)
        self.assertEqual(trusted.kind, "file")
        self.assertEqual(trusted._options["protocol_whitelist"], "file")
        url = MediaSource("https://cdn.example/live/x.m3u8")
        self.assertEqual(
            (url.kind, url.live, url._options["protocol_whitelist"]),
            ("hls", True, "http,https,tcp,tls,crypto,hls"),
        )
        rtmp = MediaSource("rtmps://ingest.example/live")
        self.assertEqual(rtmp._options["protocol_whitelist"], "rtmp,rtmps,tcp,tls")
        with self.assertRaises(LocationRefused):
            MediaSource("concat:a|b")
        with self.assertRaises(LocationRefused):
            MediaSource(self.path, policy=LocationPolicy())  # files need a root
        inside = MediaSource(self.path, policy=LocationPolicy(file_root=self.dir.name))
        self.assertEqual(inside.location, os.path.realpath(self.path))
        self.assertTrue(
            private_address("10.1.2.3")
            and private_address("::1")
            and private_address("::ffff:127.0.0.1")
        )
        self.assertTrue(
            private_address(".".join(map(str, (100, 100, 0, 1))))
            and private_address("169.254.169.254")
        )
        self.assertFalse(private_address("2606:4700::1"))

    def test_missing_file_ends(self) -> None:
        source = MediaSource(os.path.join(self.dir.name, "nothing.mp3"))
        player = Player()
        player.enqueue(source, title="missing")
        for _ in range(300):
            player.read(960)
            if player.idle:
                break
            import time

            time.sleep(0.005)
        self.assertTrue(player.idle)
        self.assertIsInstance(source.error, av.error.FileNotFoundError)

    def test_live_locations_and_tone(self) -> None:
        self.assertTrue(is_live_location("rtmp://ingest.example/live/key"))
        self.assertTrue(is_live_location("https://cdn.example/live/playlist.m3u8?t=1"))
        self.assertFalse(is_live_location("/srv/song.flac"))
        with self.assertRaises(ValueError):
            MediaSource("rtmp://ingest.example/live/key").seek(3)
        tone_source = ToneSource(440, 0.1)
        frames = tone_source.read(10_000)
        assert frames is not None
        self.assertEqual(frames.shape, (4800, 2))
        self.assertIsNone(tone_source.read(960))


if __name__ == "__main__":
    unittest.main()
