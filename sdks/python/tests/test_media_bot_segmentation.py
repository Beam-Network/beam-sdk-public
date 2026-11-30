"""segmentation brick: utterance cuts, speech-start and partial events, timeline (synthetic audio)."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import asyncio
import unittest

from media_bot_fakes import chunks, quiet, tone

from beam_network_sdk.media.bot.audio_in import SpeakerAudio
from beam_network_sdk.media.bot.segmentation import (
    Listener,
    PartialSpeech,
    Segmenter,
    SpeechStarted,
    Utterance,
)


def feed(segmenter: Segmenter, identity: str, pcm: bytes, start_ms: int = 0) -> list:
    events = []
    at = start_ms
    for chunk in chunks(pcm):
        events += segmenter.feed(identity, chunk, at)
        at += 20
    return events


class SegmenterTest(unittest.TestCase):
    def test_one_utterance_with_times_and_preroll(self) -> None:
        segmenter = Segmenter(silence_ms=300)
        events = feed(segmenter, "ann", quiet(400) + tone(1000) + quiet(500))
        starts = [e for e in events if isinstance(e, SpeechStarted)]
        cuts = [e for e in events if isinstance(e, Utterance)]
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(cuts), 1)
        # Speech starts at 400 ms; 200 ms of pre-roll are kept before it.
        self.assertEqual(starts[0].at_ms, 200)
        self.assertEqual(cuts[0].start_ms, 200)
        # The cut happens after 300 ms of silence following the end of speech at 1,400 ms.
        self.assertEqual(cuts[0].end_ms, 1700)
        self.assertEqual(len(cuts[0].pcm), (200 + 1000 + 300) * 16 * 2)
        self.assertEqual(segmenter.timeline.segments[0].start_ms, 200)
        self.assertEqual(segmenter.timeline.segments[0].end_ms, 1700)
        self.assertEqual(segmenter.speaking, set())

    def test_short_noise_is_dropped(self) -> None:
        segmenter = Segmenter(silence_ms=300, min_ms=300)
        events = feed(segmenter, "ann", tone(100) + quiet(600))
        self.assertEqual([e for e in events if isinstance(e, Utterance)], [])

    def test_long_speech_is_cut_at_max(self) -> None:
        segmenter = Segmenter(silence_ms=300, max_ms=2000)
        events = feed(segmenter, "ann", tone(5000) + quiet(400))
        cuts = [e for e in events if isinstance(e, Utterance)]
        self.assertGreaterEqual(len(cuts), 2)
        self.assertTrue(all(cut.duration_ms <= 2100 for cut in cuts))

    def test_partial_speech_events(self) -> None:
        segmenter = Segmenter(silence_ms=300, partial_every_ms=500)
        events = feed(segmenter, "ann", tone(1600) + quiet(400))
        partials = [e for e in events if isinstance(e, PartialSpeech)]
        self.assertEqual(len(partials), 3)
        self.assertTrue(
            all(len(b.pcm) > len(a.pcm) for a, b in zip(partials, partials[1:], strict=False))
        )

    def test_two_speakers_timeline(self) -> None:
        segmenter = Segmenter(silence_ms=200)
        feed(segmenter, "ann", tone(600) + quiet(300), 0)
        feed(segmenter, "bob", quiet(300) + tone(600) + quiet(300), 0)
        self.assertEqual(segmenter.timeline.speakers_at(400), ["ann", "bob"])
        talk = segmenter.timeline.talk_time_ms(2000)
        self.assertEqual(set(talk), {"ann", "bob"})

    def test_two_tracks_of_one_person_are_cut_separately(self) -> None:
        segmenter = Segmenter(silence_ms=200)
        events = []
        at = 0
        # The microphone speaks, then stops; the screen audio plays all along.
        for mic, screen in zip(chunks(tone(600) + quiet(400)), chunks(tone(1000)), strict=True):
            events += segmenter.feed("ann", mic, at, None, "t_mic")
            events += segmenter.feed("ann", screen, at, None, "t_screen")
            at += 20
        cuts = [event for event in events if isinstance(event, Utterance)]
        self.assertEqual(len(cuts), 1)  # the microphone's utterance only
        self.assertEqual(cuts[0].identity, "ann")
        self.assertEqual(segmenter.speaking, {"ann"})  # the screen audio still speaks
        flushed = segmenter.flush("t_screen", at)
        self.assertEqual([event.identity for event in flushed], ["ann"])
        self.assertEqual(segmenter.speaking, set())

    def test_flush_ends_speech_in_progress(self) -> None:
        segmenter = Segmenter(silence_ms=700)
        feed(segmenter, "ann", tone(800))
        events = segmenter.flush(None, 800)
        self.assertEqual(len(events), 1)
        self.assertIsInstance(events[0], Utterance)


class StoppedSenderTest(unittest.TestCase):
    """An utterance ends once nothing arrived for ``silence_ms``."""

    def test_no_frames_for_the_hang_time_ends_the_utterance(self) -> None:
        segmenter = Segmenter(silence_ms=700)
        feed(segmenter, "ann", tone(1000))  # then nothing: no silent frame ever comes
        self.assertEqual(segmenter.speaking, {"ann"})
        self.assertEqual(segmenter.tick(1000 + 600), [])  # within the hang time: still open
        events = segmenter.tick(1000 + 700)
        self.assertEqual(len(events), 1)
        cut = events[0]
        self.assertIsInstance(cut, Utterance)
        assert isinstance(cut, Utterance)
        self.assertEqual((cut.identity, cut.start_ms, cut.end_ms), ("ann", 0, 1000))
        self.assertEqual(len(cut.pcm), 1000 * 16 * 2)
        self.assertEqual(segmenter.speaking, set())
        self.assertEqual(segmenter.timeline.segments[0].end_ms, 1000)
        self.assertEqual(segmenter.tick(5000), [])  # ended once

    def test_arrival_clock_is_used_when_given(self) -> None:
        segmenter = Segmenter(silence_ms=700)
        at = 0
        for chunk in chunks(tone(600)):
            # Stream stamps lag the arrival clock by 150 ms (jitter, a continuous stream clock).
            segmenter.feed("ann", chunk, at, None, "t_ann", arrived_ms=at + 20 + 150)
            at += 20
        self.assertEqual(segmenter.tick(600 + 150 + 650), [])
        self.assertEqual(len(segmenter.tick(600 + 150 + 700)), 1)

    def test_dtx_comfort_noise_frames_do_not_keep_the_utterance_open(self) -> None:
        # With DTX a browser sends a comfort-noise frame about every 420 ms during silence;
        # AudioIn stamps each such frame at its arrival (a gap > 200 ms).
        def dtx_after_speech(tick: bool) -> list:
            segmenter = Segmenter(silence_ms=700)
            events = feed(segmenter, "ann", tone(1000))
            at = 1000
            while at < 12_000 and not any(isinstance(e, Utterance) for e in events):
                for step in range(4):  # ticks every 100 ms between frames
                    if tick:
                        events += segmenter.tick(at + step * 100)
                at += 420
                events += segmenter.feed("ann", quiet(20), at, arrived_ms=at + 20)
            return [e for e in events if isinstance(e, Utterance)]

        # The ticks end it 700 ms after the last speech, at the end of the speech.
        cuts = dtx_after_speech(tick=True)
        self.assertEqual([(c.start_ms, c.end_ms) for c in cuts], [(0, 1000)])
        # Without ticks the gaps count as quiet: it ends on the second comfort-noise frame.
        cuts = dtx_after_speech(tick=False)
        self.assertEqual(len(cuts), 1)
        self.assertLessEqual(cuts[0].end_ms, 1000 + 2 * 420 + 20)
        self.assertGreaterEqual(len(cuts[0].pcm), 1000 * 16 * 2)

    def test_a_short_blip_ended_by_tick_closes_the_timeline(self) -> None:
        segmenter = Segmenter(silence_ms=700, min_ms=300)
        feed(segmenter, "ann", tone(100))
        self.assertEqual(segmenter.tick(900), [])  # too short to keep
        self.assertEqual(segmenter.speaking, set())
        self.assertFalse(segmenter.timeline.is_open("ann"))
        self.assertEqual(segmenter.timeline.segments[0].end_ms, 100)
        self.assertEqual(segmenter.timeline.speakers_at(500), [])

    def test_steady_frames_are_not_cut_by_ticks(self) -> None:
        segmenter = Segmenter(silence_ms=700)
        at = 0
        for chunk in chunks(tone(3000)):
            segmenter.feed("ann", chunk, at)
            at += 20
            self.assertEqual(segmenter.tick(at), [])
        self.assertEqual(segmenter.speaking, {"ann"})


class AudioInTrackEndTest(unittest.TestCase):
    def test_muted_or_detached_track_ends_its_utterance(self) -> None:
        from media_bot_fakes import FakeParticipant

        from beam_network_sdk.media.bot.audio_in import AudioIn

        participant = FakeParticipant()
        now = [0.0]
        audio = AudioIn(participant, clock=lambda: now[0])  # type: ignore[arg-type]
        audio.start()
        ended: list[str] = []
        audio.on_track_end(lambda track_id, _at: ended.append(track_id))
        track = {"track_id": "t_ann", "kind": "audio", "source": "microphone"}
        for track_id in ("t_ann", "t_bob"):
            audio.deliver(SpeakerAudio("ann", track_id, "microphone", tone(20), 16_000, 1, -1))
        participant.emit("track_muted", {"identity": "ann"}, track, False)  # unmuted: nothing
        self.assertEqual(ended, [])
        participant.emit("track_muted", {"identity": "ann"}, track, True)
        self.assertEqual(ended, ["t_ann"])
        participant.emit(
            "track_state", {"identity": "bob"}, {"track_id": "t_bob", "state": "detached"}
        )
        self.assertEqual(ended, ["t_ann", "t_bob"])


class ListenerTest(unittest.IsolatedAsyncioTestCase):
    async def test_listener_ends_speech_of_a_sender_that_stopped(self) -> None:
        handlers = []
        now = [0]

        class Audio:
            def on_audio(self, handler):  # noqa: ANN001, ANN202
                handlers.append(handler)

            def now_ms(self) -> int:
                return now[0]

        heard: list[tuple[str, int]] = []

        async def on_utterance(utterance: Utterance) -> None:
            heard.append((utterance.identity, utterance.end_ms))

        listener = Listener(
            Audio(), Segmenter(silence_ms=700), on_utterance=on_utterance, tick_ms=10
        )
        for chunk in chunks(tone(1000)):
            handlers[0](SpeakerAudio("ann", "t_ann", "microphone", chunk, 16_000, 1, now[0]))
            now[0] += 20
        await asyncio.sleep(0.05)
        self.assertEqual(heard, [])  # nothing arrived for 0 ms of stream time yet
        now[0] += 700  # the publisher went quiet without sending silence
        for _ in range(50):
            if heard:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(heard, [("ann", 1000)])
        listener.close()


    async def test_utterances_in_order_and_events_at_once(self) -> None:
        handlers = []

        class Audio:
            def on_audio(self, handler):  # noqa: ANN001, ANN202
                handlers.append(handler)

        heard: list[str] = []
        started: list[str] = []

        async def on_utterance(utterance: Utterance) -> None:
            await asyncio.sleep(0.01)
            heard.append(utterance.identity)

        def on_event(event: object) -> None:
            if isinstance(event, SpeechStarted):
                started.append(event.identity)

        listener = Listener(
            Audio(), Segmenter(silence_ms=200), on_utterance=on_utterance, on_event=on_event
        )
        at = 0
        for identity in ("ann", "bob"):
            for chunk in chunks(tone(500) + quiet(300)):
                handlers[0](
                    SpeakerAudio(identity, f"t_{identity}", "microphone", chunk, 16_000, 1, at + 1)
                )
                at += 20
        self.assertEqual(started, ["ann", "bob"])
        await listener.drain(at)
        self.assertEqual(heard, ["ann", "bob"])
        listener.close()


if __name__ == "__main__":
    unittest.main()
