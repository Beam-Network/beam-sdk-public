"""turns brick: answer policies, one answer at a time, barge-in, answer length."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import asyncio
import unittest

from beam_network_sdk.media.bot.turns import AnswerPolicy, Turn, TurnTaker, limit_answer


class PolicyTest(unittest.TestCase):
    def test_always(self) -> None:
        self.assertEqual(AnswerPolicy().addressed("ann", " hello "), "hello")
        self.assertIsNone(AnswerPolicy().addressed("ann", "  "))

    def test_name_anywhere(self) -> None:
        policy = AnswerPolicy("name", names=["Beam"])
        self.assertEqual(
            policy.addressed("ann", "what do you think, beam?"), "what do you think, beam?"
        )
        self.assertIsNone(policy.addressed("ann", "the beams are long"))

    def test_addressed_strips_the_name_and_allows_follow_ups(self) -> None:
        now = [100.0]
        policy = AnswerPolicy("addressed", names=["Béa"], follow_up_s=10, clock=lambda: now[0])
        self.assertEqual(policy.addressed("ann", "Hey bea, what time is it?"), "what time is it?")
        self.assertIsNone(policy.addressed("ann", "what time is it, Bea?"))
        policy.answered("ann")
        now[0] += 5
        self.assertEqual(policy.addressed("ann", "and tomorrow?"), "and tomorrow?")
        self.assertIsNone(policy.addressed("bob", "and tomorrow?"))
        now[0] += 10
        self.assertIsNone(policy.addressed("ann", "and next week?"))

    def test_wake_word(self) -> None:
        policy = AnswerPolicy("addressed", wake_words=["ok computer"])
        self.assertEqual(policy.addressed("ann", "OK computer, play jazz"), "play jazz")

    def test_named_modes_need_names(self) -> None:
        with self.assertRaises(ValueError):
            AnswerPolicy("addressed")
        with self.assertRaises(ValueError):
            AnswerPolicy("sometimes")


class LimitTest(unittest.TestCase):
    def test_sentences_and_chars(self) -> None:
        text = "One. Two! Three? Four. Five."
        self.assertEqual(limit_answer(text, max_sentences=2), "One. Two!")
        self.assertEqual(limit_answer(text, max_chars=12), "One. Two!")
        self.assertEqual(limit_answer("a" * 10 + " " + "b" * 10, max_chars=15), "a" * 10)


class TurnTakerTest(unittest.IsolatedAsyncioTestCase):
    async def test_one_answer_at_a_time_and_newest_waits(self) -> None:
        running: list[str] = []
        overlap = []
        gate = asyncio.Event()

        async def answer(turn: Turn) -> None:
            if running:
                overlap.append(turn.text)
            running.append(turn.text)
            await gate.wait()
            running.remove(turn.text)

        taker = TurnTaker(answer, max_pending=1)
        taker.heard("ann", "first")
        await asyncio.sleep(0)
        taker.heard("bob", "second")
        taker.heard("cid", "third")  # replaces "second" (one waiting at most)
        await asyncio.sleep(0.01)
        self.assertEqual(running, ["first"])
        gate.set()
        await taker.idle()
        self.assertEqual(overlap, [])
        self.assertEqual(taker.answered, 2)
        self.assertEqual(taker.dropped, 1)
        await taker.close()

    async def test_barge_in_cancels_while_speaking(self) -> None:
        speaking = [False]
        stopped = []
        finished = []

        async def answer(turn: Turn) -> None:
            await asyncio.sleep(0.01)  # thinking
            speaking[0] = True
            try:
                await asyncio.sleep(5)  # speaking
                finished.append(turn.text)
            finally:
                speaking[0] = False

        taker = TurnTaker(
            answer, is_speaking=lambda: speaking[0], on_barge_in=lambda: stopped.append(1)
        )
        taker.heard("ann", "tell me a story")
        await asyncio.sleep(0)
        self.assertFalse(taker.speech_started("bob"))  # still thinking: not interrupted
        await asyncio.sleep(0.03)
        self.assertTrue(taker.speech_started("bob"))
        await taker.idle()
        self.assertEqual(stopped, [1])
        self.assertEqual(finished, [])
        self.assertEqual(taker.interrupted, 1)
        # The bot keeps working after a barge-in.
        speaking[0] = False
        taker.heard("bob", "short one")
        await asyncio.sleep(0.03)
        self.assertTrue(taker.answering)
        await taker.close()

    async def test_policy_filters_turns(self) -> None:
        answered: list[str] = []

        async def answer(turn: Turn) -> None:
            answered.append(turn.text)

        taker = TurnTaker(answer, policy=AnswerPolicy("addressed", names=["beam"]))
        self.assertFalse(taker.heard("ann", "nice weather"))
        self.assertTrue(taker.heard("ann", "beam, summarise"))
        await asyncio.sleep(0.01)
        await taker.idle()
        self.assertEqual(answered, ["summarise"])
        await taker.close()


if __name__ == "__main__":
    unittest.main()
