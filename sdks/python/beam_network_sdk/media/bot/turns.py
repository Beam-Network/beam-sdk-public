"""turns: who the bot answers and when.

- ``AnswerPolicy``: ``always`` (every utterance), ``name`` (the bot's name or a wake word
  anywhere in the sentence) or ``addressed`` (the sentence starts with it, "hey" or "ok"
  allowed first; the same speaker may follow up without it for ``follow_up_s``).
- ``TurnTaker``: one answer at a time, at most ``max_pending`` questions waiting (the oldest is
  dropped), barge-in (someone starts speaking while the bot talks: the answer is cancelled and
  its audio stopped), and a bound on the answer (``limit_answer``).

    turns = TurnTaker(answer, policy=AnswerPolicy("addressed", names=["Beam"]),
                      is_speaking=lambda: out.talking, on_barge_in=out.interrupt)
    turns.heard(identity, text)      # after speech to text
    turns.speech_started(identity)   # from segmentation's SpeechStarted
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import time
import unicodedata
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger("beam_network_sdk.media.bot.turns")

__all__ = ["AnswerPolicy", "Turn", "TurnTaker", "limit_answer"]

MODES = ("always", "name", "addressed")
_LEADERS = ("hey", "ok", "okay", "hi", "hello", "dis", "salut")


def _fold(text: str) -> str:
    """Lowercase without accents, for matching names in transcripts."""
    return _fold_with_positions(text)[0]


def _fold_with_positions(text: str) -> tuple[str, list[int]]:
    """The folded text and, for each of its characters, the index of the original character it
    comes from (folding changes lengths: ``ß`` -> ``ss``, ``é`` -> ``e`` + accent)."""
    folded: list[str] = []
    positions: list[int] = []
    for index, original in enumerate(text):
        for char in unicodedata.normalize("NFKD", original.casefold()):
            if not unicodedata.combining(char):
                folded.append(char)
                positions.append(index)
    return "".join(folded), positions


@dataclass
class AnswerPolicy:
    mode: str = "always"
    names: Sequence[str] = ()
    wake_words: Sequence[str] = ()
    follow_up_s: float = 20.0
    clock: Callable[[], float] = time.monotonic
    _last_answered: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.mode not in MODES:
            raise ValueError(f"answer mode is one of {MODES}")
        if self.mode != "always" and not (self.names or self.wake_words):
            raise ValueError(f"answer mode {self.mode!r} needs names or wake words")

    @property
    def _triggers(self) -> list[str]:
        return [_fold(word) for word in (*self.names, *self.wake_words) if word.strip()]

    def addressed(self, identity: str, text: str) -> str | None:
        """The question to answer (the text, without a leading name or wake word), or None."""
        text = text.strip()
        if not text:
            return None
        if self.mode == "always":
            return text
        folded, positions = _fold_with_positions(text)
        for trigger in self._triggers:
            pattern = rf"(?<!\w){re.escape(trigger)}(?!\w)"
            if self.mode == "name" and re.search(pattern, folded):
                return text
            leaders = "|".join(_LEADERS)
            match = re.match(rf"^\W*(?:(?:{leaders})\W+)?{re.escape(trigger)}(?!\w)\W*", folded)
            if match:
                # Map the end of the match back onto the original text.
                end = positions[match.end()] if match.end() < len(positions) else len(text)
                rest = text[end:].strip()
                return rest or text
        last = self._last_answered.get(identity)
        if (
            self.mode == "addressed"
            and last is not None
            and self.clock() - last <= self.follow_up_s
        ):
            return text
        return None

    def answered(self, identity: str) -> None:
        self._last_answered[identity] = self.clock()


_SENTENCE = re.compile(r"[^.!?。！？]+[.!?。！？]*")


def limit_answer(text: str, *, max_chars: int = 600, max_sentences: int = 4) -> str:
    """Cut an answer to ``max_sentences`` sentences and ``max_chars`` characters, at a sentence
    boundary when one fits (else at a word boundary)."""
    parts = [part.strip() for part in _SENTENCE.findall(text.strip()) if part.strip()]
    kept: list[str] = []
    for part in parts[:max_sentences]:
        if len(" ".join([*kept, part])) > max_chars:
            break
        kept.append(part)
    if kept:
        return " ".join(kept)
    cut = text.strip()[:max_chars]
    if len(text.strip()) > max_chars and " " in cut:
        cut = cut.rsplit(" ", 1)[0]
    return cut


@dataclass
class Turn:
    """A question the bot answers."""

    identity: str
    text: str
    participant: dict[str, Any] = field(default_factory=dict)
    heard_at: float = 0.0


Answer = Callable[[Turn], Awaitable[Any]]


class TurnTaker:
    """Answers accepted turns one at a time with ``answer(turn)``.

    Barge-in: ``speech_started`` while ``is_speaking()`` is true cancels the running answer and
    calls ``on_barge_in`` (stop the audio). With ``barge_in_thinking`` it also cancels an answer
    still being prepared (before it speaks)."""

    def __init__(
        self,
        answer: Answer,
        *,
        policy: AnswerPolicy | None = None,
        is_speaking: Callable[[], bool] = lambda: False,
        on_barge_in: Callable[[], Any] | None = None,
        barge_in: bool = True,
        barge_in_thinking: bool = False,
        max_pending: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._answer = answer
        self.policy = policy or AnswerPolicy()
        self._is_speaking = is_speaking
        self._on_barge_in = on_barge_in
        self.barge_in, self.barge_in_thinking = barge_in, barge_in_thinking
        self._pending: deque[Turn] = deque(maxlen=max(1, max_pending))
        self._wake = asyncio.Event()
        self._current: asyncio.Task[Any] | None = None
        # The answer cancelled by a barge-in (its CancelledError must not stop the worker).
        self._barged: asyncio.Task[Any] | None = None
        self._clock = clock
        self.answered = 0
        self.interrupted = 0
        self.dropped = 0
        self._worker = asyncio.ensure_future(self._run())

    @property
    def answering(self) -> bool:
        return self._current is not None and not self._current.done()

    def heard(self, identity: str, text: str, participant: dict[str, Any] | None = None) -> bool:
        """A transcribed utterance; returns whether it was accepted as a turn."""
        question = self.policy.addressed(identity, text)
        if question is None:
            return False
        if len(self._pending) == self._pending.maxlen:
            self.dropped += 1
        self._pending.append(Turn(identity, question, participant or {}, self._clock()))
        self._wake.set()
        return True

    def speech_started(self, identity: str) -> bool:
        """Someone started speaking; returns whether it interrupted the bot."""
        if not self.barge_in or not self.answering:
            return False
        if not (self._is_speaking() or self.barge_in_thinking):
            return False
        self.interrupted += 1
        if self._current is not None:
            self._barged = self._current
            self._current.cancel()
        if self._on_barge_in is not None:
            try:
                self._on_barge_in()
            except Exception:  # noqa: BLE001
                logger.exception("barge-in handler failed")
        return True

    def interrupt(self) -> bool:
        """Cancel the running answer (for example to speak a commanded line instead); the
        worker goes on with the next turn."""
        if not self.answering or self._current is None:
            return False
        self._barged = self._current
        self._current.cancel()
        return True

    async def _run(self) -> None:
        while True:
            await self._wake.wait()
            self._wake.clear()
            while self._pending:
                turn = self._pending.popleft()
                self._current = asyncio.ensure_future(self._answer(turn))
                try:
                    await self._current
                    self.answered += 1
                    self.policy.answered(turn.identity)
                except asyncio.CancelledError:
                    if self._barged is None or self._barged is not self._current:
                        raise  # the worker itself is cancelled (close)
                except Exception:  # noqa: BLE001 - one failed answer must not stop the bot
                    logger.exception("answer to %s failed", turn.identity)
                finally:
                    self._current = self._barged = None

    async def idle(self) -> None:
        """Wait until no answer runs and none is waiting."""
        while self.answering or self._pending:
            await asyncio.sleep(0.01)

    async def close(self) -> None:
        if self._current is not None:
            self._current.cancel()
        self._worker.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._worker
