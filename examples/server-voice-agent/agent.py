"""AI voice agent on the bot kit: listens to the call, answers with a chat model and speaks the
answer sentence by sentence while the chat streams. Someone who starts talking interrupts it
(barge-in). With BEAM_BOT_ANSWER=addressed it answers only when called by name (BEAM_BOT_NAME
or BEAM_BOT_WAKE_WORDS). It announces the `assisting` and `transcribing` activities and refuses
to run without them (the token must be `kind: "bot"`). Runs on your servers or as a Beam action
(action/), on a GPU Worker with local speech to text (BEAM_BOT_STT=faster-whisper).

    BEAM_MEDIA_DIRECTORY_URL=... BEAM_MEDIA_TOKEN=... BEAM_BOT_STT_URL=... \\
    BEAM_INFERENCE_URL=... BEAM_BOT_LLM_MODEL=... BEAM_BOT_TTS_URL=... python agent.py
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any

from beam_network_sdk.media.bot import ai, run
from beam_network_sdk.media.bot.audio_in import AudioIn
from beam_network_sdk.media.bot.audio_out import VOICE, AudioOutput
from beam_network_sdk.media.bot.consent import LEAVE_CONSENT_REFUSED, Activities
from beam_network_sdk.media.bot.control import CommandRouter, register_say
from beam_network_sdk.media.bot.runtime import Bot, Settings
from beam_network_sdk.media.bot.segmentation import Listener, Segmenter, SegmentEvent, SpeechStarted, Utterance
from beam_network_sdk.media.bot.text_out import Transcript
from beam_network_sdk.media.bot.turns import AnswerPolicy, Turn, TurnTaker
from beam_network_sdk.media.participant import ParticipantError

DEFAULT_PROMPT = (
    "You are a helpful voice assistant taking part in a call. Answer briefly, in one to three spoken "
    "sentences, in the language you are spoken to."
)
MAX_SENTENCES, MAX_CHARS = 4, 600


async def main(settings: Settings) -> tuple[dict[str, bytes], dict[str, Any]]:
    stt, chat, tts = ai.speech_to_text(settings), ai.chat_model(settings), ai.text_to_speech(settings)
    language = settings.get("language")
    prompt = settings.get("prompt", DEFAULT_PROMPT) or DEFAULT_PROMPT
    # ai.call_messages keeps the system message byte-stable (the model server keeps its prompt
    # cache) and names each speaker with a quoted [from "..."] prefix; ai.without_label drops a
    # label the model still echoes, so the bot never speaks a name first. Qwen3 models get their
    # thinking turned off, and any <think> block a model writes is dropped before speech.
    no_think = ai.thinking_model(settings.get("llm_model"))
    history: list[dict[str, Any]] = []
    transcript = Transcript()
    names = settings.items("wake_words") or [name for name in [settings.get("name")] if name]
    policy = AnswerPolicy(settings.get("answer", "always") or "always", names=names)

    async with Bot(settings) as bot:
        participant = bot.participant
        identity = str(participant.self_participant.get("identity", "bot"))
        out = await AudioOutput.open(participant, VOICE)
        audio = AudioIn(participant, listen=bot.listen)
        # Fails closed: without the badge the bot leaves (reason consent_refused).
        activities = Activities(participant, on_refused=lambda: bot.stop(LEAVE_CONSENT_REFUSED))
        if not await activities.declare(["assisting", "transcribing"]):
            await out.close()
            return {"conversation": b""}, {"turns": 0, "stopped": await bot.wait()}

        async def speak(sentences: AsyncIterator[str]) -> str:
            """Speak sentences as they come; a failure or a barge-in cancels the voice input."""
            start, spoken = audio.now_ms(), list[str]()
            async with out.speaking() as source:
                async for sentence in sentences:
                    if len(spoken) >= MAX_SENTENCES or sum(len(part) for part in spoken) + len(sentence) > MAX_CHARS:
                        break
                    spoken.append(sentence)
                    async for chunk in tts.stream(sentence):
                        source.push(chunk, sample_rate=tts.sample_rate)
            text = " ".join(spoken)
            me = participant.self_participant
            transcript.add(
                identity,
                text,
                start,
                audio.now_ms(),
                kind="answer",
                name=me.get("name"),
                participant_id=str(me.get("participant_id", "")),
            )
            return text

        async def one(text: str) -> AsyncIterator[str]:
            yield text

        async def answer(turn: Turn) -> None:
            speaker = turn.participant.get("name") or turn.identity
            history.append({"role": "user", "content": turn.text, "speaker": speaker})
            if len(history) > 80:
                del history[:40]  # a multiple of call_messages' window step: the cached prefix holds
            messages = ai.call_messages(prompt, history, no_think=no_think)
            # A barge-in cancels this answer: the question then stays without an answer.
            answer_text = ai.without_thinking(chat.stream(messages), thinking=no_think)
            reply = await speak(ai.sentences(ai.without_label(answer_text, [speaker, turn.identity])))
            history.append({"role": "assistant", "content": reply})
            print(
                json.dumps({"identity": turn.identity, "heard": turn.text, "answer": reply}, ensure_ascii=False),
                flush=True,
            )

        turns = TurnTaker(answer, policy=policy, is_speaking=lambda: out.talking, on_barge_in=out.interrupt)

        async def heard(utterance: Utterance) -> None:
            text = await stt.transcribe(utterance.pcm, language, utterance.sample_rate)
            if not text:
                return
            transcript.add_utterance(utterance, text)
            turns.heard(utterance.identity, text, utterance.participant)

        def on_event(event: SegmentEvent) -> None:
            if isinstance(event, SpeechStarted):
                turns.speech_started(event.identity)

        listener = Listener(audio, Segmenter(), on_utterance=heard, on_event=on_event)
        audio.start()

        async def say(text: str) -> None:
            turns.interrupt()  # one voice at a time: a commanded line replaces the answer
            out.interrupt()
            await speak(one(text))

        async def stop() -> None:
            listener.close()
            await turns.close()
            with contextlib.suppress(ParticipantError):
                await activities.clear()
            await out.close()

        bot.on_stop(stop)
        router = CommandRouter()
        register_say(router, say)
        await bot.serve_commands(router)
        reason = await bot.wait()
    return {"conversation": transcript.to_jsonl().encode()}, {"turns": turns.answered, "stopped": reason}


if __name__ == "__main__":
    run(main)
