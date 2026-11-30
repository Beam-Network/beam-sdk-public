"""Live translation bot on the bot kit: transcribes each speaker, translates into
BEAM_BOT_TARGET_LANGUAGE with a chat model and speaks the translations one after the other on its
own audio track, so listeners can follow in their language. Announces the `transcribing` and
`translating` activities (it refuses to run when the badge is refused: the token must be
`kind: "bot"`) and prints (and outputs) one JSON line per translated utterance.

    BEAM_MEDIA_DIRECTORY_URL=... BEAM_MEDIA_TOKEN=... BEAM_BOT_TARGET_LANGUAGE=French \\
    BEAM_BOT_STT_URL=... BEAM_INFERENCE_URL=... BEAM_BOT_LLM_MODEL=... BEAM_BOT_TTS_URL=... python translate.py
"""

from __future__ import annotations

import contextlib
import json
from typing import Any

from beam_network_sdk.media.bot import ai, run
from beam_network_sdk.media.bot.audio_in import AudioIn
from beam_network_sdk.media.bot.audio_out import VOICE, AudioOutput, PcmSource, Player
from beam_network_sdk.media.bot.consent import LEAVE_CONSENT_REFUSED, Activities
from beam_network_sdk.media.bot.control import CommandRouter
from beam_network_sdk.media.bot.runtime import Bot, Settings
from beam_network_sdk.media.bot.segmentation import Listener, Segmenter, Utterance
from beam_network_sdk.media.bot.text_out import Transcript
from beam_network_sdk.media.participant import ParticipantError


async def main(settings: Settings) -> tuple[dict[str, bytes], dict[str, Any]]:
    stt, chat, tts = ai.speech_to_text(settings), ai.chat_model(settings), ai.text_to_speech(settings)
    target = settings.require("target_language")
    language = settings.get("language")
    transcript = Transcript()

    async with Bot(settings) as bot:
        participant = bot.participant
        out = await AudioOutput.open(participant, VOICE)
        voice = Player()  # translations play in order, never on top of each other
        out.mixer.add(voice, name="translations", kind="voice")
        # Fails closed: without the badge the bot leaves (reason consent_refused).
        activities = Activities(participant, on_refused=lambda: bot.stop(LEAVE_CONSENT_REFUSED))
        if not await activities.declare(["transcribing", "translating"]):
            await out.close()
            return {"translations": b""}, {"utterances": 0, "stopped": await bot.wait()}
        audio = AudioIn(participant, listen=bot.listen)

        async def heard(utterance: Utterance) -> None:
            text = await stt.transcribe(utterance.pcm, language, utterance.sample_rate)
            if not text:
                return
            reply = await chat.complete(
                [
                    {
                        "role": "system",
                        "content": f"Translate the user's words into {target}. Answer with the translation only.",
                    },
                    {"role": "user", "content": text},
                ]
            )
            pcm, rate = await tts.synthesize(reply.text)
            speech = PcmSource()
            speech.push(pcm, sample_rate=rate)
            speech.end()
            voice.enqueue(speech, title=utterance.identity)
            entry = transcript.add_utterance(utterance, text, language=language, translation=reply.text)
            print(json.dumps(entry.to_dict(), ensure_ascii=False), flush=True)

        listener = Listener(audio, Segmenter(), on_utterance=heard)
        audio.start()

        async def stop() -> None:
            listener.close()
            with contextlib.suppress(ParticipantError):
                await activities.clear()
            await out.close()

        bot.on_stop(stop)
        await bot.serve_commands(CommandRouter())
        reason = await bot.wait()
    return {"translations": transcript.to_jsonl().encode()}, {"utterances": len(transcript), "stopped": reason}


if __name__ == "__main__":
    run(main)
