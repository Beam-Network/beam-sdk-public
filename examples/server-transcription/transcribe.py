"""Transcription bot on the bot kit: joins a call or stage, transcribes every speaker (or the
listed identities), announces the `transcribing` activity (consent badge; it refuses to run when
the badge is refused, so the token must be `kind: "bot"`), prints one JSON line per utterance
and, with BEAM_BOT_DELIVERY_URL, delivers live captions (`bot.caption`), the final transcript
(`bot.transcript`) and a summary (`bot.summary`, with BEAM_BOT_SUMMARY=true) to your backend as
signed events. As a Beam action it writes the transcript to the `transcript` output.

    BEAM_MEDIA_DIRECTORY_URL=... BEAM_MEDIA_TOKEN=... BEAM_BOT_STT_URL=https://.../v1 python transcribe.py
"""

from __future__ import annotations

import contextlib
import json
import logging
from typing import Any

from beam_network_sdk.media.bot import ai, run
from beam_network_sdk.media.bot.audio_in import AudioIn
from beam_network_sdk.media.bot.consent import LEAVE_CONSENT_REFUSED, Activities
from beam_network_sdk.media.bot.control import CommandRouter
from beam_network_sdk.media.bot.runtime import Bot, Settings
from beam_network_sdk.media.bot.segmentation import Listener, Segmenter, Utterance
from beam_network_sdk.media.bot.text_out import (
    EVENT_SUMMARY,
    EVENT_TRANSCRIPT,
    CaptionEvent,
    Captions,
    Transcript,
    delivery_from_settings,
    summarize,
)
from beam_network_sdk.media.participant import ParticipantError

logger = logging.getLogger("transcription")


async def main(settings: Settings) -> tuple[dict[str, bytes], dict[str, Any]]:
    stt = ai.speech_to_text(settings)
    language = settings.get("language")
    transcript = Transcript()
    delivery = delivery_from_settings(settings)
    captions = Captions(delivery)

    async with Bot(settings) as bot:
        participant = bot.participant
        if delivery is not None:
            delivery.session_id = participant.session_id
        # Fails closed: without the badge the bot leaves (reason consent_refused).
        activities = Activities(participant, on_refused=lambda: bot.stop(LEAVE_CONSENT_REFUSED))
        if not await activities.declare(["transcribing"]):
            return {"transcript": b""}, {"utterances": 0, "stopped": await bot.wait()}
        audio = AudioIn(participant, listen=bot.listen)

        async def heard(utterance: Utterance) -> None:
            text = await stt.transcribe(utterance.pcm, language, utterance.sample_rate)
            if not text:
                return
            entry = transcript.add_utterance(utterance, text, language=language)
            captions.emit(
                CaptionEvent(
                    entry.identity, text, entry.start_ms, entry.end_ms, True, entry.name, entry.participant_id, language
                )
            )
            print(json.dumps(entry.to_dict(), ensure_ascii=False), flush=True)

        listener = Listener(audio, Segmenter(), on_utterance=heard)
        audio.start()
        await bot.serve_commands(CommandRouter())  # leave (and moderation) from your backend
        reason = await bot.wait()
        await listener.drain(audio.now_ms())  # the last words before leaving
        listener.close()
        with contextlib.suppress(ParticipantError):
            await activities.clear()

    summary = None
    if settings.flag("summary") and transcript.entries:
        summary = await summarize(ai.chat_model(settings), transcript)
    if delivery is not None:
        try:
            await delivery.send(EVENT_TRANSCRIPT, {"entries": transcript.to_list()})
            if summary is not None:
                await delivery.send(EVENT_SUMMARY, {"summary": summary})
        except Exception as error:  # noqa: BLE001 - the transcript output is still written
            logger.warning("transcript delivery failed: %s", error)
        await delivery.aclose()
    result: dict[str, Any] = {"utterances": len(transcript), "stopped": reason}
    if summary is not None:
        result["summary"] = summary
    return {"transcript": transcript.to_jsonl().encode()}, result


if __name__ == "__main__":
    run(main)
