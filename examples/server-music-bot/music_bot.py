"""Minimal music bot on the bot kit: plays files or URLs (HTTP(S), HLS, RTMP) as a stereo `music`
track (Opus audio application, 128 kbit/s, no DTX), ducks while people speak (active speakers),
and obeys play, pause, resume, skip, volume, status, say (with BEAM_BOT_TTS_URL) and leave from
your backend through the control brick (signed command endpoint, or polling). Commands may open
remote URLs only, plus files below BEAM_MUSIC_DIR when it is set.

    BEAM_MEDIA_DIRECTORY_URL=... BEAM_MEDIA_TOKEN=... \\
    BEAM_MUSIC_URL=https://example.com/song.mp3 \\
    BEAM_BOT_CONTROL_ADDR=127.0.0.1:8443 BEAM_BOT_CONTROL_SECRET=whsec_... python music_bot.py
"""

from __future__ import annotations

import logging
from typing import Any

from beam_network_sdk.media.bot import ai, run
from beam_network_sdk.media.bot.audio_out import AudioOutput, Player, duck_on_active_speakers, profile
from beam_network_sdk.media.bot.control import CommandRouter, register_player, register_say
from beam_network_sdk.media.bot.runtime import Bot, Settings
from beam_network_sdk.media.bot.sources import TRUSTED, LocationPolicy, MediaSource

logger = logging.getLogger("music_bot")


async def main(settings: Settings) -> tuple[dict[str, bytes], dict[str, Any]]:
    if not settings.get("identity"):
        settings.values["identity"] = "music"
    music = profile(
        "music",
        bitrate=int(settings.number("music_bitrate", 128_000)),
        source=settings.get("music_source", "music"),
    )
    # Commands from the backend: public remote URLs (BEAM_BOT_SOURCE_* host rules), and files
    # only below BEAM_MUSIC_DIR.
    policy = LocationPolicy.from_settings(settings, file_root=settings.get("music_dir"))
    # The bot only plays: no receive slots; its token may publish the music source only.
    async with Bot(settings, receive_audio=False, tracks=[music.source]) as bot:
        out = await AudioOutput.open(bot.participant, music)
        player = Player(
            on_change=lambda p: logger.info("player", extra={"current": p.now_playing}),
            volume=settings.number("music_volume", 0.8),
        )
        out.mixer.add(player, name="music", kind="music")
        duck_on_active_speakers(bot.participant, out.mixer)
        initial = settings.get("music_url")
        if initial:  # set by the operator, not by a command
            player.enqueue(MediaSource(initial, policy=TRUSTED), item_id="initial")

        router = CommandRouter()
        register_player(router, player, policy=policy)
        if settings.get("tts_url"):
            tts = ai.text_to_speech(settings)

            async def say(text: str) -> None:
                pcm, rate = await tts.synthesize(text)
                await (await out.say(pcm, sample_rate=rate)).wait()

            register_say(router, say)
        bot.on_stop(out.close)
        modes = await bot.serve_commands(router)
        logger.info("music bot ready", extra={"commands": ",".join(modes) or "none"})
        reason = await bot.wait()
        player.stop()
    return {}, {"stopped": reason, "frames": out.frames_sent}


if __name__ == "__main__":
    run(main)
