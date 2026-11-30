"""Beam media bot kit (``pip install "beam-network-sdk[media-bot]"``).

A bot is a server-side participant (spec D14): the same token, SFU, SFrame keys and event
channel as a browser. The kit assembles any bot from eleven bricks, one module each, with the
same names in the Go kit (``sdks/go/media/bot``):

| Brick | What it gives |
| --- | --- |
| ``runtime`` | settings and secrets, token source, key provider, ``Bot`` lifecycle, health, logs, Beam action adapter |
| ``audio_in`` | per-speaker PCM with participant info, ``listen``, slot sizing (D-B4), resampling, local mix |
| ``segmentation`` | voice activity, utterances, speaker timeline, speech-start and partial events |
| ``audio_out`` | ``voice`` and ``music`` profiles (D-B2), Opus encoder, mixer, ducking, player, barge-in |
| ``sources`` | file, HTTP(S), HLS and RTMP decoded to PCM (FFmpeg through PyAV), seek, pause |
| ``ai`` | streaming OpenAI-compatible speech to text, chat (with tools) and text to speech |
| ``turns`` | who to answer, one answer at a time, barge-in, answer length |
| ``text_out`` | transcript, live captions, summary, signed delivery to the customer |
| ``control`` | signed command endpoint and polling (D-B5), command router, mute and kick |
| ``capture`` | rolling buffers, WAV/Ogg/IVF writers, upload to a PUT URL |
| ``consent`` | activities (D-B3) and ``kind: "bot"`` tokens (D-B1) |

Examples: ``examples/server-voice-agent``, ``server-transcription``,
``server-live-translation`` and ``server-music-bot`` in the SDK repository; the wire
protocol (commands, polling, delivery events, settings) is in ``docs/media-bots.md``.

Licence note: the extra installs aiortc and PyAV; PyAV's binary wheels bundle an FFmpeg built
with GPL libraries (libx264, libx265). To avoid GPL code, build PyAV from source against an
LGPL FFmpeg with libopus and libvpx (``examples/server-voice-agent/action/Containerfile``).
"""

from beam_network_sdk.media.bot import (
    ai,
    audio_in,
    audio_out,
    capture,
    consent,
    control,
    runtime,
    segmentation,
    sources,
    text_out,
    turns,
)
from beam_network_sdk.media.bot.audio_in import MAX_BOT_AUDIO_SLOTS, AudioIn, audio_slots
from beam_network_sdk.media.bot.audio_out import (
    MUSIC,
    VOICE,
    AudioOutput,
    Mixer,
    Player,
    duck_on_active_speakers,
)
from beam_network_sdk.media.bot.capture import Capture, RollingBuffer
from beam_network_sdk.media.bot.consent import BOT_KIND, Activities
from beam_network_sdk.media.bot.control import Command, CommandRouter
from beam_network_sdk.media.bot.runtime import Bot, Settings, run
from beam_network_sdk.media.bot.segmentation import Listener, Segmenter, Utterance
from beam_network_sdk.media.bot.sources import MediaSource
from beam_network_sdk.media.bot.text_out import Captions, Delivery, Transcript
from beam_network_sdk.media.bot.turns import AnswerPolicy, TurnTaker

BRICKS = (
    "runtime",
    "audio_in",
    "segmentation",
    "audio_out",
    "sources",
    "ai",
    "turns",
    "text_out",
    "control",
    "capture",
    "consent",
)

__all__ = [
    "BOT_KIND",
    "BRICKS",
    "MAX_BOT_AUDIO_SLOTS",
    "MUSIC",
    "VOICE",
    "Activities",
    "AnswerPolicy",
    "AudioIn",
    "AudioOutput",
    "Bot",
    "Capture",
    "Captions",
    "Command",
    "Delivery",
    "CommandRouter",
    "Listener",
    "MediaSource",
    "Mixer",
    "Player",
    "RollingBuffer",
    "Segmenter",
    "Settings",
    "Transcript",
    "TurnTaker",
    "Utterance",
    "ai",
    "audio_in",
    "audio_out",
    "audio_slots",
    "capture",
    "consent",
    "control",
    "duck_on_active_speakers",
    "run",
    "runtime",
    "segmentation",
    "sources",
    "text_out",
    "turns",
]
