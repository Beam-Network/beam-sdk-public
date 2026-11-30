# Voice agent

An AI participant of a call, built on the bot kit (`beam_network_sdk.media.bot`): it transcribes
what people say (`audio_in`, `segmentation`, `ai`), decides whether to answer (`turns`: always,
when its name is said, or only when addressed), answers with a chat model (the Beam Inference API
by default), streamed sentence by sentence into text to speech (`audio_out`). Someone who
starts speaking while it talks interrupts it (barge-in). It announces the `assisting` and
`transcribing` activities (`consent`), so apps can show a badge, and obeys `say` and `leave`
from your backend (`control`, [protocol](../../docs/media-bots.md)).

```sh
pip install "../../sdks/python[media-bot]"           # Python 3.11+; [media-bot-whisper] for local speech to text
BEAM_MEDIA_DIRECTORY_URL=… BEAM_MEDIA_TOKEN=bmt1.… \
BEAM_BOT_STT_URL=… BEAM_INFERENCE_URL=… BEAM_BOT_LLM_MODEL=… BEAM_BOT_TTS_URL=… \
BEAM_BOT_ANSWER=addressed BEAM_BOT_NAME=Beam \
python agent.py
```

The token needs the `publish` role and `kind: "bot"`: without it the SFU refuses the
`transcribing` badge and the agent leaves (reason `consent_refused`); let the kit mint the token
(`BEAM_MEDIA_SIGNING_KEY`) or mint it with `kind: "bot"` on your backend. In an `e2ee` session with
`key_provider: "customer"`, set `BEAM_MEDIA_KEY_URL` (your backend's key URL). All settings:
[`docs/media-bots.md`](../../docs/media-bots.md).

## As a Beam action

[`action/`](action) holds the image (`Containerfile`, built from the repository root) and the
manifest (`beam-action.json`). The image builds FFmpeg from source as LGPL (no libx264/libx265,
libopus and libvpx only) and PyAV against it, so it carries no GPL library; the build fails if a
GPL encoder shows up. The image is not published from this repository. On a GPU Worker, build with an NVIDIA CUDA base and the
`media-bot-whisper` extra (see the Containerfile) and set `stt: faster-whisper`, `sttDevice: cuda`:
speech to text then runs next to the session. The conversation (what was heard and answered, one
JSON line each) is the `conversation` output. Before registering the action, publish the image
built from this Containerfile and pin `oci_image` by digest. The image also holds the
transcription, live translation and music bots.
