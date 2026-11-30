# Live translation bot

Transcribes each speaker, translates into `BEAM_BOT_TARGET_LANGUAGE` with a chat model (the Beam
Inference API by default) and speaks the translations one after the other on its own audio track,
so listeners can follow in their language. Built on the bot kit (`beam_network_sdk.media.bot`);
it announces the `transcribing` and `translating` activities and leaves (reason
`consent_refused`) when the token is not `kind: "bot"`.

```sh
pip install "../../sdks/python[media-bot]"     # Python 3.11+
BEAM_MEDIA_DIRECTORY_URL=… BEAM_MEDIA_TOKEN=bmt1.… BEAM_BOT_TARGET_LANGUAGE=French \
BEAM_BOT_STT_URL=… BEAM_INFERENCE_URL=… BEAM_BOT_LLM_MODEL=… BEAM_BOT_TTS_URL=… \
python translate.py
```

The token needs the `publish` role (the bot speaks). Settings:
[`docs/media-bots.md`](../../docs/media-bots.md). As a Beam action: image of
[server-voice-agent/action](../server-voice-agent/action), command `python3 /action/translate.py`.
