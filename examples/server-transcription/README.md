# Transcription bot

Joins a call or stage with a media token and transcribes each speaker (or the identities in
`BEAM_BOT_LISTEN`), on the bot kit (`beam_network_sdk.media.bot`). It announces the
`transcribing` activity (consent badge), prints one JSON line per utterance (identity, name,
`start_ms`/`end_ms` since the bot started listening, text) and, with `BEAM_BOT_DELIVERY_URL`
and the secret `BEAM_BOT_DELIVERY_SECRET`, delivers each final caption (`bot.caption`), the whole
transcript at the end (`bot.transcript`) and a summary (`bot.summary`, when
`BEAM_BOT_SUMMARY=true` and a chat model is configured) as signed events
([protocol](../../docs/media-bots.md)). Your backend can stop it with a signed `leave` command.

```sh
pip install "../../sdks/python[media-bot]"     # Python 3.11+
BEAM_MEDIA_DIRECTORY_URL=https://directory.example \
BEAM_MEDIA_TOKEN=bmt1.… \
BEAM_BOT_STT_URL=https://your-stt.example/v1 \
python transcribe.py
```

Only `kind: "bot"` participants may announce `transcribing`, and the bot does not transcribe
without the badge: it leaves with reason `consent_refused`. Mint the token with `kind: "bot"`,
or let the bot mint it (`BEAM_MEDIA_SIGNING_KEY`). Settings:
[`docs/media-bots.md`](../../docs/media-bots.md). As a Beam action (image of
[server-voice-agent/action](../server-voice-agent/action), command `python3 /action/transcribe.py`)
the transcript is the `transcript` output.
