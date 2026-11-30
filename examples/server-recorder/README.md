# Recorder

A Go server-side participant that records every track of a call or stage: Opus to Ogg,
VP8 to IVF (SFrame-decrypted in `e2ee` sessions), with `manifest.json` (participants, tracks,
dominant speakers). It is built on the bot kit only (`sdks/go/media/bot`: runtime, capture and
consent bricks) and declares the activity `recording` while it runs, so apps show a consent
badge. It fails closed: nothing is stored before the node accepts `recording`, and a token whose
kind is not `bot` is refused, so the recorder leaves. Files go to a directory, and optionally
to any HTTP PUT target (`BEAM_RECORDER_UPLOAD_URL`, for example a presigned prefix or your
upload service).

```sh
BEAM_MEDIA_DIRECTORY_URL=… BEAM_MEDIA_TOKEN=bmt1.… go run .
```

Settings are listed at the top of `main.go` (the kit's settings are in
`sdks/go/media/bot/runtime.go`). A `subscribe` bot token (`kind: "bot"`) is enough; with the project
signing key (`BEAM_MEDIA_SIGNING_KEY`, `BEAM_MEDIA_PROJECT_ID`, `BEAM_MEDIA_KEY_ID`,
`BEAM_MEDIA_SESSION_ID`) the kit mints its own token with `kind: "bot"` (`BEAM_BOT_KIND`, default
`bot`; `human` only for nodes that predate S63, where no badge exists). It builds without cgo. As a Beam action:
[`action/`](action) (image built from the repository root, output `recording`, a tar.gz).
