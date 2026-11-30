# Music bot (Go)

A minimal music bot on the bot kit (`sdks/go/media/bot`): it publishes one `music` track (S64:
stereo, Opus application audio at 96–128 kbit/s, no DTX), plays files or URLs (HTTP, HLS, RTMP)
decoded by an ffmpeg subprocess, lowers the music while people speak, and takes commands from
your backend through the control brick.

```sh
BEAM_MEDIA_DIRECTORY_URL=… BEAM_MEDIA_TOKEN=bmt1.… \
BEAM_BOT_CONTROL_ADDR=127.0.0.1:8443 BEAM_BOT_CONTROL_SECRET=whsec_… \
BEAM_MUSIC_URL=https://example.com/song.mp3 go run .
```

It needs cgo with libopus (`brew install opus`, `apt install libopus-dev`), ffmpeg on the
`PATH` (or `BEAM_BOT_FFMPEG`) and a `publish` token; with the signing key the kit mints it with
`kind: "bot"` (`BEAM_BOT_KIND`). ffmpeg runs as a separate program: pick a
build whose licence suits you (LGPL builds exist); nothing links against it.

## Commands

Your backend POSTs `{"id": "cmd_…", "command": "<name>", "args": {…}}` to `/commands`, signed
like Media API webhooks (Standard Webhooks headers `webhook-id` = the body id,
`webhook-timestamp`, `webhook-signature` with the `whsec_` secret). Behind NAT, set
`BEAM_BOT_CONTROL_POLL_URL` instead: the bot POSTs signed polls and runs the commands of the
signed answer.

| Command | Arguments |
| --- | --- |
| `play` | `{"url": "https://…/a.mp3" \| "https://…/live.m3u8" \| "rtmp://…", "title"?, "now"?, "seek_seconds"?}` or `{"file": "<below BEAM_MUSIC_DIR>"}` |
| `pause` / `resume` | `{}` (`pause {"paused": false}` resumes) |
| `skip` | `{}` |
| `volume` | `{"volume": 0–2}` |
| `status` | `{}` |
| `say` | `{"text"}` (with `BEAM_BOT_TTS_URL`) |
| `leave` | `{}` |

Every answer is `{"id", "ok", "result" | "error": {"code", "message"}}`; a repeated id gets
the first answer.
