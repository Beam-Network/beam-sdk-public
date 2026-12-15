# Music bot

A minimal music bot on the bot kit (`beam_network_sdk.media.bot`): it plays files or URLs
(HTTP(S), HLS, RTMP, through FFmpeg) as a `music` track: stereo, Opus `audio` application at
128 kbit/s (`BEAM_MUSIC_BITRATE`, 96000–128000), no DTX. The SFU never counts music as an
active speaker. The music ducks while people speak (from the SFU's active speakers) and the bot
obeys commands from your backend. It is the Python twin of
[`server-music-bot-go`](../server-music-bot-go) and speaks the same protocol
([`docs/media-bots.md`](../../docs/media-bots.md)).

```sh
pip install "../../sdks/python[media-bot]"     # Python 3.11+
BEAM_MEDIA_DIRECTORY_URL=… BEAM_MEDIA_TOKEN=bmt1.… \
BEAM_MUSIC_URL=https://example.com/song.mp3 \
BEAM_BOT_CONTROL_ADDR=127.0.0.1:8443 BEAM_BOT_CONTROL_SECRET=whsec_… \
python music_bot.py
```

The token needs the `publish` role and, when it lists `tracks`, the `music` source. It asks no
receive slots. Towards an SFU that does not know the `music` source yet, set
`BEAM_MUSIC_SOURCE=custom` (the audio stays stereo; the SFU's SDP then decides whether
receivers play it in stereo). Settings: `BEAM_MUSIC_URL` (a first item, set by the operator),
`BEAM_MUSIC_DIR` (the folder `play {"file"}` may read; default none), `BEAM_MUSIC_VOLUME`
(0–2, default 0.8), `BEAM_MUSIC_BITRATE`, and the kit's settings.

## Commands

Your backend POSTs `{"id": "cmd_…", "command": "<name>", "args": {…}}` to `/commands`, signed
like Media API webhooks (Standard Webhooks headers, `webhook-id` = the body id) with
`BEAM_BOT_CONTROL_SECRET`. Behind NAT, set `BEAM_BOT_CONTROL_POLL_URL` instead. Put TLS in front
of the endpoint, or set `BEAM_BOT_CONTROL_TLS_CERT`/`BEAM_BOT_CONTROL_TLS_KEY`.

| Command | Arguments |
| --- | --- |
| `play` | `{"url": "https://…/a.mp3" \| "https://…/live.m3u8" \| "rtmp://…", "title"?, "now"?, "seek_seconds"?}` or `{"file": "<below BEAM_MUSIC_DIR>"}` |
| `pause` / `resume` | `{}` (`pause {"paused": false}` resumes) |
| `skip`, `status` | `{}` |
| `volume` | `{"volume": 0–2}` |
| `say` | `{"text"}` (with `BEAM_BOT_TTS_URL`) |
| `leave` | `{}` |
| `mute_participant`, `kick` | `{"participant": id or identity, …}` (needs an `admin` token) |

`play {"url"}` reaches public hosts only: private, loopback, shared and link-local addresses are
refused unless `BEAM_BOT_SOURCE_ALLOW_PRIVATE=true`, and `BEAM_BOT_SOURCE_ALLOW_HOSTS` /
`BEAM_BOT_SOURCE_DENY_HOSTS` narrow it further.

```python
from beam_network_sdk.media.bot.control import sign_command
headers, body = sign_command(secret, "play", {"url": "https://example.com/song.mp3"})
httpx.post("https://bot.example/commands", content=body, headers=headers)
```

Every answer is `{"id", "ok", "result" | "error": {"code", "message"}}`; a repeated id gets the
first answer.

In the Beam action image ([server-voice-agent/action](../server-voice-agent/action), command
`python3 /action/music_bot.py`), FFmpeg is built without a TLS library (LGPL build with
`--disable-autodetect`), so it reads files, `http://` and `rtmp://` sources, not `https://` or
`rtmps://` ones; add an LGPL TLS backend (for example `--enable-gnutls`) to that build if you
need them. HLS works over both, since the kit fetches the playlist and segments itself. PyAV
wheels from PyPI read `https://`; the kit checks certificates against `SSL_CERT_FILE` when set,
else certifi's bundle.
