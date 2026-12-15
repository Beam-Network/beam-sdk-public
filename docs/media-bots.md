# Media bots: the shared protocol

A bot is a server-side participant of a Beam call or stage (same token, SFU, SFrame keys and
event channel as a browser). The bot kits assemble bots from the same eleven bricks in Python
(`sdks/python`, package `beam_network_sdk.media.bot`, extra `[media-bot]`) and Go
(`sdks/go/media/bot`). This page is the contract both kits follow towards **your backend**:
the commands it sends a bot, the polling mode, the events a bot delivers, the health endpoint
and the settings. The media contracts themselves (participant `kind`, track source `music`,
participant `activities`) are described in the media docs (https://docs.b1m.ai/docs/media).

## Signatures

Every message between your backend and a bot is signed like Media API webhooks (Standard
Webhooks, symmetric v1):

```
webhook-id:        <message id>
webhook-timestamp: <unix seconds>
webhook-signature: v1,<base64 HMAC-SHA256(key, "<webhook-id>.<webhook-timestamp>.<raw body>")>
```

- The key is the decoded `whsec_` secret (standard base64 of 24–64 bytes after the prefix).
- Receivers accept any listed `v1,` signature (space-separated: during a rotation the sender
  signs with every active secret) and refuse timestamps more than 300 s from their clock.
- Commands use `BEAM_BOT_CONTROL_SECRET` (several secrets separated by spaces or commas during a
  rotation); deliveries use `BEAM_BOT_DELIVERY_SECRET`. These are the bot's secrets, not the
  Media API webhook secret of the project.

## Commands

### Push

`POST <bot>/commands` on `BEAM_BOT_CONTROL_ADDR`, with `webhook-id` equal to the body's `id`:

```json
{ "id": "cmd_01hz…", "command": "play", "args": { "url": "https://example.com/song.mp3" } }
```

The answer is `{"id", "ok": true, "result"}` (200) or `{"id", "ok": false, "error": {"code",
"message"}}` with the status of the error:

| `code`              | Status | Meaning                                                                                                               |
| ------------------- | ------ | --------------------------------------------------------------------------------------------------------------------- |
| `signature_invalid` | 401    | missing headers, bad signature or a timestamp out of the 300 s window                                                 |
| `invalid_command`   | 400    | the body is not `{id (1–128 characters), command, args}`, or its `id` is not the `webhook-id`                         |
| `invalid_args`      | 400    | unknown, missing or invalid arguments                                                                                 |
| `unknown_command`   | 404    | no such command on this bot                                                                                           |
| `forbidden`         | 403    | refused (a file outside the allowed folder, a host the source policy refuses, moderation without an `admin` token, …) |
| `not_found`         | 404    | the target does not exist (moderation)                                                                                |
| `command_failed`    | 422    | the command ran and failed                                                                                            |
| `in_progress`       | 409    | Go kit: the first run of this id is still going and the request ended first                                           |

Delivery is at least once: a repeated `id` gets the first answer, also while the first run is
still going (the duplicate waits for it). Answered ids are kept for 600 s (twice the signature
window), failures included; a run interrupted because the bot stops is forgotten, so a later
retry runs it.

The endpoint serves HTTPS with `BEAM_BOT_CONTROL_TLS_CERT` and `BEAM_BOT_CONTROL_TLS_KEY`;
without them it is plain HTTP for a TLS-terminating proxy in front.

### Polling (bots behind NAT)

With `BEAM_BOT_CONTROL_POLL_URL`, the bot POSTs, signed:

```json
{ "bot": "<BEAM_BOT_IDENTITY>", "session_id": "msn_…", "results": [ { "id", "ok", "result" | "error" } ] }
```

`results` are the answers to the commands of the previous poll; they are sent again until a
poll is answered 2xx. Your backend answers `204` (nothing to do) or `200`, signed with the same
secret, body `{"commands": [{ "id", "command", "args" }, …]}`. An answer whose signature fails
is ignored. The bot polls again at once after commands, after `BEAM_BOT_CONTROL_POLL_SECONDS`
(default 2) otherwise, backing off up to 30 s on errors; your backend may hold a poll open up to
25 s (long polling).

### Built-in commands

| Command                    | `args`                                                                                                                         | `result`                                                    |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------- |
| `play`                     | `{"url": http(s) \| HLS (.m3u8) \| rtmp(s), "title"?, "now"?, "seek_seconds"?}` or `{"file": "<path below the music folder>"}` | player status                                               |
| `pause`                    | `{"paused"?: true}` (`false` resumes)                                                                                          | player status                                               |
| `resume`, `skip`, `status` | `{}`                                                                                                                           | player status                                               |
| `volume`                   | `{"volume": 0–2}` (1 unchanged)                                                                                                | player status                                               |
| `say`                      | `{"text"}` (1–4,000 characters; needs text to speech)                                                                          | `{"queued": true}`                                          |
| `leave`                    | `{}`                                                                                                                           | `{"leaving": true}`, then the bot leaves (reason `command`) |
| `mute_participant`         | `{"participant": id or identity, "track_id"?}`                                                                                 | `{"muted": true}`                                           |
| `kick`                     | `{"participant": id or identity, "reason"?}`                                                                                   | `{"kicked": true}`                                          |

Arguments are strict: an unknown name is `invalid_args`. Player status is
`{"paused", "volume", "queue": [{"id", "title"}], "current": {"id", "title"} | null}`; a
queued item's `id` is the `id` of the `play` command. Moderation needs an `admin` token: the
bot's own (`BEAM_BOT_ROLE=admin`) or, in the Python kit, a second receive-nothing connection
with `BEAM_BOT_ADMIN_TOKEN` (or an admin token minted with the signing key for the identity
`<identity>-admin`, which then shows in the session). Bots add their own commands with the same
message and answer shapes.

### What `play` may open

A `play` command comes from outside the bot, so its location goes through a policy:

- `url`: `http`, `https` (HLS when the path ends in `.m3u8`), `rtmp` or `rtmps` only; any other
  scheme or a plain path is `invalid_args`.
- The host must pass `BEAM_BOT_SOURCE_DENY_HOSTS` (checked first) and, when set,
  `BEAM_BOT_SOURCE_ALLOW_HOSTS` (comma-separated; an entry matches the host and its subdomains).
- Unless `BEAM_BOT_SOURCE_ALLOW_PRIVATE=true`, the host must resolve only to public addresses:
  loopback, private (RFC 1918, `fc00::/7`), shared (100.64/10, RFC 6598), link-local (including
  `169.254.169.254`) and unspecified addresses are `forbidden` (no request forgery towards the
  bot's network). Only the URL in the command is checked: the source resolves the name again
  when it opens it (DNS rebinding), follows HTTP redirects and fetches HLS segments from the
  hosts the playlist names, none of which is checked again. Set `BEAM_BOT_SOURCE_ALLOW_HOSTS` to the hosts
  you trust wherever that matters.
- `file`: only below the bot's music folder (`BEAM_MUSIC_DIR`; none: no files); `..` and
  symlinks leaving the folder are `forbidden`.
- FFmpeg is limited to the protocols of the kind (`protocol_whitelist`): `file`;
  `http,https,tcp,tls,crypto`; plus `hls` for HLS; `rtmp,rtmps,tcp,tls`.
- Certificates of `https` and `rtmps` sources are checked. The Python kit checks them against
  `SSL_CERT_FILE` when set, else certifi's bundle: the FFmpeg inside PyAV's wheels does not find
  the system bundle of Debian or Ubuntu. It fetches an HLS playlist, its segments and its keys
  itself, over `http` and `https` only (an `AES-128` segment is decrypted), because FFmpeg's HLS
  reader does not pass the bundle on to segments. The Go kit's `ffmpeg` uses the system bundle.

## Delivery events

With `BEAM_BOT_DELIVERY_URL` (and the required secret `BEAM_BOT_DELIVERY_SECRET`), a bot POSTs
events to your backend, signed as above:

```json
{ "id": "evt_…", "type": "bot.caption", "created_at": "2026-11-22T10:00:00.000Z",
  "session_id": "msn_…", "bot": "<BEAM_BOT_IDENTITY>", "data": { … } }
```

A 2xx acknowledges. Network errors, 408, 429 and 5xx are retried (by default after 2 s, 10 s
and 1 min) with the same `id`, re-signed at each attempt; other answers are final. Deduplicate
by `id`.

| `type`           | `data`                                                                                                                                       |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `bot.caption`    | a caption: `{participant_id, identity, name, start_ms, end_ms, text, final, language?}`                                                      |
| `bot.transcript` | `{"entries": [entry, …]}`                                                                                                                    |
| `bot.summary`    | `{"summary": "<text>"}`                                                                                                                      |
| `bot.recording`  | `{"format", "bytes", "duration_ms", "location", "track_id"?, "identity"?}`: a capture uploaded to `location` (the PUT URL without its query) |

A transcript entry is `{participant_id, identity, name, start_ms, end_ms, text, language?,
translation?}` (`name` may be null); the Python kit adds `kind` (`answer`) on the bot's own
words. Times are milliseconds since the bot started listening.

## Health and lifecycle

`GET /healthz` on `BEAM_BOT_HEALTH_ADDR` answers `{"state", "uptime_ms", "participants",
"reason"?}`: 200 while `state` is `ready`, 503 while `starting`, `leaving` or `stopped`. It
carries no session or participant id.

A bot that is the first to join a new session may get `503 topology_pending` from the directory
while the session's nodes start: both kits ask again after `retry_after_ms` (with backoff, up to
30 s by default) before giving up, as the web SDK does.

Utterances end after a silence, and also when a speaker stops sending or sends only DTX comfort
noise (a frame every few hundred milliseconds): no speech for the silence delay, or the track
muted, detached or unpublished, ends the utterance in progress.

A bot leaves with one of these reasons: `command` (the `leave` command), `alone` (no other
human for `BEAM_BOT_ALONE_SECONDS`: announced participants whose `kind` is not `bot`, plus the
subscribe-only listeners the node counts), `max_duration` (`BEAM_BOT_MAX_SECONDS`), `signal`
(SIGTERM or SIGINT), `disconnected` (kicked, session ended, connection lost) and
`consent_refused` (the node refused `recording` or `transcribing`: the token is not
`kind: "bot"`; a kit only goes on without the badge when the bot opts in).

## Activities and bot tokens

The consent brick announces the bot's activities with the event-channel command
`set_activities` (S65). The node rules it follows:

- A `kind: "bot"` token is placed on the origin `sfu` only (never on a relay); a relay answers
  `set_activities` with `forbidden`.
- Only `kind: "bot"` participants may announce `recording` or `transcribing` (`forbidden`
  otherwise): the bot then leaves (`consent_refused`) unless it opted in to go on without them.
- At most one accepted change per second (`SET_ACTIVITIES_MIN_INTERVAL_MS` = 1,000): sooner is
  `rate_limited` with the set unchanged, and the kit sends its latest set again once the
  interval has passed.
- Activities are node state: the kit announces its set again on every new event channel
  (reconnect, migration).

## Sealed keys

An app may keep an e2ee session's keys out of its own server: its participants agree on them
(with MLS in their browsers, say), and the key URL's server cannot read a call. Such an app
gives its bots keys sealed for them, `beam-media-sealed-keys/v1`:

- The bot holds a seal key: an X25519 private key (32 bytes, base64url without padding, secret
  `BEAM_MEDIA_SEAL_KEY`) that the app's server never sees. The participants seal to its
  public key, which they must learn from each other, never from the server (in the Beam Media
  app, the host's browser draws the key pair and puts the public key in the call's MLS group). HPKE
  base mode does not say who sealed: whoever has the public key can seal keys the bot
  accepts, so keep it among the participants.
- A participant seals the current and previous epochs' base keys for the bot and gives them to
  the server. The kit POSTs `BEAM_MEDIA_KEY_URL` like the customer key provider, with
  `"sealed": true`, and gets:

  ```json
  {
    "schema_version": "beam-media-sealed-keys/v1",
    "session_id": "msn_…",
    "sender_index": 0,
    "sender_slot": 12,
    "refresh_after_ms": 2000,
    "sealed": "<base64url>"
  }
  ```

  The server gives the sender pair (unique per encryptor start, as in a `beam-media-keys/v1`
  document) and how often to ask again.

- `sealed` is base64url (no padding) of HPKE (RFC 9180) base mode, single shot,
  DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, AES-128-GCM: `enc || ciphertext`, with
  `info = "beam-media-sealed-keys/v1"` and `aad = session_id`. Its plaintext is
  `{"current_epoch": n, "keys": [{"epoch": n, "base_key": "<32 hex>"}, …], "sealed_at_ms": <unix ms>}`.
  The kit opens it into a `beam-media-keys/v1` document and checks it as any other.
- Sealed keys older than 10 minutes (or as far in the future: clocks differ) are refused, so a
  server cannot hand a starting bot keys of an epoch the session left long ago. The
  participants seal again before that.
- While nobody has sealed keys for the bot yet, the key URL answers `409` with the error code
  `keys_pending`; the kit asks again every second (also after a `429`), for up to 60 s.
- Go: `participant.SealedKeyURL`, `media.SealKeys`, `media.OpenSealedKeys`,
  `media.SealPublicKey`. Python: `SealedKeyProvider`, `seal_keys`, `open_sealed_keys`,
  `seal_public_key`. Both kits pick it when `BEAM_MEDIA_SEAL_KEY` is set with
  `BEAM_MEDIA_KEY_URL`. Test vectors: `sdks/go/media/testdata/sealed-keys-v1.json` (the same
  file in `sdks/python/tests/vectors/`).

## Settings

Environment variables, or the same settings in a Beam action's `config` (the camelCase name);
secrets come from the environment or the action request's `secrets`, never from `config`.

| Variable                                                                                                                                | Config                                                | Meaning                                                                                                                                                                                 |
| --------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BEAM_MEDIA_DIRECTORY_URL`                                                                                                              | `directoryUrl`                                        | edge directory base URL                                                                                                                                                                 |
| `BEAM_MEDIA_TOKEN`                                                                                                                      | `token`                                               | the bot's media token, or                                                                                                                                                               |
| `BEAM_BOT_TOKEN_URL`                                                                                                                    | `tokenUrl`                                            | your backend's URL answering `{"token"}` (secret `BEAM_BOT_TOKEN_URL_AUTH`: its `Authorization`), or                                                                                    |
| secret `BEAM_MEDIA_SIGNING_KEY` with `BEAM_MEDIA_PROJECT_ID`, `BEAM_MEDIA_KEY_ID`, `BEAM_MEDIA_SESSION_ID`, `BEAM_MEDIA_TOKEN_AUDIENCE` | `projectId`, `keyId`, `sessionId`, `audience`         | the kit mints the bot's own tokens, with `kind: "bot"`                                                                                                                                  |
| `BEAM_BOT_IDENTITY`, `BEAM_BOT_NAME`, `BEAM_BOT_ROLE`                                                                                   | `identity`, `name`, `role`                            | identity, display name, role (`publish` default)                                                                                                                                        |
| `BEAM_BOT_KIND`                                                                                                                         | `kind`                                                | the `kind` of the tokens the kit mints: `bot` (default) or `human` (no claim, for nodes that predate S63)                                                                               |
| `BEAM_MEDIA_KEY_URL`                                                                                                                    | `keyUrl`                                              | customer key URL (e2ee sessions)                                                                                                                                                        |
| secret `BEAM_MEDIA_SEAL_KEY`                                                                                                            |                                                       | with `BEAM_MEDIA_KEY_URL`: sealed keys (see Sealed keys)                                                                                                                                |
| `BEAM_BOT_LISTEN`                                                                                                                       | `listen`                                              | identities to listen to (default everyone: every receive slot the video leaves; the SFU's cap of 32 counts audio and video together, so 32 audio, or 29 audio + 3 video for a recorder) |
| `BEAM_BOT_MAX_SECONDS`, `BEAM_BOT_ALONE_SECONDS`                                                                                        | `maxSeconds`, `aloneSeconds`                          | leave after; leave when alone for (0 = never, the default)                                                                                                                              |
| `BEAM_BOT_HEALTH_ADDR`                                                                                                                  | `healthAddr`                                          | `host:port` of `/healthz`                                                                                                                                                               |
| `BEAM_BOT_LOG_FORMAT`, `BEAM_BOT_LOG_LEVEL`                                                                                             | `logFormat`, `logLevel`                               | `json` (default) or `text`; level                                                                                                                                                       |
| `BEAM_BOT_CONTROL_ADDR`, `BEAM_BOT_CONTROL_TLS_CERT`, `BEAM_BOT_CONTROL_TLS_KEY`                                                        | `controlAddr`, `controlTlsCert`, `controlTlsKey`      | command endpoint                                                                                                                                                                        |
| `BEAM_BOT_CONTROL_POLL_URL`, `BEAM_BOT_CONTROL_POLL_SECONDS`                                                                            | `controlPollUrl`, `controlPollSeconds`                | polling mode                                                                                                                                                                            |
| secret `BEAM_BOT_CONTROL_SECRET`                                                                                                        |                                                       | command signing secret(s)                                                                                                                                                               |
| `BEAM_BOT_DELIVERY_URL`, secret `BEAM_BOT_DELIVERY_SECRET`                                                                              | `deliveryUrl`                                         | delivery events                                                                                                                                                                         |
| `BEAM_BOT_SOURCE_ALLOW_HOSTS`, `BEAM_BOT_SOURCE_DENY_HOSTS`, `BEAM_BOT_SOURCE_ALLOW_PRIVATE`                                            |                                                       | hosts `play` may reach                                                                                                                                                                  |
| `BEAM_BOT_LANGUAGE`                                                                                                                     | `language`                                            | spoken language hint                                                                                                                                                                    |
| `BEAM_BOT_STT_URL`, `BEAM_BOT_STT_MODEL` (secret `BEAM_BOT_STT_API_KEY`)                                                                | `sttUrl`, `sttModel`                                  | OpenAI-compatible speech to text                                                                                                                                                        |
| `BEAM_INFERENCE_URL`                                                                                                                    | `inferenceUrl`                                        | the Beam Inference API (`…/v1`), the chat default                                                                                                                                       |
| `BEAM_BOT_LLM_URL`, `BEAM_BOT_LLM_MODEL`, `BEAM_BOT_PROMPT` (secret `BEAM_BOT_LLM_API_KEY`)                                             | `llmUrl`, `llmModel`, `prompt`                        | another chat endpoint, model, system prompt                                                                                                                                             |
| `BEAM_BOT_TTS_URL`, `BEAM_BOT_TTS_MODEL`, `BEAM_BOT_TTS_VOICE` (secret `BEAM_BOT_TTS_API_KEY`)                                          | `ttsUrl`, `ttsModel`, `ttsVoice`                      | OpenAI-compatible text to speech                                                                                                                                                        |
| `BEAM_MUSIC_URL`, `BEAM_MUSIC_DIR`, `BEAM_MUSIC_BITRATE`, `BEAM_MUSIC_VOLUME`                                                           | `musicUrl`, `musicDir`, `musicBitrate`, `musicVolume` | music bots: a first item, the folder `play {"file"}` may read, 96000–128000, 0–2 (0.8)                                                                                                  |

Each API key is sent only to its own URL (`BEAM_INFERENCE_API_KEY` to `BEAM_INFERENCE_URL`,
`BEAM_BOT_LLM_API_KEY` to `BEAM_BOT_LLM_URL`, …).

Kit-specific settings: Python adds `BEAM_BOT_STT=faster-whisper` with `BEAM_BOT_STT_DEVICE`
(local speech to text), `BEAM_INFERENCE_API_KEY`, `BEAM_BOT_TTS_SAMPLE_RATE`,
`BEAM_BOT_ANSWER` and `BEAM_BOT_WAKE_WORDS` (who the voice agent answers),
`BEAM_BOT_TARGET_LANGUAGE`, `BEAM_BOT_SUMMARY`, `BEAM_BOT_ADMIN_TOKEN` and `BEAM_MUSIC_SOURCE`
(`custom` towards an SFU without the `music` source); Go adds `BEAM_BOT_FFMPEG` (the ffmpeg
binary it runs).
