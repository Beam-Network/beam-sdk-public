# Example: calls, stages and broadcasts in the browser

Three pages and the small backend they need, against a Beam environment:

| Page | Shows |
| --- | --- |
| `call.html` | `Call.join`, camera/microphone/screen publishing (VP8 simulcast), tiles sized by `RemoteTrack.attach`, active speaker, E2EE with keys from the backend |
| `stage.html` | `Stage.join` as a listener, `promote` with a publish token for the same user, listener count |
| `broadcast.html` | `Player.load` with hls.js: LL-HLS from Beam edges, signed segment checks, edge failover, renditions; recordings with an `mrec_…` id |

`server.mjs` is the customer backend in about 150 lines, without dependencies:
it signs `beam-media-token/v1` tokens with your project's Ed25519 key and serves
`beam-media-keys/v1` documents to E2EE participants (`backend.mjs`). A real
backend does the same behind its own login; the `x-demo-user` header stands in
for one.

## Run

```sh
npm install
npm run build -w @beam-network/web-sdk          # the pages load the built SDK
node examples/browser-media/check-backend.mjs   # the backend matches the contract vectors

BEAM_MEDIA_DIRECTORY_URL=https://directory.<your environment> \
BEAM_MEDIA_PROJECT_ID=mprj_… \
BEAM_MEDIA_KID=k-1 \
BEAM_MEDIA_SIGNING_KEY=<32-byte Ed25519 seed, base64url> \
node examples/browser-media/server.mjs
# -> http://localhost:3010
```

- Register the signing key's public key on the project once
  (`POST /v1/media/projects/{project_id}/keys`). Without `BEAM_MEDIA_SIGNING_KEY`
  the server generates a key per run and prints the request to register it.
- Set `BEAM_MEDIA_API_URL` and `BEAM_API_KEY` to create sessions from the pages
  ("New session"). The API key stays in the server; the pages never see it.
  Otherwise create sessions with the Media API or the CLI and paste their ids.
- `BEAM_MEDIA_KEY_SECRET` (32 bytes, base64url) keeps E2EE keys stable across
  restarts.
- `mediaRole()` in `server.mjs` is where your policy goes: the server, not the
  page, decides who may join a session and with which role. `BEAM_DEMO_ADMINS`
  (comma-separated user names) lists who gets `admin` tokens and may call
  `POST /api/sessions/{id}/remove {"identity"}` (no more keys or tokens for that
  user, new key epoch) and `POST /api/sessions/{id}/rotate`.
- `BEAM_MEDIA_WEBHOOK_SECRET` (`whsec_…`) enables `POST /api/webhooks/beam`:
  register it as a webhook endpoint of the project; on `participant.left` the
  backend moves the session to a new key epoch, and a kicked identity gets no
  more keys.

Open the same page in two tabs (or two browsers) with the same `?session=` to
see both sides. The domain `example.net` is only an example of an environment;
the directory URL always comes from configuration.

## In your app

```ts
import { Call, Stage, customerKeyProvider } from "@beam-network/web-sdk/media";
import { Player } from "@beam-network/web-sdk/player";
import Hls from "hls.js";
```

The full API: [`docs/web-sdk/media.md`](../../docs/web-sdk/media.md).
