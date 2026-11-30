# @beam-network/web-sdk-server

Server-side token broker for [`@beam-network/web-sdk`](https://www.npmjs.com/package/@beam-network/web-sdk).

Runs in your backend. Holds the Beam API key, decides which scopes a browser
session may hold, and mints short-lived tokens the browser uses instead.

```sh
npm install @beam-network/web-sdk-server
```

```ts
import { beamSdkTransfers, createBeamBroker } from "@beam-network/web-sdk-server";
import { beamExpressMiddleware } from "@beam-network/web-sdk-server/adapters/express";

const broker = createBeamBroker({
  secret: process.env.BEAM_TOKEN_SECRET, // openssl rand -hex 32
  upstream: beamSdkTransfers({
    apiKey: process.env.BEAM_API_KEY,
    resolveEndpoint: (reference, { organizationId }) => endpointsFor(organizationId)[reference],
  }),
  authorize: async (request) => {
    const user = await currentUser(request); // your session, your rules
    return user ? { subject: user.id, scopes: ["transfers:create", "transfers:read"] } : null;
  },
});

app.use(beamExpressMiddleware(broker));
```

`broker.handle(request)` takes a WHATWG `Request` and returns a `Response`, so it
also drops into Next route handlers, Hono, Bun, and Deno unchanged.

Tokens are capped at **300 seconds**, carry explicit scopes with no implication,
and are bound to the requesting origin. Scopes the browser asks for are
intersected with what `authorize` granted — never unioned.

`memoryUpstream()` runs the whole surface in-process, so you can build against it
with no Beam credentials.

**Transfers need a long-lived process.** `beamSdkTransfers()` holds a NATS
connection and answers a route-recovery callback for each transfer's duration; on
a function runtime that callback goes unanswered and long transfers fail partway.
`@beam-network/sdk` is an optional peer dependency, imported lazily.

Credentials in the configurations `resolveEndpoint` returns must not be
restricted to specific IP addresses or networks.

## Media (`@beam-network/web-sdk-server/media`)

Calls, stages and livestreams on Beam media (https://docs.b1m.ai/docs/media). Your backend
signs short-lived `beam-media-token/v1` tokens with its project's Ed25519 key; users' SDKs join
the session with them. Workers verify tokens offline; the key never leaves your backend.

```ts
import {
  MediaApiClient,
  MediaTokenSigner,
  createMediaKeyEndpoint,
  createMediaWebhookHandler,
  MediaKeyIssuer,
} from "@beam-network/web-sdk-server/media";

const api = new MediaApiClient({ apiKey: process.env.BEAM_API_KEY });
const session = await api.createSession({ project_id: projectId, delivery_profile: "interactive" });

const signer = await MediaTokenSigner.create({ projectId, keyId: "k-1", privateKey: process.env.BEAM_MEDIA_KEY });
const { token } = await signer.mint({ session: session.id, role: "publish", identity: user.id, name: user.name });

// Webhooks (Standard Webhooks): pass the raw body; deduplicate by event.id.
const webhooks = createMediaWebhookHandler({ secret: process.env.BEAM_WEBHOOK_SECRET, onEvent: handle });

// e2ee sessions with key_provider "customer": the key URL your users' SDKs call.
const issuer = new MediaKeyIssuer({ masterSecret: process.env.BEAM_MEDIA_MASTER_SECRET, epochs: yourEpochStore, counters: yourCounterStore });
const keys = createMediaKeyEndpoint({ issuer, projectId, keys: [{ kid: "k-1", public_key: signer.publicKey }] });
```

- `MediaApiClient` covers every Media API route: projects, signing keys (and managed tokens),
  sessions (topology, participants, live view, deny, kick), broadcast channels, stream keys, recordings, usage,
  webhooks, content keys, plus the directory `join`, ClearKey licences and QoE beacons.
  Responses are checked against the frozen contract schemas (`validateResponses: false` turns it off).
- `MediaKeyIssuer` gives each key document the next value of a per-session counter
  (`sender_index = c >> 16`, `sender_slot = c & 0xffff`). `counters` is required: an atomic store
  shared by your backend instances and kept across restarts (`unsafeInMemory: true` allows the
  in-process one for a single process). If the counter state is ever lost, move every session to
  a new epoch before issuing documents again.
- Scheduled broadcasts: `createSession({ delivery_profile: "broadcast", start_grace_s })` keeps a
  session that never connected alive for `start_grace_s` seconds (600 to 604,800, default 86,400),
  so its stream keys stay valid until the encoder goes live. A `402 insufficient_credits` error
  carries `creditsRequired` and `creditsAvailable`; a `400 unknown_field` error carries `field`
  (the first request key the route does not define, as a dotted path); `retryAfterMs` comes from
  `retry_after_ms` or the `Retry-After` header (for example on `503 price_book_unavailable`).
- Paused broadcasts: `createSession({ delivery_profile: "broadcast", idle_end_s })` (600 to 604,800,
  `SESSION_IDLE_END_MIN_S` / `SESSION_IDLE_END_MAX_S`; absent or `null` keeps Core's 10-minute rule)
  keeps a broadcast that went live open for `idle_end_s` seconds without connections, so an encoder
  that pauses comes back to the same session, stream keys and ingest URLs. The session resource
  shows `idle_end_s`. Refused for other profiles (locally, as Core does: `invalid_request`).
- Source broadcasts (no GPU): `createSession({ delivery_profile: "broadcast", ladder: "source" })`
  copies the publisher's H.264 video as one rendition `source` and converts its audio to AAC. The
  session resource shows the ladder object (`isSourceLadder(session.ladder)`). With the default
  source ladder the publisher sends H.264 (Constrained Baseline, Main or High, 8-bit 4:2:0, level
  5.2 or lower), at most 1920×1080 in either orientation and 60 fps, a keyframe at least every 2 s,
  at most 8 Mbit/s (a ladder object with `passthrough: true` sets other caps); any other source
  ends with the `ingest.disconnected` reason `source_incompatible`. Stage and call sessions refuse
  it. Encoder settings (OBS, ffmpeg): the Media docs' broadcast quickstart, section "Source only
  broadcasts".
- Stream keys and readiness (spec 9.4): a session key's URLs name the ingest Worker's host; they
  are `null` until Core places the session's ingest node and change when it is re-placed.
  `waitForIngestReady(sessionId, keyId)` polls until `ingest.ready`; a wait that runs out rejects
  with `ingest_not_ready` (503), and a key that cannot become ready by waiting (Core answers
  `retry_after_ms: null`) rejects at once with `MediaIngestInactiveError` (`ingest_inactive`, 409,
  `reason` `revoked`, `session_ended` or `no_session`).
- Broadcast channels (spec 9.11, S60): a recurring live whose stream keys keep one set of URLs
  across sessions and ingest re-placements.

  ```ts
  const channel = await api.createChannel({
    project_id: projectId,
    name: "Main stage",
    ingest_standby: true, // a session stays open with its ingest placed: RTMP and SRT connect at any time
    template: { idle_end_s: 604_800, recording: { enabled: true, dvr_window_s: 7_200 } },
  });
  const key = await api.createChannelStreamKey(channel.id); // key.key is shown only now
  // key.ingest: stable whip_url (Core redirects to the ingest node), rtmp_server_url, srt_url;
  // rtmps_server_url is the current ingest Worker's host and changes with it.
  await api.waitForChannelIngestReady(channel.id, key.id); // before RTMP/SRT encoders connect
  ```

  `listChannels`, `getChannel` (with `standby_error` while Core could not open the standby
  session), `updateChannel` (a `template` replaces the whole template and applies to the next
  session), `deleteChannel`, `openChannelSession` (`{ session, created }`: opens a session for
  RTMP/SRT without standby), `listChannelStreamKeys`, `rotateChannelStreamKey`,
  `revokeChannelStreamKey`, and `listSessions({ channel_id })`. Standby beyond the project's cap
  is `409 channel_standby_limit` (`CHANNEL_ERROR_CODES`). RTMP, RTMPS and SRT hand the key to the
  ingest Worker, which may be rented from a third party: prefer WHIP on untrusted networks and
  rotate channel keys.
- `join` needs `directoryUrl` (config `BEAM_MEDIA_DIRECTORY_URL`); there is no default.
- The contract code in `src/contracts` is a byte-for-byte copy of the Beam media contracts;
  `npm run check:vectors` checks it.

Example backend: `examples/server-backend-node`.

Full documentation: <https://github.com/Beam-Network/beam-sdk-public/tree/main/docs/web-sdk>
