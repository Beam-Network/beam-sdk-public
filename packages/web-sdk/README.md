# @beam-network/web-sdk

Browser SDK for Beam Network: calls, stages and broadcasts on the Beam CDN, with
end-to-end encryption (SFrame), and data transfers.

```sh
npm install @beam-network/web-sdk
npm install hls.js   # only for broadcast playback (Player)
```

## Calls and stages

```ts
import { Call, customerKeyProvider } from "@beam-network/web-sdk/media";

// Your backend signs media tokens (beam-media-token/v1) for its users.
const call = await Call.join(() => fetch("/api/media-token").then((r) => r.text()), {
  directoryUrl: "https://directory.example.com", // your Beam environment's media directory
  e2ee: { keyProvider: customerKeyProvider({ url: "/api/media-keys" }) },
});
call.on("track.subscribed", (track) => document.querySelector("#tiles")!.append(track.attach()));
await call.publishCamera();
await call.publishMicrophone();
```

`Stage.join(token, options)` listens; `stage.promote(publishToken)` brings the
same user on stage. `connect(token, options)` picks `Call`, `Stage` or `Player`
from the session.

## Broadcasts and recordings

```ts
import Hls from "hls.js";
import { Player } from "@beam-network/web-sdk/player";

const player = await Player.load(viewerToken, { directoryUrl, video, hls: Hls });
```

The player steers between Beam CDN edges, fails over on its own and verifies
every segment against the packager's signed manifest.

Live broadcasts play like Twitch: the player follows the live edge until the
viewer pauses or seeks back, then stays at that delay inside the DVR window.

```ts
player.on("live.changed", ({ following, behindS, window }) => {
  badge.textContent = following ? "LIVE" : `-${Math.round(behindS)}s`;
  if (window) seekBar.update(window.startS, window.endS, window.endS - behindS);
});
badge.onclick = () => void player.goLive(); // back to the live edge, follows again
seekBar.onseek = (positionS) => player.seekTo(positionS); // clamped into the DVR window
```

`liveCatchUp: "auto"` (default) catches up after a stall at 1.1× while
following live; `"off"` never changes the playback rate. `player.live` is
null for recordings.

## Credentials

The browser never holds a Beam API key. Media tokens come from your backend
(the server SDKs mint them); transfers use the `Beam` client with a publishable
`bm_pub_…` key or tokens from
[`@beam-network/web-sdk-server`](https://www.npmjs.com/package/@beam-network/web-sdk-server).
The constructor throws if it finds a secret key.

## Package

Zero runtime dependencies (hls.js is an optional peer dependency). ESM and CJS,
with subpath exports `./media`, `./player`, `./transfers` and `./web-agent`; the
SFrame worker is also shipped as `./media/sframe-worker.js` for strict Content
Security Policies. A script-tag build exposes everything as `window.Beam`.

Documentation: [`docs/web-sdk/media.md`](../../docs/web-sdk/media.md) (media),
[`docs/web-sdk/capability-matrix.md`](../../docs/web-sdk/capability-matrix.md),
[`docs/web-sdk/web-agent.md`](../../docs/web-sdk/web-agent.md) (standalone Web
Agent). Runnable examples: `examples/browser-media` (call, stage, broadcast).

## Standalone Web Agent

The `WebAgent` export talks to a standalone agent's WebSocket API: room
participation, messages and media. `memberMediaAccess(agent, subscription)`
turns a room media subscription into a direct `Call`/`Stage`/`Player`
connection, with the member's E2EE keys from the Web Agent.
