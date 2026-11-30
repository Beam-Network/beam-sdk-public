# Standalone Web Agent client

`WebAgent` adds the standalone agent's browser protocol to `@beam-network/web-sdk`.
The existing `Beam`, room/broadcast, and storage-transfer APIs remain unchanged.
It has zero runtime dependencies and is available from the package root,
`@beam-network/web-sdk/web-agent`, and the existing script-tag global as
`Beam.WebAgent`.

This client supports room admission, channel discovery, messages, byte streams,
and media. Byte streams interoperate with normal Beam agents: every room stream,
from a Web Agent or a normal agent, uses the same protected stream format.
There are no room/channel administration methods.

## Connect and join

```ts
import { WebAgent } from "@beam-network/web-sdk/web-agent";

const agent = new WebAgent({
  url: "wss://web-agent.example/v1/connect",
  getCredential: async (signal) => readInstanceCredentialFromYourTrustedUI(signal),
});
agent.on("error", (error) => showError(error.code, error.message));
await agent.connect();
await agent.joinRoom(roomId, { invitation, idempotencyKey: savedJoinKey });
const channels = await agent.listChannels(roomId);
```

The URL is the standalone Web Agent endpoint, **not** the coordinator or the
existing SDK token broker. Configure the Web Agent's exact allowed browser Origin.
Only loopback endpoints may use `ws:`; other endpoints require `wss:`. Credentials
in URL userinfo, query parameters, or fragments are rejected.

`getCredential` supplies the independent instance API credential. Beam API keys,
agent credentials, and Studio delegations are rejected before opening a socket.
The SDK does not store credentials in browser storage or put them in URLs. This
credential commands the shared instance: supply it only to a trusted browser
application, not an anonymous public bundle. Every connected browser acts with
the same instance identity and room grants.

`leaveRoom(roomId)` leaves for that shared identity and affects other browsers.
`disconnect()` only closes the current client's resources. Closing a tab does not
leave the room automatically.

## Server-side controller use

A long-lived service can use the same message client with a Node WebSocket
implementation supplied through `webSocketFactory`. The standalone Web Agent
requires an exact configured `Origin` even for Node connections; that header is
an origin check, while the instance API credential authenticates the session.
Keep the credential in the service and pin the enrolled identity:

```ts
import WebSocket from "ws";
import { WebAgent } from "@beam-network/web-sdk/web-agent";

const agent = new WebAgent({
  url: webAgentUrl,
  expectedAgentId: storedAgentId,
  getCredential: () => loadInstanceCredential(),
  webSocketFactory: (url, protocol) =>
    new WebSocket(url, protocol, { origin: configuredOrigin }) as unknown as globalThis.WebSocket,
});
const session = await agent.connect();
// session.agentId is the enrolled identity; session.bootId changes on process restart.
```

With `expectedAgentId`, a missing or different `agentId` or `bootId` rejects
authentication, and a later identity or boot change closes the socket. Without
that option, these session fields are optional to preserve existing browser
clients and local fixtures. A controller should persist its expected agent ID,
compare the boot ID after each reconnect, and reconcile its own durable command
journal before it retries uncertain work.

Message subscriptions belong to one WebSocket. A service must reconnect and
resubscribe after interruption; the API has no delivery cursor or replay. A
message event supplies publication ID, publisher member ID and sequence, while
`publishMessage` accepts a caller idempotency key and reports publication ID,
sequence and delivery counts. These transport identities do not themselves
prove a workflow command or reply was accepted. Keep run, task, attempt,
generation, recipient and deadline checks in the server-side workflow contract.
The Web Agent retains Beam identity and MLS state; the SDK receives application
payload bytes but no MLS keys. Closing a browser tab must not close the service's
connection or stop its workflow controller.

## Messages

```ts
const scope = { roomId, channelId: messageChannelId };
const subscription = await agent.subscribe(scope, "message");
subscription.on("message", (message) => {
  render(new TextDecoder().decode(message.payload));
});
subscription.on("error", (error) => showError(error.code, error.message));
await subscription.ready;

const result = await agent.publishMessage(scope, "hello", {
  idempotencyKey: savedPublicationKey,
});
// Inspect counts: accepted, delivered, failed, expired, skipped, and queued.
// Resolving the promise does not mean every intended recipient received it.
await subscription.close();
```

Payloads are strings (UTF-8) or `Uint8Array`, from 1 through 65,536 bytes.
Delivery payloads are always `Uint8Array`. Public results contain publication IDs
and delivery counts; private routing fields and internal receipts are omitted.

## Byte streams

A stream channel carries ordered bytes from one publisher, with an explicit end.

```ts
const scope = { roomId, channelId: streamChannelId };

// Receive: subscribe before the publisher starts.
const incoming = await agent.subscribe(scope, "stream");
incoming.on("error", (error) => showError(error.code, error.message));
await incoming.ready;
const blob = await new Response(incoming.readable).blob(); // resolves at end-of-stream

// Publish: write incrementally, then finish.
const upload = await agent.openStream(scope);
await file.stream().pipeTo(upload.writable); // closing the sink finishes the stream
const result = await upload.finish(); // { id, bytes }
// or: await upload.write(bytes); ...; await upload.finish();
```

**Receiving.** A stream subscription binds the first stream that starts after it
is ready and ends at that stream's end-of-stream. Subscribing while a stream is
already in progress fails with `conflict`; there is no replay or resume. To
receive the next stream, subscribe again. `readable` closes only after the
publisher's authenticated end-of-stream; any other ending (a truncated stream,
`close()`, a disconnect, or a server error) errors the readable instead, so a
partial stream never looks complete. A truncated stream fails with
`unavailable` and a message saying the received bytes are incomplete.

**Backpressure.** The Web Agent grants each reader a 1 MiB window. The SDK
returns credit only for bytes the application has read from `readable`, in
batches of 256 KiB. The Web Agent does not slow the publisher for one reader: a
reader that falls more than about 768 KiB behind (the window less one
unreturned batch) is closed with `resource_exhausted` (slow consumer), while
other readers of the same stream continue. A refused or lost credit return does
not fail the stream by itself; if credit is really missing, the Web Agent ends
the subscription as a slow consumer. Read
promptly, or buffer in the application if it must pause.

**Publishing.** `openStream` returns an upload with a 1 MiB initial credit.
`write()` splits data into frames of at most 64 KiB, sends them only within
credit granted by the Web Agent and while the socket buffer is below 768 KiB,
and resolves when every byte is sent, not when receivers have it. Writes are
ordered. `finish()` waits for pending writes, sends end-of-stream, and resolves
with the publication result once the Web Agent reports completion. Writes after
`finish()` are refused. An upload that sends nothing for 30 seconds is closed by
the Web Agent with `timeout`. An empty stream is `openStream` then `finish`.

**Cancellation.** `upload.cancel()` (or aborting `writable`, or aborting the
`signal` passed to `write` or `finish`) rejects pending writes and cancels the remote
publication where still active. An aborted write cancels the whole upload, since
part of its data may already be sent. `incoming.close()` (or cancelling `readable`)
unsubscribes this client only; other clients of the same Web Agent keep their
own subscriptions to the same stream.

**Uncertain outcome.** If the connection drops after `finish()` but before the
result arrives, `finish()` rejects with `network` and the outcome is unknown:
receivers either got the whole stream with its end-of-stream or saw a
truncated stream. The SDK never republishes a stream automatically; decide in
the application whether to send it again.

Stream bytes are binary WebSocket frames over the same authenticated
connection. Each credit return uses one of the session's request IDs, so one
connection receives about 1 GiB of stream bytes before it must be renewed by
reconnecting.

## Publish and watch media

```ts
import { media } from "@beam-network/web-sdk";

const scope = { roomId, channelId: mediaChannelId };
const captured = await media.camera(); // or media.screen(), media.microphone()
const publisher = await agent.publishMedia(scope, captured, {
  stopTracksOnClose: true,
});
await publisher.ready; // actual WebRTC connection, not just an SDP answer

const subscription = await agent.subscribe(scope, "media");
subscription.on("broadcasts", (broadcasts) => updateBroadcastPicker(broadcasts));
await subscription.ready;
const broadcasts = await agent.listMedia(scope);
const viewer = await agent.watchMedia(subscription, broadcasts[0]?.id);
video.srcObject = viewer.stream;
await viewer.ready;
await video.play();

await viewer.close();
await publisher.close();
await subscription.close();
```

A viewer requires a ready media subscription owned by this client. Closing that
subscription closes its dependent viewers. Each publisher and viewer has its own
peer connection and can close independently. `stream` also exposes tracks that
arrived before the caller attached a `track` event listener.

Caller-provided capture tracks remain caller-owned by default; set
`stopTracksOnClose: true` to stop them when publishing ends. Viewer tracks always
stop on close. If capture succeeds but calling the SDK fails before ownership is
established, the caller should stop its captured stream in its error handler.

Configure `iceServers` for the browser peers as needed. The Web Agent's own ICE
configuration is independent. Version 1 has no trickle-ICE command: gathering must
complete within `iceGatheringTimeoutMs` (default 10 seconds), otherwise setup fails
without sending a partial offer. `mediaConnectionTimeoutMs` defaults to 30 seconds
and bounds setup/initial connection. Device access needs a secure context and user
permission; autoplay policies still apply to remote audio.

## Cancellation, errors, and reconnect

Requests accept `signal` and `timeoutMs`. Signals cancel setup/request work; they
are not lifetime signals after a media session or subscription is returned. Use
its `close()` method for that. The default request deadline is 30 seconds.

Per transport:

| Transport | Interrupted connection                                     | Cancellation                                    | Uncertain outcome                                           |
| --------- | ---------------------------------------------------------- | ----------------------------------------------- | ----------------------------------------------------------- |
| Messages  | Subscription closes with `network`; resubscribe, no replay | Request `signal`; `close()` unsubscribes        | Publication may have committed; reuse the idempotency key   |
| Streams   | Readable and upload error with `network`; no resume        | `close()` / `cancel()` / readable or sink abort | `finish()` rejects; receivers saw all or a truncated stream |
| Media     | Peer closes; recreate publisher or viewer                  | Setup `signal`; `close()`                       | No automatic republish                                      |

An aborted or timed-out request is not automatically retried: admission or a
publication may already have committed. Pending cancellation responses remain
tracked so late-created resources can be released. If the original result stays
unknown for another 30 seconds, the SDK closes its connection to prevent abandoned
resources from surviving. Error text is sanitized and mapped to existing
`BeamError` codes; raw server messages and private fields are never forwarded.

Reconnect is explicit: call `connect()` after a disconnect, recreate subscriptions
and viewers, and decide whether to republish. Old handles remain closed. Credentials
are requested again on each connection. There is no automatic publication replay,
stream resume, or promise of durable message deduplication. Preserve application
idempotency keys to investigate uncertain results within the server's retention
window (currently one minute in memory, with capacity eviction).

At most 28 requests may be pending, leaving headroom for cancellation/cleanup. The
client stops admitting ordinary requests after 4,000 request IDs; reconnect to
renew the session. Control frames are capped at 256 KiB and socket buffering at
1 MiB. The server's session, rate and resource limits still apply.

## Local example and verification

Build the browser package, then run the local static example:

```sh
npm run build -w @beam-network/web-sdk
node examples/web-agent/server.mjs
```

Open `http://127.0.0.1:8088`. Configure the standalone Web Agent with
`--origins http://127.0.0.1:8088`, provide its WebSocket URL and instance credential,
and join an existing room. The page supports channel discovery, messages, file
streams (send a file, download a received stream), camera and screen publishing,
viewing, and independent cleanup. It does not persist
credentials or invitations. The static server listens only on loopback.
