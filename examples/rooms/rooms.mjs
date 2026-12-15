// Rooms from a TypeScript/JavaScript program: an organization creates a room, a channel and an
// invitation with its API key, then this machine's Beam agent joins and publishes and listens.
//
//   npm run build -w @beam-network/sdk   (from the repository root, once)
//   BEAM_API_KEY=bm_live_… BEAM_ORGANIZATION_ID=org_… BEAM_ROOMS_BASE_URL=https://<coordinator> \
//   node examples/rooms/rooms.mjs
//
// The key needs rooms:create, rooms:start, rooms:manage and rooms:read; the room is billed to it. The second
// half needs the Beam agent running on this machine (BEAM_AGENT_SOCKET to point at another
// socket). Optional: ROOM_ID to reuse a room instead of creating one, CLOSE_ROOM=1 to close the
// room on Ctrl-C. Secrets (the API key, the invitation token) are never printed.
import { setTimeout as sleep } from "node:timers/promises";

import {
  BeamLocalAgentClient,
  BeamRoomsClient,
  LocalAgentUnavailableError,
  RoomsUnavailableError,
  RoomsUnsupportedError,
} from "@beam-network/sdk";

const rooms = new BeamRoomsClient(); // BEAM_API_KEY, BEAM_ORGANIZATION_ID, BEAM_ROOMS_BASE_URL
const agent = new BeamLocalAgentClient(); // ~/.beam/agent.sock

// 1. The organization sets the room up over HTTP, with its API key only.
const roomId = process.env.ROOM_ID || (await rooms.createRoom()).room.room_id;
console.log("room", roomId);

const { channel } = await rooms.createChannel(roomId, { name: "chat", contentType: "text/plain" });
console.log("channel", channel.channel_id, channel.state);

// The channel delivers only while a member holding manage on it is online: its agent sets up the
// channel's keys. The API key's owner membership runs no agent, so the joining machine gets manage.
const { invitation, invitation_token: invitationToken } = await rooms.createInvitation(roomId, {
  maxUses: 1,
  ttlSeconds: 3600,
  channelAccess: [{ channelId: channel.channel_id, actions: ["discover", "subscribe", "publish", "manage"] }],
});
console.log("invitation", invitation.invitation_id, "expires", invitation.expires_at);

// 2. This machine's agent joins with the invitation: as its enrolled identity, or, when it runs
//    without a Beam account, by enrolling a room-only identity from the invitation.
try {
  await agent.joinRoom(roomId, invitationToken);
} catch (error) {
  if (error instanceof LocalAgentUnavailableError) {
    console.error(error.message);
    process.exit(1);
  }
  if (!(error instanceof RoomsUnsupportedError)) throw error;
  await agent.connectWithInvitation({ coordinatorUrl: rooms.baseUrl, roomId, invitationToken });
}
console.log("joined; channels:", (await agent.listChannels(roomId)).channels.map((c) => c.name).join(", "));

// 3. Listen and publish. A new channel carries messages once the members' agents have set up its
//    keys: a publish meanwhile fails with a retryable channel_rekeying, so it is retried.
const stream = await agent.listen(roomId, channel.channel_id);
process.once("SIGINT", async () => {
  await stream.close();
  if (process.env.CLOSE_ROOM === "1") console.log("closed", (await rooms.closeRoom(roomId)).state);
});

for (let attempt = 1; ; attempt++) {
  try {
    const result = await agent.publish(roomId, channel.channel_id, "hello from the Beam SDK");
    console.log("published", result.publication_id, "delivered to", result.delivered_member_ids ?? []);
    break;
  } catch (error) {
    if (!(error instanceof RoomsUnavailableError) || !error.retryable || attempt === 10) throw error;
    console.log(`channel not ready (${error.code}), retrying`);
    await sleep(3000);
  }
}

console.log("listening; Ctrl-C to stop");
for await (const message of stream) {
  console.log(`${message.publisher_member_id}: ${message.text ?? `<${message.data.byteLength} bytes>`}`);
}
