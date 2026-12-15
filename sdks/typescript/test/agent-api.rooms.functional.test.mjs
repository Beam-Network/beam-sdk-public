// The Room platform operations of the local agent client against a fake agent on a real Unix
// socket: room streams over an HTTP upgrade, RPC (JSON and NDJSON answers), shared state keys
// and long waits, envelope v2 publishing and message provenance.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { AgentStream, BeamLocalAgentClient, isUnverifiedContent, messageProvenance } from "../dist/rooms/index.js";

const ROOM = "btr_room_abc";
const CHANNEL = "btr_channel_chat";
const CAPABILITIES = ["btr.rooms", "btr.message.listen", "room-streams/v1", "btr.room.rpc", "btr.room.state"];

/**
 * A fake agent on a Unix socket. `handler` answers plain requests; `upgrade` gets the requests
 * that ask to switch protocols, with the raw socket and their JSON body.
 */
async function fakeAgent(handler, { upgrade, clientOptions = {} } = {}) {
  const directory = mkdtempSync(join(tmpdir(), "beam-agent-rooms-"));
  const requests = [];
  const server = createServer(async (request, response) => {
    let raw = "";
    for await (const chunk of request) raw += chunk;
    const [path, query = ""] = request.url.split("?");
    const entry = { method: request.method, url: request.url, path, query: new URLSearchParams(query), headers: request.headers, body: raw ? JSON.parse(raw) : undefined };
    requests.push(entry);
    if (path === "/v1/status") return reply(response, 200, { ready: true, protocol_version: 14, protocol_min_version: 4, capabilities: CAPABILITIES });
    if ((await handler(entry, response)) !== false) return;
    reply(response, 404, { error: { code: "not_found", message: "no route" } });
  });
  server.on("upgrade", async (request, socket, head) => {
    const length = Number(request.headers["content-length"] ?? 0);
    let raw = head;
    while (raw.length < length) raw = Buffer.concat([raw, await new Promise((resolve) => socket.once("data", resolve))]);
    const [path, query = ""] = request.url.split("?");
    const entry = { method: request.method, url: request.url, path, query: new URLSearchParams(query), headers: request.headers, body: length ? JSON.parse(raw.subarray(0, length)) : undefined };
    requests.push(entry);
    upgrade(entry, socket);
  });
  const socketPath = join(directory, "agent.sock");
  await new Promise((resolve) => server.listen(socketPath, resolve));
  const client = new BeamLocalAgentClient({ socketPath, ...clientOptions });
  return {
    client,
    requests,
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      rmSync(directory, { recursive: true, force: true });
    }
  };
}

function reply(response, code, body, headers = {}) {
  response.writeHead(code, { "content-type": "application/json", ...headers });
  response.end(JSON.stringify(body));
}

function ndjson(response, lines) {
  response.writeHead(200, { "content-type": "application/x-ndjson" });
  for (const line of lines) response.write(JSON.stringify(line) + "\n");
  response.end();
}

async function readAll(socket) {
  const chunks = [];
  for await (const chunk of socket) chunks.push(chunk);
  return Buffer.concat(chunks).toString("utf8");
}

test("openRoomStream switches the connection to the stream's bytes, both ways, and end() is end of stream", async (t) => {
  const agent = await fakeAgent(() => false, {
    upgrade(entry, socket) {
      socket.write(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: beam-room-stream/1\r\n" +
          "Beam-Stream-Id: 7\r\nBeam-Stream-Member: btr_member_grace\r\nBeam-Stream-Channel: btr_channel_s\r\n" +
          "Beam-Stream-Lane: sync/v1\r\nBeam-Stream-Carrier: peer-stream/v1\r\n\r\nhello "
      );
      // Echo the stream upper-cased, and end it when the client does.
      socket.on("data", (chunk) => socket.write(chunk.toString("utf8").toUpperCase()));
      socket.on("end", () => socket.end());
    }
  });
  t.after(() => agent.close());
  const stream = await agent.client.openRoomStream(ROOM, { member_id: "btr_member_grace", lane: "sync/v1" }, { timeoutMs: 50 });
  assert.equal(stream.streamId, "7");
  assert.equal(stream.memberId, "btr_member_grace");
  assert.equal(stream.channelId, "btr_channel_s");
  assert.equal(stream.lane, "sync/v1");
  assert.equal(stream.carrier, "peer-stream/v1");
  const request = agent.requests.find((entry) => entry.path === `/v1/rooms/${ROOM}/streams`);
  assert.equal(request.headers.connection, "Upgrade");
  assert.equal(request.headers.upgrade, "beam-room-stream/1");
  assert.deepEqual(request.body, { member_id: "btr_member_grace", lane: "sync/v1" });
  // The call's timeout bounded the wait for the switch, not the stream's life.
  await new Promise((resolve) => setTimeout(resolve, 80));
  stream.socket.end("abc");
  assert.equal(await readAll(stream.socket), "hello ABC");
});

test("acceptRoomStream answers null when no stream came within the wait, which extends the call's timeout", async (t) => {
  const agent = await fakeAgent(() => false, {
    upgrade(entry, socket) {
      setTimeout(() => socket.end("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"), 120);
    }
  });
  t.after(() => agent.close());
  const client = new BeamLocalAgentClient({ socketPath: agent.client.socketPath, timeoutMs: 60 });
  assert.equal(await client.acceptRoomStream(ROOM, "sl_1", { waitSeconds: 1 }), null);
  assert.equal(agent.requests.at(-1).query.get("wait_seconds"), "1");
  await assert.rejects(client.acceptRoomStream(ROOM, "sl_1", { waitSeconds: -1 }), TypeError);
});

test("callMethod answers its result, or with stream: true an NDJSON stream of its events", async (t) => {
  const agent = await fakeAgent(({ path, headers, body }, response) => {
    if (path !== `/v1/rooms/${ROOM}/requests`) return false;
    const event = (type, extra = {}) => ({ type, request_id: "req-1", ...extra });
    if (body.stream) {
      assert.equal(headers.accept, "application/x-ndjson, application/json");
      return ndjson(response, [event("accepted"), event("part", { seq: 1, payload: { n: 1 } }), event("final", { payload: { n: 2 } })]);
    }
    assert.equal(headers.accept, "application/json");
    reply(response, 200, { request_id: "req-1", target_member_id: "btr_member_grace", method: "embed/v1", parts: null, final: event("final", { payload: { n: 2 } }) });
  });
  t.after(() => agent.close());
  const result = await agent.client.callMethod(ROOM, { method: "embed/v1", target_member_id: "btr_member_grace", payload: { text: "hi" } });
  assert.deepEqual(result.parts, []);
  assert.deepEqual(result.final.payload, { n: 2 });
  const stream = await agent.client.callMethod(ROOM, { method: "embed/v1", target_member_id: "btr_member_grace", stream: true });
  assert.ok(stream instanceof AgentStream);
  const seen = [];
  for await (const event of stream) seen.push(event.type);
  assert.deepEqual(seen, ["accepted", "part", "final"]);
});

test("a call's deadline extends the client's timeout; incoming requests stream and are answered with their claim", async (t) => {
  const agent = await fakeAgent(async ({ path, query, body }, response) => {
    if (path === `/v1/rooms/${ROOM}/requests`) {
      await new Promise((resolve) => setTimeout(resolve, 120));
      return reply(response, 200, { request_id: "req-2", target_member_id: "m", method: "slow", parts: [] });
    }
    if (path === `/v1/rooms/${ROOM}/requests/incoming`) {
      assert.equal(query.get("stream"), "true");
      assert.equal(query.get("method"), "embed/v1,rank");
      const request = { room_id: ROOM, request_id: "req-3", caller_member_id: "btr_member_grace", method: "rank", deadline: "2026-12-13T10:00:00Z", received_at: "2026-12-13T09:59:00Z", payload: [3, 1, 2], claim_token: "ct_1" };
      return ndjson(response, [{ type: "request", request }, { type: "cancel", request_id: "req-0" }]);
    }
    if (path === `/v1/rooms/${ROOM}/requests/req-3/respond`) {
      assert.deepEqual(body, { type: "final", payload: [1, 2, 3], claim_token: "ct_1" });
      return reply(response, 200, { request_id: "req-3", type: "final", ended: true });
    }
    return false;
  });
  t.after(() => agent.close());
  const client = new BeamLocalAgentClient({ socketPath: agent.client.socketPath, timeoutMs: 60 });
  const result = await client.callMethod(ROOM, { method: "slow", target_member_id: "m", timeout_ms: 500 });
  assert.equal(result.request_id, "req-2");

  const incoming = await client.incomingRequests(ROOM, { methods: ["embed/v1", "rank"], stream: true });
  for await (const event of incoming) {
    if (event.type !== "request") continue;
    const answer = await client.respondRequest(ROOM, event.request.request_id, {
      type: "final",
      payload: [...event.request.payload].sort(),
      claim_token: event.request.claim_token
    });
    assert.equal(answer.ended, true);
  }
});

test("a state key travels as one path segment, a / as %2F; a write waits for its outcome past the client timeout", async (t) => {
  const agent = await fakeAgent(async ({ method, url, body }, response) => {
    if (method === "PUT" && url === `/v1/rooms/${ROOM}/states/notes/keys/docs%2Fa%20b`) {
      assert.deepEqual(body, { value: { title: "A" }, if_absent: true, wait_ms: 400 });
      await new Promise((resolve) => setTimeout(resolve, 120));
      return reply(response, 200, { state: "notes", op_id: "sop_1", outcome: "applied", version: 1 });
    }
    if (method === "GET" && url === `/v1/rooms/${ROOM}/states/notes/keys/docs%2Fa%20b`) {
      return reply(response, 200, { state: "notes", entry: { key: "docs/a b", value: { title: "A" }, version: 1 } });
    }
    return false;
  });
  t.after(() => agent.close());
  const client = new BeamLocalAgentClient({ socketPath: agent.client.socketPath, timeoutMs: 60 });
  const write = await client.setStateKey(ROOM, "notes", "docs/a b", { value: { title: "A" }, if_absent: true, wait_ms: 400 });
  assert.equal(write.outcome, "applied");
  const read = await client.getStateKey(ROOM, "notes", "docs/a b");
  assert.deepEqual(read.entry.value, { title: "A" });
  await assert.rejects(client.getStateKey(ROOM, "notes", ".."), TypeError);
  await assert.rejects(client.getState(ROOM, "a/b"), TypeError, "a state name is one ID");
});

test("publish sends the envelope v2 fields; provenance reads content_verified and the keeper source", async (t) => {
  const delivery = (id, extra) => ({ publication_id: id, publisher_member_id: "btr_member_grace", content_type: "text/plain", payload: "aGk=", received_at: "2026-12-13T09:00:00Z", ...extra });
  const agent = await fakeAgent(({ method, path, body }, response) => {
    if (method === "POST" && path === `/v1/rooms/${ROOM}/channels/${CHANNEL}/publish`) {
      return reply(response, 200, { room_id: ROOM, channel_id: CHANNEL, publication_id: "btr_pub_9", channel_seq: 12, echo: body });
    }
    if (path === `/v1/rooms/${ROOM}/channels/${CHANNEL}/listen`) {
      return ndjson(response, [
        // An agent before the keeper leaves content_verified out.
        delivery("btr_pub_1", {}),
        delivery("btr_pub_2", { content_verified: true, envelope_version: 2, mentions_source: "sender" }),
        delivery("btr_pub_3", { content_verified: false, source: { kind: "keeper", member_id: "btr_member_keeper" } })
      ]);
    }
    return false;
  });
  t.after(() => agent.close());
  const result = await agent.client.publish(ROOM, CHANNEL, "@grace done", {
    kind: "task.done",
    schemaRef: "acme/task@1",
    replyTo: "btr_pub_1",
    threadRoot: "btr_pub_0",
    mentions: ["grace"],
    correlationId: "c-1",
    relatesTo: { type: "reaction", publication_id: "btr_pub_1", key: "+1" },
    envelope: "v2"
  });
  assert.equal(result.channel_seq, 12);
  assert.deepEqual(result.echo, {
    literal: "@grace done",
    content_type: "text/plain",
    persistence: { mode: "none" },
    kind: "task.done",
    schema_ref: "acme/task@1",
    reply_to_publication_id: "btr_pub_1",
    thread_root_publication_id: "btr_pub_0",
    mentions: ["grace"],
    correlation_id: "c-1",
    relates_to: { type: "reaction", publication_id: "btr_pub_1", key: "+1" },
    envelope: "v2"
  });
  const seen = [];
  for await (const message of await agent.client.listen(ROOM, CHANNEL)) seen.push([messageProvenance(message), isUnverifiedContent(message)]);
  assert.deepEqual(seen, [
    [{ verified: undefined, keeperMemberId: undefined, envelopeVersion: 1, mentionsSource: undefined }, false],
    [{ verified: true, keeperMemberId: undefined, envelopeVersion: 2, mentionsSource: "sender" }, false],
    [{ verified: false, keeperMemberId: "btr_member_keeper", envelopeVersion: 1, mentionsSource: undefined }, true]
  ]);
});
