// The local agent client against a fake agent on a real Unix socket, and on a loopback TCP
// listener with an app token: negotiation, errors, idempotency, streams, history, whispers,
// events, inbox consumers, capabilities and the app-token transport.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { inspect } from "node:util";

import {
  AgentStream,
  BeamLocalAgentClient,
  LocalAgentUnavailableError,
  RoomsAuthenticationError,
  RoomsCapabilityUnavailableError,
  RoomsConflictError,
  RoomsError,
  RoomsStreamEndedError,
  RoomsUnavailableError,
  RoomsUnsupportedError
} from "../dist/rooms/index.js";

const ROOM = "btr_room_abc";
const CHANNEL = "btr_channel_chat";
const MEMBER = "btr_member_ada";
const TOKEN = "beam_app_secret_token_value";
const EVERYTHING = [
  "btr.rooms",
  "btr.message.listen",
  "btr.message.history",
  "btr.message.whisper",
  "btr.message.metadata.v1",
  "btr.events.v1",
  "btr.inbox.v1",
  "btr.whisper.history",
  "btr.room.keep",
  "btr.webhook.host",
  "btr.webhook.host.exec",
  "local.api.tokens"
];

function status(capabilities = EVERYTHING) {
  return { ready: true, daemon_version: "1.9.0", protocol_version: 14, protocol_min_version: 4, capabilities };
}

/** A fake agent on a Unix socket, or with `tcp` on a loopback port reached with an app token. */
async function fakeAgent(handler, { tcp = false, clientOptions = {} } = {}) {
  const directory = mkdtempSync(join(tmpdir(), "beam-agent-api-"));
  const requests = [];
  const server = createServer(async (request, response) => {
    let raw = "";
    for await (const chunk of request) raw += chunk;
    const [path, query = ""] = request.url.split("?");
    const entry = { method: request.method, url: request.url, path, query: new URLSearchParams(query), headers: request.headers, body: raw ? JSON.parse(raw) : undefined, request, response };
    requests.push(entry);
    // A handler that returns false leaves the answer to the default: the full status, or a 404.
    if ((await handler(entry)) !== false) return;
    if (path === "/v1/status") return reply(response, 200, status());
    reply(response, 404, { error: { code: "not_found", message: "no route" } });
  });
  let client;
  if (tcp) {
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    client = new BeamLocalAgentClient({ url: `http://127.0.0.1:${server.address().port}`, appToken: TOKEN, ...clientOptions });
  } else {
    const socketPath = join(directory, "agent.sock");
    await new Promise((resolve) => server.listen(socketPath, resolve));
    client = new BeamLocalAgentClient({ socketPath, ...clientOptions });
  }
  return {
    client,
    requests,
    server,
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

function ndjson(response, lines, headers = {}, { end = true } = {}) {
  response.writeHead(200, { "content-type": "application/x-ndjson", "beam-stream-ready": "true", ...headers });
  for (const line of lines) response.write(JSON.stringify(line) + "\n");
  if (end) response.end();
  else response.flushHeaders();
}

const publisher = { member_id: "btr_member_grace", display_name: "Grace", kind: "agent", role_ids: [], is_room_owner: false };

function delivery(id, text, extra = {}) {
  return {
    publication_id: id,
    publisher_member_id: "btr_member_grace",
    publisher_sequence: 1,
    content_type: "text/plain",
    payload: Buffer.from(text).toString("base64"),
    text,
    relay_id: "r1",
    plan_version: 1,
    received_at: "2026-12-12T09:30:00.123Z",
    publisher,
    mentions: [MEMBER],
    mentions_me: true,
    ...extra
  };
}

test("Beam-Client names the application; a malformed name is refused before anything is sent", async (t) => {
  const agent = await fakeAgent(({ response }) => reply(response, 200, status()), { clientOptions: { clientName: "acme-notes/1.4.2" } });
  t.after(() => agent.close());
  await agent.client.getStatus();
  assert.equal(agent.requests[0].headers["beam-client"], "acme-notes/1.4.2");
  assert.equal(agent.requests[0].headers["beam-local-api-min"], "14");
  assert.equal(agent.requests[0].headers["beam-local-api-max"], "14");
  assert.equal(agent.requests[0].headers["beam-cli-version"], undefined);

  for (const name of ["acme", "acme/1.0/extra", "-acme/1.0", "acme notes/1.0", `${"a".repeat(65)}/1`]) {
    assert.throws(() => new BeamLocalAgentClient({ socketPath: "/nowhere", clientName: name }), TypeError, name);
  }
  const anonymous = new BeamLocalAgentClient({ transport: async (request) => {
    assert.equal(request.headers["beam-client"], undefined);
    throw new Error("stop");
  } });
  await assert.rejects(anonymous.getStatus(), /stop/);
});

test("an error answer keeps the agent's code, retryability, details and Retry-After (seconds or an HTTP date)", async (t) => {
  const later = new Date(Date.now() + 30_000).toUTCString();
  const agent = await fakeAgent(({ path, response }) => {
    if (path.endsWith("/publish")) {
      return reply(response, 503, { error: { code: "channel_rekeying", message: "re-keying", retryable: true, details: { phase: "rekeying" } } }, { "retry-after": "7" });
    }
    if (path === "/v1/events") return reply(response, 503, { error: { code: "events_stream_limit", message: "32 streams", retryable: true } }, { "retry-after": later });
    if (path.endsWith("/whispers/btr_member_ada")) {
      return reply(response, 409, { error: { code: "message_idempotency_conflict", message: "other content", retryable: false, details: {} } });
    }
    return false;
  });
  t.after(() => agent.close());

  const rekeying = await agent.client.publish(ROOM, CHANNEL, "hi").catch((error) => error);
  assert.ok(rekeying instanceof RoomsUnavailableError);
  assert.equal(rekeying.code, "channel_rekeying");
  assert.equal(rekeying.retryable, true);
  assert.equal(rekeying.retryAfter, 7);
  assert.equal(rekeying.details.phase, "rekeying");

  const busy = await agent.client.streamEvents().catch((error) => error);
  assert.equal(busy.code, "events_stream_limit");
  assert.ok(busy.retryAfter >= 28 && busy.retryAfter <= 31, `retryAfter ${busy.retryAfter}`);

  const conflict = await agent.client.whisper(ROOM, MEMBER, "psst", { idempotencyKey: "w-1" }).catch((error) => error);
  assert.ok(conflict instanceof RoomsConflictError);
  assert.equal(conflict.retryable, false);
});

test("a change carries the caller's Idempotency-Key, or a fresh one; a key that cannot be one is refused", async (t) => {
  const agent = await fakeAgent(({ response }) => reply(response, 200, { publication_id: "btr_pub_w", channel_id: "btr_channel_pair" }));
  t.after(() => agent.close());
  await agent.client.whisper(ROOM, MEMBER, "psst", { idempotencyKey: "whisper-1" });
  await agent.client.whisper(ROOM, MEMBER, new Uint8Array([1, 2, 3]), { contentType: "application/octet-stream" });
  assert.equal(agent.requests[0].headers["idempotency-key"], "whisper-1");
  assert.match(agent.requests[1].headers["idempotency-key"], /^[0-9a-f-]{36}$/);
  assert.deepEqual(agent.requests[0].body, { text: "psst", content_type: "text/plain" });
  assert.deepEqual(agent.requests[1].body, { payload_base64: "AQID", content_type: "application/octet-stream" });
  assert.equal(agent.requests[0].path, `/v1/rooms/${ROOM}/whispers/${MEMBER}`);

  await assert.rejects(agent.client.whisper(ROOM, MEMBER, "x", { idempotencyKey: "k".repeat(256) }), TypeError);
  await assert.rejects(agent.client.whisper(ROOM, MEMBER, "x", { idempotencyKey: "has space" }), TypeError);
  await assert.rejects(agent.client.whisper(ROOM, MEMBER, ""), TypeError);
  await assert.rejects(agent.client.publish(ROOM, CHANNEL, new Uint8Array(900 * 1024)), /1 MiB/);
  assert.equal(agent.requests.length, 2, "refused locally, nothing sent");
  assert.match(BeamLocalAgentClient.newIdempotencyKey(), /^[0-9a-f-]{36}$/);
});

test("history reads a channel's kept messages with their metadata, and historyPages follows next_since", async (t) => {
  const pages = {
    "": { room_id: ROOM, channel_id: CHANNEL, messages: [delivery("btr_pub_1", "one", { mentions: null, expires_at: "2026-12-13T00:00:00Z", inbox_record_id: "i1" })], has_more: true, next_since: "btr_pub_1", retention: { mode: "receiver_local" } },
    btr_pub_1: { room_id: ROOM, channel_id: CHANNEL, messages: null, has_more: true, next_since: "btr_pub_2", retention: {} },
    btr_pub_2: { room_id: ROOM, channel_id: CHANNEL, messages: [delivery("btr_pub_3", "three")], has_more: false, retention: {} }
  };
  const agent = await fakeAgent(({ query, response }) => reply(response, 200, pages[query.get("since") ?? ""]));
  t.after(() => agent.close());

  const page = await agent.client.history(ROOM, CHANNEL, { limit: 1 });
  assert.equal(agent.requests[0].url, `/v1/rooms/${ROOM}/channels/${CHANNEL}/history?limit=1`);
  assert.equal(page.messages[0].text, "one");
  assert.deepEqual([...page.messages[0].data], [...Buffer.from("one")]);
  assert.deepEqual(page.messages[0].mentions, [], "a null array is read as []");
  assert.equal(page.messages[0].publisher.display_name, "Grace");

  const texts = [];
  for await (const message of agent.client.historyPages(ROOM, CHANNEL)) texts.push(message.text);
  assert.deepEqual(texts, ["one", "three"]);
  assert.deepEqual(agent.requests.slice(1).map((entry) => entry.query.get("since")), [null, "btr_pub_1", "btr_pub_2"]);
});

test("a listen with history exposes the stream headers, and the agent ending it is not an error", async (t) => {
  const agent = await fakeAgent(({ response }) =>
    ndjson(response, [delivery("btr_pub_1", "kept", { transport: "local-history" }), delivery("btr_pub_2", "live")], { "beam-listen-retained": "true", "beam-listen-history": "true" })
  );
  t.after(() => agent.close());
  const stream = await agent.client.listen(ROOM, CHANNEL, { history: true, since: new Date("2026-12-12T09:00:00Z") });
  assert.ok(stream instanceof AgentStream);
  assert.equal(stream.ready, true);
  assert.equal(stream.retained, true);
  assert.equal(stream.history, true);
  assert.equal(agent.requests[0].query.get("history"), "true");
  assert.equal(agent.requests[0].query.get("since"), "2026-12-12T09:00:00.000Z");
  const seen = [];
  for await (const message of stream) seen.push([message.transport, message.text, message.mentions_me, message.publisher.member_id]);
  assert.deepEqual(seen, [
    ["local-history", "kept", true, "btr_member_grace"],
    [undefined, "live", true, "btr_member_grace"]
  ]);
  assert.equal(stream.endedByAgent, true);
});

test("listenWhispers yields the whispers of every pair channel with their sender", async (t) => {
  const agent = await fakeAgent(({ response }) => ndjson(response, [delivery("btr_pub_w", "psst", { channel_id: "btr_channel_pair", member_id: "btr_member_grace" })]));
  t.after(() => agent.close());
  const stream = await agent.client.listenWhispers(ROOM, { memberId: "btr_member_grace" });
  assert.equal(agent.requests[0].url, `/v1/rooms/${ROOM}/whispers/listen?member_id=btr_member_grace`);
  const whispers = [];
  for await (const whisper of stream) whispers.push(whisper);
  const [whisper] = whispers;
  assert.equal(whisper.member_id, "btr_member_grace");
  assert.equal(whisper.channel_id, "btr_channel_pair");
  assert.equal(new TextDecoder().decode(whisper.data), "psst");
});

test("streamEvents yields events and rejects with RoomsStreamEndedError when the agent drops some", async (t) => {
  const agent = await fakeAgent(({ path, response }) => {
    if (path !== "/v1/events") return false;
    ndjson(response, [
      { event_id: "e1.1.m.r.c.p", type: "message", at: "2026-12-12T09:30:00Z", room_id: ROOM, channel_id: CHANNEL, message: delivery("btr_pub_1", "@Ada hi") },
      { event_id: "e1.2.mj.r.-.m", type: "member.joined", at: "2026-12-12T09:30:01Z", room_id: ROOM, member_id: MEMBER, member: { member_id: MEMBER, is_room_owner: false, role_ids: null } },
      { type: "stream.ended", at: "2026-12-12T09:30:02Z", reason: "lagging", resume_since: "e1.2.mj.r.-.m" }
    ]);
  });
  t.after(() => agent.close());
  const stream = await agent.client.streamEvents({ rooms: [ROOM], types: ["message", "member.joined"], mentions: "me", since: "e1.0" });
  const call = agent.requests.find((entry) => entry.path === "/v1/events");
  assert.equal(call.query.get("rooms"), ROOM);
  assert.equal(call.query.get("types"), "message,member.joined");
  assert.equal(call.query.get("mentions"), "me");
  const events = [];
  const ended = await (async () => {
    for await (const event of stream) events.push(event);
  })().catch((error) => error);
  assert.deepEqual(events.map((event) => event.type), ["message", "member.joined"]);
  assert.equal(new TextDecoder().decode(events[0].message.data), "@Ada hi");
  assert.deepEqual(events[1].member.role_ids, []);
  assert.ok(ended instanceof RoomsStreamEndedError, `got ${ended?.name}`);
  assert.equal(ended.code, "lagging");
  assert.equal(ended.resumeSince, "e1.2.mj.r.-.m");
  assert.equal(ended.retryable, true);
  assert.ok(ended instanceof RoomsError);
});

test("an inbox consumer reads a batch, long-polls past the client timeout, and acks", async (t) => {
  const agent = await fakeAgent(({ method, path, query, response }) => {
    if (path === "/v1/inbox") {
      return setTimeout(
        () => reply(response, 200, { consumer: query.get("consumer"), events: [{ event_id: "e1.3", type: "whisper", at: "2026-12-12T09:31:00Z", message: delivery("btr_pub_w", "psst") }], has_more: false, next_ack: "e1.3" }),
        150
      );
    }
    if (path === "/v1/inbox/triage/ack" && method === "POST") return reply(response, 200, { consumer: "triage", cursor: "e1.3", advanced: true });
    return false;
  }, { clientOptions: { timeoutMs: 100 } });
  t.after(() => agent.close());
  const batch = await agent.client.readEventInbox("triage", { waitSeconds: 1, mentions: "me", whispers: true, limit: 10 });
  const read = agent.requests.find((entry) => entry.path === "/v1/inbox");
  assert.equal(read.query.get("wait"), "1s");
  assert.equal(read.query.get("whispers"), "true");
  assert.equal(new TextDecoder().decode(batch.events[0].message.data), "psst");
  const ack = await agent.client.ackEventInbox("triage", batch.next_ack);
  assert.equal(ack.advanced, true);
  assert.deepEqual(agent.requests.at(-1).body, { event_id: "e1.3" });
  assert.equal(agent.requests.filter((entry) => entry.path === "/v1/status").length, 1, "the capabilities are read once");
});

test("an experimental operation is refused without being sent when the agent does not serve it, and the status is read again when it was missing", async (t) => {
  let capabilities = ["btr.rooms"];
  const agent = await fakeAgent(({ path, response }) => {
    if (path === "/v1/status") return reply(response, 200, status(capabilities));
    if (path === `/v1/rooms/${ROOM}/keep`) return reply(response, 200, { room_id: ROOM, keep: true, agent_keeps_messages: true, whispers_kept: true, channels: null });
    return reply(response, 503, { error: { code: "keep_unavailable", message: "gone", retryable: true } });
  });
  t.after(() => agent.close());

  const refused = await agent.client.keepRoom(ROOM).catch((error) => error);
  assert.ok(refused instanceof RoomsCapabilityUnavailableError);
  assert.equal(refused.capability, "btr.room.keep");
  assert.equal(refused.code, "capability_unavailable");
  assert.deepEqual(agent.requests.map((entry) => entry.path), ["/v1/status"]);

  capabilities = ["btr.rooms", "btr.room.keep"];
  const kept = await agent.client.keepRoom(ROOM);
  assert.deepEqual(kept.channels, []);
  assert.deepEqual(agent.requests.map((entry) => `${entry.method} ${entry.path}`), ["GET /v1/status", "GET /v1/status", `PUT /v1/rooms/${ROOM}/keep`]);
  assert.equal(await agent.client.hasCapability("btr.room.keep"), true);
});

test("an app token reaches the loopback listener with Authorization: Bearer, and never shows in errors", async (t) => {
  const agent = await fakeAgent(({ path, headers, response }) => {
    if (headers.authorization !== `Bearer ${TOKEN}`) return reply(response, 401, { error: { code: "app_token_invalid", message: "unknown token" } }, { "www-authenticate": 'Bearer realm="beam-agent"' });
    if (path === "/v1/status") return reply(response, 403, { error: { code: "app_token_scope_denied", message: "scope", details: { required_scope: "status:read" } } });
    if (path.endsWith("/whispers/history")) return reply(response, 200, { room_id: ROOM, whispers: [delivery("btr_pub_w", "psst", { event_id: "e1.4", channel_id: "c", member_id: "m" })], has_more: false });
    return reply(response, 403, { error: { code: "app_token_route_not_allowed", message: "owner only" } });
  }, { tcp: true });
  t.after(() => agent.close());

  assert.equal(agent.client.socketPath, null);
  assert.match(agent.client.url, /^http:\/\/127\.0\.0\.1:\d+$/);
  // The status needs status:read, which this token lacks: the agent decides on the experimental call.
  const page = await agent.client.listWhisperHistory(ROOM, { limit: 5 });
  assert.equal(page.whispers[0].text, "psst");
  assert.equal(agent.requests.at(-1).headers.authorization, `Bearer ${TOKEN}`);
  assert.equal(agent.requests.at(-1).headers["beam-local-api-max"], "14");

  const refused = await agent.client.streamEvents().catch((error) => error);
  assert.equal(refused.code, "app_token_route_not_allowed");
  assert.ok(!inspect(refused).includes(TOKEN));

  const wrong = new BeamLocalAgentClient({ url: agent.client.url, appToken: "beam_app_wrong" });
  const unauthorized = await wrong.listRooms().catch((error) => error);
  assert.ok(unauthorized instanceof RoomsAuthenticationError);
  assert.equal(unauthorized.code, "app_token_invalid");
  assert.ok(!inspect(unauthorized).includes("beam_app_wrong"));
});

test("the app listener must be plain http on a loopback host; an app token never goes anywhere else", async () => {
  for (const url of [
    "http://10.0.0.5:8640",
    "http://192.168.1.2:8640",
    "http://example.com:8640",
    "http://127.0.0.1.example.com:8640",
    "http://[2001:db8::1]:8640",
    "https://127.0.0.1:8640",
    "http://user:pass@127.0.0.1:8640",
    "http://127.0.0.1:8640/v1",
    "http://127.0.0.1:8640?x=1",
    "not a url"
  ]) {
    assert.throws(() => new BeamLocalAgentClient({ url, appToken: TOKEN }), TypeError, url);
  }
  for (const url of ["http://127.0.0.1:8640", "http://127.1.2.3:8640", "http://[::1]:8640", "http://localhost:8640", "http://LOCALHOST:8640/"]) {
    assert.doesNotThrow(() => new BeamLocalAgentClient({ url, appToken: TOKEN }), url);
  }
  assert.throws(() => new BeamLocalAgentClient({ url: "http://127.0.0.1:8640" }), /both url and appToken/);
  assert.throws(() => new BeamLocalAgentClient({ appToken: TOKEN }), /both url and appToken/);
  assert.throws(() => new BeamLocalAgentClient({ url: "http://127.0.0.1:8640", appToken: TOKEN, socketPath: "/x" }), /not both/);
  assert.throws(() => new BeamLocalAgentClient({ url: "http://127.0.0.1:8640", appToken: "with space" }), TypeError);

  // Nothing listens there: the client says so, without the token.
  const closed = new BeamLocalAgentClient({ url: "http://127.0.0.1:9", appToken: TOKEN });
  const error = await closed.getStatus().catch((caught) => caught);
  assert.ok(error instanceof LocalAgentUnavailableError, `got ${error?.name}`);
  assert.ok(!inspect(error).includes(TOKEN));
});

test("readInboxObject streams an object's bytes, with a range", async (t) => {
  const agent = await fakeAgent(({ headers, response }) => {
    response.writeHead(206, { "content-type": "application/octet-stream", "content-range": "bytes 0-3/10" });
    response.end(Buffer.from([headers.range === "bytes=0-3" ? 1 : 0, 2, 3, 4]));
  });
  t.after(() => agent.close());
  const download = await agent.client.readInboxObject(ROOM, "btr_transfer_1", { range: "bytes=0-3" });
  assert.equal(download.status, 206);
  assert.equal(download.headers["content-range"], "bytes 0-3/10");
  assert.deepEqual([...(await download.bytes())], [1, 2, 3, 4]);
});

test("request() calls any route with the negotiation headers and returns its JSON", async (t) => {
  const agent = await fakeAgent(({ response }) => reply(response, 200, { network: "ok" }));
  t.after(() => agent.close());
  assert.deepEqual(await agent.client.request("GET", "/v1/network", { query: { verbose: true, skip: undefined } }), { network: "ok" });
  assert.equal(agent.requests[0].url, "/v1/network?verbose=true");
  assert.equal(agent.requests[0].headers["beam-local-api-min"], "14");
  await assert.rejects(agent.client.request("GET", "v1/network"), TypeError);
  await assert.rejects(agent.client.request("GET", "/v1/network?x=1"), TypeError);
  await assert.rejects(agent.client.request("GET", "//evil.example/v1/network"), TypeError);
});

test("a 503 answer makes the client read the capabilities again", async (t) => {
  let calls = 0;
  const agent = await fakeAgent(({ path, response }) => {
    if (path === "/v1/status") return reply(response, 200, status());
    calls += 1;
    if (calls === 1) return reply(response, 200, { room_id: ROOM, keep: true, agent_keeps_messages: true, whispers_kept: true, channels: [] });
    return reply(response, 503, { error: { code: "btr_capability_unavailable", message: "not enrolled", retryable: false } });
  });
  t.after(() => agent.close());
  await agent.client.getRoomKeep(ROOM);
  await agent.client.getRoomKeep(ROOM).catch(() => {});
  await agent.client.getRoomKeep(ROOM).catch(() => {});
  assert.deepEqual(agent.requests.map((entry) => entry.path).filter((path) => path === "/v1/status").length, 2);
});

test("an error of a change carries its Idempotency-Key, to send the same change again", async (t) => {
  const agent = await fakeAgent(({ path, response }) => {
    if (path.endsWith("/publish")) return reply(response, 503, { error: { code: "relay_unavailable", message: "no relay", retryable: true } });
    return false;
  });
  t.after(() => agent.close());
  const chosen = await agent.client.publish(ROOM, CHANNEL, "hi", { idempotencyKey: "pub-1" }).catch((error) => error);
  assert.equal(chosen.idempotencyKey, "pub-1");
  const fresh = await agent.client.publish(ROOM, CHANNEL, "hi").catch((error) => error);
  assert.equal(fresh.idempotencyKey, agent.requests.at(-1).headers["idempotency-key"]);
  const read = await agent.client.getRoom(ROOM).catch((error) => error);
  assert.equal(read.idempotencyKey, null, "a read carries no key");
});

test("a broken connection is retryable under an idempotency key, and not for a change without one", async (t) => {
  const agent = await fakeAgent(({ path, request }) => {
    if (path === "/v1/status") return false;
    request.socket.destroy();
  });
  t.after(() => agent.close());
  const keyed = await agent.client.publish(ROOM, CHANNEL, "hi", { idempotencyKey: "pub-2" }).catch((error) => error);
  assert.ok(keyed instanceof RoomsUnavailableError);
  assert.equal(keyed.retryable, true);
  assert.equal(keyed.idempotencyKey, "pub-2");
  const read = await agent.client.getRoom(ROOM).catch((error) => error);
  assert.equal(read.retryable, true, "a read can be sent again");
  const unkeyed = await agent.client.refreshRoom(ROOM).catch((error) => error);
  assert.ok(unkeyed instanceof RoomsUnavailableError);
  assert.equal(unkeyed.retryable, false);
  assert.match(unkeyed.message, /no idempotency key/);
});

test("a call times out, with its key; a stream's timeout bounds only the wait for its headers", async (t) => {
  const agent = await fakeAgent(({ path, query, response }) => {
    if (path === "/v1/status") return false;
    if (path.endsWith("/publish")) return; // never answers
    if (path.endsWith("/listen") && query.get("history") === "true") return; // never sends its headers
    if (path.endsWith("/listen")) {
      ndjson(response, [], {}, { end: false });
      setTimeout(() => {
        response.write(JSON.stringify(delivery("btr_pub_late", "late")) + "\n");
        response.end();
      }, 250);
    }
  }, { clientOptions: { timeoutMs: 100 } });
  t.after(() => agent.close());

  const late = await agent.client.publish(ROOM, CHANNEL, "hi", { idempotencyKey: "pub-3" }).catch((error) => error);
  assert.equal(late.name, "TimeoutError");
  assert.equal(late.idempotencyKey, "pub-3");
  await assert.rejects(agent.client.publish(ROOM, CHANNEL, "hi", { timeoutMs: -1 }), TypeError);

  const silent = await agent.client.listen(ROOM, CHANNEL, { history: true }).catch((error) => error);
  assert.equal(silent.name, "TimeoutError");

  const stream = await agent.client.listen(ROOM, CHANNEL);
  const seen = [];
  for await (const message of stream) seen.push(message.publication_id);
  assert.deepEqual(seen, ["btr_pub_late"], "the stream outlives the call's timeout");
});

test("a download stopped by the caller's signal rejects with the signal's reason", async (t) => {
  const agent = await fakeAgent(({ response }) => {
    response.writeHead(200, { "content-type": "application/octet-stream" });
    response.write(Buffer.alloc(16));
  });
  t.after(() => agent.close());
  const controller = new AbortController();
  const download = await agent.client.readInboxObject(ROOM, "btr_transfer_2", { signal: controller.signal, timeoutMs: 50 });
  const reading = download.bytes();
  await new Promise((resolve) => setTimeout(resolve, 120));
  controller.abort(new Error("stop"));
  await assert.rejects(reading, /stop/);
});

test("a route an older agent does not know (plain 404 or 405) is RoomsUnsupportedError", async (t) => {
  const agent = await fakeAgent(({ path, response }) => {
    if (path === "/v1/status") return false;
    response.writeHead(path.endsWith("/memberships") ? 405 : 404, { "content-type": "text/plain" });
    response.end(path.endsWith("/memberships") ? "Method Not Allowed" : "404 page not found");
  });
  t.after(() => agent.close());
  await assert.rejects(agent.client.listMemberships(ROOM), RoomsUnsupportedError);
  await assert.rejects(agent.client.getRoom(ROOM), RoomsUnsupportedError);
  await assert.rejects(agent.client.readEventInbox("triage", { rooms: [] }), TypeError);
});

test("the app token never goes through the process's global HTTP agent (a proxy agent, a pool)", async (t) => {
  const { default: http } = await import("node:http");
  const original = http.globalAgent;
  let used = 0;
  // A proxy-like global agent: a subclass, so that a client instantiating its class again
  // (`agent: false`) would go through it too.
  class SpyAgent extends http.Agent {
    createConnection(...args) {
      used += 1;
      return super.createConnection(...args);
    }
  }
  http.globalAgent = new SpyAgent();
  t.after(() => {
    http.globalAgent = original;
  });
  const agent = await fakeAgent(({ response }) => reply(response, 200, status()), { tcp: true });
  t.after(() => agent.close());
  await agent.client.getStatus();
  assert.equal(agent.requests[0].headers.authorization, `Bearer ${TOKEN}`);
  assert.equal(used, 0);
});

test("a timeout signal shared by calls rejects each with the caller's reason, left as it was", async (t) => {
  const agent = await fakeAgent(({ path }) => {
    if (path === "/v1/status") return false;
    // never answers
  });
  t.after(() => agent.close());
  const signal = AbortSignal.timeout(80);
  const results = await Promise.allSettled([
    agent.client.publish(ROOM, CHANNEL, "a", { signal, idempotencyKey: "a-1" }),
    agent.client.publish(ROOM, CHANNEL, "b", { signal, idempotencyKey: "b-1" })
  ]);
  for (const result of results) {
    assert.equal(result.status, "rejected");
    assert.equal(result.reason, signal.reason, "the caller's own reason");
  }
  assert.equal(Object.hasOwn(signal.reason, "idempotencyKey"), false, "the caller's object is not changed");
});

test("request() and connectWithInvitation name the key of a change that failed; PUT, DELETE and keyed bodies stay retryable", async (t) => {
  const agent = await fakeAgent(({ path, request }) => {
    if (path === "/v1/status") return false;
    request.socket.destroy();
  });
  t.after(() => agent.close());
  const raw = await agent.client.request("POST", "/v1/custom", { idempotencyKey: "raw-1" }).catch((error) => error);
  assert.ok(raw instanceof RoomsUnavailableError);
  assert.equal(raw.idempotencyKey, "raw-1");
  assert.equal(raw.retryable, true);
  const unkeyed = await agent.client.request("POST", "/v1/custom").catch((error) => error);
  assert.equal(unkeyed.retryable, false);

  const connect = await agent.client
    .connectWithInvitation({ coordinatorUrl: "https://coordinator.example", roomId: ROOM, invitationToken: "inv" })
    .catch((error) => error);
  assert.equal(connect.idempotencyKey, agent.requests.at(-1).headers["idempotency-key"]);
  assert.equal(connect.retryable, true);

  const kept = await agent.client.keepRoom(ROOM).catch((error) => error);
  assert.equal(kept.retryable, true, "a PUT may be sent again");
  const object = await agent.client
    .publishObject(ROOM, CHANNEL, { file: "/tmp/report.pdf", target_member_ids: [MEMBER], ttl_seconds: 600, idempotency_key: "obj-1" })
    .catch((error) => error);
  assert.equal(object.retryable, true);
  assert.equal(object.idempotencyKey, "obj-1");
});

test("the capability check honours the call's timeout; a cancel sends the caller's key", async (t) => {
  let hang = true;
  const agent = await fakeAgent(({ path, response }) => {
    if (path === "/v1/status" && hang) return; // never answers
    if (path.endsWith("/cancel")) return reply(response, 200, { object: { publication_id: "btr_pub_o" } });
    return false;
  }, { clientOptions: { timeoutMs: 5_000 } });
  t.after(() => agent.close());
  const started = Date.now();
  const late = await agent.client.getRoomKeep(ROOM, { timeoutMs: 100 }).catch((error) => error);
  assert.equal(late.name, "TimeoutError");
  assert.ok(Date.now() - started < 1_000, "bounded by the call's timeoutMs");
  hang = false;

  const cancelled = await agent.client.cancelObject(ROOM, CHANNEL, "btr_pub_o", { idempotencyKey: "cancel-1" });
  assert.equal(cancelled.publication_id, "btr_pub_o");
  assert.equal(agent.requests.at(-1).headers["idempotency-key"], "cancel-1");
  await agent.client.cancelObject(ROOM, CHANNEL, "btr_pub_o");
  assert.equal(agent.requests.at(-1).headers["idempotency-key"], undefined, "none unless the caller gives one");
});

test("query values the agent would refuse are refused before sending", async (t) => {
  const agent = await fakeAgent(() => false);
  t.after(() => agent.close());
  await assert.rejects(agent.client.readEventInbox(""), TypeError);
  await assert.rejects(agent.client.readEventInbox("triage", { waitSeconds: 5, timeoutMs: -1 }), TypeError);
  await assert.rejects(agent.client.readEventInbox("triage", { limit: 2.5 }), TypeError);
  await assert.rejects(agent.client.readEventInbox("triage", { waitSeconds: 1e21 }), TypeError);
  await assert.rejects(agent.client.history(ROOM, CHANNEL, { limit: 0 }), TypeError);
  assert.equal(agent.requests.length, 0);
});

test("the capability check and the call share one timeout; an inbox consumer is named as its other routes name it", async (t) => {
  const agent = await fakeAgent(async ({ path, response }) => {
    await new Promise((resolve) => setTimeout(resolve, 150));
    if (path === "/v1/status") return reply(response, 200, status());
    if (path === "/v1/inbox") return reply(response, 200, { consumer: "worker", events: [], next_ack: "" });
    return reply(response, 200, { room_id: ROOM, keep: true, agent_keeps_messages: true, whispers_kept: true, channels: [] });
  });
  t.after(() => agent.close());
  const late = await agent.client.getRoomKeep(ROOM, { timeoutMs: 250 }).catch((error) => error);
  assert.equal(late.name, "TimeoutError", "150 ms of status and 150 ms of call exceed 250 ms");
  await agent.client.readEventInbox(" worker ");
  assert.equal(agent.requests.at(-1).query.get("consumer"), "worker");
});
