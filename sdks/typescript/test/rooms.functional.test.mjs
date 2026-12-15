import assert from "node:assert/strict";
import { createPublicKey, verify } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { inspect } from "node:util";

import {
  BeamLocalAgentClient,
  BeamRoomsClient,
  LocalAgentUnavailableError,
  RoomsAuthenticationError,
  RoomsBadRequestError,
  RoomsConflictError,
  RoomsError,
  RoomsExpiredError,
  RoomsInsufficientCreditsError,
  RoomsNotFoundError,
  RoomsPermissionDeniedError,
  RoomsRateLimitError,
  RoomsUnavailableError,
  RoomsUnsupportedError
} from "../dist/index.js";
import * as roomsModule from "../dist/rooms/index.js";

const BASE_URL = "https://coordinator.example.com";
const KEY = "bm_live_secret_organization_key";
const ORG = "org_123";
const ROOM = "btr_room_abc";
const CHANNEL = "btr_channel_chat";

// ---------------------------------------------------------------------------------------------
// Management client against a mocked coordinator (fetch).
// ---------------------------------------------------------------------------------------------

function json(body, { status = 200, headers = {} } = {}) {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json", ...headers } });
}

function header(init, name) {
  const headers = init.headers ?? {};
  for (const [key, value] of Object.entries(headers)) if (key.toLowerCase() === name.toLowerCase()) return value;
  return undefined;
}

/** A coordinator double: records every call and hands it to `respond`. */
function coordinator(respond, options = {}) {
  const calls = [];
  const fetchImpl = async (url, init = {}) => {
    const { pathname, search } = new URL(String(url));
    const body = init.body === undefined ? undefined : JSON.parse(init.body);
    const call = { method: init.method, path: pathname + search, init, body };
    calls.push(call);
    return respond(call);
  };
  const client = new BeamRoomsClient({ apiKey: KEY, organizationId: ORG, baseUrl: BASE_URL, fetch: fetchImpl, ...options });
  return { calls, client };
}

/** Every room call carries the key itself and the organization, and every change an Idempotency-Key. */
function assertAuthenticated(calls) {
  for (const call of calls) {
    assert.equal(header(call.init, "authorization"), `Bearer ${KEY}`, `${call.method} ${call.path} carries the key`);
    assert.equal(header(call.init, "x-beam-organization-id"), ORG);
    assert.equal(header(call.init, "x-api-key"), undefined, "the API bills the calling key: no X-Api-Key");
    assert.equal(header(call.init, "idempotency-key") !== undefined, call.method !== "GET", `${call.method} ${call.path} Idempotency-Key`);
  }
}

const room = { room_id: ROOM, organization_id: ORG, owner_member_id: "btr_member_owner", state: "active", authorization_epoch: 3, label: ROOM, api_key_id: "key_1" };
const ownerMembership = { member_id: "btr_member_owner", room_id: ROOM, kind: "agent", state: "active", owner: true };
const channel = (revision = 4) => ({ channel_id: CHANNEL, room_id: ROOM, name: "chat", kind: "message", state: "draft", channel_revision: revision });

test("the key, organization and base URL come from the options or the environment", () => {
  const saved = { key: process.env.BEAM_API_KEY, org: process.env.BEAM_ORGANIZATION_ID, url: process.env.BEAM_ROOMS_BASE_URL };
  try {
    process.env.BEAM_API_KEY = KEY;
    process.env.BEAM_ORGANIZATION_ID = ORG;
    process.env.BEAM_ROOMS_BASE_URL = `${BASE_URL}/`;
    const client = new BeamRoomsClient();
    assert.equal(client.baseUrl, BASE_URL);
    assert.equal(client.organizationId, ORG);
    delete process.env.BEAM_API_KEY;
    assert.throws(() => new BeamRoomsClient(), /BEAM_API_KEY/);
    process.env.BEAM_API_KEY = KEY;
    delete process.env.BEAM_ORGANIZATION_ID;
    assert.throws(() => new BeamRoomsClient(), /BEAM_ORGANIZATION_ID/);
    process.env.BEAM_ORGANIZATION_ID = ORG;
    delete process.env.BEAM_ROOMS_BASE_URL;
    assert.throws(() => new BeamRoomsClient(), /BEAM_ROOMS_BASE_URL/);
  } finally {
    for (const [name, value] of [["BEAM_API_KEY", saved.key], ["BEAM_ORGANIZATION_ID", saved.org], ["BEAM_ROOMS_BASE_URL", saved.url]]) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
});

test("plain http is refused outside a loopback host, and the API key stays out of inspection", () => {
  assert.throws(() => new BeamRoomsClient({ apiKey: KEY, organizationId: ORG, baseUrl: "http://coordinator.example.com" }), /https/);
  const local = new BeamRoomsClient({ apiKey: KEY, organizationId: ORG, baseUrl: "http://127.0.0.1:8080" });
  assert.equal(local.baseUrl, "http://127.0.0.1:8080");
  assert.ok(!inspect(local, { depth: 10, showHidden: true }).includes(KEY));
  assert.ok(!JSON.stringify(local).includes(KEY));
  for (const timeoutMs of [Infinity, 0, -1, 2 ** 31]) {
    assert.throws(() => new BeamRoomsClient({ apiKey: KEY, organizationId: ORG, baseUrl: BASE_URL, timeoutMs }), /timeoutMs/);
    assert.throws(() => new BeamLocalAgentClient({ socketPath: "/nonexistent.sock", timeoutMs }), /timeoutMs/);
  }
});

test("a malformed key is refused without being echoed", async () => {
  const broken = `${KEY}\nsecond-line`;
  const error = (() => {
    try {
      return new BeamRoomsClient({ apiKey: broken, organizationId: ORG, baseUrl: BASE_URL });
    } catch (caught) {
      return caught;
    }
  })();
  assert.ok(error instanceof TypeError);
  assert.ok(!error.message.includes(KEY));
});

test("createRoom sends the key itself to POST /v1/rooms, which bills the room to it", async () => {
  const { calls, client } = coordinator(() => json({ room, owner_membership: ownerMembership }, { status: 201 }));
  const created = await client.createRoom({ leaseTtlSeconds: 60, billingParent: "run:42", idempotencyKey: "create-1" });

  assert.equal(created.room.room_id, ROOM);
  assert.equal(created.owner_membership.member_id, "btr_member_owner");

  const [create] = calls;
  assert.equal(calls.length, 1);
  assert.equal(create.method, "POST");
  assert.equal(create.path, "/v1/rooms");
  assert.equal(create.init.redirect, "manual");
  assertAuthenticated(calls);
  assert.equal(header(create.init, "x-beam-billing-parent"), "run:42");
  assert.equal(header(create.init, "idempotency-key"), "create-1");
  assert.deepEqual(create.body, { lease_ttl_seconds: 60 });
});

test("a TypeScript program creates a room, a channel and an invitation with an API key", async () => {
  const { calls, client } = coordinator((call) => {
    if (call.path === "/v1/rooms") return json({ room, owner_membership: ownerMembership }, { status: 201 });
    if (call.path === `/v1/rooms/${ROOM}/channels`) return json({ channel: channel(1), authorization_epoch: 4 }, { status: 201 });
    if (call.path === `/v1/rooms/${ROOM}/invitations`) {
      return json({ invitation: { invitation_id: "btr_inv_1", room_id: ROOM, state: "active", max_uses: 2 }, invitation_token: "btrinv1.secret" }, { status: 201 });
    }
    return json({ error: "unexpected", code: "not_found" }, { status: 404 });
  });

  const { room: created } = await client.createRoom();
  const { channel: chat } = await client.createChannel(created.room_id, { name: "chat" });
  const { invitation, invitation_token } = await client.createInvitation(created.room_id, {
    maxUses: 2,
    ttlSeconds: 3600,
    channelAccess: [{ channelId: chat.channel_id, actions: ["discover", "subscribe", "publish", "manage"] }]
  });
  assert.equal(invitation.invitation_id, "btr_inv_1");
  assert.equal(invitation_token, "btrinv1.secret");

  const createChannel = calls[1];
  assert.equal(createChannel.method, "POST");
  assert.ok(header(createChannel.init, "idempotency-key"), "mutations carry an Idempotency-Key");
  // Exactly the body `beam room channel create --name chat` sends: the coordinator refuses unknown fields.
  assert.deepEqual(createChannel.body, {
    name: "chat",
    kind: "message",
    content_type: "application/json",
    visibility: "restricted",
    delivery: { reliability: "reliable", acknowledgement: "accepted", backpressure: "disconnect" },
    persistence: { mode: "none", allowed_modes: ["none"] },
    ordering: "per_publisher",
    qos: { class: "standard", max_latency_millis: 1000, preferred_rate_bps: 1048576 },
    limits: {
      max_payload_bytes: 1048576,
      max_rate_bps: 1048576,
      max_inflight: 16,
      max_queue_messages: 64,
      max_queue_bytes: 1048576,
      max_subscribers: 64,
      max_fanout_degree: 4,
      max_tree_depth: 4,
      deduplication_window_seconds: 60,
      publication_ttl_seconds: 60
    },
    expected_authorization_epoch: 0
  });
  assertAuthenticated(calls);
  assert.deepEqual(calls[2].body, {
    max_uses: 2,
    ttl_seconds: 3600,
    channel_access: [{ channel_id: CHANNEL, actions: ["discover", "subscribe", "publish", "manage"] }]
  });
});

test("createChannel validates local retention and passes initial grants", async () => {
  const { calls, client } = coordinator(() => json({ channel: channel(1), authorization_epoch: 5 }, { status: 201 }));
  await assert.rejects(client.createChannel(ROOM, { name: "log", persistence: { allowedModes: ["none", "receiver_local"] } }), /maxBytes/);
  await assert.rejects(client.createChannel(ROOM, { name: " " }), /name/);
  await client.createChannel(
    ROOM,
    {
      name: "log",
      kind: "datagram",
      persistence: { mode: "none", allowedModes: ["none", "receiver_local"], maxBytes: 1 << 20, maxAgeSeconds: 86_400 },
      initialGrants: [{ memberId: "btr_member_bot", actions: ["discover", "subscribe"] }]
    },
    { expectedAuthorizationEpoch: 5 }
  );
  assert.equal(calls.length, 1);
  const body = calls[0].body;
  assert.deepEqual(body.persistence, { mode: "none", allowed_modes: ["none", "receiver_local"], max_bytes: 1048576, max_age_seconds: 86400 });
  assert.deepEqual(body.delivery, { reliability: "best_effort", acknowledgement: "none", backpressure: "drop_oldest" });
  assert.equal(body.limits.max_payload_bytes, 1024);
  assert.equal(body.expected_authorization_epoch, 5);
  assert.deepEqual(body.initial_grants, [{ member_id: "btr_member_bot", actions: ["discover", "subscribe"] }]);
});

test("a refused key is not sent again", async () => {
  const { calls, client } = coordinator(() => json({ error: "Rooms API authentication required", code: "unauthenticated" }, { status: 401 }));
  const error = await client.createRoom().catch((caught) => caught);
  assert.ok(error instanceof RoomsAuthenticationError);
  assert.equal(error.code, "unauthenticated");
  assert.equal(calls.length, 1);
  assert.ok(!error.message.includes(KEY) && !inspect(error).includes(KEY));
});

test("putGrant reads the channel revision first and retries once when the channel moved", async () => {
  let puts = 0;
  const { calls, client } = coordinator((call) => {
    if (call.method === "GET") return json({ room, channels: [channel(puts === 0 ? 4 : 5)], authorization_epoch: 7 });
    puts += 1;
    if (puts === 1) return json({ error: "stale BTR channel revision", code: "stale_channel_revision" }, { status: 409 });
    return json({ grant: { grant_id: "btr_grant_1", channel_id: CHANNEL, subject_type: "member", subject_id: "btr_member_bot", actions: ["subscribe"] }, channel: channel(6), authorization_epoch: 8 });
  });
  const change = await client.putGrant(ROOM, CHANNEL, { subjectType: "member", subjectId: "btr_member_bot", actions: ["subscribe"] });
  assert.equal(change.grant.grant_id, "btr_grant_1");
  assert.equal(change.authorization_epoch, 8);
  assert.deepEqual(calls.map((call) => `${call.method} ${call.path}`), [
    `GET /v1/rooms/${ROOM}/channels`,
    `PUT /v1/rooms/${ROOM}/channels/${CHANNEL}/grants`,
    `GET /v1/rooms/${ROOM}/channels`,
    `PUT /v1/rooms/${ROOM}/channels/${CHANNEL}/grants`
  ]);
  assert.deepEqual(calls[1].body, { subject_type: "member", subject_id: "btr_member_bot", actions: ["subscribe"], expected_authorization_epoch: 0, expected_channel_revision: 4 });
  assert.equal(calls[3].body.expected_channel_revision, 5);
  assert.notEqual(header(calls[1].init, "idempotency-key"), header(calls[3].init, "idempotency-key"));
});

test("an explicit revision is never retried", async () => {
  const { calls, client } = coordinator(() => json({ error: "stale BTR channel revision", code: "stale_channel_revision" }, { status: 409 }));
  const refused = await client
    .revokeGrant(ROOM, CHANNEL, "btr_grant_1", { expectedChannelRevision: 4, expectedAuthorizationEpoch: 9 })
    .catch((error) => error);
  assert.ok(refused instanceof RoomsConflictError);
  assert.equal(refused.code, "stale_channel_revision");
  assert.equal(calls.length, 1);
  assert.equal(calls[0].method, "DELETE");
  assert.equal(calls[0].path, `/v1/rooms/${ROOM}/channels/${CHANNEL}/grants/btr_grant_1`);
  assert.deepEqual(calls[0].body, { expected_authorization_epoch: 9, expected_channel_revision: 4 });
});

test("a channel change under an idempotency key needs its revision, so a retry is the same request", async () => {
  let revision = 4;
  const { calls, client } = coordinator((call) => {
    if (call.method === "GET") return json({ channels: [channel(revision)], authorization_epoch: 3 });
    revision += 1; // the change moves the channel, as the coordinator does
    return json({ grant: { grant_id: "btr_grant_1", state: "revoked" }, channel: channel(revision), authorization_epoch: 4 });
  });
  await assert.rejects(client.revokeGrant(ROOM, CHANNEL, "btr_grant_1", { idempotencyKey: "revoke-1" }), TypeError);
  await assert.rejects(client.closeChannel(ROOM, CHANNEL, { idempotencyKey: "close-1" }), /expectedChannelRevision/);
  assert.equal(calls.length, 0, "refused before anything is sent");

  // A retry after a lost answer sends the identical request, which the coordinator replays.
  const options = { idempotencyKey: "revoke-1", expectedChannelRevision: 4 };
  await client.revokeGrant(ROOM, CHANNEL, "btr_grant_1", options);
  await client.revokeGrant(ROOM, CHANNEL, "btr_grant_1", options);
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[0].body, calls[1].body);
  assert.equal(header(calls[0].init, "idempotency-key"), "revoke-1");
  assert.equal(header(calls[1].init, "idempotency-key"), "revoke-1");
});

test("addAgent puts an organization agent into the room with one role", async () => {
  const agentMembership = { member_id: "btr_member_agent", room_id: ROOM, kind: "agent", agent_id: "agt_1", state: "active" };
  const memberRole = { room_id: ROOM, member_id: "btr_member_agent", role_id: "btr_role_member", state: "active", version: 1 };
  let replies = 0;
  const { calls, client } = coordinator((call) => {
    replies += 1;
    const role = { role_id: call.body.role_id ?? `btr_role_${call.body.role ?? "member"}`, room_id: ROOM, name: "Member", template: call.body.role ?? "member", version: 1 };
    if (replies === 1) {
      return json({ membership: agentMembership, role, member_role: memberRole, authorization_epoch: 5, created: true, invitation_id: "btr_inv_auto" }, { status: 201 });
    }
    return json({ membership: agentMembership, role, member_role: { ...memberRole, role_id: role.role_id }, authorization_epoch: 6, created: false });
  });

  const added = await client.addAgent(ROOM, "agt_1", {}, { idempotencyKey: "add-1" });
  assert.equal(added.created, true);
  assert.equal(added.membership.member_id, "btr_member_agent");
  assert.equal(added.role.role_id, "btr_role_member");
  assert.equal(added.member_role.role_id, "btr_role_member");
  assert.equal(added.authorization_epoch, 5);
  assert.equal(added.invitation_id, "btr_inv_auto");

  const again = await client.addAgent(ROOM, "agt_1", { role: "publisher" });
  assert.equal(again.created, false);
  assert.equal(again.role.role_id, "btr_role_publisher");
  await client.addAgent(ROOM, "agt_1", { roleId: "btr_role_custom" });

  assert.deepEqual(calls.map((call) => `${call.method} ${call.path}`), [
    `PUT /v1/rooms/${ROOM}/agents/agt_1`,
    `PUT /v1/rooms/${ROOM}/agents/agt_1`,
    `PUT /v1/rooms/${ROOM}/agents/agt_1`
  ]);
  assertAuthenticated(calls);
  assert.equal(header(calls[0].init, "idempotency-key"), "add-1");
  assert.deepEqual(calls.map((call) => call.body), [{}, { role: "publisher" }, { role_id: "btr_role_custom" }]);

  await assert.rejects(client.addAgent(ROOM, "agt_1", { role: "admin", roleId: "btr_role_custom" }), /role or roleId/);
  await assert.rejects(client.addAgent(ROOM, "a/b"), /agentId/);
  await assert.rejects(client.addAgent(ROOM, "agt_1", { roleId: " " }), /roleId/);
  await assert.rejects(client.addAgent(ROOM, "agt_1", { roleId: 42 }), /roleId/);
  assert.equal(calls.length, 3, "refused before anything is sent");
});

test("addAgent on the room owner's own membership answers member_role null", async () => {
  const { calls, client } = coordinator(() =>
    json({ membership: ownerMembership, role: { role_id: "btr_role_member", template: "member" }, member_role: null, authorization_epoch: 3, created: false })
  );
  const owner = await client.addAgent(ROOM, "agt_owner", { role: "member", roleId: undefined });
  assert.equal(owner.member_role, null);
  assert.equal(owner.created, false);
  assert.deepEqual(calls[0].body, { role: "member" });
});

test("addAgent refusals map to typed errors", async () => {
  const refused = await coordinator(() =>
    json({ error: "the agent does not belong to the room's organization", code: "permission_denied" }, { status: 403 })
  )
    .client.addAgent(ROOM, "agt_other")
    .catch((caught) => caught);
  assert.ok(refused instanceof RoomsPermissionDeniedError);
  assert.equal(refused.code, "permission_denied");
  const left = await coordinator(() => json({ error: "the agent left the room", code: "conflict" }, { status: 409 }))
    .client.addAgent(ROOM, "agt_1", { role: "member" })
    .catch((caught) => caught);
  assert.ok(left instanceof RoomsConflictError);
  const budget = await coordinator(() =>
    json({ error: "room channel budget exhausted", code: "resource_exhausted" }, { status: 429, headers: { "retry-after": "5" } })
  )
    .client.addAgent(ROOM, "agt_1", { role: "admin" })
    .catch((caught) => caught);
  assert.ok(budget instanceof RoomsRateLimitError);
  assert.equal(budget.retryAfter, 5);
  const unknownRole = await coordinator(() => json({ error: "BTR resource not found", code: "not_found" }, { status: 404 }))
    .client.addAgent(ROOM, "agt_1", { roleId: "btr_role_missing" })
    .catch((caught) => caught);
  assert.ok(unknownRole instanceof RoomsNotFoundError);
  const reused = await coordinator(() =>
    json({ error: "Idempotency-Key was used with a different request", code: "idempotency_conflict" }, { status: 409 })
  )
    .client.addAgent(ROOM, "agt_1", { role: "admin" }, { idempotencyKey: "add-1" })
    .catch((caught) => caught);
  assert.ok(reused instanceof RoomsConflictError);
  assert.equal(reused.code, "idempotency_conflict");
  const malformed = await coordinator(() => json({ error: "invalid role_id", code: "invalid_argument" }, { status: 400 }))
    .client.addAgent(ROOM, "agt_1", { roleId: "not-a-role" })
    .catch((caught) => caught);
  assert.ok(malformed instanceof RoomsBadRequestError);
});

test("closeChannel, revokeInvitation and removeMembership use their routes", async () => {
  const { calls, client } = coordinator((call) => {
    if (call.method === "GET") return json({ channels: [channel(2)], authorization_epoch: 3 });
    if (call.path.endsWith("/close")) return json({ channel: { ...channel(3), state: "closed" }, authorization_epoch: 4 });
    if (call.path.includes("/invitations/")) return json({ invitation: { invitation_id: "btr_inv_1", state: "revoked" } });
    return json({ membership: { ...ownerMembership, member_id: "btr_member_bot", state: "revoked" } });
  });
  assert.equal((await client.closeChannel(ROOM, CHANNEL)).channel.state, "closed");
  assert.equal((await client.revokeInvitation(ROOM, "btr_inv_1")).state, "revoked");
  assert.equal((await client.removeMembership(ROOM, "btr_member_bot")).state, "revoked");
  assert.deepEqual(calls.map((call) => `${call.method} ${call.path}`), [
    `GET /v1/rooms/${ROOM}/channels`,
    `POST /v1/rooms/${ROOM}/channels/${CHANNEL}/close`,
    `DELETE /v1/rooms/${ROOM}/invitations/btr_inv_1`,
    `DELETE /v1/rooms/${ROOM}/memberships/btr_member_bot`
  ]);
  assert.deepEqual(calls[1].body, { expected_authorization_epoch: 0, expected_channel_revision: 2 });
  await assert.rejects(client.closeChannel(ROOM, "btr_channel_gone"), RoomsNotFoundError);
  await assert.rejects(client.getRoom("a/b"), /roomId/);
  await assert.rejects(client.closeRoom(".."), /roomId/);
  await assert.rejects(client.getRoom("."), /roomId/);
});

test("listGrants and listInvitations read the snapshot", async () => {
  const { calls, client } = coordinator(() =>
    json({
      room,
      access: { scope: "organization", role: "owner", read_only: false, can_manage: true },
      memberships: [ownerMembership],
      roles: [],
      member_roles: [],
      channels: [channel()],
      authorization_epoch: 3,
      grants: [
        { grant_id: "g1", channel_id: CHANNEL, state: "active" },
        { grant_id: "g2", channel_id: "btr_channel_other", state: "active" },
        { grant_id: "g3", channel_id: CHANNEL, state: "revoked" }
      ],
      invitations: [{ invitation_id: "btr_inv_1" }]
    })
  );
  assert.deepEqual((await client.listGrants(ROOM, { channelId: CHANNEL })).map((grant) => grant.grant_id), ["g1"]);
  assert.deepEqual((await client.listGrants(ROOM)).map((grant) => grant.grant_id), ["g1", "g2"]);
  assert.deepEqual((await client.listGrants(ROOM, { includeRevoked: true })).map((grant) => grant.grant_id), ["g1", "g2", "g3"]);
  assert.equal((await client.listInvitations(ROOM))[0].invitation_id, "btr_inv_1");
  assert.deepEqual(new Set(calls.map((call) => `${call.method} ${call.path}`)), new Set([`GET /v1/rooms/${ROOM}/snapshot`]));
  assertAuthenticated(calls);
});

test("every call goes to the /v1 developer Rooms API with the API key itself", async () => {
  const { calls, client } = coordinator((call) => {
    if (call.method === "POST" && call.path === "/v1/rooms") return json({ room, owner_membership: ownerMembership }, { status: 201 });
    if (call.method === "GET" && call.path === `/v1/rooms/${ROOM}/channels`) return json({ channels: [channel(2)], authorization_epoch: 3 });
    if (call.path.includes("/grants")) return json({ grant: { grant_id: "btr_grant_1" }, channel: channel(3), authorization_epoch: 4 });
    if (call.path.endsWith("/close")) return json({ room: { ...room, state: "closed" } });
    if (call.path.includes("/memberships/")) return json({ membership: { ...ownerMembership, state: "revoked" } });
    return json({ rooms: [] });
  });
  assert.deepEqual(await client.listRooms(), []);
  await client.createRoom();
  await client.putGrant(ROOM, CHANNEL, { subjectType: "member", subjectId: "btr_member_bot", actions: ["subscribe"] });
  await client.revokeGrant(ROOM, CHANNEL, "btr_grant_1", { expectedChannelRevision: 3 });
  await client.removeMembership(ROOM, "btr_member_bot");
  assert.equal((await client.closeRoom(ROOM)).state, "closed");

  assert.deepEqual(calls.map((call) => `${call.method} ${call.path}`), [
    "GET /v1/rooms",
    "POST /v1/rooms",
    `GET /v1/rooms/${ROOM}/channels`,
    `PUT /v1/rooms/${ROOM}/channels/${CHANNEL}/grants`,
    `DELETE /v1/rooms/${ROOM}/channels/${CHANNEL}/grants/btr_grant_1`,
    `DELETE /v1/rooms/${ROOM}/memberships/btr_member_bot`,
    `POST /v1/rooms/${ROOM}/close`
  ]);
  assertAuthenticated(calls);
  assert.deepEqual(calls[4].body, { expected_authorization_epoch: 0, expected_channel_revision: 3 });
});

test("a base URL with a path prefix (a proxy) keeps the /v1 routes below it", async () => {
  const { calls, client } = coordinator(() => json({ rooms: [] }), { baseUrl: "https://proxy.example.com/rooms-gw/" });
  assert.equal(client.baseUrl, "https://proxy.example.com/rooms-gw");
  await client.listRooms();
  assert.equal(calls[0].path, "/rooms-gw/v1/rooms");
  assertAuthenticated(calls);
});

test("coordinator refusals map to typed errors that never carry the key", async () => {
  const cases = [
    [402, { error: "insufficient credits", code: "insufficient_credits", credits_required: 10, credits_available: 2.5, reason: "pool_exhausted" }, {}, RoomsInsufficientCreditsError],
    [403, { error: "permission required", code: "permission_required", permission: "rooms:create" }, {}, RoomsPermissionDeniedError],
    [401, { error: "API key required", code: "API_KEY_REQUIRED" }, {}, RoomsAuthenticationError],
    [404, { error: "BTR resource not found", code: "not_found" }, {}, RoomsNotFoundError],
    [410, { error: "BTR resource expired", code: "expired", reason: "invitation_expired" }, {}, RoomsExpiredError],
    [429, { error: "BTR control quota exceeded", code: "resource_exhausted" }, { "retry-after": "10" }, RoomsRateLimitError],
    [503, { error: "room credit enforcement is not configured", code: "CREDIT_UNAVAILABLE" }, {}, RoomsUnavailableError]
  ];
  for (const [status, body, headers, ErrorClass] of cases) {
    const { client } = coordinator(() => json(body, { status, headers }));
    const error = await client.createRoom().catch((caught) => caught);
    assert.ok(error instanceof ErrorClass, `${status} ${body.code} gives ${ErrorClass.name}, not ${error?.name}`);
    assert.ok(error instanceof RoomsError);
    assert.equal(error.status, status);
    assert.equal(error.code, body.code);
    assert.equal(error.source, "coordinator");
    assert.equal(error.message, body.error);
    assert.ok(!error.message.includes(KEY) && !inspect(error).includes(KEY));
  }
  const { client } = coordinator(() => json({ error: "insufficient credits", code: "insufficient_credits", credits_required: 10, credits_available: 2.5, reason: "pool_exhausted" }, { status: 402 }));
  const credits = await client.createRoom().catch((caught) => caught);
  assert.equal(credits.creditsRequired, 10);
  assert.equal(credits.creditsAvailable, 2.5);
  assert.equal(credits.reason, "pool_exhausted");
  assert.equal(credits.retryable, false);
  const limited = await coordinator(() => json({ error: "quota", code: "resource_exhausted" }, { status: 429, headers: { "retry-after": "10" } }))
    .client.listRooms()
    .catch((caught) => caught);
  assert.equal(limited.retryAfter, 10);
  assert.equal(limited.retryable, true);
  const permission = await coordinator(() => json({ error: "x", code: "permission_required", permission: "rooms:create" }, { status: 403 }))
    .client.createRoom()
    .catch((caught) => caught);
  assert.equal(permission.permission, "rooms:create");
  assert.deepEqual(permission.requiredPermissions, ["rooms:create"]);
  // The Rooms API's refusal of a key without the route's permission.
  const missing = await coordinator(() =>
    json(
      {
        error: "this API key lacks the Beam API permission rooms:manage needed by this route",
        code: "permission_denied",
        required_scopes: ["room:close"],
        missing_scopes: ["room:close"],
        required_permissions: ["rooms:manage"]
      },
      { status: 403 }
    )
  )
    .client.closeRoom(ROOM)
    .catch((caught) => caught);
  assert.ok(missing instanceof RoomsPermissionDeniedError);
  assert.equal(missing.code, "permission_denied");
  assert.deepEqual(missing.requiredPermissions, ["rooms:manage"]);
  assert.deepEqual(missing.details.missing_scopes, ["room:close"]);
});

test("enrollAgent signs the invitation with a new Ed25519 key and returns its secrets", async () => {
  let request;
  const client = new BeamRoomsClient({
    apiKey: KEY,
    organizationId: ORG,
    baseUrl: BASE_URL,
    fetch: async (url, init) => {
      request = { url: String(url), init, body: JSON.parse(init.body) };
      return json(
        { agent: { agent_id: "agt_1", label: "worker-1", room_join_only: true }, credential_id: "agc_1", api_key: "bag_secret", membership: { ...ownerMembership, member_id: "btr_member_bot", owner: false } },
        { status: 201 }
      );
    }
  });
  const enrolled = await client.enrollAgent({ roomId: ROOM, invitationToken: "btrinv1.secret", label: "worker-1" });
  assert.equal(request.url, `${BASE_URL}/v1/agents/enroll-room`);
  assert.equal(header(request.init, "authorization"), undefined, "the enrollment carries no organization credential");
  const firstKey = header(request.init, "idempotency-key");
  assert.ok(firstKey, "the coordinator requires an Idempotency-Key");
  assert.equal(request.body.room_id, ROOM);
  assert.equal(request.body.label, "worker-1");
  const publicKey = createPublicKey({ key: { kty: "OKP", crv: "Ed25519", x: request.body.public_key }, format: "jwk" });
  const message = Buffer.from(`beam-agent-room-enroll-v1\n${ROOM}\nbtrinv1.secret`);
  assert.ok(verify(null, message, publicKey, Buffer.from(request.body.proof, "base64url")));
  assert.equal(enrolled.api_key, "bag_secret");
  assert.equal(enrolled.agent.agent_id, "agt_1");
  assert.match(enrolled.privateKeyPem, /BEGIN PRIVATE KEY/);

  const again = await client.enrollAgent({ roomId: ROOM, invitationToken: "btrinv1.secret", label: "worker-1", privateKey: enrolled.privateKeyPem });
  assert.equal(again.privateKeyPem, enrolled.privateKeyPem);
  assert.notEqual(header(request.init, "idempotency-key"), firstKey, "each enrollment is its own request");
  await assert.rejects(client.enrollAgent({ roomId: ROOM, invitationToken: "", label: "x" }), /invitationToken/);
});

// ---------------------------------------------------------------------------------------------
// Local agent client against a mocked agent on a real Unix socket.
// ---------------------------------------------------------------------------------------------

async function localAgent(handler) {
  const directory = mkdtempSync(join(tmpdir(), "beam-agent-"));
  const socketPath = join(directory, "agent.sock");
  const requests = [];
  const server = createServer(async (request, response) => {
    let raw = "";
    for await (const chunk of request) raw += chunk;
    const entry = { method: request.method, path: request.url, headers: request.headers, body: raw ? JSON.parse(raw) : undefined, request, response };
    requests.push(entry);
    await handler(entry);
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  const client = new BeamLocalAgentClient({ socketPath });
  return {
    client,
    requests,
    socketPath,
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      rmSync(directory, { recursive: true, force: true });
    }
  };
}

function reply(response, status, body, headers = {}) {
  response.writeHead(status, { "content-type": "application/json", ...headers });
  response.end(JSON.stringify(body));
}

const publishResult = {
  publication_id: "btr_pub_1",
  attempt_id: "a1",
  publisher_sequence: 1,
  relay_id: "r1",
  plan_version: 1,
  online_deliveries: 2,
  accepted_deliveries: 2,
  delivered_deliveries: 1,
  failed_deliveries: 0,
  expired_deliveries: 0,
  skipped_online_only: 1,
  delivered_member_ids: ["btr_member_bot"],
  not_listening_member_ids: ["btr_member_human"],
  expires_at: "2026-12-11T12:00:00Z"
};

test("publish sends text and bytes through the local agent with the protocol headers", async (t) => {
  const agent = await localAgent(({ response }) => reply(response, 200, publishResult));
  t.after(() => agent.close());

  const result = await agent.client.publish(ROOM, CHANNEL, "hello @bot", { idempotencyKey: "pub-1" });
  assert.deepEqual(result.delivered_member_ids, ["btr_member_bot"]);
  assert.equal(result.skipped_online_only, 1);

  const [text] = agent.requests;
  assert.equal(text.method, "POST");
  assert.equal(text.path, `/v1/rooms/${ROOM}/channels/${CHANNEL}/publish`);
  assert.equal(text.headers["beam-local-api-min"], "14");
  assert.equal(text.headers["beam-local-api-max"], "14");
  assert.equal(text.headers["idempotency-key"], "pub-1");
  assert.equal(text.headers["beam-cli-version"], undefined);
  assert.deepEqual(text.body, { content_type: "text/plain", persistence: { mode: "none" }, literal: "hello @bot" });

  await agent.client.publish(ROOM, CHANNEL, new TextEncoder().encode('{"x":1}'), { contentType: "application/json", retention: "sender_local" });
  const bytes = agent.requests[1];
  assert.ok(bytes.headers["idempotency-key"], "a random idempotency key by default");
  assert.deepEqual(bytes.body, {
    content_type: "application/json",
    persistence: { mode: "sender_local", backend_ref: "local-encrypted" },
    payload_base64: Buffer.from('{"x":1}').toString("base64")
  });

  await assert.rejects(agent.client.publish(ROOM, CHANNEL, new Uint8Array(900 * 1024)), /1 MiB/);
  await assert.rejects(agent.client.publish(ROOM, CHANNEL, ""), TypeError);
  await assert.rejects(agent.client.publish(ROOM, CHANNEL, new Uint8Array(0)), TypeError);
  await assert.rejects(agent.client.publish(ROOM, CHANNEL, "x", { retention: "none", persistenceBackend: "local-encrypted" }), /backend/);
  assert.equal(agent.requests.length, 2, "refused locally, nothing sent");
});

test("a TypeScript program listens through the local agent as an async iterator", async (t) => {
  let closed;
  const finished = new Promise((resolve) => (closed = resolve));
  const agent = await localAgent(({ response }) => {
    response.writeHead(200, { "content-type": "application/x-ndjson", "beam-stream-ready": "true" });
    response.flushHeaders();
    const lines = [
      { publication_id: "btr_pub_1", publisher_member_id: "btr_member_human", content_type: "text/plain", payload: Buffer.from("hi").toString("base64"), text: "hi", received_at: "2026-12-11T12:00:00Z" },
      { publication_id: "btr_pub_2", publisher_member_id: "btr_member_bot", content_type: "application/octet-stream", payload: Buffer.from([0, 1, 2]).toString("base64"), received_at: "2026-12-11T12:00:01Z", hop: 1 }
    ];
    // Split one message across writes: the stream reads lines, not chunks.
    const encoded = lines.map((line) => JSON.stringify(line) + "\n").join("");
    response.write(encoded.slice(0, 40));
    setTimeout(() => response.write(encoded.slice(40)), 10);
    response.once("close", () => closed());
  });
  t.after(() => agent.close());

  const stream = await agent.client.listen(ROOM, CHANNEL, { retention: "receiver_local" });
  assert.equal(stream.ready, true);
  assert.equal(agent.requests[0].path, `/v1/rooms/${ROOM}/channels/${CHANNEL}/listen?retention=receiver_local&persistence_backend=local-encrypted`);

  const received = [];
  for await (const message of stream) {
    received.push(message);
    if (received.length === 2) break;
  }
  assert.equal(received[0].text, "hi");
  assert.deepEqual([...received[0].data], [...Buffer.from("hi")]);
  assert.deepEqual([...received[1].data], [0, 1, 2]);
  assert.equal(received[1].hop, 1);
  await finished; // leaving the loop closed the agent connection
  await stream.close();
});

test("listen ends without an error on close() and on its abort signal", async (t) => {
  const agent = await localAgent(({ response }) => {
    response.writeHead(200, { "content-type": "application/x-ndjson", "beam-stream-ready": "true" });
    response.flushHeaders();
  });
  t.after(() => agent.close());

  const stream = await agent.client.listen(ROOM, CHANNEL);
  assert.equal(agent.requests[0].path, `/v1/rooms/${ROOM}/channels/${CHANNEL}/listen?retention=none`);
  const reading = (async () => {
    const seen = [];
    for await (const message of stream) seen.push(message);
    return seen;
  })();
  setTimeout(() => stream.close(), 20);
  assert.deepEqual(await reading, []);

  const controller = new AbortController();
  const aborted = await agent.client.listen(ROOM, CHANNEL, { signal: controller.signal });
  setTimeout(() => controller.abort(), 20);
  const afterAbort = [];
  for await (const message of aborted) afterAbort.push(message);
  assert.deepEqual(afterAbort, []);
});

test("a timeout or abort while the agent is still answering surfaces as itself, not as a reset", async (t) => {
  const agent = await localAgent(({ response }) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.write('{"rooms":['); // and never finishes
  });
  t.after(() => agent.close());

  const slow = new BeamLocalAgentClient({ socketPath: agent.socketPath, timeoutMs: 100 });
  await assert.rejects(slow.listRooms(), { name: "TimeoutError" });

  const controller = new AbortController();
  const reason = new Error("caller gave up");
  const pending = agent.client.listRooms({ signal: controller.signal });
  setTimeout(() => controller.abort(reason), 50);
  assert.equal(await pending.catch((error) => error), reason);
});

test("a listen whose agent connection breaks rejects with a retryable RoomsUnavailableError", async (t) => {
  const agent = await localAgent(({ response }) => {
    response.writeHead(200, { "content-type": "application/x-ndjson", "beam-stream-ready": "true" });
    response.flushHeaders();
    setTimeout(() => response.destroy(), 20); // the agent crashes mid-stream
  });
  t.after(() => agent.close());
  const stream = await agent.client.listen(ROOM, CHANNEL);
  const error = await (async () => {
    for await (const message of stream) void message;
  })().catch((caught) => caught);
  assert.ok(error instanceof RoomsUnavailableError, `got ${error?.name}`);
  assert.equal(error.retryable, true);
  assert.equal(error.source, "agent");
  assert.ok(error.cause);
});

test("an agent that crashes during a call is a retryable RoomsUnavailableError", async (t) => {
  const agent = await localAgent(({ request, response }) => {
    if (request.url.endsWith("/publish")) {
      response.writeHead(200, { "content-type": "application/json" });
      response.write('{"publication_id":');
    }
    setTimeout(() => request.socket.destroy(), 10);
  });
  t.after(() => agent.close());
  for (const call of [() => agent.client.listRooms(), () => agent.client.publish(ROOM, CHANNEL, "hi")]) {
    const error = await call().catch((caught) => caught);
    assert.ok(error instanceof RoomsUnavailableError, `got ${error?.name}: ${error?.message}`);
    assert.equal(error.retryable, true);
    assert.match(error.message, /may or may not have applied/);
    assert.ok(error.cause);
  }
});

test("an agent too old to serve a route is RoomsUnsupportedError", async (t) => {
  const agent = await localAgent(({ response }) => {
    response.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
    response.end("404 page not found\n");
  });
  t.after(() => agent.close());
  const error = await agent.client.listWebhooks(ROOM).catch((caught) => caught);
  assert.ok(error instanceof RoomsUnsupportedError);
  assert.equal(error.source, "agent");
  assert.match(error.message, /update the agent/);
});

test("agent refusals map to typed errors, with the agent's details and retryability", async (t) => {
  const answers = {
    "/listen": [403, { error: { code: "permission_denied", message: "channel action denied", retryable: false } }],
    "/publish": [503, { error: { code: "channel_rekeying", message: "channel is re-keying", retryable: true, details: { phase: "rekeying", waited_ms: 30000 } } }],
    "/channels": [426, { error: { code: "protocol_incompatible", message: "supports local API 4-14", retryable: false } }],
    "/grants": [409, { error: { code: "delivery_unconfirmed", message: "unconfirmed", details: { unconfirmed_member_ids: ["m1"] } } }],
    "/v1/rooms/btr_room_gone": [404, { error: { code: "room_not_found", message: "Room was not found in durable daemon state." } }]
  };
  const agent = await localAgent(({ path, response }) => {
    const key = Object.keys(answers).find((suffix) => path.split("?")[0].endsWith(suffix));
    const [status, body] = answers[key];
    reply(response, status, body);
  });
  t.after(() => agent.close());

  const denied = await agent.client.listen(ROOM, CHANNEL).catch((error) => error);
  assert.ok(denied instanceof RoomsPermissionDeniedError);
  assert.equal(denied.source, "agent");

  const rekeying = await agent.client.publish(ROOM, CHANNEL, "hi").catch((error) => error);
  assert.ok(rekeying instanceof RoomsUnavailableError);
  assert.equal(rekeying.code, "channel_rekeying");
  assert.equal(rekeying.retryable, true);
  assert.equal(rekeying.details.phase, "rekeying");

  assert.ok((await agent.client.listChannels(ROOM).catch((error) => error)) instanceof RoomsUnsupportedError);
  const unconfirmed = await agent.client.listGrants(ROOM, CHANNEL).catch((error) => error);
  assert.ok(unconfirmed instanceof RoomsConflictError);
  assert.deepEqual(unconfirmed.details.unconfirmed_member_ids, ["m1"]);
  assert.ok((await agent.client.getRoom("btr_room_gone").catch((error) => error)) instanceof RoomsNotFoundError);
});

test("channels, grants, rooms and the invitation enrollment go through the agent's routes", async (t) => {
  const agent = await localAgent(({ method, path, response }) => {
    if (path === `/v1/rooms/${ROOM}/channels`) return reply(response, 200, { channels: [channel()], authorization_epoch: 9 });
    if (path === "/v1/rooms") return reply(response, 200, { rooms: [{ room, membership: ownerMembership, authorization_epoch: 9, key_epoch: 1 }] });
    if (path.endsWith("/grants") && method === "PUT") return reply(response, 200, { grant: { grant_id: "g1" }, channel: channel(), authorization_epoch: 10 });
    if (path.includes("/grants/")) return reply(response, 200, { grant: { grant_id: "g1", state: "revoked" }, channel: channel(), authorization_epoch: 11 });
    if (path === "/v1/agent-connection/room-invitation") return reply(response, 201, { registered: true, connected: true, state: "connected", agent_id: "agt_1", room_join_only: true });
    if (path.endsWith("/join")) return reply(response, 200, { room, membership: ownerMembership, authorization_epoch: 9, key_epoch: 1 });
    if (path === "/v1/status") return reply(response, 200, { ready: true, daemon_version: "1.2.3", protocol_version: 14, protocol_min_version: 4, capabilities: ["btr.message.publish"] });
    return reply(response, 404, { error: { code: "not_found", message: "no route" } });
  });
  t.after(() => agent.close());

  const { channels, authorization_epoch } = await agent.client.listChannels(ROOM);
  assert.equal(channels[0].channel_id, CHANNEL);
  assert.equal(authorization_epoch, 9);
  assert.equal((await agent.client.listRooms())[0].room.room_id, ROOM);
  assert.equal((await agent.client.status()).protocol_version, 14);
  await agent.client.putGrant(ROOM, CHANNEL, { subject_type: "member", subject_id: "btr_member_bot", actions: ["subscribe"] });
  await agent.client.revokeGrant(ROOM, CHANNEL, "g1");
  const connection = await agent.client.connectWithInvitation({ coordinatorUrl: BASE_URL, roomId: ROOM, invitationToken: "btrinv1.secret", leaseTtlSeconds: 60 });
  assert.equal(connection.agent_id, "agt_1");
  await agent.client.joinRoom(ROOM, "btrinv1.secret");

  const byPath = (suffix) => agent.requests.find((entry) => entry.path.endsWith(suffix));
  assert.deepEqual(byPath("/grants").body, { subject_type: "member", subject_id: "btr_member_bot", actions: ["subscribe"] });
  assert.equal(byPath("/grants/g1").method, "DELETE");
  assert.deepEqual(byPath("/grants/g1").body, {});
  assert.deepEqual(byPath("/room-invitation").body, { coordinator_url: BASE_URL, room_id: ROOM, invitation_token: "btrinv1.secret", lease_ttl_seconds: 60 });
  assert.deepEqual(byPath("/join").body, { invitation_token: "btrinv1.secret" });
});

test("webhook members are managed through the agent", async (t) => {
  const view = { member_id: "btr_member_hook", room_id: ROOM, state: "pending", payload_mode: "envelope", max_file_bytes: 0, version: 1 };
  const agent = await localAgent(({ method, path, response }) => {
    if (method === "GET" && path.endsWith("/webhooks")) return reply(response, 200, { webhooks: [view] });
    if (method === "DELETE") return reply(response, 200, { removed: true, room_id: ROOM, member_id: "btr_member_hook" });
    return reply(response, method === "POST" && path.endsWith("/webhooks") ? 201 : 200, { webhook: view });
  });
  t.after(() => agent.close());

  const created = await agent.client.createWebhook(ROOM, {
    display_name: "assistant",
    host_member_id: "btr_member_owner",
    grants: [{ channel_id: CHANNEL, actions: ["discover", "subscribe", "publish"] }],
    payload_mode: "envelope"
  });
  assert.equal(created.state, "pending");
  assert.equal((await agent.client.listWebhooks(ROOM)).length, 1);
  await agent.client.resumeWebhook(ROOM, "btr_member_hook");
  await agent.client.moveWebhookHost(ROOM, "btr_member_hook", "btr_member_other");
  await agent.client.removeWebhook(ROOM, "btr_member_hook");
  assert.deepEqual(agent.requests[0].body, {
    display_name: "assistant",
    host_member_id: "btr_member_owner",
    grants: [{ channel_id: CHANNEL, actions: ["discover", "subscribe", "publish"] }],
    payload_mode: "envelope"
  });
  assert.deepEqual(agent.requests.map((entry) => `${entry.method} ${entry.path}`), [
    `POST /v1/rooms/${ROOM}/webhooks`,
    `GET /v1/rooms/${ROOM}/webhooks`,
    `POST /v1/rooms/${ROOM}/webhooks/btr_member_hook/resume`,
    `POST /v1/rooms/${ROOM}/webhooks/btr_member_hook/host`,
    `DELETE /v1/rooms/${ROOM}/webhooks/btr_member_hook`
  ]);
  assert.deepEqual(agent.requests[3].body, { host_member_id: "btr_member_other" });
});

test("a missing agent socket is LocalAgentUnavailableError", async () => {
  const client = new BeamLocalAgentClient({ socketPath: join(tmpdir(), "beam-no-such-agent", "agent.sock") });
  const error = await client.status().catch((caught) => caught);
  assert.ok(error instanceof LocalAgentUnavailableError);
  assert.match(error.socketPath, /beam-no-such-agent/);
});

test("the socket path comes from BEAM_AGENT_SOCKET", () => {
  const saved = process.env.BEAM_AGENT_SOCKET;
  try {
    process.env.BEAM_AGENT_SOCKET = "/run/beam/agent.sock";
    assert.equal(new BeamLocalAgentClient().socketPath, "/run/beam/agent.sock");
    delete process.env.BEAM_AGENT_SOCKET;
    assert.match(new BeamLocalAgentClient().socketPath, /\.beam[/\\]agent\.sock$/);
  } finally {
    if (saved === undefined) delete process.env.BEAM_AGENT_SOCKET;
    else process.env.BEAM_AGENT_SOCKET = saved;
  }
});

test("the README and example flows give a member running an agent manage on the channel", () => {
  // The room's owner is the API key, which runs no agent; a channel's keys are set up by an online
  // agent holding manage, so a flow that grants it to no agent member never delivers a message.
  const sources = {
    "sdks/typescript/README.md": readFileSync(new URL("../README.md", import.meta.url), "utf8").split("## Rooms")[1],
    "examples/rooms/rooms.mjs": readFileSync(new URL("../../../examples/rooms/rooms.mjs", import.meta.url), "utf8")
  };
  for (const [name, source] of Object.entries(sources)) {
    const grants = [...source.matchAll(/channelAccess:\s*\[\{[^\]]*actions:\s*\[([^\]]*)\]/g)].map((match) => match[1]);
    assert.ok(grants.length > 0, `${name} creates an invitation with channel access`);
    for (const actions of grants) assert.match(actions, /"manage"/, `${name}: the joining agent gets manage`);
  }
});

test("the rooms module is also importable on its own", () => {
  assert.equal(roomsModule.BeamRoomsClient, BeamRoomsClient);
  assert.equal(roomsModule.BeamLocalAgentClient, BeamLocalAgentClient);
  assert.equal(roomsModule.ROOMS_API_PATH, "/v1");

  assert.equal(roomsModule.RoomsError, RoomsError);
  for (const internal of ["roomsError", "jsonObject", "record", "retryAfterSeconds", "segment", "field"]) {
    assert.equal(roomsModule[internal], undefined, `${internal} stays internal`);
  }
});
