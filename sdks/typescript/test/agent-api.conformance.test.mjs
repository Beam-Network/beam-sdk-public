// Keeps the local agent client in step with the Beam Agent API contract
// (specs/agent-api/openapi.json): the generated types and operation table are what the contract
// gives, every schema has its type with the same fields, every operation has its method, and
// every method sends exactly what its operation documents.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { PassThrough } from "node:stream";
import test from "node:test";

import ts from "typescript";

import { OUTPUT_DIR, READ_OPTIONAL_FIELDS, generate, readSpec } from "../scripts/agent-api-codegen.mjs";
import {
  AGENT_API_OPERATIONS,
  AGENT_API_VERSION,
  BeamLocalAgentClient,
  RoomsCapabilityUnavailableError
} from "../dist/rooms/index.js";

const spec = readSpec();
const schemas = spec.components.schemas;
const METHODS = ["get", "post", "put", "patch", "delete"];

const IDS = {
  room_id: "btr_room_r",
  channel_id: "btr_channel_c",
  member_id: "btr_member_m",
  invitation_id: "btr_invitation_i",
  // IDs a path must encode: a client that skips encodeURIComponent, or encodes twice, fails.
  role_id: "role a+b?c",
  grant_id: "btr_grant_g",
  publication_id: "btr_pub_p",
  transfer_id: "btr_transfer_t",
  consumer: "triage",
  token_id: "my token#1",
  request_id: "req-1",
  // A method name and a state key travel as one segment, a `/` as %2F.
  method: "embed/v1",
  key: "notes/a b",
  listener_id: "sl_1",
  name: "db.main",
  state: "notes",
  lock: "leader",
  backfill_id: "bf_1",
  group: "search"
};
const SINCE = "2026-12-12T09:30:00.000Z";

/** A value of `schema` with every field set, to check that a method passes each one through. */
function sample(schema, depth = 0) {
  if (depth > 6) return undefined;
  if (schema.$ref) return sample(schemas[schema.$ref.split("/").pop()], depth + 1);
  if (schema.oneOf && !schema.properties) return sample(schema.oneOf[0], depth + 1);
  if ("const" in schema) return schema.const;
  if (schema.enum) return schema.enum[0];
  switch (schema.type) {
    case "string":
      return "x";
    case "integer":
    case "number":
      return 1;
    case "boolean":
      return true;
    case "array": {
      const item = sample(schema.items ?? {}, depth + 1);
      return item === undefined ? [] : [item];
    }
    case "object": {
      if (!schema.properties) return typeof schema.additionalProperties === "object" ? { key: sample(schema.additionalProperties, depth + 1) ?? "x" } : {};
      // A oneOf next to properties says which fields exclude each other ("exactly one of"): fill
      // the first branch's, and leave out the fields only the other branches require.
      const excluded = new Set((schema.oneOf ?? []).slice(1).flatMap((option) => option.required ?? []));
      for (const name of schema.oneOf?.[0]?.required ?? []) excluded.delete(name);
      const value = {};
      for (const [name, property] of Object.entries(schema.properties)) {
        if (excluded.has(name)) continue;
        const field = sample(property, depth + 1);
        if (field !== undefined) value[name] = field;
      }
      return value;
    }
    default:
      return "x";
  }
}

/** The places `value` departs from `schema` (unknown fields, missing required fields, wrong types). */
function violations(value, schema, path = "$", out = []) {
  if (schema.$ref) return violations(value, schemas[schema.$ref.split("/").pop()], path, out);
  if (schema.oneOf && !schema.properties) {
    if (!schema.oneOf.some((option) => violations(value, option, path).length === 0)) out.push(`${path} matches no oneOf`);
    return out;
  }
  if (schema.oneOf && value && typeof value === "object") {
    // "Exactly one of": exactly one branch's required fields are present.
    const matching = schema.oneOf.filter((option) => (option.required ?? []).every((name) => name in value));
    if (matching.length !== 1) out.push(`${path} matches ${matching.length} oneOf branches, not exactly one`);
  }
  if ("const" in schema && value !== schema.const) out.push(`${path} is not ${JSON.stringify(schema.const)}`);
  if (schema.enum && !schema.enum.includes(value)) out.push(`${path} is not one of ${schema.enum.join(", ")}`);
  switch (schema.type) {
    case "object": {
      if (!value || typeof value !== "object" || Array.isArray(value)) return out.push(`${path} is not an object`), out;
      for (const name of schema.required ?? []) if (!(name in value)) out.push(`${path}.${name} is required`);
      for (const [name, field] of Object.entries(value)) {
        const property = schema.properties?.[name];
        if (property) violations(field, property, `${path}.${name}`, out);
        else if (schema.properties && !schema.additionalProperties) out.push(`${path}.${name} is not in the schema`);
        else if (typeof schema.additionalProperties === "object") violations(field, schema.additionalProperties, `${path}.${name}`, out);
      }
      return out;
    }
    case "array":
      if (!Array.isArray(value)) return out.push(`${path} is not an array`), out;
      value.forEach((item, index) => violations(item, schema.items ?? {}, `${path}[${index}]`, out));
      return out;
    case "string":
      if (typeof value !== "string") out.push(`${path} is not a string`);
      return out;
    case "integer":
      if (!Number.isInteger(value)) out.push(`${path} is not an integer`);
      return out;
    case "number":
      if (typeof value !== "number") out.push(`${path} is not a number`);
      return out;
    case "boolean":
      if (typeof value !== "boolean") out.push(`${path} is not a boolean`);
      return out;
    default:
      return out;
  }
}

function operationOf(id) {
  for (const [path, item] of Object.entries(spec.paths)) {
    for (const method of METHODS) if (item[method]?.operationId === id) return { path, method, operation: item[method] };
  }
  throw new Error(`no operation ${id}`);
}

function bodySchema(id) {
  const { operation } = operationOf(id);
  const content = operation.requestBody?.content;
  return content ? Object.values(content)[0].schema : null;
}

const { room_id: R, channel_id: C, member_id: M, role_id: ROLE, grant_id: G, publication_id: P, transfer_id: T, invitation_id: I } = IDS;
const { state: S, key: K, name: N } = IDS;

/** One call per operation: path IDs from IDS, every query parameter set, the body as given. */
const CALLS = {
  acceptHostedWebhook: (c, b) => c.acceptHostedWebhook(R, M, b),
  ackEventInbox: (c, b) => c.ackEventInbox(IDS.consumer, b),
  assignRole: (c, b) => c.assignRole(R, ROLE, M, b),
  cancelObject: (c) => c.cancelObject(R, C, P),
  closeChannel: (c, b) => c.closeChannel(R, C, b),
  closeRoom: (c) => c.closeRoom(R),
  createAppToken: (c, b) => c.createAppToken(b),
  createChannel: (c, b) => c.createChannel(R, b),
  createInvitation: (c, b) => c.createInvitation(R, b),
  createRole: (c, b) => c.createRole(R, b),
  createRoom: (c, b) => c.createRoom(b),
  createWebhook: (c, b) => c.createWebhook(R, b),
  declineHostedWebhook: (c) => c.declineHostedWebhook(R, M),
  deleteEventInboxConsumer: (c) => c.deleteEventInboxConsumer(IDS.consumer),
  deleteInboxObject: (c) => c.deleteInboxObject(R, T),
  deleteRole: (c, b) => c.deleteRole(R, ROLE, b),
  getChannel: (c) => c.getChannel(R, C),
  getChannelHistory: (c) => c.getChannelHistory(R, C, { since: "btr_pub_1", sinceSeq: 7, limit: 5 }),
  getChannelProvisioning: (c) => c.getChannelProvisioning(R, C),
  getChannelRetention: (c) => c.getChannelRetention(R, C),
  getEventInboxConsumer: (c) => c.getEventInboxConsumer(IDS.consumer),
  getHostedWebhook: (c) => c.getHostedWebhook(R, M),
  getInvitation: (c) => c.getInvitation(R, I),
  getObjectStatus: (c) => c.getObjectStatus(R, C, P),
  getRoom: (c) => c.getRoom(R),
  getRoomKeep: (c) => c.getRoomKeep(R),
  getStatus: (c) => c.getStatus(),
  getWebhook: (c) => c.getWebhook(R, M),
  joinRoom: (c, b) => c.joinRoom(R, b),
  keepRoom: (c) => c.keepRoom(R),
  leaveRoom: (c) => c.leaveRoom(R),
  listAppTokens: (c) => c.listAppTokens(),
  listChannels: (c) => c.listChannels(R),
  listGrants: (c) => c.listGrants(R, C),
  listHostedWebhookDeadLetters: (c) => c.listHostedWebhookDeadLetters(R, M),
  listHostedWebhooks: (c) => c.listHostedWebhooks(),
  listInbox: (c) => c.listInbox(R),
  listInvitations: (c) => c.listInvitations(R),
  listLocalBotRuns: (c) => c.listLocalBotRuns(R, M),
  listMemberships: (c) => c.listMemberships(R),
  listObjects: (c) => c.listObjects(R, C),
  listRoles: (c) => c.listRoles(R),
  listRoomRetention: (c) => c.listRoomRetention(R),
  listRooms: (c) => c.listRooms(),
  listWebhooks: (c) => c.listWebhooks(R),
  listWhisperChannels: (c) => c.listWhisperChannels(R),
  listWhisperHistory: (c) => c.listWhisperHistory(R, { since: SINCE, limit: 10 }),
  listenMessages: (c) =>
    c.listenMessages(R, C, {
      retention: "receiver_local",
      persistenceBackend: "local-encrypted",
      history: true,
      since: SINCE,
      sinceSeq: 7,
      relayId: "relay-a",
      standbyRelayId: "relay-b",
      replacePrimary: true
    }),
  listenWhispers: (c) => c.listenWhispers(R, { memberId: M, history: true, since: new Date(SINCE) }),
  moveWebhookHost: (c, b) => c.moveWebhookHost(R, M, b.host_member_id),
  publishMessage: (c, b) => c.publishMessage(R, C, b),
  publishObject: (c, b) => c.publishObject(R, C, b),
  purgeHostedWebhookDeadLetters: (c, b) => c.purgeHostedWebhookDeadLetters(R, M, b),
  putGrant: (c, b) => c.putGrant(R, C, b),
  readEventInbox: (c) =>
    c.readEventInbox(IDS.consumer, { waitSeconds: 1, limit: 5, mentions: "me", whispers: false, rooms: [R, "btr_room_s"], since: SINCE }),
  readInboxObject: (c) => c.readInboxObject(R, T, { range: "bytes=0-1" }),
  refreshRoom: (c) => c.refreshRoom(R),
  releaseChannel: (c) => c.releaseChannel(R, C),
  removeMembership: (c) => c.removeMembership(R, M),
  removeWebhook: (c) => c.removeWebhook(R, M),
  replayHostedWebhookDeadLetters: (c, b) => c.replayHostedWebhookDeadLetters(R, M, b),
  resumeHostedWebhook: (c) => c.resumeHostedWebhook(R, M),
  resumeWebhook: (c) => c.resumeWebhook(R, M),
  retainChannel: (c) => c.retainChannel(R, C),
  revokeAppToken: (c) => c.revokeAppToken(IDS.token_id),
  revokeGrant: (c, b) => c.revokeGrant(R, C, G, b),
  revokeInvitation: (c) => c.revokeInvitation(R, I),
  revokeRole: (c, b) => c.revokeRole(R, ROLE, M, b),
  rotateHostedWebhookSecret: (c, b) => c.rotateHostedWebhookSecret(R, M, b),
  streamEvents: (c) => c.streamEvents({ rooms: [R], types: ["message", "whisper"], mentions: "me", since: "e1.1765531800123000000.m.r.c.p" }),
  testHostedWebhook: (c) => c.testHostedWebhook(R, M),
  unkeepRoom: (c) => c.unkeepRoom(R),
  updateChannel: (c, b) => c.updateChannel(R, C, b),
  updateHostedWebhook: (c, b) => c.updateHostedWebhook(R, M, b),
  whisper: (c, b) => c.whisper(R, M, b),
  // Profiles
  updateMemberProfile: (c, b) => c.updateMemberProfile(R, b),
  updateRoomProfile: (c, b) => c.updateRoomProfile(R, b),
  // Streams and ports
  openRoomStream: (c, b) => c.openRoomStream(R, b),
  listRoomStreams: (c) => c.listRoomStreams(R),
  listenRoomStreams: (c, b) => c.listenRoomStreams(R, b),
  listRoomStreamListeners: (c) => c.listRoomStreamListeners(R),
  deleteRoomStreamListener: (c) => c.deleteRoomStreamListener(R, IDS.listener_id),
  acceptRoomStream: (c) => c.acceptRoomStream(R, IDS.listener_id, { waitSeconds: 5 }),
  exposeRoomPort: (c, b) => c.exposeRoomPort(R, b),
  listRoomPorts: (c) => c.listRoomPorts(R),
  unexposeRoomPort: (c) => c.unexposeRoomPort(R, N),
  connectRoomPort: (c, b) => c.connectRoomPort(R, b),
  listPorts: (c) => c.listPorts(),
  // RPC, capabilities and discovery
  callMethod: (c, b) => c.callMethod(R, b),
  cancelCall: (c, b) => c.cancelCall(R, IDS.request_id, b),
  roomCapabilities: (c) => c.roomCapabilities(R, { method: "embed/v1" }),
  registerMethod: (c, b) => c.registerMethod(R, b),
  listMethods: (c) => c.listMethods(R),
  incomingRequests: (c) => c.incomingRequests(R, { methods: ["embed/v1", "rank"], wait: 10, max: 4, stream: true }),
  respondRequest: (c, b) => c.respondRequest(R, IDS.request_id, b),
  removeMethod: (c) => c.removeMethod(R, IDS.method),
  // State, leases and registers
  listStates: (c) => c.listStates(R),
  createState: (c, b) => c.createState(R, b),
  getState: (c) => c.getState(R, S),
  listStateKeys: (c) => c.listStateKeys(R, S, { prefix: "notes/", after: "notes/a", limit: 50 }),
  getStateKey: (c) => c.getStateKey(R, S, K),
  setStateKey: (c, b) => c.setStateKey(R, S, K, b),
  deleteStateKey: (c) => c.deleteStateKey(R, S, K, { ifVersion: 3, opId: "sop_1", waitMs: 500 }),
  writeStateOps: (c, b) => c.writeStateOps(R, S, b),
  watchState: (c) => c.watchState(R, S),
  snapshotState: (c) => c.snapshotState(R, S),
  resetState: (c) => c.resetState(R, S),
  acquireStateLease: (c, b) => c.acquireStateLease(R, S, IDS.lock, b),
  getStateLease: (c) => c.getStateLease(R, S, IDS.lock),
  releaseStateLease: (c) => c.releaseStateLease(R, S, IDS.lock),
  getStateRegister: (c) => c.getStateRegister(R, S, N),
  casStateRegister: (c, b) => c.casStateRegister(R, S, N, b),
  listStateCheckpoints: (c) => c.listStateCheckpoints(R, S),
  publishStateCheckpoint: (c) => c.publishStateCheckpoint(R, S),
  // Keeper, backfill, depot, catch-up and drives
  getKeeper: (c) => c.getKeeper(R),
  enableKeeper: (c, b) => c.enableKeeper(R, b),
  disableKeeper: (c) => c.disableKeeper(R),
  listKeepers: (c) => c.listKeepers(R),
  startBackfill: (c, b) => c.startBackfill(R, C, b),
  getBackfill: (c) => c.getBackfill(R, IDS.backfill_id),
  getDepot: (c) => c.getDepot(R),
  enableDepot: (c, b) => c.enableDepot(R, b),
  disableDepot: (c) => c.disableDepot(R),
  catchUpObjects: (c, b) => c.catchUpObjects(R, b),
  setAutoCatchUp: (c, b) => c.setAutoCatchUp(R, b),
  listDriveFiles: (c) => c.listDriveFiles(R, C, { prefix: "docs/" }),
  putDriveFile: (c, b) => c.putDriveFile(R, C, b),
  deleteDriveFile: (c) => c.deleteDriveFile(R, C, "docs/a b.md", { baseVersion: 2 }),
  listDriveVersions: (c) => c.listDriveVersions(R, C, "docs/a b.md"),
  fetchDriveFile: (c, b) => c.fetchDriveFile(R, C, b),
  listDriveCheckpoints: (c) => c.listDriveCheckpoints(R, C),
  publishDriveCheckpoint: (c) => c.publishDriveCheckpoint(R, C),
  // Databases and consent
  listRoomDatabases: (c) => c.listRoomDatabases(R),
  queryRoomDatabase: (c, b) => c.queryRoomDatabase(R, N, b),
  execRoomDatabase: (c, b) => c.execRoomDatabase(R, N, b),
  listDatabaseConsent: (c) => c.listDatabaseConsent(),
  putDatabaseConsent: (c, b) => c.putDatabaseConsent(N, b),
  deleteDatabaseConsent: (c) => c.deleteDatabaseConsent(N, { memberId: M }),
  // App members and hosted members
  listHostedMembers: (c) => c.listHostedMembers(),
  createAppMember: (c, b) => c.createAppMember(R, b),
  delegateHostedMember: (c, b) => c.delegateHostedMember(R, b),
  listRoomHostedMembers: (c) => c.listRoomHostedMembers(R),
  acceptHostedMember: (c, b) => c.acceptHostedMember(R, M, b),
  setHostedMemberRoles: (c, b) => c.setHostedMemberRoles(R, M, b),
  removeHostedMember: (c) => c.removeHostedMember(R, M),
  getAppMember: (c) => c.getAppMember(R, M),
  publishAsAppMember: (c, b) => c.publishAsAppMember(R, M, C, b),
  listenAsAppMember: (c) => c.listenAsAppMember(R, M, C),
  // RPC as an app or hosted member
  appMemberCallMethod: (c, b) => c.appMemberCallMethod(R, M, b),
  appMemberCancelCall: (c, b) => c.appMemberCancelCall(R, M, IDS.request_id, b),
  appMemberRoomCapabilities: (c) => c.appMemberRoomCapabilities(R, M, { method: "embed/v1" }),
  appMemberRegisterMethod: (c, b) => c.appMemberRegisterMethod(R, M, b),
  appMemberListMethods: (c) => c.appMemberListMethods(R, M),
  appMemberIncomingRequests: (c) => c.appMemberIncomingRequests(R, M, { methods: ["embed/v1", "rank"], wait: 10, max: 4, stream: true }),
  appMemberRespondRequest: (c, b) => c.appMemberRespondRequest(R, M, IDS.request_id, b),
  appMemberRemoveMethod: (c) => c.appMemberRemoveMethod(R, M, IDS.method),
  // Replica groups
  listReplicaGroups: (c) => c.listReplicaGroups(R),
  putReplicaGroup: (c, b) => c.putReplicaGroup(R, b),
  deleteReplicaGroup: (c) => c.deleteReplicaGroup(R, IDS.group),
  enrollReplica: (c) => c.enrollReplica(R, IDS.group),
  withdrawReplica: (c) => c.withdrawReplica(R, IDS.group)
};

/** The exact query each call sends: values as the contract and the agent read them. */
const QUERIES = {
  getChannelHistory: "since=btr_pub_1&since_seq=7&limit=5",
  listWhisperHistory: `since=${encodeURIComponent(SINCE)}&limit=10`,
  listenMessages: `retention=receiver_local&persistence_backend=local-encrypted&history=true&since=${encodeURIComponent(SINCE)}&since_seq=7&relay_id=relay-a&standby_relay_id=relay-b&replace_primary=true`,
  listenWhispers: `member_id=${M}&history=true&since=${encodeURIComponent(SINCE)}`,
  readEventInbox: `consumer=triage&wait=1s&limit=5&mentions=me&whispers=false&rooms=${R}%2Cbtr_room_s&since=${encodeURIComponent(SINCE)}`,
  streamEvents: `rooms=${R}&types=message%2Cwhisper&mentions=me&since=e1.1765531800123000000.m.r.c.p`,
  acceptRoomStream: "wait_seconds=5",
  roomCapabilities: "method=embed%2Fv1",
  incomingRequests: "method=embed%2Fv1%2Crank&wait=10&max=4&stream=true",
  appMemberRoomCapabilities: "method=embed%2Fv1",
  appMemberIncomingRequests: "method=embed%2Fv1%2Crank&wait=10&max=4&stream=true",
  deleteDatabaseConsent: `member_id=${M}`,
  listStateKeys: "prefix=notes%2F&after=notes%2Fa&limit=50",
  deleteStateKey: "if_version=3&op_id=sop_1&wait_ms=500",
  listDriveFiles: "prefix=docs%2F",
  deleteDriveFile: "path=docs%2Fa+b.md&base_version=2",
  listDriveVersions: "path=docs%2Fa+b.md"
};

const NDJSON = "application/x-ndjson";

/** Whether a request asks for the NDJSON answer of an operation that answers JSON by default. */
function asksForStream(request) {
  return (request.headers.accept ?? "").startsWith(NDJSON);
}

/** A connection a recorded upgrade hands over: a duplex that ends at once. */
function upgradedSocket() {
  const socket = new PassThrough();
  socket.end();
  return socket;
}

/** The client's public methods that are not an operation of the contract. */
const CLIENT_ONLY_METHODS = [
  "constructor",
  "status",
  "capabilities",
  "hasCapability",
  "publish",
  "listen",
  "history",
  "historyPages",
  "connectWithInvitation",
  "request"
];

const ALL_CAPABILITIES = [...new Set(Object.values(AGENT_API_OPERATIONS).map((operation) => operation.capability).filter(Boolean)), "btr.webhook.host.exec"];

/** A client over a recording transport that answers each operation with a minimal success. */
function recordingClient(capabilities = ALL_CAPABILITIES) {
  const requests = [];
  const transport = async (request) => {
    requests.push(request);
    const [pathname] = request.path.split("?");
    if (pathname === "/v1/status") {
      return answer(200, { ready: true, daemon_version: "1.9.0", protocol_version: 14, protocol_min_version: 4, capabilities });
    }
    const id = operationFor(request.method, pathname);
    const operation = AGENT_API_OPERATIONS[id];
    if (operation.stream || (operation.streamLine && asksForStream(request))) {
      return answer(200, null, { "content-type": NDJSON, "beam-stream-ready": "true" });
    }
    if (operation.upgrade) return { ...answer(101, null, { upgrade: "beam-room-stream/1", "beam-stream-id": "s1" }), socket: upgradedSocket() };
    if (operation.response === "binary") return answer(206, null, { "content-type": "application/octet-stream" }, [new Uint8Array([1, 2])]);
    const body = operation.unwrap ? { [operation.unwrap]: operation.response.endsWith("[]") ? null : {} } : {};
    if (operation.status[0] === 204) return answer(204, null);
    return answer(operation.status[0], body);
  };
  return { client: new BeamLocalAgentClient({ transport, clientName: "conformance/1.0.0" }), requests };
}

function answer(status, body, headers = { "content-type": "application/json" }, chunks = null) {
  const bytes = chunks ?? (body === null ? [] : [new TextEncoder().encode(JSON.stringify(body))]);
  return {
    status,
    headers,
    body: (async function* () {
      yield* bytes;
    })(),
    close() {}
  };
}

/** The operation a recorded request reached, by matching the path templates. */
function operationFor(method, pathname) {
  for (const [id, operation] of Object.entries(AGENT_API_OPERATIONS)) {
    if (operation.method !== method) continue;
    const pattern = new RegExp(`^${operation.path.replace(/\{[a-z_]+\}/g, "[^/]+")}$`);
    if (pattern.test(pathname)) return id;
  }
  throw new Error(`no operation serves ${method} ${pathname}`);
}

async function settle(result) {
  if (result?.socket) result.socket.destroy();
  if (result && typeof result[Symbol.asyncIterator] === "function" && typeof result.close === "function") await result.close();
  if (result && typeof result.bytes === "function") await result.bytes();
  return result;
}

test("the generated types and operation table are what the contract gives", () => {
  for (const [name, text] of Object.entries(generate(spec))) {
    assert.equal(readFileSync(`${OUTPUT_DIR}/${name}`, "utf8"), text, `src/rooms/agent-api/${name} is stale: run npm run generate:agent-api`);
  }
  assert.equal(AGENT_API_VERSION, spec.info["x-beam-local-api-version"]);
  assert.equal(AGENT_API_VERSION, 14);
});

test("every schema of the contract has a type with the same fields and required fields", () => {
  // Read through the type checker: a schema whose fields exclude each other ("exactly one of")
  // is a union, whose exclusive fields are optional.
  const file = `${OUTPUT_DIR}/schemas.ts`;
  const program = ts.createProgram([file], { strict: true, noEmit: true, target: ts.ScriptTarget.ES2022 });
  const checker = program.getTypeChecker();
  const source = program.getSourceFile(file);
  const declared = new Map();
  for (const statement of source.statements) {
    if (!ts.isInterfaceDeclaration(statement) && !ts.isTypeAliasDeclaration(statement)) continue;
    const type = checker.getTypeAtLocation(statement.name);
    const fields = new Map();
    if (ts.isInterfaceDeclaration(statement) || type.isIntersection() || type.isUnion()) {
      for (const property of checker.getPropertiesOfType(type)) fields.set(property.name, (property.flags & ts.SymbolFlags.Optional) === 0);
    }
    declared.set(statement.name.text, { alias: ts.isTypeAliasDeclaration(statement), fields });
  }
  for (const [name, schema] of Object.entries(schemas)) {
    assert.ok(declared.has(name), `schema ${name} has no type`);
    const { alias, fields } = declared.get(name);
    if (!schema.properties) {
      assert.ok(alias, `${name} has no properties, so its type is an alias`);
      continue;
    }
    assert.deepEqual([...fields.keys()].sort(), Object.keys(schema.properties).sort(), `type ${name} has the schema's fields`);
    // A field an older agent may leave out is optional when read (READ_OPTIONAL_FIELDS).
    const required = new Set((schema.required ?? []).filter((field) => !(field in READ_OPTIONAL_FIELDS)));
    for (const [field, isRequired] of fields) assert.equal(isRequired, required.has(field), `${name}.${field} is ${required.has(field) ? "required" : "optional"}`);
  }
  for (const name of declared.keys()) assert.ok(name in schemas, `type ${name} has no schema in the contract`);
});

test("a request whose fields exclude each other takes exactly one of them", () => {
  const file = `${OUTPUT_DIR}/check-exclusive.ts`;
  const text = [
    'import type { PublishRequest, WhisperRequest } from "./schemas.js";',
    'export const ok1: PublishRequest = { literal: "hi" };',
    'export const ok2: WhisperRequest = { payload_base64: "AQ==", content_type: "application/octet-stream" };',
    'export const neither: PublishRequest = { content_type: "text/plain" };',
    'export const both: WhisperRequest = { text: "hi", payload_base64: "AQ==" };'
  ].join("\n");
  const host = ts.createCompilerHost({ strict: true, noEmit: true });
  const read = host.readFile.bind(host);
  host.readFile = (name) => (name === file ? text : read(name));
  const exists = host.fileExists.bind(host);
  host.fileExists = (name) => name === file || exists(name);
  const getSource = host.getSourceFile.bind(host);
  host.getSourceFile = (name, version) => (name === file ? ts.createSourceFile(name, text, version, true) : getSource(name, version));
  const program = ts.createProgram([file], { strict: true, noEmit: true, target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext }, host);
  const lines = ts.getPreEmitDiagnostics(program).map((diagnostic) => diagnostic.file?.getLineAndCharacterOfPosition(diagnostic.start).line);
  assert.deepEqual([...new Set(lines)].sort(), [3, 4], "neither and both are refused, one is accepted");
});

test("every operation of the contract has a client method named after its operationId, and nothing else is public but the documented helpers", () => {
  const ids = [];
  for (const item of Object.values(spec.paths)) for (const method of METHODS) if (item[method]) ids.push(item[method].operationId);
  assert.equal(ids.length, 161);
  assert.deepEqual(Object.keys(AGENT_API_OPERATIONS).sort(), [...ids].sort());
  assert.deepEqual(Object.keys(CALLS).sort(), [...ids].sort(), "the conformance table calls every operation");
  for (const id of ids) assert.equal(typeof BeamLocalAgentClient.prototype[id], "function", `BeamLocalAgentClient.${id}`);
  const methods = Object.getOwnPropertyNames(BeamLocalAgentClient.prototype);
  for (const method of methods) {
    assert.ok(ids.includes(method) || CLIENT_ONLY_METHODS.includes(method), `${method} is neither an operation nor a documented helper`);
  }
});

for (const id of Object.keys(CALLS)) {
  test(`${id} sends what the contract documents`, async () => {
    const operation = AGENT_API_OPERATIONS[id];
    const { path, method } = operationOf(id);
    const schema = bodySchema(id);
    const body = schema ? sample(schema) : undefined;
    const { client, requests } = recordingClient();
    await settle(await CALLS[id](client, body));

    const needsStatus = operation.stability === "experimental" || (id === "acceptHostedWebhook" && body?.exec);
    const sent = id === "getStatus" ? requests : requests.filter((request) => !request.path.startsWith("/v1/status"));
    assert.equal(requests.length - sent.length, needsStatus ? 1 : 0, needsStatus ? "reads the capabilities first" : "a stable operation sends nothing else");
    assert.equal(sent.length, 1);
    const [request] = sent;

    assert.equal(request.method, method.toUpperCase());
    const url = new URL(request.path, "http://beam-agent");
    const expected = path.replace(/\{([a-z_]+)\}/g, (_, name) => encodeURIComponent(IDS[name]));
    assert.equal(url.pathname, expected);
    assert.deepEqual([...url.searchParams.keys()].sort(), [...operation.query].sort(), "every documented query parameter, and only those");
    assert.equal(url.search.slice(1), QUERIES[id] ?? "", "the query values");

    const headers = Object.fromEntries(Object.entries(request.headers).map(([name, value]) => [name.toLowerCase(), value]));
    assert.equal(headers["beam-local-api-min"], "14");
    assert.equal(headers["beam-local-api-max"], "14");
    assert.equal(headers["beam-client"], "conformance/1.0.0");
    assert.equal(headers["beam-cli-version"], undefined, "Beam-CLI-Version is the Beam CLI's own");
    assert.equal("idempotency-key" in headers, operation.idempotent, "Idempotency-Key exactly where the contract lists it");
    const documented = new Set(operation.headers.map((name) => name.toLowerCase()));
    for (const name of Object.keys(headers)) {
      assert.ok(documented.has(name) || ["accept", "content-type"].includes(name), `header ${name} is not documented for ${id}`);
    }
    const streamed = Boolean(operation.streamLine) && (body?.stream === true || url.searchParams.get("stream") === "true");
    const media = streamed ? NDJSON : (operation.media ?? "application/json");
    if (operation.upgrade) {
      assert.equal(headers.connection, "Upgrade");
      assert.equal(headers.upgrade, "beam-room-stream/1");
    }
    assert.equal(headers.accept, media === "application/json" ? media : `${media}, application/json`, "Accept names the answer's media type");

    if (schema) {
      assert.equal(headers["content-type"], "application/json");
      const sentBody = JSON.parse(request.body);
      assert.deepEqual(violations(sentBody, schema), [], "the body matches the request schema");
      assert.deepEqual(sentBody, body, "every field of the body is passed through");
    } else {
      assert.equal(request.body, undefined, `${id} takes no body`);
    }
  });
}

test("each experimental operation is refused without being sent when the agent does not list its capability", async () => {
  const experimental = Object.entries(AGENT_API_OPERATIONS).filter(([, operation]) => operation.stability === "experimental");
  assert.equal(experimental.length, 103);
  for (const [id, operation] of experimental) {
    const { client, requests } = recordingClient([]);
    const schema = bodySchema(id);
    const error = await CALLS[id](client, schema ? sample(schema) : undefined).catch((caught) => caught);
    assert.ok(error instanceof RoomsCapabilityUnavailableError, `${id}: got ${error?.name}`);
    assert.equal(error.capability, operation.capability);
    assert.deepEqual(
      requests.map((request) => request.path),
      ["/v1/status"],
      `${id} only read the status`
    );
  }
});

test("an exec accept needs btr.webhook.host.exec; a URL accept does not", async () => {
  const { client, requests } = recordingClient(["btr.webhook.host"]);
  const error = await client.acceptHostedWebhook(R, M, { exec: { command: ["/usr/local/bin/bot"], dir: "/srv/bot" } }).catch((caught) => caught);
  assert.ok(error instanceof RoomsCapabilityUnavailableError);
  assert.equal(error.capability, "btr.webhook.host.exec");
  assert.equal(requests.length, 1);
  await client.acceptHostedWebhook(R, M, { url: "https://bot.example.com/hook", secret: "s".repeat(32) });
  assert.equal(requests.at(-1).path, `/v1/hosted-webhooks/${R}/${M}/accept`);
});

test("publish() and whisper() send a body of the contract's request, text or bytes", async () => {
  const { client, requests } = recordingClient();
  await client.publish(R, C, "hello");
  await client.publish(R, C, new Uint8Array([1, 2, 3]), { retention: "sender_local", hop: 2, relayId: "relay-a" });
  await client.whisper(R, M, "psst");
  await client.whisper(R, M, new Uint8Array([4]), { contentType: "application/cbor" });
  await client.publish(R, C, "@ada edited", {
    kind: "note",
    schemaRef: "acme/note@1",
    replyTo: P,
    threadRoot: P,
    mentions: ["ada"],
    correlationId: "c-1",
    relatesTo: { type: "edit", publication_id: P },
    envelope: "v2"
  });
  const bodies = requests.filter((request) => request.body).map((request) => JSON.parse(request.body));
  for (const body of [...bodies.slice(0, 2), bodies[4]]) assert.deepEqual(violations(body, schemas.PublishRequest), [], JSON.stringify(body));
  for (const body of bodies.slice(2, 4)) assert.deepEqual(violations(body, schemas.WhisperRequest), [], JSON.stringify(body));
  assert.equal(bodies[4].reply_to_publication_id, P);
  assert.equal(bodies[4].thread_root_publication_id, P);
  assert.deepEqual(bodies[0], { literal: "hello", content_type: "text/plain", persistence: { mode: "none" } });
  assert.deepEqual(bodies[1], {
    payload_base64: "AQID",
    content_type: "application/octet-stream",
    persistence: { mode: "sender_local", backend_ref: "local-encrypted" },
    hop: 2,
    relay_id: "relay-a"
  });
  assert.deepEqual(bodies[3], { payload_base64: "BA==", content_type: "application/cbor" });
});

test("an operation whose body is required but has no field to set sends {}", async () => {
  const { client, requests } = recordingClient();
  await client.closeChannel(R, C);
  await client.revokeGrant(R, C, G);
  await client.deleteRole(R, ROLE);
  await client.assignRole(R, ROLE, M);
  await client.revokeRole(R, ROLE, M);
  await client.createInvitation(R);
  for (const request of requests) assert.equal(request.body, "{}", request.path);
  for (const id of ["closeChannel", "revokeGrant", "deleteRole", "assignRole", "revokeRole", "createInvitation"]) {
    assert.equal(AGENT_API_OPERATIONS[id].bodyRequired, true, id);
  }
});

test("answers are read along their schemas: null arrays are [], one-field envelopes unwrapped", async () => {
  const { client } = recordingClient();
  assert.deepEqual(await client.listRooms(), []);
  assert.deepEqual(await client.listHostedWebhookDeadLetters(R, M), []);
  for (const [id, operation] of Object.entries(AGENT_API_OPERATIONS)) {
    if (!operation.unwrap) continue;
    const envelope = schemas[operation.responseSchema];
    assert.deepEqual(Object.keys(envelope.properties), [operation.unwrap], `${id} unwraps a one-field envelope`);
  }
});
