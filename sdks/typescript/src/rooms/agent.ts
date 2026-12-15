import { randomUUID } from "node:crypto";
import type { Duplex } from "node:stream";

import { SCHEMA_FIELDS } from "./agent-api/fields.js";
import { AGENT_API_OPERATIONS, type AgentApiOperation, type AgentApiOperationId, type AgentApiResponses } from "./agent-api/operations.js";
import type * as AgentApi from "./agent-api/schemas.js";
import { AgentStream } from "./agent-stream.js";
import {
  LOCAL_AGENT_API_MAX,
  LOCAL_AGENT_API_MIN,
  appTokenTransport,
  brokenAgentConnection,
  defaultAgentSocketPath,
  loopbackUrl,
  socketTransport,
  type LocalAgentResponse,
  type LocalAgentTransport
} from "./agent-transport.js";
import { checkedTimeoutMs, segment } from "./coordinator.js";
import {
  RoomsCapabilityUnavailableError,
  RoomsError,
  RoomsPermissionDeniedError,
  RoomsStreamEndedError,
  RoomsUnavailableError,
  jsonObject,
  record,
  retryAfterSeconds,
  roomsError
} from "./errors.js";
import type {
  LocalAgentConnection,
  LocalAgentStatus,
  LocalRoomRecord,
  RoomEvent,
  RoomEventInboxBatch,
  RoomHistoryMessage,
  RoomHistoryPage,
  RoomMessage,
  RoomPublishResult,
  RoomWhisper,
  RoomWhisperHistoryPage
} from "./types.js";

/** Milliseconds a local agent call may wait for its answer by default; a publish can wait out a channel re-key. */
export const DEFAULT_LOCAL_AGENT_TIMEOUT_MS = 120_000;
/** Bytes of a local agent answer read at most (a stream or an object download has no bound). */
const MAX_ANSWER_BYTES = 64 << 20;
/** The agent reads at most 1 MiB of a JSON request. */
const MAX_REQUEST_BYTES = 1 << 20;
/** The longest timeout a timer takes. */
const MAX_TIMEOUT_MS = 2_147_483_647;
/** An `Idempotency-Key` is at most 255 bytes. */
const MAX_IDEMPOTENCY_KEY_BYTES = 255;
/** The media type of an NDJSON answer. */
const NDJSON = "application/x-ndjson";
/** The protocol a room stream or a port connection switches to (`Upgrade`). */
export const ROOM_STREAM_PROTOCOL = "beam-room-stream/1";
/** A call's own deadline when `timeout_ms` is left out: 30 seconds. */
const RPC_DEFAULT_TIMEOUT_MS = 30_000;
/** How long a state write waits for its outcome when `wait_ms` is left out: 30 seconds. */
const STATE_DEFAULT_WAIT_MS = 30_000;
/** Path fields whose value may hold a `/`, sent percent-encoded (`%2F`) as one segment. */
const OPAQUE_PATH_FIELDS = new Set(["key", "method"]);
/** `Beam-Client`: two tokens of 1 to 64 characters, each starting with a letter or digit. */
const CLIENT_NAME = /^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}\/[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$/;

export interface BeamLocalAgentClientOptions {
  /** The agent's socket; defaults to `BEAM_AGENT_SOCKET`, else `~/.beam/agent.sock` (`\\.\pipe\beam-agent` on Windows). */
  socketPath?: string;
  /**
   * The agent's app listener, such as `http://127.0.0.1:8640`, to reach it with {@link appToken}
   * instead of its socket. Only plain `http` on a loopback host is accepted.
   */
  url?: string;
  /** An app token (`beam_app_…`) for {@link url}: the calls get only its scopes and rooms. A secret. */
  appToken?: string;
  /**
   * The application's `<name>/<version>`, such as `acme-notes/1.4.2`, sent as `Beam-Client`: the
   * agent records it with the activity of each change the application makes.
   */
  clientName?: string;
  /** Milliseconds a call may wait for its answer (default {@link DEFAULT_LOCAL_AGENT_TIMEOUT_MS}); a stream has none. */
  timeoutMs?: number;
  /** Replaces the transport (tests, or an agent reached another way). */
  transport?: LocalAgentTransport;
}

export interface LocalAgentRequestOptions {
  signal?: AbortSignal;
  /** Milliseconds this call may wait for its answer, instead of the client's. */
  timeoutMs?: number;
}

export interface LocalAgentMutationOptions extends LocalAgentRequestOptions {
  /**
   * The change's `Idempotency-Key` (at most 255 bytes; a random one by default). Send the same key
   * again to retry the same change, promptly: a message publish or whisper key is remembered by
   * the running agent for about a minute, a room control key by the coordinator.
   */
  idempotencyKey?: string;
}

export interface PublishOptions extends LocalAgentMutationOptions {
  /** The application's content type, opaque to Beam (default `text/plain` for a string, `application/octet-stream` for bytes). */
  contentType?: string;
  /**
   * `none` (default): live only, members not listening do not get it. `sender_local`: the agent
   * also keeps it in its local encrypted outbox, which the channel must allow.
   */
  retention?: "none" | "sender_local";
  /** The agent-local retention backend for `sender_local` (default `local-encrypted`). */
  persistenceBackend?: string;
  /** For a bridge re-publishing another room's message: its hop count, 0 to 16. */
  hop?: number;
  /** Coordinator relay placement constraint. */
  relayId?: string;
  /** Envelope v2: the message kind, at most 255 bytes. */
  kind?: string;
  /** Envelope v2: the schema the body follows, at most 255 bytes. */
  schemaRef?: string;
  /** Envelope v2: the publication this message replies to. */
  replyTo?: string;
  /** Envelope v2: the first message of the thread. */
  threadRoot?: string;
  /**
   * Envelope v2: the members mentioned, by member ID or handle (at most 64); `[]` mentions
   * nobody. Left out, the agent fills it from the text.
   */
  mentions?: string[];
  /** Envelope v2: a correlation ID, at most 128 bytes. */
  correlationId?: string;
  /** Envelope v2: the message an edit, a delete or a reaction applies to. */
  relatesTo?: AgentApi.RelatesTo;
  /** `auto` (default): v2 when an envelope field is set; `v2` seals the content type too; `v1` refuses envelope fields. */
  envelope?: "auto" | "v1" | "v2";
}

export interface ListenOptions extends LocalAgentRequestOptions {
  /**
   * `none` (default): live only. `receiver_local`: the agent also keeps what it receives in its
   * local encrypted inbox while the listen runs, which the channel must allow.
   */
  retention?: "none" | "receiver_local";
  /** The agent-local retention backend for `receiver_local` (default `local-encrypted`). */
  persistenceBackend?: string;
  /** Write the messages this agent kept first, then the live ones (the channel must be kept). */
  history?: boolean;
  /** With history: a publication ID (the messages kept after it) or a time (stored at or after it). Implies `history`. */
  since?: string | Date;
  /**
   * On a `total` ordering channel: replay the coordinator log after this channel sequence, in
   * order, before the live messages.
   */
  sinceSeq?: number;
  /** Advanced relay selection. */
  relayId?: string;
  /** Advanced relay selection. */
  standbyRelayId?: string;
  /** Advanced relay selection. */
  replacePrimary?: boolean;
}

export interface HistoryOptions extends LocalAgentRequestOptions {
  /** A publication ID (the messages kept after it) or a time (the messages stored at or after it). */
  since?: string | Date;
  /** On a `total` ordering channel: the kept messages after this channel sequence, by `channel_seq`. Exclusive with `since`. */
  sinceSeq?: number;
  /** At most this many of the oldest matching messages, 1 to 10000. */
  limit?: number;
}

export interface WhisperOptions extends LocalAgentMutationOptions {
  /** The content type of a string or bytes whisper (default `text/plain` for a string, `application/octet-stream` for bytes). */
  contentType?: string;
}

export interface WhisperListenOptions extends LocalAgentRequestOptions {
  /** Only the whispers from this member. */
  memberId?: string;
  /** Write the kept whispers first. */
  history?: boolean;
  /** Only kept whispers received since then (a time, not a publication ID). Implies `history`. */
  since?: string | Date;
}

export interface WhisperHistoryOptions extends LocalAgentRequestOptions {
  /** A whisper event ID of this room (the whispers after it), or a time or a duration ago such as `15m` (received at or after it). */
  since?: string | Date;
  /** Most whispers in the page, 1 to 1000 (100 by default). */
  limit?: number;
}

export interface EventStreamOptions extends LocalAgentRequestOptions {
  /** The rooms to follow; every room by default, also those joined later. */
  rooms?: string[];
  /** The event types to receive (`message`, `whisper`, `member.joined`, …); all by default. */
  types?: string[];
  /** `me`: only the messages that mention this agent's member (whispers and other events still pass). */
  mentions?: "me";
  /**
   * Replay the kept messages and whispers after an event ID, or received at or after a time (or a
   * duration ago, such as `15m`), then follow live.
   */
  since?: string | Date;
}

export interface EventInboxReadOptions extends LocalAgentRequestOptions {
  /** Long-poll: wait up to this many seconds (at most 120) for an event when none is waiting. */
  waitSeconds?: number;
  /** Most events in the batch, 1 to 1000 (100 by default). */
  limit?: number;
  /** `me`: only the messages that mention this agent's member, plus whispers. */
  mentions?: "me";
  /** `false` leaves whispers out. */
  whispers?: boolean;
  /** Only these rooms. */
  rooms?: string[];
  /** Where a new consumer starts (a time or an event ID's time); ignored once the consumer exists. */
  since?: string | Date;
}

export interface InboxObjectReadOptions extends LocalAgentRequestOptions {
  /** An HTTP byte range, such as `bytes=0-1048575`. */
  range?: string;
}

/** An object of this agent's inbox, being downloaded. Read `body` once, or call `bytes()`; `close()` stops. */
export interface LocalAgentObjectDownload {
  /** 200, or 206 for a range. */
  status: number;
  headers: Readonly<Record<string, string | undefined>>;
  body: AsyncIterable<Uint8Array>;
  /** Reads the whole body. */
  bytes(): Promise<Uint8Array>;
  close(): void;
}

/**
 * A room stream or a port connection: the agent's connection, switched to the stream's bytes
 * (`beam-room-stream/1`). Write to `socket` to send and read it to receive; `socket.end()` sends
 * end of stream (the other side reads its end), `socket.destroy()` cuts the stream.
 */
export interface RoomStreamConnection {
  readonly socket: Duplex;
  /** The logical stream's id on its link (`Beam-Stream-Id`). */
  readonly streamId: string | undefined;
  /** The other member (`Beam-Stream-Member`). */
  readonly memberId: string | undefined;
  /** The stream channel whose MLS group keys the link (`Beam-Stream-Channel`). */
  readonly channelId: string | undefined;
  /** The app lane (`Beam-Stream-Lane`). */
  readonly lane: string | undefined;
  /** `peer-stream/v1` (the Peer link) or `relay-stream/v1` (through a relay). */
  readonly carrier: string | undefined;
  /** The answer's headers, by lower-case name. */
  readonly headers: Readonly<Record<string, string | undefined>>;
}

export interface AcceptRoomStreamOptions extends LocalAgentRequestOptions {
  /** Seconds to wait for a stream, 0 to 300 (30 by default); the call's timeout comes on top. */
  waitSeconds?: number;
}

export interface RoomCapabilitiesOptions extends LocalAgentRequestOptions {
  /** Answer the members serving this method instead of the room's capability view. */
  method?: string;
}

export interface IncomingRequestsOptions extends LocalAgentRequestOptions {
  /** Only the requests for these methods. */
  methods?: string | string[];
  /** Long poll: seconds to wait for a request when none is waiting, 0 to 60 (30 by default). */
  wait?: number;
  /** Most requests returned, 1 to 256 (16 by default). */
  max?: number;
  /** An NDJSON stream of `request` and `cancel` events instead of one long poll. */
  stream?: boolean;
}

export interface StateKeysOptions extends LocalAgentRequestOptions {
  /** Only the keys starting with it. */
  prefix?: string;
  /** The key the previous page ended with (`next`). */
  after?: string;
  /** Page size, 1 to 1000 (100 by default). */
  limit?: number;
}

export interface DeleteStateKeyOptions extends LocalAgentRequestOptions {
  /** Delete only at this version. */
  ifVersion?: number;
  /** The write's op id (`sop_…`), to read the outcome of the same delete again. */
  opId?: string;
  /** Milliseconds to wait for the outcome (30000 by default). */
  waitMs?: number;
}

export interface DriveFilesOptions extends LocalAgentRequestOptions {
  /** Only the paths starting with it. */
  prefix?: string;
}

export interface DeleteDriveFileOptions extends LocalAgentRequestOptions {
  /** Compare-and-set: the path's current version. */
  baseVersion?: number;
}

export interface DeleteDatabaseConsentOptions extends LocalAgentRequestOptions {
  /** The app or hosted member whose entry goes; without it, the agent's own member's entry. */
  memberId?: string;
}

export interface LocalAgentRawRequest extends LocalAgentMutationOptions {
  /** Query parameters; `undefined` values are left out. */
  query?: Record<string, string | number | boolean | undefined>;
  /** A JSON body. */
  body?: unknown;
  /** More request headers. */
  headers?: Record<string, string>;
}

/** What a call sends, besides its operation's method and path. */
interface CallSpec {
  path?: Record<string, string>;
  query?: Record<string, string | number | boolean | undefined>;
  body?: unknown;
  headers?: Record<string, string>;
  /** A capability needed besides the operation's own (an accept with `exec` needs `btr.webhook.host.exec`). */
  requires?: string;
  /** The answer's media type, when the operation answers more than one (an NDJSON stream on request). */
  accept?: string;
  /** Milliseconds the agent may wait before it answers (a long poll, a call's deadline): added to the call's timeout. */
  waitMs?: number;
}

/**
 * A member of Rooms through the Beam agent running on this machine: the client of the Beam Agent
 * API (local API 14), with one method per operation of the contract, named after its
 * `operationId`. The agent holds the machine's room memberships and the channels' end-to-end
 * encryption keys: it encrypts what {@link publish} sends and decrypts what {@link listen}
 * yields, so the SDK never handles keys and Beam infrastructure never sees plaintext.
 *
 * - Every call negotiates local API 14 (`Beam-Local-API-Min`/`Max`) and names the application with
 *   `Beam-Client` when {@link BeamLocalAgentClientOptions.clientName} is set.
 * - Each change takes an `Idempotency-Key` where the contract does (a random one unless given).
 * - An error answer is a {@link RoomsError} with the agent's `code`, `retryable`, `details` and
 *   `Retry-After`.
 * - Experimental operations (marked so below) first check that `GET /v1/status` lists their
 *   capability, and throw {@link RoomsCapabilityUnavailableError} without sending otherwise. They
 *   may change in any agent release.
 *
 * Request bodies are the contract's (`AgentApi.*Request`, snake_case) and strict: the agent
 * refuses a field it does not know. Answers are the contract's types; an array the agent sends as
 * `null` is read as `[]`, and a one-field envelope (`{"rooms": [...]}`) is returned unwrapped.
 */
export class BeamLocalAgentClient {
  /** The agent's socket, or `null` when the client reaches its app listener. */
  readonly socketPath: string | null;
  /** The agent's app listener origin, or `null` when the client uses the socket. */
  readonly url: string | null;
  readonly #transport: LocalAgentTransport;
  readonly #timeoutMs: number;
  readonly #clientName: string | null;
  readonly #appToken: boolean;
  /** The capabilities of the last status read; `unreadable` when the app token may not read the status. */
  #capabilities: Set<string> | "unreadable" | null = null;

  constructor(options: BeamLocalAgentClientOptions = {}) {
    const viaListener = options.url !== undefined || options.appToken !== undefined;
    if (viaListener && (options.socketPath !== undefined || options.transport !== undefined)) {
      throw new TypeError("Give either the agent's socket (socketPath, transport) or its app listener (url, appToken), not both.");
    }
    if (viaListener && (options.url === undefined || options.appToken === undefined)) {
      throw new TypeError("The agent's app listener needs both url and appToken.");
    }
    if (options.clientName !== undefined && !CLIENT_NAME.test(options.clientName)) {
      throw new TypeError("clientName is <name>/<version>, such as acme-notes/1.4.2: two tokens of 1 to 64 letters, digits, '.', '_', '+' or '-'.");
    }
    this.#clientName = options.clientName ?? null;
    this.#timeoutMs = checkedTimeoutMs(options.timeoutMs ?? DEFAULT_LOCAL_AGENT_TIMEOUT_MS, "timeoutMs");
    this.#appToken = viaListener;
    if (viaListener) {
      this.url = loopbackUrl(options.url as string).origin;
      this.socketPath = null;
      this.#transport = appTokenTransport({ url: this.url, token: options.appToken as string });
    } else {
      this.url = null;
      this.socketPath = options.socketPath ?? defaultAgentSocketPath();
      this.#transport = options.transport ?? socketTransport(this.socketPath);
    }
  }

  /** A new random `Idempotency-Key`: keep it with the change, and send it again to retry that change. */
  static newIdempotencyKey(): string {
    return randomUUID();
  }

  // -------------------------------------------------------------------------------------------
  // Status and capabilities
  // -------------------------------------------------------------------------------------------

  /** The agent's readiness, version, local API range, identity and capabilities. The first call to make. */
  async getStatus(options: LocalAgentRequestOptions = {}): Promise<LocalAgentStatus> {
    const status = await this.#call("getStatus", {}, options);
    this.#capabilities = new Set(Array.isArray(status.capabilities) ? status.capabilities : []);
    return status;
  }

  /** Same as {@link getStatus}. */
  async status(options: LocalAgentRequestOptions = {}): Promise<LocalAgentStatus> {
    return this.getStatus(options);
  }

  /** The capabilities the agent serves now, from the last status read (`refresh` reads it again). */
  async capabilities(options: LocalAgentRequestOptions & { refresh?: boolean } = {}): Promise<string[]> {
    if (options.refresh || !(this.#capabilities instanceof Set)) await this.getStatus(options);
    return this.#capabilities instanceof Set ? [...this.#capabilities] : [];
  }

  /** Whether the agent serves `capability` now; a capability missing from the last status read is read again. */
  async hasCapability(capability: string, options: LocalAgentRequestOptions = {}): Promise<boolean> {
    if (this.#capabilities instanceof Set && this.#capabilities.has(capability)) return true;
    await this.getStatus(options);
    return this.#capabilities instanceof Set && this.#capabilities.has(capability);
  }

  // -------------------------------------------------------------------------------------------
  // Rooms
  // -------------------------------------------------------------------------------------------

  /** The rooms this agent is a member of. */
  async listRooms(options: LocalAgentRequestOptions = {}): Promise<LocalRoomRecord[]> {
    return this.#call("listRooms", {}, options);
  }

  /** Creates a room charged to a Beam API key (`api_key`); this agent's member owns it. */
  async createRoom(body: AgentApi.CreateRoomRequest, options: LocalAgentMutationOptions = {}): Promise<LocalRoomRecord> {
    return this.#call("createRoom", { body }, options);
  }

  /** The agent's record of one room: its membership, channels, grants and epochs. */
  async getRoom(roomId: string, options: LocalAgentRequestOptions = {}): Promise<LocalRoomRecord> {
    return this.#call("getRoom", { path: { room_id: roomId } }, options);
  }

  /** Joins a room with an invitation (its token, or the full request), as this agent's enrolled identity. */
  async joinRoom(
    roomId: string,
    invitation: string | AgentApi.JoinRoomRequest,
    options: LocalAgentMutationOptions & { leaseTtlSeconds?: number } = {}
  ): Promise<LocalRoomRecord> {
    const body: AgentApi.JoinRoomRequest = typeof invitation === "string" ? { invitation_token: invitation } : { ...invitation };
    if (options.leaseTtlSeconds !== undefined) body.lease_ttl_seconds = options.leaseTtlSeconds;
    return this.#call("joinRoom", { path: { room_id: roomId }, body }, options);
  }

  /** Leaves a room. */
  async leaveRoom(roomId: string, options: LocalAgentMutationOptions = {}): Promise<LocalRoomRecord> {
    return this.#call("leaveRoom", { path: { room_id: roomId } }, options);
  }

  /** Closes a room, as its owner. */
  async closeRoom(roomId: string, options: LocalAgentMutationOptions = {}): Promise<LocalRoomRecord> {
    return this.#call("closeRoom", { path: { room_id: roomId } }, options);
  }

  /** Reads the room from the coordinator again. */
  async refreshRoom(roomId: string, options: LocalAgentRequestOptions = {}): Promise<LocalRoomRecord> {
    return this.#call("refreshRoom", { path: { room_id: roomId } }, options);
  }

  /**
   * Enrolls this machine's agent from a room invitation and joins the room, without a Beam
   * account: the "paste a key" path. The invitation must not be bound to a principal or an agent.
   *
   * This route is outside the Agent API contract (agent enrollment is internal to the agent and
   * its CLI): it carries no compatibility promise and may change with any agent release.
   */
  async connectWithInvitation(
    input: { coordinatorUrl: string; roomId: string; invitationToken: string; leaseTtlSeconds?: number },
    options: LocalAgentMutationOptions = {}
  ): Promise<LocalAgentConnection> {
    const body: Record<string, unknown> = {
      coordinator_url: input.coordinatorUrl,
      room_id: input.roomId,
      invitation_token: input.invitationToken
    };
    if (input.leaseTtlSeconds !== undefined) body.lease_ttl_seconds = input.leaseTtlSeconds;
    return (await this.request("POST", "/v1/agent-connection/room-invitation", {
      ...options,
      idempotencyKey: options.idempotencyKey ?? randomUUID(),
      body
    })) as LocalAgentConnection;
  }

  /** Whether this agent keeps the room's messages and whispers. Experimental (`btr.room.keep`). */
  async getRoomKeep(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RoomKeepStatus> {
    return this.#call("getRoomKeep", { path: { room_id: roomId } }, options);
  }

  /** Keeps the room: its message channels and whispers. Experimental (`btr.room.keep`). */
  async keepRoom(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RoomKeepStatus> {
    return this.#call("keepRoom", { path: { room_id: roomId } }, options);
  }

  /** Stops keeping the room. Experimental (`btr.room.keep`). */
  async unkeepRoom(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RoomKeepRelease> {
    return this.#call("unkeepRoom", { path: { room_id: roomId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Members, roles and invitations
  // -------------------------------------------------------------------------------------------

  async listMemberships(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.Membership[]> {
    return this.#call("listMemberships", { path: { room_id: roomId } }, options);
  }

  async removeMembership(roomId: string, memberId: string, options: LocalAgentMutationOptions = {}): Promise<AgentApi.Membership> {
    return this.#call("removeMembership", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  async listRoles(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RoleList> {
    return this.#call("listRoles", { path: { room_id: roomId } }, options);
  }

  async createRole(roomId: string, body: AgentApi.CreateRoleRequest, options: LocalAgentMutationOptions = {}): Promise<AgentApi.RoleResult> {
    return this.#call("createRole", { path: { room_id: roomId }, body }, options);
  }

  async deleteRole(roomId: string, roleId: string, body: AgentApi.RoleChangeRequest = {}, options: LocalAgentMutationOptions = {}): Promise<AgentApi.RoleResult> {
    return this.#call("deleteRole", { path: { room_id: roomId, role_id: roleId }, body }, options);
  }

  async assignRole(
    roomId: string,
    roleId: string,
    memberId: string,
    body: AgentApi.RoleChangeRequest = {},
    options: LocalAgentMutationOptions = {}
  ): Promise<AgentApi.MemberRoleResult> {
    return this.#call("assignRole", { path: { room_id: roomId, role_id: roleId, member_id: memberId }, body }, options);
  }

  async revokeRole(
    roomId: string,
    roleId: string,
    memberId: string,
    body: AgentApi.RoleChangeRequest = {},
    options: LocalAgentMutationOptions = {}
  ): Promise<AgentApi.MemberRoleResult> {
    return this.#call("revokeRole", { path: { room_id: roomId, role_id: roleId, member_id: memberId }, body }, options);
  }

  /** Creates an invitation; `invitation_token` is its bearer, returned once: treat it as a secret. */
  async createInvitation(roomId: string, body: AgentApi.CreateInvitationRequest = {}, options: LocalAgentMutationOptions = {}): Promise<AgentApi.InvitationCreated> {
    return this.#call("createInvitation", { path: { room_id: roomId }, body }, options);
  }

  async listInvitations(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.Invitation[]> {
    return this.#call("listInvitations", { path: { room_id: roomId } }, options);
  }

  async getInvitation(roomId: string, invitationId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.Invitation> {
    return this.#call("getInvitation", { path: { room_id: roomId, invitation_id: invitationId } }, options);
  }

  async revokeInvitation(roomId: string, invitationId: string, options: LocalAgentMutationOptions = {}): Promise<AgentApi.Invitation> {
    return this.#call("revokeInvitation", { path: { room_id: roomId, invitation_id: invitationId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Channels and grants
  // -------------------------------------------------------------------------------------------

  /** The channels this member can see. */
  async listChannels(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ChannelList> {
    return this.#call("listChannels", { path: { room_id: roomId } }, options);
  }

  async createChannel(roomId: string, body: AgentApi.CreateChannelRequest, options: LocalAgentMutationOptions = {}): Promise<AgentApi.ChannelResult> {
    return this.#call("createChannel", { path: { room_id: roomId }, body }, options);
  }

  /** One channel, with `provisioning` while the agent sets up its keys. */
  async getChannel(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ChannelDetail> {
    return this.#call("getChannel", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  async updateChannel(roomId: string, channelId: string, body: AgentApi.UpdateChannelRequest, options: LocalAgentMutationOptions = {}): Promise<AgentApi.ChannelResult> {
    return this.#call("updateChannel", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  async closeChannel(roomId: string, channelId: string, body: AgentApi.CloseChannelRequest = {}, options: LocalAgentMutationOptions = {}): Promise<AgentApi.ChannelResult> {
    return this.#call("closeChannel", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  /** How far the agent got setting up the channel's keys. Experimental (`btr.channel.provisioning`). */
  async getChannelProvisioning(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ChannelProvisioning> {
    return this.#call("getChannelProvisioning", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /** A channel's grants, as a member that may manage or receive it reads them. */
  async listGrants(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.GrantList> {
    return this.#call("listGrants", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /** Grants a member or a role actions on a channel, as this member (which must manage the channel). */
  async putGrant(roomId: string, channelId: string, body: AgentApi.PutGrantRequest, options: LocalAgentMutationOptions = {}): Promise<AgentApi.GrantResult> {
    return this.#call("putGrant", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  /** Revokes a grant, as this member. */
  async revokeGrant(
    roomId: string,
    channelId: string,
    grantId: string,
    body: AgentApi.RevokeGrantRequest = {},
    options: LocalAgentMutationOptions = {}
  ): Promise<AgentApi.GrantResult> {
    return this.#call("revokeGrant", { path: { room_id: roomId, channel_id: channelId, grant_id: grantId }, body }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Messages
  // -------------------------------------------------------------------------------------------

  /**
   * Publishes one message on a message channel. A string is sent as text, bytes as they are (in
   * base64: the agent reads requests of at most 1 MiB, so about 768 KiB of binary data). It
   * resolves once the message settled: `delivered_member_ids` received it,
   * `not_listening_member_ids` were online but not listening. A live-only message nobody was
   * known to receive rejects with `delivery_unconfirmed` or `room_workload_failed`
   * ({@link RoomsConflictError}); a channel still setting up its keys with `channel_rekeying`
   * ({@link RoomsUnavailableError}, retryable: publish again with the same `idempotencyKey`).
   */
  async publish(roomId: string, channelId: string, message: string | Uint8Array, options: PublishOptions = {}): Promise<RoomPublishResult> {
    const body = {
      ...payload(message, "literal"),
      content_type: options.contentType ?? defaultContentType(message),
      persistence: selection(options.retention ?? "none", options.persistenceBackend)
    } as AgentApi.PublishRequest;
    if (options.hop !== undefined) body.hop = options.hop;
    if (options.relayId !== undefined) body.relay_id = options.relayId;
    if (options.kind !== undefined) body.kind = options.kind;
    if (options.schemaRef !== undefined) body.schema_ref = options.schemaRef;
    if (options.replyTo !== undefined) body.reply_to_publication_id = options.replyTo;
    if (options.threadRoot !== undefined) body.thread_root_publication_id = options.threadRoot;
    if (options.mentions !== undefined) body.mentions = [...options.mentions];
    if (options.correlationId !== undefined) body.correlation_id = options.correlationId;
    if (options.relatesTo !== undefined) body.relates_to = options.relatesTo;
    if (options.envelope !== undefined) body.envelope = options.envelope;
    return this.publishMessage(roomId, channelId, body, options);
  }

  /** Publishes one message from the contract's request (`literal` or `payload_base64`). */
  async publishMessage(roomId: string, channelId: string, body: AgentApi.PublishRequest, options: LocalAgentMutationOptions = {}): Promise<RoomPublishResult> {
    return this.#call("publishMessage", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  /**
   * Listens on a message channel. It resolves once the agent has registered the subscription
   * (`stream.ready`), and yields each message as it arrives, decrypted by the agent, with its
   * `publisher`, `mentions` and `mentions_me`. With `history`, the kept messages come first.
   * Live-only listening receives only what is published while it listens. See {@link AgentStream}.
   */
  async listenMessages(roomId: string, channelId: string, options: ListenOptions = {}): Promise<AgentStream<RoomMessage>> {
    const persistence = selection(options.retention ?? "none", options.persistenceBackend);
    const query = {
      retention: persistence.mode,
      persistence_backend: persistence.backend_ref,
      history: options.history,
      since: time(options.since),
      since_seq: options.sinceSeq,
      relay_id: options.relayId,
      standby_relay_id: options.standbyRelayId,
      replace_primary: options.replacePrimary
    };
    return this.#stream("listenMessages", { path: { room_id: roomId, channel_id: channelId }, query }, options, (line) => {
      if (typeof line.publication_id !== "string") throw notA("message");
      normalizeAnswer(line, "MessageDelivery");
      return withData(line) as unknown as RoomMessage;
    });
  }

  /** Same as {@link listenMessages}. */
  async listen(roomId: string, channelId: string, options: ListenOptions = {}): Promise<AgentStream<RoomMessage>> {
    return this.listenMessages(roomId, channelId, options);
  }

  /**
   * A page of the messages this agent keeps for a channel, oldest first. The channel must be kept
   * (`retainChannel`, or a listen with `receiver_local`); otherwise 409 `channel_retention_off`.
   * Read on with `since: page.next_since` while `has_more`, or use {@link historyPages}.
   */
  async getChannelHistory(roomId: string, channelId: string, options: HistoryOptions = {}): Promise<RoomHistoryPage> {
    const page = await this.#call(
      "getChannelHistory",
      { path: { room_id: roomId, channel_id: channelId }, query: { since: time(options.since), since_seq: options.sinceSeq, limit: options.limit } },
      options
    );
    page.messages = Array.isArray(page.messages) ? page.messages : [];
    for (const message of page.messages) withData(message as unknown as Record<string, unknown>);
    return page as RoomHistoryPage;
  }

  /** Same as {@link getChannelHistory}. */
  async history(roomId: string, channelId: string, options: HistoryOptions = {}): Promise<RoomHistoryPage> {
    return this.getChannelHistory(roomId, channelId, options);
  }

  /** Every kept message of a channel from `since`, page after page, oldest first. */
  async *historyPages(roomId: string, channelId: string, options: HistoryOptions = {}): AsyncGenerator<RoomHistoryMessage, void, undefined> {
    let since = options.since;
    for (;;) {
      const page = await this.getChannelHistory(roomId, channelId, { ...options, since });
      yield* page.messages;
      if (!page.has_more || !page.next_since || page.next_since === since) return;
      since = page.next_since;
    }
  }

  /** The channel's retention: whether this agent keeps its messages, and for how long. */
  async getChannelRetention(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RetentionStatus> {
    return this.#call("getChannelRetention", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /** Keeps the channel's messages on this agent (`receiver_local`), which the channel must allow. */
  async retainChannel(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RetentionStatus> {
    return this.#call("retainChannel", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /** Stops keeping the channel's messages. */
  async releaseChannel(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RetentionRelease> {
    return this.#call("releaseChannel", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /** The retention of every channel of the room this agent keeps. */
  async listRoomRetention(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RetentionStatus[]> {
    return this.#call("listRoomRetention", { path: { room_id: roomId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Whispers
  // -------------------------------------------------------------------------------------------

  /** A private message to one member, over the pair channel of the two members. */
  async whisper(
    roomId: string,
    memberId: string,
    message: string | Uint8Array | AgentApi.WhisperRequest,
    options: WhisperOptions = {}
  ): Promise<AgentApi.WhisperResult> {
    let body: AgentApi.WhisperRequest;
    if (typeof message === "string" || message instanceof Uint8Array) {
      body = { ...payload(message, "text"), content_type: options.contentType ?? defaultContentType(message) } as AgentApi.WhisperRequest;
    } else {
      body = message;
    }
    return this.#call("whisper", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /** The pair channels this member can whisper on. */
  async listWhisperChannels(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.WhisperChannelList> {
    return this.#call("listWhisperChannels", { path: { room_id: roomId } }, options);
  }

  /**
   * Listens to the whispers addressed to this member, on every pair channel of the room (new
   * ones are picked up within seconds). See {@link AgentStream}.
   */
  async listenWhispers(roomId: string, options: WhisperListenOptions = {}): Promise<AgentStream<RoomWhisper>> {
    const query = { member_id: options.memberId, history: options.history, since: time(options.since) };
    return this.#stream("listenWhispers", { path: { room_id: roomId }, query }, options, (line) => {
      if (typeof line.publication_id !== "string") throw notA("whisper");
      normalizeAnswer(line, "WhisperMessage");
      return withData(line) as unknown as RoomWhisper;
    });
  }

  /** A page of the whispers this agent kept, oldest first. Experimental (`btr.whisper.history`). */
  async listWhisperHistory(roomId: string, options: WhisperHistoryOptions = {}): Promise<RoomWhisperHistoryPage> {
    const page = await this.#call(
      "listWhisperHistory",
      { path: { room_id: roomId }, query: { since: time(options.since), limit: options.limit } },
      options
    );
    page.whispers = Array.isArray(page.whispers) ? page.whispers : [];
    for (const whisper of page.whispers) withData(whisper as unknown as Record<string, unknown>);
    return page as RoomWhisperHistoryPage;
  }

  // -------------------------------------------------------------------------------------------
  // Events and inbox consumers (experimental)
  // -------------------------------------------------------------------------------------------

  /**
   * One stream of the events of this agent's rooms: messages, whispers, members, presence,
   * channels, retention and rooms. Experimental (`btr.events.v1`); owner-only, so not with an app
   * token. When the agent drops events for a slow reader, the iteration rejects with
   * {@link RoomsStreamEndedError}: open the stream again with `since: error.resumeSince` and drop
   * the events already handled by `event_id` (delivery is at least once).
   */
  async streamEvents(options: EventStreamOptions = {}): Promise<AgentStream<RoomEvent>> {
    const query = { rooms: list(options.rooms), types: list(options.types), mentions: options.mentions, since: time(options.since) };
    return this.#stream("streamEvents", { query }, options, (line) => {
      if (line.type === "stream.ended") throw new RoomsStreamEndedError(line);
      if (typeof line.type !== "string") throw notA("event");
      return event(line);
    });
  }

  /**
   * The next batch of a durable inbox consumer: the kept messages and whispers after its cursor,
   * oldest first. The consumer is created at its first read. Ack what was handled with
   * {@link ackEventInbox} (`batch.next_ack`); a batch not acked comes again. Ack `next_ack` also
   * when the batch is empty: the filters left those events out, and the next read skips them.
   * Experimental (`btr.inbox.v1`); owner-only.
   */
  async readEventInbox(consumer: string, options: EventInboxReadOptions = {}): Promise<RoomEventInboxBatch> {
    const wait = options.waitSeconds;
    if (wait !== undefined && (!Number.isFinite(wait) || wait < 0 || wait * 1000 > MAX_TIMEOUT_MS)) {
      throw new TypeError("waitSeconds is a number of seconds, at least 0.");
    }
    // The same name the consumer's other routes reach (their path segment is trimmed).
    const name = typeof consumer === "string" ? consumer.trim() : "";
    if (!name || name.includes("/")) throw new TypeError("readEventInbox needs a consumer name.");
    const base = options.timeoutMs === undefined ? this.#timeoutMs : checkedTimeoutMs(options.timeoutMs, "timeoutMs");
    const query = {
      consumer: name,
      wait: wait === undefined ? undefined : Number.isInteger(wait) ? `${wait}s` : `${Math.round(wait * 1000)}ms`,
      limit: options.limit,
      mentions: options.mentions,
      whispers: options.whispers,
      rooms: list(options.rooms),
      since: time(options.since)
    };
    // The long poll answers after up to `wait`: the call's own bound comes on top of it.
    const timeoutMs = Math.min(MAX_TIMEOUT_MS, base + Math.round((wait ?? 0) * 1000));
    const batch = await this.#call("readEventInbox", { query }, { ...options, timeoutMs });
    batch.events = Array.isArray(batch.events) ? batch.events : [];
    for (const entry of batch.events) event(entry as unknown as Record<string, unknown>);
    return batch as RoomEventInboxBatch;
  }

  /** The consumer's stored state. Experimental (`btr.inbox.v1`). */
  async getEventInboxConsumer(consumer: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.EventInboxConsumer> {
    return this.#call("getEventInboxConsumer", { path: { consumer } }, options);
  }

  /** Forgets the consumer and its cursor. Experimental (`btr.inbox.v1`). */
  async deleteEventInboxConsumer(consumer: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.EventInboxDeleted> {
    return this.#call("deleteEventInboxConsumer", { path: { consumer } }, options);
  }

  /** Commits the consumer's cursor up to `eventId` (a batch's `next_ack` commits the whole batch). Experimental (`btr.inbox.v1`). */
  async ackEventInbox(consumer: string, eventId: string | AgentApi.EventInboxAckRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.EventInboxAck> {
    const body: AgentApi.EventInboxAckRequest = typeof eventId === "string" ? { event_id: eventId } : eventId;
    return this.#call("ackEventInbox", { path: { consumer }, body }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Room webhooks
  // -------------------------------------------------------------------------------------------

  /** The room's webhook members. */
  async listWebhooks(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.Webhook[]> {
    return this.#call("listWebhooks", { path: { room_id: roomId } }, options);
  }

  /**
   * Adds a webhook member (an HTTPS endpoint such as an LLM service, or a local bot), as an owner
   * or admin. It is `pending` until the host member's agent accepts it with
   * {@link acceptHostedWebhook}; the URL, secret or command never leave that agent.
   */
  async createWebhook(roomId: string, body: AgentApi.CreateWebhookRequest, options: LocalAgentMutationOptions = {}): Promise<AgentApi.Webhook> {
    return this.#call("createWebhook", { path: { room_id: roomId }, body }, options);
  }

  async getWebhook(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedWebhook> {
    return this.#call("getWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  async removeWebhook(roomId: string, memberId: string, options: LocalAgentMutationOptions = {}): Promise<AgentApi.WebhookRemoved> {
    return this.#call("removeWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** Resumes a degraded or paused webhook. */
  async resumeWebhook(roomId: string, memberId: string, options: LocalAgentMutationOptions = {}): Promise<AgentApi.Webhook> {
    return this.#call("resumeWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** Moves a webhook to another host member; it is `pending` until that host accepts it. */
  async moveWebhookHost(roomId: string, memberId: string, hostMemberId: string, options: LocalAgentMutationOptions = {}): Promise<AgentApi.Webhook> {
    const body: AgentApi.MoveWebhookHostRequest = { host_member_id: hostMemberId };
    return this.#call("moveWebhookHost", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Hosted webhooks and local bots (the webhooks this agent hosts)
  // -------------------------------------------------------------------------------------------

  /** The webhooks this agent hosts or is asked to host, in every room. */
  async listHostedWebhooks(options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedWebhook[]> {
    return this.#call("listHostedWebhooks", {}, options);
  }

  async getHostedWebhook(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedWebhook> {
    return this.#call("getHostedWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** Changes a hosted webhook's local delivery settings. */
  async updateHostedWebhook(roomId: string, memberId: string, body: AgentApi.UpdateWebhookRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedWebhook> {
    return this.#call("updateHostedWebhook", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /**
   * Accepts a pending webhook on this agent: with `url` and `secret` for an HTTPS endpoint, or
   * with `exec` for a local bot, a command this agent runs with each event on its standard input
   * (experimental: needs `btr.webhook.host.exec`; owner-only). Room content is untrusted input:
   * the command must treat it as data.
   */
  async acceptHostedWebhook(roomId: string, memberId: string, body: AgentApi.AcceptWebhookRequest, options: LocalAgentMutationOptions = {}): Promise<AgentApi.HostedWebhook> {
    const requires = body.exec !== undefined ? "btr.webhook.host.exec" : undefined;
    return this.#call("acceptHostedWebhook", { path: { room_id: roomId, member_id: memberId }, body, requires }, options);
  }

  async declineHostedWebhook(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.WebhookDeclined> {
    return this.#call("declineHostedWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  async resumeHostedWebhook(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedWebhook> {
    return this.#call("resumeHostedWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** Replaces an HTTPS webhook's signing secret (a local bot has none). */
  async rotateHostedWebhookSecret(
    roomId: string,
    memberId: string,
    body: AgentApi.RotateWebhookSecretRequest,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.HostedWebhook> {
    return this.#call("rotateHostedWebhookSecret", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /** Sends a `test` event (runs a local bot's command once). */
  async testHostedWebhook(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.WebhookTestResult> {
    return this.#call("testHostedWebhook", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** A durable webhook's dead letters. Experimental (`btr.webhook.host.durable`). */
  async listHostedWebhookDeadLetters(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.WebhookDeadLetter[]> {
    return this.#call("listHostedWebhookDeadLetters", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** Delivers dead letters again (`all`, or `publication_ids`). Experimental (`btr.webhook.host.durable`). */
  async replayHostedWebhookDeadLetters(
    roomId: string,
    memberId: string,
    body: AgentApi.WebhookDeadLettersRequest,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.WebhookReplayed> {
    return this.#call("replayHostedWebhookDeadLetters", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /** Drops dead letters (`all`, or `publication_ids`). Experimental (`btr.webhook.host.durable`). */
  async purgeHostedWebhookDeadLetters(
    roomId: string,
    memberId: string,
    body: AgentApi.WebhookDeadLettersRequest,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.WebhookPurged> {
    return this.#call("purgeHostedWebhookDeadLetters", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /** A local bot's last runs since the agent started, newest first. Experimental (`btr.webhook.host.exec`). */
  async listLocalBotRuns(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ExecRun[]> {
    return this.#call("listLocalBotRuns", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Objects and the object inbox
  // -------------------------------------------------------------------------------------------

  /** The object publications of an object channel this member sees. */
  async listObjects(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ObjectView[]> {
    return this.#call("listObjects", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /**
   * Publishes a file on an object channel. The body's `idempotency_key` names the publication:
   * send the same one to retry it.
   */
  async publishObject(
    roomId: string,
    channelId: string,
    body: AgentApi.PublishObjectRequest,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.ObjectPublishResult | AgentApi.StoragePublishResult> {
    return this.#call("publishObject", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  async getObjectStatus(roomId: string, channelId: string, publicationId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ObjectView | AgentApi.StorageObjectStatus> {
    return this.#call("getObjectStatus", { path: { room_id: roomId, channel_id: channelId, publication_id: publicationId } }, options);
  }

  /** Cancels an object publication; answers the publisher's view (or, for Studio storage, Studio's status). */
  async cancelObject(
    roomId: string,
    channelId: string,
    publicationId: string,
    options: LocalAgentMutationOptions = {}
  ): Promise<AgentApi.ObjectPublisherView | AgentApi.StorageObjectStatus> {
    return this.#call("cancelObject", { path: { room_id: roomId, channel_id: channelId, publication_id: publicationId } }, options);
  }

  /** The objects delivered to this agent in the room. */
  async listInbox(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.InboxObject[]> {
    return this.#call("listInbox", { path: { room_id: roomId } }, options);
  }

  /**
   * Downloads an object of this agent's inbox (all of it, or `range`). The call's timeout bounds
   * the wait for the answer, not the download: stop it with `close()` or the call's `signal`.
   */
  async readInboxObject(roomId: string, transferId: string, options: InboxObjectReadOptions = {}): Promise<LocalAgentObjectDownload> {
    const headers = options.range === undefined ? undefined : { range: options.range };
    const { response, release } = await this.#open("readInboxObject", { path: { room_id: roomId, transfer_id: transferId }, headers }, options);
    release.disarm();
    let closed = false;
    const close = () => {
      if (closed) return;
      closed = true;
      response.close();
      release();
    };
    const body = (async function* () {
      try {
        for await (const chunk of response.body) yield chunk;
      } catch (error) {
        if (closed) return;
        // The caller's signal stopped the download: that, not the cut connection, is the reason.
        if (release.signal.aborted) throw release.signal.reason;
        throw brokenAgentConnection(error, "The connection to the local Beam agent broke during the download.");
      } finally {
        close();
      }
    })();
    return {
      status: response.status,
      headers: response.headers,
      body,
      close,
      async bytes() {
        const chunks: Uint8Array[] = [];
        for await (const chunk of body) chunks.push(chunk);
        return new Uint8Array(Buffer.concat(chunks));
      }
    };
  }

  async deleteInboxObject(roomId: string, transferId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.InboxDeleted> {
    return this.#call("deleteInboxObject", { path: { room_id: roomId, transfer_id: transferId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // App tokens (experimental, owner-only: over the socket)
  // -------------------------------------------------------------------------------------------

  /** The app tokens of this agent (never their secrets). Experimental (`local.api.tokens`). */
  async listAppTokens(options: LocalAgentRequestOptions = {}): Promise<AgentApi.AppToken[]> {
    return this.#call("listAppTokens", {}, options);
  }

  /**
   * Creates an app token for the agent's loopback listener, with scopes and optionally rooms.
   * `token` is returned once: hand it to the app and never log it. Without `expires_in_seconds`
   * (or with 0) it expires after the default, 90 days. Experimental (`local.api.tokens`).
   */
  async createAppToken(body: AgentApi.AppTokenRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.AppTokenCreated> {
    return this.#call("createAppToken", { body }, options);
  }

  /** Revokes an app token by ID or name; its open requests end at once. Experimental (`local.api.tokens`). */
  async revokeAppToken(tokenIdOrName: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.AppTokenRevoked> {
    return this.#call("revokeAppToken", { path: { token_id: tokenIdOrName } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Profiles (experimental, `btr.rooms`)
  // -------------------------------------------------------------------------------------------

  /** Sets this member's own `display_name` and `handle` in the room; an omitted or empty field stays. */
  async updateMemberProfile(roomId: string, body: AgentApi.MemberProfileRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.Membership> {
    return this.#call("updateMemberProfile", { path: { room_id: roomId }, body }, options);
  }

  /** Sets the room's `name`, `topic` and `history_visibility`; an omitted field stays, an empty string clears it. */
  async updateRoomProfile(roomId: string, body: AgentApi.RoomProfileRequest, options: LocalAgentRequestOptions = {}): Promise<LocalRoomRecord> {
    return this.#call("updateRoomProfile", { path: { room_id: roomId }, body }, options);
  }

  // -------------------------------------------------------------------------------------------
  // App streams and port forwarding (experimental, `room-streams/v1`)
  // -------------------------------------------------------------------------------------------

  /**
   * Opens a two-way byte stream to another member on a stream channel, on an app `lane`. The
   * agent seals it with the channel's MLS keys, over the Peer link or a relay that sees
   * ciphertext only. Write to `connection.socket` to send and read it to receive; `end()` sends
   * end of stream, `destroy()` cuts it. The call's timeout bounds the wait for the stream, not
   * its life; its `signal` closes it.
   */
  async openRoomStream(roomId: string, body: AgentApi.StreamOpenRequest, options: LocalAgentRequestOptions = {}): Promise<RoomStreamConnection> {
    const connection = await this.#upgrade("openRoomStream", { path: { room_id: roomId }, body }, options);
    if (!connection) throw new RoomsError({ status: 204, source: "agent", message: "The local agent opened no stream." });
    return connection;
  }

  /** The room streams this agent holds and their links. */
  async listRoomStreams(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StreamList> {
    return this.#call("listRoomStreams", { path: { room_id: roomId } }, options);
  }

  /** Listens for streams other members open on a `lane`: take each with {@link acceptRoomStream}. */
  async listenRoomStreams(roomId: string, body: AgentApi.StreamListenRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StreamListener> {
    return this.#call("listenRoomStreams", { path: { room_id: roomId }, body }, options);
  }

  /** This agent's stream listeners in the room. */
  async listRoomStreamListeners(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StreamListener[]> {
    return this.#call("listRoomStreamListeners", { path: { room_id: roomId } }, options);
  }

  /** Stops a stream listener; the streams it handed over stay open. */
  async deleteRoomStreamListener(roomId: string, listenerId: string, options: LocalAgentRequestOptions = {}): Promise<void> {
    await this.#call("deleteRoomStreamListener", { path: { room_id: roomId, listener_id: listenerId } }, options);
  }

  /**
   * Takes the next stream another member opened on the listener's lane, waiting up to
   * `waitSeconds` (default 30, at most 300): `null` when none came. See {@link openRoomStream}.
   */
  async acceptRoomStream(roomId: string, listenerId: string, options: AcceptRoomStreamOptions = {}): Promise<RoomStreamConnection | null> {
    const wait = checkedSeconds(options.waitSeconds, "waitSeconds");
    const spec = { path: { room_id: roomId, listener_id: listenerId }, query: { wait_seconds: wait }, waitMs: (wait ?? 30) * 1000 };
    return this.#upgrade("acceptRoomStream", spec, options);
  }

  /** Exposes a local TCP `target` (such as `127.0.0.1:5432`) to the room's members as port `name`. Owner-only. */
  async exposeRoomPort(roomId: string, body: AgentApi.PortExposeRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.PortExposure> {
    return this.#call("exposeRoomPort", { path: { room_id: roomId }, body }, options);
  }

  /** The ports this agent exposes in the room, and its connections to other members' ports. Owner-only. */
  async listRoomPorts(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.PortList> {
    return this.#call("listRoomPorts", { path: { room_id: roomId } }, options);
  }

  /** Stops exposing a port. Owner-only. */
  async unexposeRoomPort(roomId: string, name: string, options: LocalAgentRequestOptions = {}): Promise<void> {
    await this.#call("unexposeRoomPort", { path: { room_id: roomId, name } }, options);
  }

  /** Opens one TCP connection to a port another member exposes, as a byte stream. Owner-only. See {@link openRoomStream}. */
  async connectRoomPort(roomId: string, body: AgentApi.PortConnectRequest, options: LocalAgentRequestOptions = {}): Promise<RoomStreamConnection> {
    const connection = await this.#upgrade("connectRoomPort", { path: { room_id: roomId }, body }, options);
    if (!connection) throw new RoomsError({ status: 204, source: "agent", message: "The local agent opened no connection." });
    return connection;
  }

  /** The ports of every room on this agent. Owner-only. */
  async listPorts(options: LocalAgentRequestOptions = {}): Promise<AgentApi.PortList> {
    return this.#call("listPorts", {}, options);
  }

  // -------------------------------------------------------------------------------------------
  // RPC between members, capabilities and discovery (experimental, `btr.room.rpc`)
  // -------------------------------------------------------------------------------------------

  /**
   * Calls `method` on another member (`target_member_id`) or a replica group (`group`). Without
   * `stream`, it resolves with the {@link AgentApi.CallResult} once the call ended; with
   * `stream: true`, with an {@link AgentStream} of its events: `accepted`, `part`s in order, then
   * `final` or `error`. The call's timeout comes on top of the call's own deadline (`timeout_ms`).
   * Give a `request_id` to retry a call: a call that already ended is answered from the
   * responder's journal (`replayed`), never run twice.
   */
  callMethod(roomId: string, body: AgentApi.CallInput & { stream: true }, options?: LocalAgentRequestOptions): Promise<AgentStream<AgentApi.CallEvent>>;
  callMethod(roomId: string, body: AgentApi.CallInput & { stream?: false }, options?: LocalAgentRequestOptions): Promise<AgentApi.CallResult>;
  callMethod(roomId: string, body: AgentApi.CallInput, options?: LocalAgentRequestOptions): Promise<AgentApi.CallResult | AgentStream<AgentApi.CallEvent>>;
  async callMethod(roomId: string, body: AgentApi.CallInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.CallResult | AgentStream<AgentApi.CallEvent>> {
    return this.#rpcCall("callMethod", { room_id: roomId }, body, options);
  }

  #rpcCall(
    id: "callMethod" | "appMemberCallMethod",
    path: Record<string, string>,
    body: AgentApi.CallInput,
    options: LocalAgentRequestOptions
  ): Promise<AgentApi.CallResult | AgentStream<AgentApi.CallEvent>> {
    const spec: CallSpec = { path, body, waitMs: body?.timeout_ms ?? RPC_DEFAULT_TIMEOUT_MS };
    if (body?.stream) return this.#stream(id, { ...spec, accept: NDJSON }, options, (line) => lineOf(line, "CallEvent"));
    return this.#call(id, spec, options);
  }

  /** Cancels a call this member made; the responder sees a `cancel`. */
  async cancelCall(roomId: string, requestId: string, body: Record<string, unknown> = {}, options: LocalAgentRequestOptions = {}): Promise<AgentApi.CancelCallResponse> {
    return this.#call("cancelCall", { path: { room_id: roomId, request_id: requestId }, body }, options);
  }

  /** The room's capability view (the members' signed ads), or with `method`, the members serving it. */
  async roomCapabilities(roomId: string, options: RoomCapabilitiesOptions = {}): Promise<AgentApi.Capabilities | AgentApi.Discovery> {
    return this.#call("roomCapabilities", { path: { room_id: roomId }, query: { method: options.method } }, options);
  }

  /**
   * Registers a method this member serves, with its `delivery`: `poll` or `stream` (read the
   * requests with {@link incomingRequests}, answer with {@link respondRequest}), or `webhook`.
   * The agent advertises it in the member's capability ad.
   */
  async registerMethod(roomId: string, body: AgentApi.RPCMethod, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RPCMethod> {
    return this.#call("registerMethod", { path: { room_id: roomId }, body }, options);
  }

  /** The methods this member serves in the room. */
  async listMethods(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ListMethodsResponse> {
    return this.#call("listMethods", { path: { room_id: roomId } }, options);
  }

  /**
   * The requests other members sent to this member's `poll` and `stream` methods. Without
   * `stream`, a long poll: the requests waiting (up to `max`), or the first within `wait`
   * seconds. With `stream: true`, an {@link AgentStream} of `request` and `cancel` events. Answer
   * each request with {@link respondRequest}, echoing its `claim_token`.
   */
  incomingRequests(roomId: string, options: IncomingRequestsOptions & { stream: true }): Promise<AgentStream<AgentApi.IncomingEvent>>;
  incomingRequests(roomId: string, options?: IncomingRequestsOptions & { stream?: false }): Promise<AgentApi.IncomingResult>;
  incomingRequests(roomId: string, options?: IncomingRequestsOptions): Promise<AgentApi.IncomingResult | AgentStream<AgentApi.IncomingEvent>>;
  async incomingRequests(roomId: string, options: IncomingRequestsOptions = {}): Promise<AgentApi.IncomingResult | AgentStream<AgentApi.IncomingEvent>> {
    return this.#incoming("incomingRequests", { room_id: roomId }, options);
  }

  #incoming(
    id: "incomingRequests" | "appMemberIncomingRequests",
    path: Record<string, string>,
    options: IncomingRequestsOptions
  ): Promise<AgentApi.IncomingResult | AgentStream<AgentApi.IncomingEvent>> {
    const wait = checkedSeconds(options.wait, "wait");
    const methods = typeof options.methods === "string" ? [options.methods] : options.methods;
    const query = { method: list(methods), wait, max: options.max, stream: options.stream };
    if (options.stream) return this.#stream(id, { path, query, accept: NDJSON }, options, (line) => lineOf(line, "IncomingEvent"));
    return this.#call(id, { path, query, waitMs: (wait ?? 30) * 1000 }, options);
  }

  /** Answers a request: a `part`, the `final` answer or an `error`, with the request's `claim_token`. */
  async respondRequest(roomId: string, requestId: string, body: AgentApi.RespondInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RespondResult> {
    return this.#call("respondRequest", { path: { room_id: roomId, request_id: requestId }, body }, options);
  }

  /** Stops serving a method (a `/` in its name is sent as `%2F`). */
  async removeMethod(roomId: string, method: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RemoveMethodResponse> {
    return this.#call("removeMethod", { path: { room_id: roomId, method } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Shared state, leases and registers (experimental, `btr.room.state`)
  // -------------------------------------------------------------------------------------------

  /** The room's shared states this member sees. */
  async listStates(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateView[]> {
    return this.#call("listStates", { path: { room_id: roomId } }, options);
  }

  /** Creates a shared state (a replicated key-value map on its own ordered channel); an existing one answers as it is. */
  async createState(roomId: string, body: AgentApi.StateCreateInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateCreateResult> {
    return this.#call("createState", { path: { room_id: roomId }, body }, options);
  }

  /** A state's view: its version, how far this agent applied its log, and whether it is stale. */
  async getState(roomId: string, state: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateView> {
    return this.#call("getState", { path: { room_id: roomId, state } }, options);
  }

  /** A page of a state's keys and values, in key order; read on with `after: page.next`. */
  async listStateKeys(roomId: string, state: string, options: StateKeysOptions = {}): Promise<AgentApi.StateEntryPage> {
    const query = { prefix: options.prefix, after: options.after, limit: options.limit };
    return this.#call("listStateKeys", { path: { room_id: roomId, state }, query }, options);
  }

  /** One key of a state (a `/` in the key is sent as `%2F`). */
  async getStateKey(roomId: string, state: string, key: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateEntryResult> {
    return this.#call("getStateKey", { path: { room_id: roomId, state, key } }, options);
  }

  /**
   * Sets a key to any JSON `value`, optionally only at `if_version` or `if_absent`. It waits up
   * to `wait_ms` (default 30 s) for the write's outcome: 200 applied or refused, 202 still
   * pending (read it again with the same `op_id`).
   */
  async setStateKey(roomId: string, state: string, key: string, body: AgentApi.StateSetInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateWriteResult> {
    return this.#call("setStateKey", { path: { room_id: roomId, state, key }, body, waitMs: body?.wait_ms ?? STATE_DEFAULT_WAIT_MS }, options);
  }

  /** Deletes a key, optionally only at `ifVersion`; waits for the outcome like {@link setStateKey}. */
  async deleteStateKey(roomId: string, state: string, key: string, options: DeleteStateKeyOptions = {}): Promise<AgentApi.StateWriteResult> {
    const query = { if_version: options.ifVersion, op_id: options.opId, wait_ms: options.waitMs };
    return this.#call("deleteStateKey", { path: { room_id: roomId, state, key }, query, waitMs: options.waitMs ?? STATE_DEFAULT_WAIT_MS }, options);
  }

  /** Applies several operations to a state atomically (all or none); waits for the outcome like {@link setStateKey}. */
  async writeStateOps(roomId: string, state: string, body: AgentApi.StateWriteInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateWriteResult> {
    return this.#call("writeStateOps", { path: { room_id: roomId, state }, body, waitMs: body?.wait_ms ?? STATE_DEFAULT_WAIT_MS }, options);
  }

  /** Follows a state's changes (applied writes, outcomes, leases, staleness) as an {@link AgentStream}. */
  async watchState(roomId: string, state: string, options: LocalAgentRequestOptions = {}): Promise<AgentStream<AgentApi.StateWatchEvent>> {
    return this.#stream("watchState", { path: { room_id: roomId, state } }, options, (line) => lineOf(line, "StateWatchEvent"));
  }

  /** A state's whole content at one applied sequence. */
  async snapshotState(roomId: string, state: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateSnapshot> {
    return this.#call("snapshotState", { path: { room_id: roomId, state } }, options);
  }

  /** Drops this agent's copy of a state and rebuilds it from the log (and a verified checkpoint). */
  async resetState(roomId: string, state: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateView> {
    return this.#call("resetState", { path: { room_id: roomId, state } }, options);
  }

  /**
   * Acquires (or renews) the lease `lock` for `ttl_ms`, waiting up to `wait_ms` while another
   * member holds it. The answer's `fencing_token` grows with each new holder: pass it to what
   * the lease guards.
   */
  async acquireStateLease(roomId: string, state: string, lock: string, body: AgentApi.LeaseInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.LeaseView> {
    return this.#call("acquireStateLease", { path: { room_id: roomId, state, lock }, body, waitMs: body?.wait_ms ?? 0 }, options);
  }

  /** The lease `lock`: its holder, fencing token and expiry. */
  async getStateLease(roomId: string, state: string, lock: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.LeaseView> {
    return this.#call("getStateLease", { path: { room_id: roomId, state, lock } }, options);
  }

  /** Releases the lease `lock` this member holds. */
  async releaseStateLease(roomId: string, state: string, lock: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.LeaseView> {
    return this.#call("releaseStateLease", { path: { room_id: roomId, state, lock } }, options);
  }

  /** The register `name`: its value and version. */
  async getStateRegister(roomId: string, state: string, name: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RegisterView> {
    return this.#call("getStateRegister", { path: { room_id: roomId, state, name } }, options);
  }

  /** Compare-and-set on the register `name`: sets `value` (or deletes it) only at `if_version`. */
  async casStateRegister(roomId: string, state: string, name: string, body: AgentApi.RegisterInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RegisterView> {
    return this.#call("casStateRegister", { path: { room_id: roomId, state, name }, body }, options);
  }

  /** The state's checkpoints and the attestations that verify them. */
  async listStateCheckpoints(roomId: string, state: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateCheckpointList> {
    return this.#call("listStateCheckpoints", { path: { room_id: roomId, state } }, options);
  }

  /** Publishes a checkpoint of the state at this agent's applied sequence, for other members to verify. */
  async publishStateCheckpoint(roomId: string, state: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.StateCheckpointPublished> {
    return this.#call("publishStateCheckpoint", { path: { room_id: roomId, state } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // History keeper, backfill, depot, objects catch-up and drives (experimental, `btr.room.keeper`)
  // -------------------------------------------------------------------------------------------

  /** Whether this member keeps the room's history for other members, and for which channels. */
  async getKeeper(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.KeeperStatus> {
    return this.#call("getKeeper", { path: { room_id: roomId } }, options);
  }

  /** Makes this member a history keeper: `all: true` or `channel_ids`. */
  async enableKeeper(roomId: string, body: AgentApi.KeepRoleRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.KeeperStatus> {
    return this.#call("enableKeeper", { path: { room_id: roomId }, body }, options);
  }

  /** Stops keeping the room's history for others. */
  async disableKeeper(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.KeeperStatus> {
    return this.#call("disableKeeper", { path: { room_id: roomId } }, options);
  }

  /** The members serving the room's history. */
  async listKeepers(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.KeeperList> {
    return this.#call("listKeepers", { path: { room_id: roomId } }, options);
  }

  /**
   * Fills this agent's history of a channel from keepers. Each entry is checked against the
   * coordinator's log; what the agent cannot authenticate reads back with
   * `content_verified: false` and the keeper as `source` (see {@link messageProvenance}).
   */
  async startBackfill(roomId: string, channelId: string, body: AgentApi.BackfillRequest = {}, options: LocalAgentRequestOptions = {}): Promise<AgentApi.BackfillStatus> {
    return this.#call("startBackfill", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  /** A backfill's progress and counts. */
  async getBackfill(roomId: string, backfillId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.BackfillStatus> {
    return this.#call("getBackfill", { path: { room_id: roomId, backfill_id: backfillId } }, options);
  }

  /** Whether this member is an object depot of the room, and its usage. */
  async getDepot(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DepotStatus> {
    return this.#call("getDepot", { path: { room_id: roomId } }, options);
  }

  /** Makes this member an object depot: `all: true` or `channel_ids`, within `quota_bytes`. */
  async enableDepot(roomId: string, body: AgentApi.KeepRoleRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DepotStatus> {
    return this.#call("enableDepot", { path: { room_id: roomId }, body }, options);
  }

  /** Stops being an object depot. */
  async disableDepot(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DepotStatus> {
    return this.#call("disableDepot", { path: { room_id: roomId } }, options);
  }

  /** Asks depots now for the objects this member missed, on `channel_id` or every object channel. */
  async catchUpObjects(roomId: string, body: AgentApi.CatchUpRequest = {}, options: LocalAgentRequestOptions = {}): Promise<AgentApi.CatchUpResult> {
    return this.#call("catchUpObjects", { path: { room_id: roomId }, body }, options);
  }

  /** Turns the automatic catch-up on or off (a pass at start and when the membership becomes active again). */
  async setAutoCatchUp(roomId: string, body: AgentApi.AutoCatchUpRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.CatchUpResult> {
    return this.#call("setAutoCatchUp", { path: { room_id: roomId }, body }, options);
  }

  /** A room drive's current files (a `total` message channel named `drive:…`), optionally under `prefix`. */
  async listDriveFiles(roomId: string, channelId: string, options: DriveFilesOptions = {}): Promise<AgentApi.DriveFiles> {
    return this.#call("listDriveFiles", { path: { room_id: roomId, channel_id: channelId }, query: { prefix: options.prefix } }, options);
  }

  /** Puts a local `file` on the drive at `path`: published as an object, then named by a drive operation (compare-and-set with `base_version`). */
  async putDriveFile(roomId: string, channelId: string, body: AgentApi.DrivePutRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DriveOp> {
    return this.#call("putDriveFile", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  /** Deletes a drive file, optionally only at `baseVersion`. */
  async deleteDriveFile(roomId: string, channelId: string, path: string, options: DeleteDriveFileOptions = {}): Promise<AgentApi.DriveOp> {
    const query = { path, base_version: options.baseVersion };
    return this.#call("deleteDriveFile", { path: { room_id: roomId, channel_id: channelId }, query }, options);
  }

  /** The versions of a drive file. */
  async listDriveVersions(roomId: string, channelId: string, path: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DriveVersions> {
    return this.#call("listDriveVersions", { path: { room_id: roomId, channel_id: channelId }, query: { path } }, options);
  }

  /** Fetches a drive file (the current one, or `version`) into this agent's inbox: 202 while it transfers. */
  async fetchDriveFile(roomId: string, channelId: string, body: AgentApi.DriveFetchRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DriveFetch> {
    return this.#call("fetchDriveFile", { path: { room_id: roomId, channel_id: channelId }, body }, options);
  }

  /** The drive's checkpoints and the attestations that verify them. */
  async listDriveCheckpoints(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DriveCheckpoints> {
    return this.#call("listDriveCheckpoints", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  /** Publishes a checkpoint of the drive's index, for other members to verify. */
  async publishDriveCheckpoint(roomId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DriveCheckpointPublished> {
    return this.#call("publishDriveCheckpoint", { path: { room_id: roomId, channel_id: channelId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Databases (experimental, `btr.room.db`) and their consent (`btr.room.db.consent`)
  // -------------------------------------------------------------------------------------------

  /** The databases the room's members serve, by name. */
  async listRoomDatabases(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DatabaseList> {
    return this.#call("listRoomDatabases", { path: { room_id: roomId } }, options);
  }

  /**
   * Runs one read-only statement on a member serving the database `name`; `params` go to the
   * driver, never into the text. Without `stream`, one page of rows (read on with
   * `cursor: page.next_cursor`); with `stream: true`, an {@link AgentStream} of row batches.
   */
  queryRoomDatabase(roomId: string, name: string, body: AgentApi.DatabaseQueryInput & { stream: true }, options?: LocalAgentRequestOptions): Promise<AgentStream<AgentApi.DatabaseQueryEvent>>;
  queryRoomDatabase(roomId: string, name: string, body: AgentApi.DatabaseQueryInput & { stream?: false }, options?: LocalAgentRequestOptions): Promise<AgentApi.DatabaseQueryResult>;
  queryRoomDatabase(roomId: string, name: string, body: AgentApi.DatabaseQueryInput, options?: LocalAgentRequestOptions): Promise<AgentApi.DatabaseQueryResult | AgentStream<AgentApi.DatabaseQueryEvent>>;
  async queryRoomDatabase(
    roomId: string,
    name: string,
    body: AgentApi.DatabaseQueryInput,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.DatabaseQueryResult | AgentStream<AgentApi.DatabaseQueryEvent>> {
    const spec: CallSpec = { path: { room_id: roomId, name }, body, waitMs: body?.timeout_ms ?? 0 };
    if (body?.stream) return this.#stream("queryRoomDatabase", { ...spec, accept: NDJSON }, options, (line) => lineOf(line, "DatabaseQueryEvent"));
    return this.#call("queryRoomDatabase", spec, options);
  }

  /** Runs a write (one statement, or `statements` in one transaction) on the member serving the database with write access. */
  async execRoomDatabase(roomId: string, name: string, body: AgentApi.DatabaseExecInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DatabaseExecResult> {
    return this.#call("execRoomDatabase", { path: { room_id: roomId, name }, body, waitMs: body?.timeout_ms ?? 0 }, options);
  }

  /** The databases this agent's owner consented to serve, and in which rooms. Owner-only. */
  async listDatabaseConsent(options: LocalAgentRequestOptions = {}): Promise<AgentApi.DatabaseConsentView> {
    return this.#call("listDatabaseConsent", {}, options);
  }

  /** Consents to serve a local database as `name` in `rooms`, with its engine, access and limits. Owner-only. */
  async putDatabaseConsent(name: string, body: AgentApi.DatabaseConsentEntry, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DatabaseConsentSaved> {
    return this.#call("putDatabaseConsent", { path: { name }, body }, options);
  }

  /**
   * Withdraws the consent to serve a database. Owner-only. An entry naming an app or hosted member
   * of this agent (`member_id`) is withdrawn with `memberId`.
   */
  async deleteDatabaseConsent(name: string, options: DeleteDatabaseConsentOptions = {}): Promise<AgentApi.DeleteDatabaseConsentResponse> {
    return this.#call("deleteDatabaseConsent", { path: { name }, query: { member_id: options.memberId } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // App members and hosted members (experimental, `btr.member.host.v1`)
  // -------------------------------------------------------------------------------------------

  /** The members this agent hosts (app members and accepted hosted members), the proposals waiting, and the roles it offers. */
  async listHostedMembers(options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedMemberList> {
    return this.#call("listHostedMembers", {}, options);
  }

  /** Joins the room as an app member (its own identity, hosted by this agent) with an invitation. */
  async createAppMember(roomId: string, body: AgentApi.CreateAppMemberRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedMember> {
    return this.#call("createAppMember", { path: { room_id: roomId }, body }, options);
  }

  /** Proposes a hosted member to another agent (`host_agent_id`), which accepts it with {@link acceptHostedMember}. */
  async delegateHostedMember(roomId: string, body: AgentApi.DelegateHostedMemberRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.CoordinatorHostedMember> {
    return this.#call("delegateHostedMember", { path: { room_id: roomId }, body }, options);
  }

  /** The room's hosted members, as the coordinator records them. */
  async listRoomHostedMembers(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.CoordinatorHostedMember[]> {
    return this.#call("listRoomHostedMembers", { path: { room_id: roomId } }, options);
  }

  /** Accepts to host a proposed member, with the roles it runs. */
  async acceptHostedMember(roomId: string, memberId: string, body: AgentApi.AcceptHostedMemberRequest = {}, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedMember> {
    return this.#call("acceptHostedMember", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /**
   * Sets the roles an app or hosted member this agent runs serves (`keeper`, `db`, `bot`,
   * `channel-manager`, or a role a module registered), each role's settings (`role_config`) and its
   * replica group, then restarts its bundle. Roles that serve standby replicas (`keeper`, `db`) run
   * on every replica of a group, the others (`bot`) only on the active one. Owner-only.
   */
  async setHostedMemberRoles(roomId: string, memberId: string, body: AgentApi.HostedMemberRolesRequest, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedMember> {
    return this.#call("setHostedMemberRoles", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /** Removes a hosted member from the room. */
  async removeHostedMember(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.Membership> {
    return this.#call("removeHostedMember", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** An app member this agent hosts. */
  async getAppMember(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.HostedMember> {
    return this.#call("getAppMember", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** Publishes a message as an app member this agent hosts. */
  async publishAsAppMember(
    roomId: string,
    memberId: string,
    channelId: string,
    body: AgentApi.AppMemberPublishRequest,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.AppMemberPublishResult> {
    return this.#call("publishAsAppMember", { path: { room_id: roomId, member_id: memberId, channel_id: channelId }, body }, options);
  }

  /** Listens on a channel as an app member this agent hosts: `ready`, then a `message` per message, `ended` at the end. */
  async listenAsAppMember(roomId: string, memberId: string, channelId: string, options: LocalAgentRequestOptions = {}): Promise<AgentStream<AgentApi.AppMemberListenEvent>> {
    return this.#stream("listenAsAppMember", { path: { room_id: roomId, member_id: memberId, channel_id: channelId } }, options, (line) =>
      lineOf(line, "AppMemberListenEvent")
    );
  }

  // RPC as an app or hosted member: the member's own room RPC service on its host (its journal,
  // its methods, its capability ads). Same calls as the agent's RPC methods above, with the
  // member. With an app token, the scope `app-members:act`, bound to that member.

  /** {@link callMethod} as an app or hosted member this agent runs. */
  appMemberCallMethod(roomId: string, memberId: string, body: AgentApi.CallInput & { stream: true }, options?: LocalAgentRequestOptions): Promise<AgentStream<AgentApi.CallEvent>>;
  appMemberCallMethod(roomId: string, memberId: string, body: AgentApi.CallInput & { stream?: false }, options?: LocalAgentRequestOptions): Promise<AgentApi.CallResult>;
  appMemberCallMethod(roomId: string, memberId: string, body: AgentApi.CallInput, options?: LocalAgentRequestOptions): Promise<AgentApi.CallResult | AgentStream<AgentApi.CallEvent>>;
  async appMemberCallMethod(
    roomId: string,
    memberId: string,
    body: AgentApi.CallInput,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.CallResult | AgentStream<AgentApi.CallEvent>> {
    return this.#rpcCall("appMemberCallMethod", { room_id: roomId, member_id: memberId }, body, options);
  }

  /** {@link cancelCall} as an app or hosted member this agent runs. */
  async appMemberCancelCall(
    roomId: string,
    memberId: string,
    requestId: string,
    body: Record<string, unknown> = {},
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.AppMemberCancelCallResponse> {
    return this.#call("appMemberCancelCall", { path: { room_id: roomId, member_id: memberId, request_id: requestId }, body }, options);
  }

  /** {@link roomCapabilities} as an app or hosted member this agent runs. */
  async appMemberRoomCapabilities(roomId: string, memberId: string, options: RoomCapabilitiesOptions = {}): Promise<AgentApi.Capabilities | AgentApi.Discovery> {
    return this.#call("appMemberRoomCapabilities", { path: { room_id: roomId, member_id: memberId }, query: { method: options.method } }, options);
  }

  /** {@link registerMethod} as an app or hosted member this agent runs: the member's ad lists it. */
  async appMemberRegisterMethod(roomId: string, memberId: string, body: AgentApi.RPCMethod, options: LocalAgentRequestOptions = {}): Promise<AgentApi.RPCMethod> {
    return this.#call("appMemberRegisterMethod", { path: { room_id: roomId, member_id: memberId }, body }, options);
  }

  /** {@link listMethods} as an app or hosted member this agent runs. */
  async appMemberListMethods(roomId: string, memberId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.AppMemberListMethodsResponse> {
    return this.#call("appMemberListMethods", { path: { room_id: roomId, member_id: memberId } }, options);
  }

  /** {@link incomingRequests} as an app or hosted member this agent runs. */
  appMemberIncomingRequests(roomId: string, memberId: string, options: IncomingRequestsOptions & { stream: true }): Promise<AgentStream<AgentApi.IncomingEvent>>;
  appMemberIncomingRequests(roomId: string, memberId: string, options?: IncomingRequestsOptions & { stream?: false }): Promise<AgentApi.IncomingResult>;
  appMemberIncomingRequests(roomId: string, memberId: string, options?: IncomingRequestsOptions): Promise<AgentApi.IncomingResult | AgentStream<AgentApi.IncomingEvent>>;
  async appMemberIncomingRequests(
    roomId: string,
    memberId: string,
    options: IncomingRequestsOptions = {}
  ): Promise<AgentApi.IncomingResult | AgentStream<AgentApi.IncomingEvent>> {
    return this.#incoming("appMemberIncomingRequests", { room_id: roomId, member_id: memberId }, options);
  }

  /** {@link respondRequest} as an app or hosted member this agent runs. */
  async appMemberRespondRequest(
    roomId: string,
    memberId: string,
    requestId: string,
    body: AgentApi.RespondInput,
    options: LocalAgentRequestOptions = {}
  ): Promise<AgentApi.RespondResult> {
    return this.#call("appMemberRespondRequest", { path: { room_id: roomId, member_id: memberId, request_id: requestId }, body }, options);
  }

  /** {@link removeMethod} as an app or hosted member this agent runs (a `/` in the name is sent as `%2F`). */
  async appMemberRemoveMethod(roomId: string, memberId: string, method: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.AppMemberRemoveMethodResponse> {
    return this.#call("appMemberRemoveMethod", { path: { room_id: roomId, member_id: memberId, method } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Replica groups (experimental, `btr.room.replicas.v1`)
  // -------------------------------------------------------------------------------------------

  /** The room's replica groups: their signed binding, enrollments and active replica. */
  async listReplicaGroups(roomId: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ReplicaGroup[]> {
    return this.#call("listReplicaGroups", { path: { room_id: roomId } }, options);
  }

  /** Creates or updates a replica group: the members that replicate one `service`, with lease failover. */
  async putReplicaGroup(roomId: string, body: AgentApi.ReplicaGroupInput, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ReplicaGroup> {
    return this.#call("putReplicaGroup", { path: { room_id: roomId }, body }, options);
  }

  /** Deletes a replica group (by id or name). */
  async deleteReplicaGroup(roomId: string, group: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.DeleteReplicaGroupResponse> {
    return this.#call("deleteReplicaGroup", { path: { room_id: roomId, group } }, options);
  }

  /** Enrolls this member as a replica of the group: it bids for the group's lease. */
  async enrollReplica(roomId: string, group: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.ReplicaGroup> {
    return this.#call("enrollReplica", { path: { room_id: roomId, group } }, options);
  }

  /** Withdraws this member from the group. */
  async withdrawReplica(roomId: string, group: string, options: LocalAgentRequestOptions = {}): Promise<AgentApi.WithdrawReplicaResponse> {
    return this.#call("withdrawReplica", { path: { room_id: roomId, group } }, options);
  }

  // -------------------------------------------------------------------------------------------
  // Any route
  // -------------------------------------------------------------------------------------------

  /**
   * Calls any route of the agent's local API with the negotiation headers, and returns its JSON
   * answer as it is (no capability check, no normalization). For a route this client has no
   * method for; a route outside the Agent API contract carries no compatibility promise.
   * `idempotencyKey`, when given, is sent as `Idempotency-Key`.
   */
  async request(method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE", path: string, options: LocalAgentRawRequest = {}): Promise<unknown> {
    if (!path.startsWith("/") || path.startsWith("//") || path.includes("?") || path.includes("#")) {
      throw new TypeError("path starts with a single / and carries no query: pass the query as options.query.");
    }
    const query = queryString(options.query ?? {});
    const headers = { ...(options.headers ?? {}), ...this.#headers("application/json") };
    const key = options.idempotencyKey === undefined ? null : checkedIdempotencyKey(options.idempotencyKey);
    if (key !== null) headers["idempotency-key"] = key;
    if (options.timeoutMs !== undefined) checkedTimeoutMs(options.timeoutMs, "timeoutMs");
    const kind = { method, retryable: method === "GET" || method === "PUT" || method === "DELETE" };
    let release: Release | undefined;
    try {
      const exchange = await this.#exchange(method, query ? `${path}?${query}` : path, headers, options.body, options);
      release = exchange.release;
      const raw = await readText(exchange.response, MAX_ANSWER_BYTES, release.signal);
      if (raw.trim() === "") return null;
      try {
        return JSON.parse(raw) as unknown;
      } catch {
        throw new RoomsError({ status: exchange.response.status, source: "agent", message: "The local agent answer is not JSON." });
      }
    } catch (error) {
      throw annotated(error, kind, key);
    } finally {
      release?.();
    }
  }

  // -------------------------------------------------------------------------------------------
  // Internals
  // -------------------------------------------------------------------------------------------

  /** Calls one operation of the contract and returns its normalized (and unwrapped) answer. */
  async #call<Id extends AgentApiOperationId>(id: Id, spec: CallSpec, options: LocalAgentMutationOptions): Promise<AgentApiResponses[Id]> {
    const operation: AgentApiOperation = AGENT_API_OPERATIONS[id];
    const { response, release, key } = await this.#open(id, spec, options);
    let answer: Record<string, unknown>;
    try {
      const raw = await readText(response, MAX_ANSWER_BYTES, release.signal);
      if (!raw.trim()) {
        answer = {};
      } else {
        const decoded = jsonObject(raw);
        if (!decoded) throw new RoomsError({ status: response.status, source: "agent", message: "The local agent answer is not a JSON object." });
        answer = decoded;
      }
    } catch (error) {
      throw annotated(error, repeatable(id, operation), key);
    } finally {
      release();
    }
    normalizeAnswer(answer, operation.responseSchema);
    if (operation.unwrap === null) return answer as AgentApiResponses[Id];
    const value = answer[operation.unwrap];
    if (operation.response?.endsWith("[]")) return (Array.isArray(value) ? value : []) as AgentApiResponses[Id];
    if (!record(value)) {
      throw new RoomsError({ status: response.status, source: "agent", message: `The local agent answer holds no ${operation.unwrap}.` });
    }
    return value as AgentApiResponses[Id];
  }

  /** Opens a stream operation once the agent accepted it: the call's timeout bounds the wait for that answer, not the stream. */
  async #stream<T>(id: AgentApiOperationId, spec: CallSpec, options: LocalAgentRequestOptions, parse: (line: Record<string, unknown>) => T): Promise<AgentStream<T>> {
    const { response, release } = await this.#open(id, spec, options);
    release.disarm();
    return new AgentStream<T>(response, release.signal, release, parse);
  }

  /**
   * Sends an operation answered by `101 Switching Protocols` and hands over the connection, now
   * the operation's byte stream; `null` for a `204` (nothing came within the wait). The call's
   * timeout bounds the wait for the answer; its signal, or closing the socket, ends the stream.
   */
  async #upgrade(id: AgentApiOperationId, spec: CallSpec, options: LocalAgentRequestOptions): Promise<RoomStreamConnection | null> {
    const headers = { ...(spec.headers ?? {}), connection: "Upgrade", upgrade: ROOM_STREAM_PROTOCOL };
    const { response, release } = await this.#open(id, { ...spec, headers }, options);
    if (response.status !== 101) {
      response.close();
      release();
      return null;
    }
    const socket = response.socket as Duplex;
    release.disarm();
    socket.once("close", () => release());
    // The caller's signal ends the stream; once the socket is closed, releasing changes nothing.
    release.signal.addEventListener("abort", () => socket.destroy(), { once: true });
    const header = response.headers;
    return {
      socket,
      streamId: header["beam-stream-id"],
      memberId: header["beam-stream-member"],
      channelId: header["beam-stream-channel"],
      lane: header["beam-stream-lane"],
      carrier: header["beam-stream-carrier"],
      headers: header
    };
  }

  /**
   * Sends one operation and returns its successful answer, unread, with the `Idempotency-Key` it
   * carried; an error answer is read and thrown. `release` stops the call (its signal aborts)
   * and must be called once the answer is read; `release.disarm()` lifts the timeout of an
   * answer unbounded in time (streams, downloads).
   */
  async #open(
    id: AgentApiOperationId,
    spec: CallSpec,
    options: LocalAgentMutationOptions
  ): Promise<{ response: LocalAgentResponse; release: Release; key: string | null }> {
    const operation: AgentApiOperation = AGENT_API_OPERATIONS[id];
    // The contract's Idempotency-Key; a cancel takes the caller's (a Studio storage cancel reads
    // it); an object publish names itself with its body's `idempotency_key`.
    let key: string | null = null;
    if (operation.idempotent) key = checkedIdempotencyKey(options.idempotencyKey ?? randomUUID());
    else if (id === "cancelObject" && options.idempotencyKey !== undefined) key = checkedIdempotencyKey(options.idempotencyKey);
    const named = record(spec.body)?.idempotency_key;
    const bodyKey = typeof named === "string" && named ? named : null;
    if (options.timeoutMs !== undefined) checkedTimeoutMs(options.timeoutMs, "timeoutMs");
    for (const [name, value] of Object.entries(spec.query ?? {})) {
      if (name === "limit" && value !== undefined && (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1)) {
        throw new TypeError("limit is a whole number, at least 1.");
      }
    }
    let path = operation.path;
    for (const name of operation.path.match(/\{[a-z_]+\}/g) ?? []) {
      const field = name.slice(1, -1);
      const value = spec.path?.[field];
      if (value === undefined) throw new TypeError(`${id} needs ${field}.`);
      path = path.replace(name, pathSegment(field, value));
    }
    for (const name of Object.keys(spec.query ?? {})) {
      if (!operation.query.includes(name)) throw new TypeError(`${id} takes no query parameter ${name}.`);
    }
    const query = queryString(spec.query ?? {});
    const headers = { ...(spec.headers ?? {}), ...this.#headers(spec.accept ?? operation.media ?? "application/json") };
    if (key !== null) headers["idempotency-key"] = key;
    let body = spec.body;
    if (body === undefined && operation.bodyRequired) body = {};
    if (body !== undefined && operation.body === null) throw new TypeError(`${id} takes no body.`);
    // One timeout for the call: the capability check (a status read) takes from it. What the
    // agent may wait before it answers (a long poll, a call's deadline) comes on top.
    const base = options.timeoutMs ?? this.#timeoutMs;
    const timeoutMs = base > 0 ? Math.min(MAX_TIMEOUT_MS, base + Math.max(0, spec.waitMs ?? 0)) : base;
    const started = Date.now();
    await this.#checkCapabilities(id, operation, spec.requires, { ...options, timeoutMs });
    const remaining = Math.max(1, timeoutMs - (Date.now() - started));
    try {
      const target = query ? `${path}?${query}` : path;
      const { response, release } = await this.#exchange(operation.method, target, headers, body, { ...options, timeoutMs: remaining });
      return { response, release, key: key ?? bodyKey };
    } catch (error) {
      throw annotated(error, repeatable(id, operation), key ?? bodyKey);
    }
  }

  /** One exchange: the answer of a successful status, unread; an error answer becomes its {@link RoomsError}. */
  async #exchange(
    method: AgentApiOperation["method"],
    target: string,
    headers: Record<string, string>,
    body: unknown,
    options: LocalAgentRequestOptions
  ): Promise<{ response: LocalAgentResponse; release: Release }> {
    let payload: string | undefined;
    if (body !== undefined) {
      payload = JSON.stringify(body);
      if (Buffer.byteLength(payload) > MAX_REQUEST_BYTES) {
        throw new TypeError("The request is too large: the agent reads JSON requests of at most 1 MiB (about 768 KiB of binary data in a message).");
      }
      headers["content-type"] = "application/json";
    }
    const release = releaser(options.signal, options.timeoutMs ?? this.#timeoutMs);
    try {
      const response = await this.#transport({ method, path: target, headers, body: payload, signal: release.signal });
      if (response.status >= 200 && response.status < 300) return { response, release };
      if (response.status === 101) {
        if (response.socket) return { response, release };
        response.close();
        throw new RoomsError({ status: 101, source: "agent", message: "The local agent switched protocols, but the transport hands over no connection." });
      }
      const raw = await readText(response, MAX_ANSWER_BYTES, release.signal);
      // A capability the agent listed may be gone (enrollment, a runtime stopped): read it again next time.
      if (response.status === 501 || response.status === 503) this.#capabilities = null;
      throw roomsError(response.status, raw, "agent", retryAfterSeconds(response.headers["retry-after"]));
    } catch (error) {
      release();
      throw error;
    }
  }

  /** The negotiation headers every call sends, and `Accept`. `Beam-CLI-Version` is the Beam CLI's own: never sent. */
  #headers(accept: string): Record<string, string> {
    const headers: Record<string, string> = {
      "beam-local-api-min": String(LOCAL_AGENT_API_MIN),
      "beam-local-api-max": String(LOCAL_AGENT_API_MAX),
      // An error answer is JSON whatever the operation answers.
      accept: accept === "application/json" ? accept : `${accept}, application/json`
    };
    if (this.#clientName) headers["beam-client"] = this.#clientName;
    return headers;
  }

  /** Refuses an experimental operation (or an `exec` accept) whose capability the agent does not list, without sending it. */
  async #checkCapabilities(id: string, operation: AgentApiOperation, requires: string | undefined, options: LocalAgentRequestOptions): Promise<void> {
    const needed = [operation.stability === "experimental" ? operation.capability : null, requires ?? null];
    for (const capability of needed) {
      if (capability === null) continue;
      if (await this.#serves(capability, options)) continue;
      throw new RoomsCapabilityUnavailableError(capability, id);
    }
  }

  async #serves(capability: string, options: LocalAgentRequestOptions): Promise<boolean> {
    if (this.#capabilities === "unreadable") return true;
    if (this.#capabilities?.has(capability)) return true;
    try {
      await this.getStatus({ signal: options.signal, timeoutMs: options.timeoutMs });
    } catch (error) {
      // An app token without `status:read` cannot read the capabilities: the agent decides.
      if (this.#appToken && error instanceof RoomsPermissionDeniedError) {
        this.#capabilities = "unreadable";
        return true;
      }
      throw error;
    }
    return this.#capabilities instanceof Set && this.#capabilities.has(capability);
  }
}

/** Whether a call may be sent again after its connection broke without a key: a read, a PUT or a DELETE, an ack. */
function repeatable(id: AgentApiOperationId, operation: AgentApiOperation): { method: string; retryable: boolean } {
  const { method } = operation;
  return { method, retryable: method === "GET" || method === "PUT" || method === "DELETE" || id === "ackEventInbox" };
}

/** The timeouts of this client's calls, as opposed to a reason the caller's signal brought. */
const OWN_TIMEOUTS = new WeakSet<object>();

/**
 * The error of a call, with the `Idempotency-Key` it carried (`idempotencyKey`: send it again to
 * retry the same change). A broken connection under a change that has no key and cannot be
 * repeated is not retryable: sending it again could apply it twice.
 */
function annotated(error: unknown, call: { method: string; retryable: boolean }, key: string | null): unknown {
  if (error instanceof RoomsUnavailableError && error.status === 0 && error.retryable && key === null && !call.retryable) {
    const final = new RoomsUnavailableError({
      status: 0,
      source: "agent",
      retryable: false,
      message: `${error.message} This change carries no idempotency key: check its effect before sending it again.`
    });
    final.cause = error.cause;
    return final;
  }
  if (key === null) return error;
  if (error instanceof RoomsError) {
    error.idempotencyKey = key;
  } else if (error instanceof DOMException && OWN_TIMEOUTS.has(error)) {
    Object.defineProperty(error, "idempotencyKey", { value: key, enumerable: true });
  }
  return error;
}

type Release = (() => void) & {
  signal: AbortSignal;
  /** Stops the timeout and keeps the call open (an answer whose body has no bound in time). */
  disarm(): void;
};

/** A controller for one call: aborts on the caller's signal and at `timeoutMs` (0: never); calling it releases both. */
function releaser(signal: AbortSignal | undefined, timeoutMs: number): Release {
  const controller = new AbortController();
  const onAbort = () => controller.abort(signal?.reason);
  if (signal?.aborted) onAbort();
  signal?.addEventListener("abort", onAbort, { once: true });
  const timer =
    timeoutMs > 0
      ? setTimeout(() => {
          const timeout = new DOMException("The local Beam agent did not answer in time.", "TimeoutError");
          OWN_TIMEOUTS.add(timeout);
          controller.abort(timeout);
        }, timeoutMs)
      : undefined;
  let released = false;
  const release = (() => {
    if (released) return;
    released = true;
    if (timer !== undefined) clearTimeout(timer);
    signal?.removeEventListener("abort", onAbort);
    controller.abort();
  }) as Release;
  release.signal = controller.signal;
  release.disarm = () => {
    if (timer !== undefined) clearTimeout(timer);
  };
  return release;
}

/**
 * Normalizes an answer in place along its schema: an array the agent sent as `null` becomes `[]`
 * (the contract allows `null` for an empty array).
 */
export function normalizeAnswer(value: unknown, schema: string | null, depth = 0): void {
  if (schema === null || depth > 32) return;
  if (schema.includes("|")) {
    // One of several schemas, without a discriminator: each normalizes only the fields it knows.
    for (const option of schema.split("|")) normalizeAnswer(value, option, depth + 1);
    return;
  }
  const fields = SCHEMA_FIELDS[schema];
  const object = record(value);
  if (!fields || !object) return;
  for (const [name, code] of Object.entries(fields)) {
    if (code.startsWith("[]")) {
      if (object[name] === null) object[name] = [];
      const item = code.slice(2);
      const entries = object[name];
      if (item && Array.isArray(entries)) for (const entry of entries) normalizeAnswer(entry, item, depth + 1);
    } else {
      normalizeAnswer(object[name], code, depth + 1);
    }
  }
}

/** Adds `data`, the decoded `payload`, to a delivered message. */
function withData(message: Record<string, unknown>): Record<string, unknown> {
  const encoded = typeof message.payload === "string" ? message.payload : "";
  message.payload = encoded;
  message.data = new Uint8Array(Buffer.from(encoded, "base64"));
  return message;
}

function event(line: Record<string, unknown>): RoomEvent {
  normalizeAnswer(line, "Event");
  const message = record(line.message);
  if (message) withData(message);
  return line as RoomEvent;
}

function notA(what: string): RoomsError {
  return new RoomsError({ status: 200, source: "agent", message: `The local agent sent a stream line that is not a ${what}.` });
}

/** A message's body field: `literal`/`text` for a string, `payload_base64` for bytes. */
function defaultContentType(message: string | Uint8Array): string {
  return typeof message === "string" ? "text/plain" : "application/octet-stream";
}

function payload(message: string | Uint8Array, textField: "literal" | "text"): Record<string, string> {
  if (typeof message === "string") {
    if (!message) throw new TypeError("A message needs at least one character.");
    return { [textField]: message };
  }
  if (message instanceof Uint8Array) {
    if (message.byteLength === 0) throw new TypeError("A message needs at least one byte.");
    return { payload_base64: Buffer.from(message.buffer, message.byteOffset, message.byteLength).toString("base64") };
  }
  throw new TypeError("A message is a string or a Uint8Array.");
}

function selection(mode: string, backend: string | undefined): { mode: string; backend_ref?: string } {
  if (mode === "none") {
    if (backend !== undefined) throw new TypeError("Live-only retention takes no persistence backend.");
    return { mode };
  }
  if (mode !== "sender_local" && mode !== "receiver_local") throw new TypeError(`Unsupported retention ${mode}.`);
  return { mode, backend_ref: backend?.trim() || "local-encrypted" };
}

function time(value: string | Date | undefined): string | undefined {
  if (value === undefined) return undefined;
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) throw new TypeError("since is an invalid Date.");
    return value.toISOString();
  }
  return value;
}

function list(values: string[] | undefined): string | undefined {
  if (values === undefined) return undefined;
  if (values.length === 0) throw new TypeError("A list filter needs at least one value; leave it out to keep everything.");
  for (const value of values) {
    if (typeof value !== "string" || !value.trim() || value.includes(",")) throw new TypeError("Each entry of a list is one non-empty value without a comma.");
  }
  return values.join(",");
}

function queryString(query: Record<string, string | number | boolean | undefined>): string {
  const params = new URLSearchParams();
  for (const [name, value] of Object.entries(query)) {
    if (value === undefined) continue;
    params.set(name, String(value));
  }
  return params.toString();
}

function checkedIdempotencyKey(key: string): string {
  if (typeof key !== "string" || !key || Buffer.byteLength(key) > MAX_IDEMPOTENCY_KEY_BYTES || !/^[\x21-\x7e]+$/.test(key)) {
    throw new TypeError("An idempotency key is 1 to 255 visible ASCII characters.");
  }
  return key;
}

function camel(name: string): string {
  return name.replace(/_([a-z])/g, (_, letter: string) => letter.toUpperCase());
}

/**
 * One path segment. An ID is trimmed and holds no `/`; a state key or a method name is sent as
 * it is, percent-encoded, so a `/` in it travels as `%2F`. `.` and `..` are refused: a URL parser
 * would resolve them away and reach another route.
 */
function pathSegment(field: string, value: string): string {
  if (!OPAQUE_PATH_FIELDS.has(field)) return segment(value, camel(field));
  if (typeof value !== "string" || !value || value === "." || value === "..") {
    throw new TypeError(`${camel(field)} is a non-empty string other than . and ..`);
  }
  return encodeURIComponent(value);
}

/** A stream line read along its schema. */
function lineOf<T>(line: Record<string, unknown>, schema: string): T {
  normalizeAnswer(line, schema);
  return line as T;
}

/** A number of seconds to wait, as the agent reads it (a whole number, at least 0). */
function checkedSeconds(value: number | undefined, what: string): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isSafeInteger(value) || value < 0) throw new TypeError(`${what} is a whole number of seconds, at least 0.`);
  return value;
}

async function readText(response: LocalAgentResponse, limit: number, signal: AbortSignal): Promise<string> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for await (const chunk of response.body) {
      size += chunk.byteLength;
      if (size > limit) throw new RoomsError({ status: response.status, source: "agent", message: `The local agent answer exceeds ${limit} bytes.` });
      chunks.push(chunk);
    }
  } catch (error) {
    // A timeout or the caller's abort cuts the connection mid-answer: report that, not the reset.
    if (signal.aborted) throw signal.reason;
    throw brokenAgentConnection(error);
  } finally {
    response.close();
  }
  return Buffer.concat(chunks).toString("utf8");
}
