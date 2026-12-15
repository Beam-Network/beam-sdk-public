import { createPrivateKey, generateKeyPairSync, randomUUID, sign, type KeyObject } from "node:crypto";

import { channelPolicyBody, type CreateRoomChannelInput } from "./channel-policy.js";
import {
  CoordinatorTransport,
  DEFAULT_AGENT_ENROLL_PATH,
  DEFAULT_ROOMS_TIMEOUT_MS,
  ORGANIZATION_ID_ENV,
  ROOMS_BASE_URL_ENV,
  checkedKey,
  field,
  list,
  segment
} from "./coordinator.js";
import { RoomsConflictError, RoomsError, RoomsNotFoundError } from "./errors.js";
import type {
  ChannelChange,
  CreatedInvitation,
  CreatedRoom,
  GrantChange,
  Room,
  RoomAgentAddition,
  RoomAgentEnrollment,
  RoomChannel,
  RoomChannelAction,
  RoomChannelGrant,
  RoomChannelList,
  RoomGrantSubjectType,
  RoomInvitation,
  RoomListEntry,
  RoomMembership,
  RoomSnapshot,
  RoomView
} from "./types.js";

export interface BeamRoomsClientOptions {
  /**
   * An organization Beam API key; defaults to `BEAM_API_KEY`. Its permissions bound what the
   * client may do: `rooms:create` to create rooms (and `rooms:start` to pay for them), `rooms:manage` to close them and change
   * channels, grants, invitations and members, `rooms:read` to read them. A channel change
   * without `expectedChannelRevision` reads the channel first, so it needs `rooms:read` too.
   */
  apiKey?: string;
  /** The organization the key belongs to; defaults to `BEAM_ORGANIZATION_ID`. */
  organizationId?: string;
  /**
   * The Rooms API base URL, normally `https://api.b1m.ai`, or the coordinator's host for
   * `enrollAgent` (`https`, or `http` on a loopback host); defaults to
   * `BEAM_ROOMS_BASE_URL`. Calls go to `{baseUrl}/v1/rooms…`; a proxy may add a path prefix here.
   */
  baseUrl?: string;
  /** The invitation enrollment route (default {@link DEFAULT_AGENT_ENROLL_PATH}). */
  agentEnrollPath?: string;
  /** Milliseconds a call may wait for its answer (default {@link DEFAULT_ROOMS_TIMEOUT_MS}). */
  timeoutMs?: number;
  fetch?: typeof fetch;
}

/** Options every call takes. */
export interface RoomsRequestOptions {
  /** Cancels the call. */
  signal?: AbortSignal;
}

/** Options of a change: its `Idempotency-Key` (a random one by default). */
export interface RoomsMutationOptions extends RoomsRequestOptions {
  /** Reuse it to retry the same change safely; a different change under the same key is refused. */
  idempotencyKey?: string;
}

export interface CreateRoomOptions extends RoomsMutationOptions {
  /** Seconds of the owner membership's lease, 15 to 600 (default the coordinator's). */
  leaseTtlSeconds?: number;
  /** A billing parent to group the room's charges under (`X-Beam-Billing-Parent`). */
  billingParent?: string;
}

/**
 * The change's optimistic concurrency checks. Without `expectedChannelRevision` the client reads
 * the channel's current revision first (which needs `rooms:read`), and retries once when the
 * channel changed between that read and the change.
 *
 * An `idempotencyKey` requires `expectedChannelRevision`: the coordinator replays a change only
 * for the same request, and a revision read again on a retry would make it another request.
 */
export interface ChannelRevisionOptions extends RoomsMutationOptions {
  /** Refuse the change if the room's authorization changed since (`0` or absent: no check). */
  expectedAuthorizationEpoch?: number;
  expectedChannelRevision?: number;
}

export interface ListGrantsOptions extends RoomsRequestOptions {
  /** Only this channel's grants. */
  channelId?: string;
  /** Also the revoked grants (default only the active ones). */
  includeRevoked?: boolean;
}

export interface CreateChannelOptions extends RoomsMutationOptions {
  /** Refuse the change if the room's authorization changed since (`0` or absent: no check). */
  expectedAuthorizationEpoch?: number;
}

export interface PutGrantInput {
  /** `member` (a member ID) or `role` (a role ID). */
  subjectType: RoomGrantSubjectType;
  subjectId: string;
  /** The actions granted; this grant replaces the subject's previous one on the channel. */
  actions: RoomChannelAction[];
}

export interface CreateInvitationInput {
  /** How many agents may join with it, 1 to 512 (default 1). */
  maxUses?: number;
  /** Seconds it stays valid, 15 to 86,400 (default 900). */
  ttlSeconds?: number;
  /** Roles the joining member receives. */
  roleIds?: string[];
  /** Channel actions the joining member receives. */
  channelAccess?: Array<{ channelId: string; actions: RoomChannelAction[] }>;
  /** Only this principal may use it. */
  boundPrincipalId?: string;
  /** Only this agent may use it. */
  boundAgentId?: string;
}

/** The role an agent added with {@link BeamRoomsClient.addAgent} holds: `role` or `roleId`, not both. */
export interface AddAgentInput {
  /** A built-in role: `member` (the default), `publisher` or `admin`. */
  role?: "member" | "publisher" | "admin";
  /** Any role of the room, built-in or custom (`btr_role_…`). */
  roleId?: string;
}

export interface EnrollAgentInput {
  roomId: string;
  /** A room invitation token that is not bound to a principal or an agent. */
  invitationToken: string;
  /** The machine's label, 1 to 128 bytes. */
  label: string;
  /** Seconds of the membership's lease, 15 to 600 (default the coordinator's). */
  leaseTtlSeconds?: number;
  /** The Ed25519 key the identity is bound to, as a `KeyObject` or PKCS #8 PEM; a new one by default. */
  privateKey?: KeyObject | string;
}

/**
 * The management side of Rooms: an organization creates and configures rooms with its API key,
 * over the coordinator's room API, and each room is billed to that key. It never sees messages:
 * room content is end-to-end encrypted between members, which publish and listen through their
 * local Beam agent ({@link BeamLocalAgentClient}).
 *
 * Each call carries the key itself to the coordinator's developer Rooms API (`/v1/rooms…`). The
 * key never appears in errors or logs.
 */
export class BeamRoomsClient {
  readonly baseUrl: string;
  readonly organizationId: string;
  readonly #transport: CoordinatorTransport;
  readonly #enrollPath: string;

  constructor(options: BeamRoomsClientOptions = {}) {
    const apiKey = options.apiKey ?? environment("BEAM_API_KEY");
    if (!apiKey?.trim()) throw new TypeError("apiKey is required: pass it or set BEAM_API_KEY.");
    const organizationId = options.organizationId ?? environment(ORGANIZATION_ID_ENV);
    if (!organizationId?.trim()) throw new TypeError(`organizationId is required: pass it or set ${ORGANIZATION_ID_ENV}.`);
    const baseUrl = options.baseUrl ?? environment(ROOMS_BASE_URL_ENV);
    if (!baseUrl?.trim()) throw new TypeError(`baseUrl is required: pass it or set ${ROOMS_BASE_URL_ENV}.`);
    const fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof fetchImpl !== "function") throw new TypeError("A fetch implementation is required.");
    this.#transport = new CoordinatorTransport({
      apiKey: checkedKey(apiKey, "apiKey"),
      organizationId: organizationId.trim(),
      baseUrl,
      timeoutMs: options.timeoutMs ?? DEFAULT_ROOMS_TIMEOUT_MS,
      fetch: fetchImpl.bind(globalThis)
    });
    this.baseUrl = this.#transport.baseUrl;
    this.organizationId = this.#transport.organizationId;
    this.#enrollPath = `/${(options.agentEnrollPath ?? DEFAULT_AGENT_ENROLL_PATH).replace(/^\/+/, "")}`;
  }

  /** The rooms of the organization (`GET /v1/rooms`), transfer rooms excepted. */
  async listRooms(options: RoomsRequestOptions = {}): Promise<RoomListEntry[]> {
    const answer = await this.#transport.call({ method: "GET", path: "/rooms", signal: options.signal });
    return list<RoomListEntry>(answer, "rooms");
  }

  /** One room, with the paying key's ID (`api_key_id`) and the caller's access. */
  async getRoom(roomId: string, options: RoomsRequestOptions = {}): Promise<RoomView> {
    const answer = await this.#transport.call({ method: "GET", path: roomPath(roomId), signal: options.signal });
    return { ...answer, room: field(answer, "room") } as unknown as RoomView;
  }

  /**
   * A room's members, roles, channels and, when the key may read them, grants and invitations,
   * in one read (`GET /v1/rooms/{room}/snapshot`).
   */
  async getSnapshot(roomId: string, options: RoomsRequestOptions = {}): Promise<RoomSnapshot> {
    const answer = await this.#transport.call({
      method: "GET",
      path: `${roomPath(roomId)}/snapshot`,
      signal: options.signal
    });
    return {
      ...answer,
      memberships: list(answer, "memberships"),
      roles: list(answer, "roles"),
      member_roles: list(answer, "member_roles"),
      channels: list(answer, "channels")
    } as unknown as RoomSnapshot;
  }

  /**
   * Creates a room owned by the organization, billed to the client's key. The coordinator holds
   * the room's credit before the room exists; a refusal is a
   * {@link RoomsInsufficientCreditsError} or {@link RoomsPermissionDeniedError}. To bill another
   * key, use a client created with it, or move the room afterwards with the Management API
   * (`PUT /v1/keys/{id}/rooms`).
   */
  async createRoom(options: CreateRoomOptions = {}): Promise<CreatedRoom> {
    const headers: Record<string, string> = {};
    if (options.billingParent !== undefined) headers["X-Beam-Billing-Parent"] = options.billingParent;
    const body: Record<string, unknown> = {};
    if (options.leaseTtlSeconds !== undefined) body.lease_ttl_seconds = options.leaseTtlSeconds;
    const answer = await this.#transport.call({
      method: "POST",
      path: "/rooms",
      body,
      headers,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    return { room: field(answer, "room"), owner_membership: field(answer, "owner_membership") };
  }

  /** Closes a room: every membership ends and no message flows any more. */
  async closeRoom(roomId: string, options: RoomsMutationOptions = {}): Promise<Room> {
    const answer = await this.#transport.call({
      method: "POST",
      path: `${roomPath(roomId)}/close`,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    return field(answer, "room");
  }

  /** The room's members (`GET /v1/rooms/{room}/memberships`). */
  async listMemberships(roomId: string, options: RoomsRequestOptions = {}): Promise<RoomMembership[]> {
    const answer = await this.#transport.call({
      method: "GET",
      path: `${roomPath(roomId)}/memberships`,
      signal: options.signal
    });
    return list(answer, "memberships");
  }

  /**
   * Makes an agent enrolled in the key's organization a member of the room with one role, in one
   * call (`PUT /v1/rooms/{room}/agents/{agent}`): no invitation token is handed out, and the agent
   * picks the room up through its own room discovery. An agent that already is a member keeps its
   * membership and gains the role if it lacked it (`created: false`). Needs `rooms:manage`.
   * Another organization's agent, an unknown agent and a guest machine enrolled from an
   * invitation are refused ({@link RoomsPermissionDeniedError}): they join with an invitation.
   * Retry with the same `idempotencyKey`: a replay returns the first answer, even if the agent was
   * removed since (readmit it with a new key). Reusing a key for another agent or role answers
   * {@link RoomsConflictError} (`idempotency_conflict`).
   */
  async addAgent(roomId: string, agentId: string, input: AddAgentInput = {}, options: RoomsMutationOptions = {}): Promise<RoomAgentAddition> {
    // The server trims both and reads an empty value as unset: an empty roleId would add a Member.
    if (input.role !== undefined && typeof input.role !== "string") throw new TypeError("role must be member, publisher or admin.");
    if (input.roleId !== undefined && (typeof input.roleId !== "string" || !input.roleId.trim())) {
      throw new TypeError("roleId must be one role ID.");
    }
    const role = input.role?.trim() || undefined;
    const roleId = input.roleId?.trim();
    if (role !== undefined && roleId !== undefined) throw new TypeError("Set role or roleId, not both.");
    const body: Record<string, unknown> = {};
    if (role !== undefined) body.role = role;
    if (roleId !== undefined) body.role_id = roleId;
    const answer = await this.#transport.call({
      method: "PUT",
      path: `${roomPath(roomId)}/agents/${segment(agentId, "agentId")}`,
      body,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    return {
      ...answer,
      membership: field(answer, "membership"),
      role: field(answer, "role"),
      member_role: (answer.member_role ?? null) as RoomAgentAddition["member_role"],
      authorization_epoch: numberField(answer, "authorization_epoch"),
      created: answer.created === true
    } as unknown as RoomAgentAddition;
  }

  /** Removes a member from the room; its channels re-key without it. */
  async removeMembership(roomId: string, memberId: string, options: RoomsMutationOptions = {}): Promise<RoomMembership> {
    const answer = await this.#transport.call({
      method: "DELETE",
      path: `${roomPath(roomId)}/memberships/${segment(memberId, "memberId")}`,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    return field(answer, "membership");
  }

  /** The room's open channels and the authorization epoch they were read at. */
  async listChannels(roomId: string, options: RoomsRequestOptions = {}): Promise<RoomChannelList> {
    const answer = await this.#transport.call({
      method: "GET",
      path: `${roomPath(roomId)}/channels`,
      signal: options.signal
    });
    return { channels: list(answer, "channels"), authorization_epoch: numberField(answer, "authorization_epoch") };
  }

  /**
   * Creates a channel. It starts in `draft` and carries messages once the members' agents have
   * set up its keys, which they do on their own within seconds.
   */
  async createChannel(roomId: string, input: CreateRoomChannelInput, options: CreateChannelOptions = {}): Promise<ChannelChange> {
    const body: Record<string, unknown> = {
      ...channelPolicyBody(input),
      expected_authorization_epoch: options.expectedAuthorizationEpoch ?? 0
    };
    if (input.initialGrants !== undefined) {
      body.initial_grants = input.initialGrants.map((grant) => ({ member_id: grant.memberId, actions: grant.actions }));
    }
    const answer = await this.#transport.call({
      method: "POST",
      path: `${roomPath(roomId)}/channels`,
      body,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    return { channel: field(answer, "channel"), authorization_epoch: numberField(answer, "authorization_epoch") };
  }

  /** Closes a channel. */
  async closeChannel(roomId: string, channelId: string, options: ChannelRevisionOptions = {}): Promise<ChannelChange> {
    const answer = await this.withRevision(roomId, channelId, options, (expected, idempotencyKey) =>
      this.#transport.call({
        method: "POST",
        path: `${channelPath(roomId, channelId)}/close`,
        body: expected,
        idempotencyKey,
        signal: options.signal
      })
    );
    return { channel: field(answer, "channel"), authorization_epoch: numberField(answer, "authorization_epoch") };
  }

  /**
   * The room's active grants, or one channel's (read from the snapshot; needs `rooms:read` and
   * the right to manage the room). `includeRevoked` also returns revoked ones.
   */
  async listGrants(roomId: string, options: ListGrantsOptions = {}): Promise<RoomChannelGrant[]> {
    const snapshot = await this.getSnapshot(roomId, options);
    return (snapshot.grants ?? []).filter(
      (grant) => (options.channelId === undefined || grant.channel_id === options.channelId) && (options.includeRevoked || grant.state === "active")
    );
  }

  /**
   * Grants a member or a role actions on a channel (`PUT …/channels/{channel}/grants`). The
   * subject's previous grant on the channel is replaced.
   */
  async putGrant(roomId: string, channelId: string, input: PutGrantInput, options: ChannelRevisionOptions = {}): Promise<GrantChange> {
    if (!input.actions?.length) throw new TypeError("A grant needs at least one action.");
    const answer = await this.withRevision(roomId, channelId, options, (expected, idempotencyKey) =>
      this.#transport.call({
        method: "PUT",
        path: `${channelPath(roomId, channelId)}/grants`,
        body: { subject_type: input.subjectType, subject_id: input.subjectId, actions: input.actions, ...expected },
        idempotencyKey,
        signal: options.signal
      })
    );
    return grantChange(answer);
  }

  /** Revokes a grant. */
  async revokeGrant(roomId: string, channelId: string, grantId: string, options: ChannelRevisionOptions = {}): Promise<GrantChange> {
    const path = `${channelPath(roomId, channelId)}/grants/${segment(grantId, "grantId")}`;
    const answer = await this.withRevision(roomId, channelId, options, (expected, idempotencyKey) =>
      this.#transport.call({ method: "DELETE", path, body: expected, idempotencyKey, signal: options.signal })
    );
    return grantChange(answer);
  }

  /**
   * The room's invitations in every state (read from the snapshot; needs `rooms:read`): check
   * `state` for the pending ones.
   */
  async listInvitations(roomId: string, options: RoomsRequestOptions = {}): Promise<RoomInvitation[]> {
    return (await this.getSnapshot(roomId, options)).invitations ?? [];
  }

  /**
   * Creates an invitation. Its `invitation_token` is returned once: hand it to the agent that
   * joins (`beam room join`, {@link BeamLocalAgentClient.joinRoom} or
   * {@link BeamLocalAgentClient.connectWithInvitation}).
   */
  async createInvitation(roomId: string, input: CreateInvitationInput = {}, options: RoomsMutationOptions = {}): Promise<CreatedInvitation> {
    const body: Record<string, unknown> = {};
    if (input.maxUses !== undefined) body.max_uses = input.maxUses;
    if (input.ttlSeconds !== undefined) body.ttl_seconds = input.ttlSeconds;
    if (input.roleIds !== undefined) body.role_ids = input.roleIds;
    if (input.channelAccess !== undefined) {
      body.channel_access = input.channelAccess.map((access) => ({ channel_id: access.channelId, actions: access.actions }));
    }
    if (input.boundPrincipalId !== undefined) body.bound_principal_id = input.boundPrincipalId;
    if (input.boundAgentId !== undefined) body.bound_agent_id = input.boundAgentId;
    const answer = await this.#transport.call({
      method: "POST",
      path: `${roomPath(roomId)}/invitations`,
      body,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    const token = answer.invitation_token;
    if (typeof token !== "string" || !token) {
      throw new RoomsError({ status: 200, source: "coordinator", message: "The invitation answer holds no invitation_token." });
    }
    return { invitation: field(answer, "invitation"), invitation_token: token };
  }

  /** Revokes an invitation; members who already joined stay. */
  async revokeInvitation(roomId: string, invitationId: string, options: RoomsMutationOptions = {}): Promise<RoomInvitation> {
    const answer = await this.#transport.call({
      method: "DELETE",
      path: `${roomPath(roomId)}/invitations/${segment(invitationId, "invitationId")}`,
      idempotencyKey: options.idempotencyKey,
      signal: options.signal
    });
    return field(answer, "invitation");
  }

  /**
   * Turns an invitation into a machine identity and its membership, without a Beam account
   * (`POST /v1/agents/enroll-room`). The identity is bound to an Ed25519 key: the invitation and
   * the key's proof are the only credentials. The answer's `api_key` and `privateKeyPem` are the
   * new identity's secrets.
   *
   * A machine running the Beam agent does not need this: the agent enrolls itself with
   * {@link BeamLocalAgentClient.connectWithInvitation}.
   *
   * It is not idempotent: each call enrolls a new identity. A call whose answer was lost may have
   * enrolled one already, and retrying it uses the invitation again (or is refused once the
   * invitation is spent); revoke the unknown identity's membership if needed.
   */
  async enrollAgent(input: EnrollAgentInput, options: RoomsRequestOptions = {}): Promise<RoomAgentEnrollment> {
    const roomId = input.roomId?.trim();
    const invitationToken = input.invitationToken?.trim();
    const label = input.label?.trim();
    if (!roomId || !invitationToken || !label) throw new TypeError("roomId, invitationToken and label are required.");
    const privateKey =
      input.privateKey === undefined
        ? generateKeyPairSync("ed25519").privateKey
        : typeof input.privateKey === "string"
          ? createPrivateKey(input.privateKey)
          : input.privateKey;
    if (privateKey.asymmetricKeyType !== "ed25519") throw new TypeError("privateKey must be an Ed25519 key.");
    const jwk = privateKey.export({ format: "jwk" });
    const proof = sign(null, Buffer.from(`beam-agent-room-enroll-v1\n${roomId}\n${invitationToken}`), privateKey);
    const body: Record<string, unknown> = {
      room_id: roomId,
      invitation_token: invitationToken,
      public_key: jwk.x,
      proof: proof.toString("base64url"),
      label
    };
    if (input.leaseTtlSeconds !== undefined) body.lease_ttl_seconds = input.leaseTtlSeconds;
    const answer = await this.#transport.callPublic(this.#enrollPath, body, randomUUID(), options.signal);
    const apiKey = answer.api_key;
    if (typeof apiKey !== "string" || !apiKey) {
      throw new RoomsError({ status: 200, source: "coordinator", message: "The enrollment answer holds no api_key." });
    }
    return {
      agent: field(answer, "agent"),
      credential_id: String(answer.credential_id ?? ""),
      api_key: apiKey,
      membership: field(answer, "membership"),
      privateKeyPem: privateKey.export({ format: "pem", type: "pkcs8" }).toString()
    };
  }

  /**
   * Runs a channel change with its expected revision: the caller's, or the current one read first.
   * A change refused because the channel moved meanwhile is retried once, with a fresh revision
   * and a fresh key, when the client read the revision itself.
   */
  private async withRevision(
    roomId: string,
    channelId: string,
    options: ChannelRevisionOptions,
    change: (expected: Record<string, number>, idempotencyKey: string) => Promise<Record<string, unknown>>
  ): Promise<Record<string, unknown>> {
    const explicit = options.expectedChannelRevision !== undefined;
    if (!explicit && options.idempotencyKey !== undefined) {
      throw new TypeError("An idempotencyKey requires expectedChannelRevision, so that a retry sends the same change.");
    }
    const retry = !explicit;
    for (let attempt = 0; ; attempt++) {
      const expected = {
        expected_authorization_epoch: options.expectedAuthorizationEpoch ?? 0,
        expected_channel_revision: explicit ? (options.expectedChannelRevision ?? 0) : await this.currentRevision(roomId, channelId, options)
      };
      try {
        return await change(expected, options.idempotencyKey ?? randomUUID());
      } catch (error) {
        const stale = error instanceof RoomsConflictError && error.code === "stale_channel_revision";
        if (!stale || !retry || attempt > 0) throw error;
      }
    }
  }

  private async currentRevision(roomId: string, channelId: string, options: RoomsRequestOptions): Promise<number> {
    const { channels } = await this.listChannels(roomId, options);
    const channel = channels.find((candidate: RoomChannel) => candidate.channel_id === channelId);
    if (!channel) {
      throw new RoomsNotFoundError({ status: 404, source: "coordinator", code: "not_found", message: `Channel ${channelId} is not open in room ${roomId}.` });
    }
    return channel.channel_revision;
  }
}

function roomPath(roomId: string): string {
  return `/rooms/${segment(roomId, "roomId")}`;
}

function channelPath(roomId: string, channelId: string): string {
  return `${roomPath(roomId)}/channels/${segment(channelId, "channelId")}`;
}

function grantChange(answer: Record<string, unknown>): GrantChange {
  return { grant: field(answer, "grant"), channel: field(answer, "channel"), authorization_epoch: numberField(answer, "authorization_epoch") };
}

function numberField(answer: Record<string, unknown>, name: string): number {
  const value = answer[name];
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}

function environment(name: string): string | undefined {
  return typeof process === "undefined" ? undefined : process.env[name];
}
