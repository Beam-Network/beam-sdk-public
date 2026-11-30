/**
 * Media API client (docs/media-delivery.md section 9.2): every route a customer backend calls
 * with its Beam API key, plus the media-token routes (directory join, ClearKey licences, QoE
 * beacons) a server can call on behalf of a participant.
 */

import { z } from "zod";

import { mediaTopologySchema, type MediaTopology } from "../contracts/topology.js";
import type { BroadRegion, TokenRole, TrackSource } from "../contracts/token.js";
import {
  JOIN_SCHEMA,
  clearKeyResponseSchema,
  contentKeySchema,
  createChannelRequestSchema,
  createSessionRequestSchema,
  joinResponseSchema,
  mediaChannelListSchema,
  mediaChannelSchema,
  mediaLiveViewSchema,
  mediaProjectSchema,
  mediaSessionSchema,
  recordingSchema,
  signingKeySchema,
  streamKeySchema,
  updateChannelRequestSchema,
  usageRowSchema,
  webhookEndpointSchema,
  type CHANNEL_ERROR_CODES,
  type JoinResponse,
  type channelTemplateRequestSchema,
  type WEBHOOK_EVENT_TYPES,
  type memberTokenRequestSchema,
  type memberTokenResponseSchema,
  type playbackTokenRequestSchema,
  type playbackTokenResponseSchema,
  type qoeBeaconSchema,
  type roomChannelMediaSettingsSchema,
} from "../contracts/wire.js";
import { MediaApiError, MediaIngestInactiveError } from "./errors.js";
import { MEDIA_SDK_CLIENT } from "./version.js";

export type MediaProject = z.infer<typeof mediaProjectSchema>;
export type MediaSigningKey = z.infer<typeof signingKeySchema>;
export type MediaSession = z.infer<typeof mediaSessionSchema>;
export type MediaStreamKey = z.infer<typeof streamKeySchema>;
export type MediaRecording = z.infer<typeof recordingSchema>;
export type MediaWebhookEndpoint = z.infer<typeof webhookEndpointSchema>;
export type MediaUsageRow = z.infer<typeof usageRowSchema>;
export type MediaLiveView = z.infer<typeof mediaLiveViewSchema>;
export type MediaContentKey = z.infer<typeof contentKeySchema>;
export type ClearKeyLicense = z.infer<typeof clearKeyResponseSchema>;
export type CreateMediaSessionRequest = z.input<typeof createSessionRequestSchema>;
export type QoEBeacon = z.input<typeof qoeBeaconSchema>;
export type MediaWebhookEventType = (typeof WEBHOOK_EVENT_TYPES)[number];
/** Room media (spec 9.8): a channel's settings (`protection_explicit` tells whether a manager chose the protection). */
export type RoomChannelMediaSettings = z.infer<typeof roomChannelMediaSettingsSchema>;
/** Member token route body: `client` (`[a-z0-9-]{1,32}`) makes the identity `member:<member_id>/<client>`. */
export type MemberTokenRequest = z.input<typeof memberTokenRequestSchema>;
export type MemberTokenResponse = z.infer<typeof memberTokenResponseSchema>;
/** Recording playback-token route body (optional `client`, as the member token route). */
export type PlaybackTokenRequest = z.input<typeof playbackTokenRequestSchema>;
export type PlaybackTokenResponse = z.infer<typeof playbackTokenResponseSchema>;
export type { JoinResponse, MediaTopology };
/** A broadcast channel (`mch_…`, spec 9.11, S60): a recurring live whose stream keys keep stable ingest URLs. */
export type MediaChannel = z.infer<typeof mediaChannelSchema>;
/** Why standby could not keep a session open: the refusal Core got and when it tries again. */
export type MediaChannelStandbyError = NonNullable<MediaChannel["standby_error"]>;
/** `POST /v1/media/channels`: `template` fields are optional (broadcast defaults of spec 9.3). */
export type CreateMediaChannelRequest = z.input<typeof createChannelRequestSchema>;
/** `PATCH /v1/media/channels/{id}`: a `template` replaces the whole template (it applies to the next session). */
export type UpdateMediaChannelRequest = z.input<typeof updateChannelRequestSchema>;
export type MediaChannelTemplateRequest = z.input<typeof channelTemplateRequestSchema>;
/** Codes of the channel routes besides the common ones (`channel_standby_limit`: standby beyond the project's cap). */
export type MediaChannelErrorCode = (typeof CHANNEL_ERROR_CODES)[number];

/** A participant of `GET /v1/media/sessions/{id}/participants`: the event-channel participant and its node. */
const sessionParticipantSchema = z
  .object({
    participant_id: z.string(),
    identity: z.string(),
    name: z.string().nullable(),
    role: z.enum(["subscribe", "publish", "admin"]),
    meta: z.string().nullable(),
    joined_at_ms: z.number().int(),
    connected_node_id: z.string(),
  })
  .strict();
export type MediaSessionParticipant = z.infer<typeof sessionParticipantSchema>;

export interface MediaApiClientOptions {
  /** A Beam API key (`x-api-key`). */
  apiKey: string;
  /** Public API base URL (default `https://beamcore.b1m.ai`). */
  baseUrl?: string;
  /** Edge directory base URL (config `BEAM_MEDIA_DIRECTORY_URL`), required by `join`. */
  directoryUrl?: string;
  /** Check responses against the frozen contract schemas (default true). */
  validateResponses?: boolean;
  /** Per-request timeout (default 30 s). */
  timeoutMs?: number;
  fetch?: typeof fetch;
}

export interface Page {
  cursor?: string;
  limit?: number;
}

export interface CreateManagedTokenRequest {
  session_id: string;
  role: TokenRole;
  identity: string;
  name?: string;
  tracks?: TrackSource[];
  region?: BroadRegion;
  meta?: string;
  /** Default 3,600, at most 86,400. */
  ttl_s?: number;
}

export interface JoinOptions {
  transport?: "rtc" | "hls" | "auto";
  rttHints?: { region: BroadRegion; rtt_ms: number }[];
  excludeNodeIds?: string[];
  /**
   * The `topology_epoch` of the join whose endpoints failed (S56): the directory ignores `excludeNodeIds`
   * once the session's epoch is greater (Core re-placed a node, maybe under the same id).
   */
  excludeEpoch?: number;
  /** Defaults to this SDK (`beam-node/<version>`, platform `server-node`). */
  client?: { sdk: string; platform: string };
}

const projectList = z.object({ projects: z.array(mediaProjectSchema), next_cursor: z.string().nullable() }).strict();
const sessionList = z.object({ sessions: z.array(mediaSessionSchema), next_cursor: z.string().nullable() }).strict();
type SessionFilter = { project_id?: string; channel_id?: string; status?: "idle" | "live" | "ended" };
const keyList = z.object({ keys: z.array(signingKeySchema) }).strict();
const streamKeyList = z.object({ stream_keys: z.array(streamKeySchema) }).strict();
const recordingList = z.object({ recordings: z.array(recordingSchema) }).strict();
const usageList = z.object({ usage: z.array(usageRowSchema) }).strict();
const webhookList = z.object({ webhooks: z.array(webhookEndpointSchema) }).strict();
const participantList = z.object({ participants: z.array(sessionParticipantSchema) }).strict();
const contentKeyList = z.object({ keys: z.array(contentKeySchema) }).strict();
const managedToken = z.object({ token: z.string().startsWith("bmt1."), expires_at: z.string() }).strict();

type Schema<T> = z.ZodType<T, z.ZodTypeDef, unknown>;

interface RequestOptions {
  query?: Record<string, string | number | undefined>;
  body?: unknown;
  /** A media token instead of the API key. */
  mediaToken?: string;
  /** Absolute URL instead of `baseUrl` + path. */
  url?: string;
}

function trimSlash(value: string): string {
  return value.replace(/\/+$/, "");
}

function segment(value: string): string {
  return encodeURIComponent(value);
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

export class MediaApiClient {
  readonly baseUrl: string;
  readonly directoryUrl: string | null;
  readonly #apiKey: string;
  readonly #validate: boolean;
  readonly #timeoutMs: number;
  readonly #fetch: typeof fetch;

  constructor(options: MediaApiClientOptions) {
    if (!options.apiKey) throw new Error("MediaApiClient: apiKey is required");
    this.baseUrl = trimSlash(options.baseUrl ?? "https://beamcore.b1m.ai");
    this.directoryUrl = options.directoryUrl ? trimSlash(options.directoryUrl) : null;
    this.#apiKey = options.apiKey;
    this.#validate = options.validateResponses ?? true;
    this.#timeoutMs = options.timeoutMs ?? 30_000;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  // ---- projects ----

  createProject(body: { name: string }): Promise<MediaProject> {
    return this.#call("POST", "/v1/media/projects", mediaProjectSchema, { body });
  }

  listProjects(page: Page = {}): Promise<{ projects: MediaProject[]; next_cursor: string | null }> {
    return this.#call("GET", "/v1/media/projects", projectList, { query: { ...page } });
  }

  async *iterateProjects(limit?: number): AsyncGenerator<MediaProject> {
    let cursor: string | undefined;
    do {
      const page = await this.listProjects({ cursor, limit });
      yield* page.projects;
      cursor = page.next_cursor ?? undefined;
    } while (cursor);
  }

  getProject(projectId: string): Promise<MediaProject> {
    return this.#call("GET", `/v1/media/projects/${segment(projectId)}`, mediaProjectSchema);
  }

  /** A new audience applies to tokens verified after the next topology revision. */
  updateProject(projectId: string, body: { name?: string; token_audience?: string }): Promise<MediaProject> {
    return this.#call("PATCH", `/v1/media/projects/${segment(projectId)}`, mediaProjectSchema, { body });
  }

  /** Deletes the project and ends its sessions. */
  deleteProject(projectId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/projects/${segment(projectId)}`, null);
  }

  // ---- signing keys ----

  /** Registers a customer public key (unpadded base64url). `kid` may not start `beam-svc-` or `mk-`. */
  addSigningKey(
    projectId: string,
    body: { public_key: string; kid?: string; label?: string },
  ): Promise<MediaSigningKey> {
    return this.#call("POST", `/v1/media/projects/${segment(projectId)}/keys`, signingKeySchema, { body });
  }

  /** Rotates the project's Core-managed key (`mk-…`). */
  rotateManagedKey(projectId: string, label?: string): Promise<MediaSigningKey> {
    const body = label === undefined ? { managed: true } : { managed: true, label };
    return this.#call("POST", `/v1/media/projects/${segment(projectId)}/keys`, signingKeySchema, { body });
  }

  async listSigningKeys(projectId: string): Promise<MediaSigningKey[]> {
    return (await this.#call("GET", `/v1/media/projects/${segment(projectId)}/keys`, keyList)).keys;
  }

  /** Revoked keys leave the next topology revision; tokens they signed stop working then. */
  revokeSigningKey(projectId: string, kid: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/projects/${segment(projectId)}/keys/${segment(kid)}`, null);
  }

  /** A token signed by the project's managed key, for backends without their own key. */
  createManagedToken(
    projectId: string,
    body: CreateManagedTokenRequest,
  ): Promise<{ token: string; expires_at: string }> {
    return this.#call("POST", `/v1/media/projects/${segment(projectId)}/tokens`, managedToken, { body });
  }

  // ---- sessions ----

  createSession(body: CreateMediaSessionRequest): Promise<MediaSession> {
    const checked = createSessionRequestSchema.safeParse(body);
    if (!checked.success) return Promise.reject(invalidRequest(checked.error));
    return this.#call("POST", "/v1/media/sessions", mediaSessionSchema, { body: checked.data });
  }

  /** `channel_id`: the sessions a broadcast channel opened (S60). */
  listSessions(filter: SessionFilter & Page = {}): Promise<{ sessions: MediaSession[]; next_cursor: string | null }> {
    return this.#call("GET", "/v1/media/sessions", sessionList, { query: { ...filter } });
  }

  async *iterateSessions(filter: SessionFilter & { limit?: number } = {}): AsyncGenerator<MediaSession> {
    let cursor: string | undefined;
    do {
      const page = await this.listSessions({ ...filter, cursor });
      yield* page.sessions;
      cursor = page.next_cursor ?? undefined;
    } while (cursor);
  }

  getSession(sessionId: string): Promise<MediaSession> {
    return this.#call("GET", `/v1/media/sessions/${segment(sessionId)}`, mediaSessionSchema);
  }

  /** Ends the session: nodes drain, `session.ended` fires. */
  endSession(sessionId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/sessions/${segment(sessionId)}`, null);
  }

  getTopology(sessionId: string): Promise<MediaTopology> {
    return this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/topology`, mediaTopologySchema);
  }

  async listParticipants(sessionId: string): Promise<MediaSessionParticipant[]> {
    return (await this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/participants`, participantList))
      .participants;
  }

  getLiveView(sessionId: string): Promise<MediaLiveView> {
    return this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/live`, mediaLiveViewSchema);
  }

  /** Revokes one token (`{nonce, exp}`) or every token of an identity until `until` (unix seconds). */
  deny(sessionId: string, body: { nonce: string; exp: number } | { identity: string; until: number }): Promise<void> {
    return this.#call("POST", `/v1/media/sessions/${segment(sessionId)}/deny`, null, { body });
  }

  /** Kicks a participant (by id) or an identity; Core denies the identity until the kicked token's expiry. */
  kick(sessionId: string, target: { participant_id: string } | { identity: string }, reason?: string): Promise<void> {
    const body = reason === undefined ? target : { ...target, reason };
    return this.#call("POST", `/v1/media/sessions/${segment(sessionId)}/kick`, null, { body });
  }

  // ---- stream keys ----

  /** The response holds `key` (`bsk_…`): it is shown only here and on rotation. */
  createStreamKey(sessionId: string, body: { label?: string } = {}): Promise<MediaStreamKey> {
    return this.#call("POST", `/v1/media/sessions/${segment(sessionId)}/stream-keys`, streamKeySchema, { body });
  }

  async listStreamKeys(sessionId: string): Promise<MediaStreamKey[]> {
    return (await this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/stream-keys`, streamKeyList)).stream_keys;
  }

  /**
   * Waits until a session stream key's ingest URLs are usable (`ingest.ready`, spec 9.4): the session's ingest
   * node runs on a Worker, its topology lists the key, and the Worker's edge host is ready. Asks again after each
   * `retry_after_ms`. Rejects with `MediaApiError` `ingest_not_ready` (503) past `timeoutMs` (default 120 s), and
   * at once, as a distinct outcome, with `MediaIngestInactiveError` (`ingest_inactive`, 409) when Core answers
   * not ready with `retry_after_ms: null` (the key is revoked or the session ended), or `not_found` when the key
   * is gone. Connect an encoder or a WHIP publisher only after it resolves.
   */
  waitForIngestReady(
    sessionId: string,
    streamKeyId: string,
    options: { timeoutMs?: number; signal?: AbortSignal } = {},
  ): Promise<MediaStreamKey> {
    return this.#waitForReady(`session ${sessionId}`, streamKeyId, () => this.listStreamKeys(sessionId), options);
  }

  /**
   * `waitForIngestReady` for a channel stream key (spec 9.4, S60): ready once the channel has an open session on
   * which the key is ready and its RTMP/SRT name points at that session's ingest Worker. A channel without an open
   * session rejects at once with `MediaIngestInactiveError` reason `no_session`: publish over the channel WHIP URL
   * (it opens one), call `openChannelSession`, or set `ingest_standby`. WHIP publishers on the channel URL need no
   * wait (Core waits for the ingest); RTMP and SRT encoders must not resolve the channel name before the key was
   * ready once (a resolver may cache the negative answer).
   */
  waitForChannelIngestReady(
    channelId: string,
    streamKeyId: string,
    options: { timeoutMs?: number; signal?: AbortSignal } = {},
  ): Promise<MediaStreamKey> {
    return this.#waitForReady(
      `channel ${channelId}`,
      streamKeyId,
      () => this.listChannelStreamKeys(channelId),
      options,
    );
  }

  async #waitForReady(
    owner: string,
    streamKeyId: string,
    list: () => Promise<MediaStreamKey[]>,
    options: { timeoutMs?: number; signal?: AbortSignal },
  ): Promise<MediaStreamKey> {
    const deadline = Date.now() + (options.timeoutMs ?? 120_000);
    for (;;) {
      options.signal?.throwIfAborted();
      const key = (await list()).find((candidate) => candidate.id === streamKeyId);
      if (!key) throw new MediaApiError(404, "not_found", `Stream key ${streamKeyId} is not a key of ${owner}.`);
      if (key.ingest.ready) return key;
      if (key.ingest.retry_after_ms === null) throw new MediaIngestInactiveError(key);
      const wait = Math.min(key.ingest.retry_after_ms, deadline - Date.now());
      if (wait <= 0) {
        throw new MediaApiError(503, "ingest_not_ready", `The ingest of ${owner} was not ready in time.`, {
          retryAfterMs: key.ingest.retry_after_ms,
        });
      }
      await sleep(wait, options.signal);
    }
  }

  /** A new `key`; the old one is refused at once. */
  rotateStreamKey(sessionId: string, streamKeyId: string): Promise<MediaStreamKey> {
    return this.#call(
      "POST",
      `/v1/media/sessions/${segment(sessionId)}/stream-keys/${segment(streamKeyId)}/rotate`,
      streamKeySchema,
    );
  }

  revokeStreamKey(sessionId: string, streamKeyId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/sessions/${segment(sessionId)}/stream-keys/${segment(streamKeyId)}`, null);
  }

  // ---- broadcast channels (spec 9.11, S60) ----

  /**
   * Creates a broadcast channel. With `ingest_standby: true` Core opens its session at once: a credit refusal
   * (`402 insufficient_credits`, `503 price_book_unavailable`) fails the request and creates nothing; beyond the
   * project's standby cap it is `409 channel_standby_limit`.
   */
  createChannel(body: CreateMediaChannelRequest): Promise<MediaChannel> {
    const checked = createChannelRequestSchema.safeParse(body);
    if (!checked.success) return Promise.reject(invalidRequest(checked.error));
    return this.#call("POST", "/v1/media/channels", mediaChannelSchema, { body: checked.data });
  }

  listChannels(
    filter: { project_id?: string } & Page = {},
  ): Promise<{ channels: MediaChannel[]; next_cursor: string | null }> {
    return this.#call("GET", "/v1/media/channels", mediaChannelListSchema, { query: { ...filter } });
  }

  async *iterateChannels(filter: { project_id?: string; limit?: number } = {}): AsyncGenerator<MediaChannel> {
    let cursor: string | undefined;
    do {
      const page = await this.listChannels({ ...filter, cursor });
      yield* page.channels;
      cursor = page.next_cursor ?? undefined;
    } while (cursor);
  }

  /** `standby_error` is set while standby could not open a session (the refusal and when Core tries again). */
  getChannel(channelId: string): Promise<MediaChannel> {
    return this.#call("GET", `/v1/media/channels/${segment(channelId)}`, mediaChannelSchema);
  }

  /**
   * Renames a channel, replaces its whole template (it applies to the next session the channel opens) or turns
   * standby on or off. Turning standby on opens the session synchronously, as `createChannel` does, and changes
   * nothing when refused; any update retries a failed standby at once.
   */
  updateChannel(channelId: string, body: UpdateMediaChannelRequest): Promise<MediaChannel> {
    const checked = updateChannelRequestSchema.safeParse(body);
    if (!checked.success) return Promise.reject(invalidRequest(checked.error));
    return this.#call("PATCH", `/v1/media/channels/${segment(channelId)}`, mediaChannelSchema, { body: checked.data });
  }

  /** Revokes the channel's keys, ends its current session (`session.ended` reason `deleted`), removes its ingest name. */
  deleteChannel(channelId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/channels/${segment(channelId)}`, null);
  }

  /**
   * Opens the channel's session from its template, or returns the current one: `created` is true when Core opened
   * it (201), false when it reused it (200). Use it before RTMP or SRT encoders connect to a channel without standby.
   */
  async openChannelSession(channelId: string): Promise<{ session: MediaSession; created: boolean }> {
    const { value, status } = await this.#exchange(
      "POST",
      `/v1/media/channels/${segment(channelId)}/session`,
      mediaSessionSchema,
      { body: {} },
    );
    return { session: value, created: status === 201 };
  }

  /**
   * A channel stream key with `key` (`bsk_…`, shown only here and on rotation): it publishes into every session of
   * the channel through the stable URLs of `ingest` (WHIP on Core, RTMP and SRT on the channel's ingest name;
   * `rtmps_server_url` is the current ingest Worker's and changes with it).
   */
  createChannelStreamKey(channelId: string, body: { label?: string } = {}): Promise<MediaStreamKey> {
    return this.#call("POST", `/v1/media/channels/${segment(channelId)}/stream-keys`, streamKeySchema, { body });
  }

  async listChannelStreamKeys(channelId: string): Promise<MediaStreamKey[]> {
    return (await this.#call("GET", `/v1/media/channels/${segment(channelId)}/stream-keys`, streamKeyList)).stream_keys;
  }

  /**
   * A new `key`; the old one is refused at once on every session of the channel. RTMP, RTMPS and SRT hand the key
   * to the ingest Worker (which may be rented from a third party): rotate channel keys regularly, prefer WHIP on
   * untrusted networks.
   */
  rotateChannelStreamKey(channelId: string, streamKeyId: string): Promise<MediaStreamKey> {
    return this.#call(
      "POST",
      `/v1/media/channels/${segment(channelId)}/stream-keys/${segment(streamKeyId)}/rotate`,
      streamKeySchema,
    );
  }

  /** Revokes a channel key on every session of the channel. */
  revokeChannelStreamKey(channelId: string, streamKeyId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/channels/${segment(channelId)}/stream-keys/${segment(streamKeyId)}`, null);
  }

  // ---- recordings and usage ----

  async listRecordings(sessionId: string): Promise<MediaRecording[]> {
    return (await this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/recordings`, recordingList)).recordings;
  }

  getRecording(recordingId: string): Promise<MediaRecording> {
    return this.#call("GET", `/v1/media/recordings/${segment(recordingId)}`, recordingSchema);
  }

  deleteRecording(recordingId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/recordings/${segment(recordingId)}`, null);
  }

  async getSessionUsage(sessionId: string): Promise<MediaUsageRow[]> {
    return (await this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/usage`, usageList)).usage;
  }

  /** Verified usage of a project between two ISO 8601 instants. */
  async getUsage(filter: { project_id: string; from?: string; to?: string }): Promise<MediaUsageRow[]> {
    return (await this.#call("GET", "/v1/media/usage", usageList, { query: { ...filter } })).usage;
  }

  // ---- webhooks ----

  /** The response holds `secret` (`whsec_…`): store it to verify deliveries. */
  createWebhook(
    projectId: string,
    body: { url: string; events: MediaWebhookEventType[] },
  ): Promise<MediaWebhookEndpoint> {
    return this.#call("POST", `/v1/media/projects/${segment(projectId)}/webhooks`, webhookEndpointSchema, { body });
  }

  async listWebhooks(projectId: string): Promise<MediaWebhookEndpoint[]> {
    return (await this.#call("GET", `/v1/media/projects/${segment(projectId)}/webhooks`, webhookList)).webhooks;
  }

  deleteWebhook(projectId: string, webhookId: string): Promise<void> {
    return this.#call("DELETE", `/v1/media/projects/${segment(projectId)}/webhooks/${segment(webhookId)}`, null);
  }

  /** A new `secret`; both secrets sign deliveries for 24 h. */
  rotateWebhookSecret(projectId: string, webhookId: string): Promise<MediaWebhookEndpoint> {
    return this.#call(
      "POST",
      `/v1/media/projects/${segment(projectId)}/webhooks/${segment(webhookId)}/rotate-secret`,
      webhookEndpointSchema,
    );
  }

  // ---- protected mode ----

  /** Content keys of a `protected` session, for a backend running its own ClearKey licence server. */
  async getContentKeys(sessionId: string): Promise<MediaContentKey[]> {
    return (await this.#call("GET", `/v1/media/sessions/${segment(sessionId)}/content-keys`, contentKeyList)).keys;
  }

  /** A ClearKey licence for a media token (`url`: the join response's `hls.content_key_url`). */
  requestClearKeyLicense(
    mediaToken: string,
    body: { kids: string[]; type: "temporary" },
    url?: string,
  ): Promise<ClearKeyLicense> {
    return this.#call("POST", "/v1/media/content-keys", clearKeyResponseSchema, { body, mediaToken, url });
  }

  // ---- media-token routes ----

  /** Asks the edge directory for endpoints (spec 8.1); the token is verified against the session. */
  join(mediaToken: string, options: JoinOptions = {}): Promise<JoinResponse> {
    if (!this.directoryUrl) {
      return Promise.reject(
        new MediaApiError(0, "invalid_request", "directoryUrl is required (BEAM_MEDIA_DIRECTORY_URL)"),
      );
    }
    const body: Record<string, unknown> = {
      schema_version: JOIN_SCHEMA,
      transport: options.transport ?? "auto",
      client: options.client ?? MEDIA_SDK_CLIENT,
    };
    if (options.rttHints?.length) body.rtt_hints = options.rttHints;
    if (options.excludeNodeIds?.length) {
      body.exclude_node_ids = options.excludeNodeIds;
      if (options.excludeEpoch !== undefined) body.exclude_epoch = options.excludeEpoch;
    }
    return this.#call("POST", "/v1/media/join", joinResponseSchema, {
      body,
      mediaToken,
      url: `${this.directoryUrl}/v1/media/join`,
    });
  }

  /** Sends one QoE beacon (`url`: the join response's `beacon.url`). */
  sendBeacon(mediaToken: string, beacon: QoEBeacon, url?: string): Promise<void> {
    return this.#call("POST", "/v1/media/beacons", null, { body: beacon, mediaToken, url });
  }

  // ---- transport ----

  async #call<T>(method: string, path: string, schema: Schema<T> | null, options: RequestOptions = {}): Promise<T> {
    return (await this.#exchange(method, path, schema, options)).value;
  }

  /** `#call` that also returns the HTTP status of a successful answer. */
  async #exchange<T>(
    method: string,
    path: string,
    schema: Schema<T> | null,
    options: RequestOptions = {},
  ): Promise<{ value: T; status: number }> {
    const url = new URL(options.url ?? `${this.baseUrl}${path}`);
    for (const [name, value] of Object.entries(options.query ?? {})) {
      if (value !== undefined) url.searchParams.set(name, String(value));
    }
    const headers: Record<string, string> = { accept: "application/json" };
    if (options.mediaToken) headers.authorization = `Bearer ${options.mediaToken}`;
    else headers["x-api-key"] = this.#apiKey;
    let body: string | undefined;
    if (options.body !== undefined) {
      headers["content-type"] = "application/json";
      body = JSON.stringify(options.body);
    }
    let response: Response;
    try {
      response = await this.#fetch(url, { method, headers, body, signal: AbortSignal.timeout(this.#timeoutMs) });
    } catch (error) {
      throw new MediaApiError(0, "network_error", error instanceof Error ? error.message : String(error));
    }
    if (!response.ok) throw await errorFrom(response);
    if (schema === null) {
      await response.body?.cancel();
      return { value: undefined as T, status: response.status };
    }
    const value: unknown = await response.json().catch(() => {
      throw new MediaApiError(response.status, "invalid_response", "the body is not JSON");
    });
    if (!this.#validate) return { value: value as T, status: response.status };
    const parsed = schema.safeParse(value);
    if (!parsed.success) {
      throw new MediaApiError(response.status, "invalid_response", parsed.error.issues.map(describeIssue).join("; "));
    }
    return { value: parsed.data, status: response.status };
  }
}

function describeIssue(issue: z.ZodIssue): string {
  return `${issue.path.join(".") || "(root)"}: ${issue.message}`;
}

/** A request the contract schema refuses, refused locally with Core's code (400 `invalid_request`). */
function invalidRequest(error: z.ZodError): MediaApiError {
  return new MediaApiError(0, "invalid_request", error.issues.map(describeIssue).join("; "));
}

function numberOrNull(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

async function errorFrom(response: Response): Promise<MediaApiError> {
  let parsed: Record<string, unknown> = {};
  try {
    const value: unknown = await response.json();
    if (value && typeof value === "object") parsed = value as Record<string, unknown>;
  } catch {
    // Not a media error body: keep the status only.
  }
  const code = typeof parsed.error === "string" ? parsed.error : `http_${response.status}`;
  const detail = typeof parsed.detail === "string" ? parsed.detail : null;
  let retryAfterMs = numberOrNull(parsed.retry_after_ms);
  const header = response.headers.get("retry-after");
  if (retryAfterMs === null && header && /^[0-9]+$/.test(header)) retryAfterMs = Number(header) * 1000;
  return new MediaApiError(response.status, code, detail, {
    retryAfterMs,
    creditsRequired: numberOrNull(parsed.credits_required),
    creditsAvailable: numberOrNull(parsed.credits_available),
    field: typeof parsed.field === "string" && parsed.field !== "" ? parsed.field : null,
  });
}
