import { BeamApiError, BeamConfigError, BeamError } from "../core/errors/index.js";
import type { BeamErrorCode } from "../core/errors/index.js";
import type {
  AgentMediaAccess,
  AgentBroadcast,
  AgentChannel,
  AgentMembership,
  AgentMessage,
  AgentPublication,
  AgentStreamResult,
} from "./types.js";

export const PROTOCOL = "beam.web-agent.v1";
/** Initial upload credit and download window of every stream resource (1 MiB). */
export const STREAM_WINDOW = 1 << 20;
/** Largest payload of one binary stream frame. */
export const FRAME_PAYLOAD = 64 << 10;
const FRAME_HEADER = 32;
export function protocolError(): BeamError {
  return new BeamError("The Web Agent returned an invalid response.", { code: "protocol", retryable: false });
}
export function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw protocolError();
  return value as Record<string, unknown>;
}
export function text(value: unknown): string {
  if (typeof value !== "string") throw protocolError();
  return value;
}
export function identifier(value: unknown): string {
  const result = text(value);
  if (!result || result.length > 256) throw protocolError();
  return result;
}
export function inputId(value: string): string {
  if (typeof value !== "string" || !value || value.length > 256)
    throw new BeamConfigError("An identifier is required.");
  return value;
}
export function duration(value: number | undefined, fallback: number): number {
  const result = value ?? fallback;
  if (!Number.isFinite(result) || result <= 0 || result > 120_000)
    throw new BeamConfigError("Timeout must be between 1 and 120000 milliseconds.");
  return result;
}
function integer(value: unknown): number {
  if (!Number.isSafeInteger(value) || (value as number) < 0) throw protocolError();
  return value as number;
}
function boolean(value: unknown): boolean {
  if (typeof value !== "boolean") throw protocolError();
  return value;
}
export function membership(value: unknown): AgentMembership {
  const v = object(value);
  return { roomId: identifier(v.roomId), memberId: identifier(v.memberId), state: text(v.state) };
}
export function channel(value: unknown): AgentChannel {
  const v = object(value);
  if (v.kind !== "message" && v.kind !== "media" && v.kind !== "stream") throw protocolError();
  return {
    id: identifier(v.id),
    name: text(v.name),
    kind: v.kind,
    state: text(v.state),
    publish: boolean(v.publish),
    subscribe: boolean(v.subscribe),
    ready: boolean(v.ready),
  };
}
export function array<T>(value: unknown, parse: (entry: unknown) => T): T[] {
  // Empty Go slices can be serialized as null.
  if (value === null) return [];
  if (!Array.isArray(value)) throw protocolError();
  return value.map(parse);
}
export function broadcast(value: unknown): AgentBroadcast {
  const v = object(value);
  return { id: identifier(v.id), updatedAt: text(v.updatedAt) };
}
export function message(value: unknown): AgentMessage {
  const v = object(value);
  const encoded = text(v.payload);
  if (encoded.length > 87384) throw protocolError();
  let decoded: string;
  try {
    decoded = atob(encoded);
  } catch {
    throw protocolError();
  }
  if (decoded.length > 65536) throw protocolError();
  return {
    id: text(v.publicationId),
    senderId: text(v.publisherMemberId),
    sequence: integer(v.sequence),
    contentType: text(v.contentType),
    payload: Uint8Array.from(decoded, (c) => c.charCodeAt(0)),
    receivedAt: text(v.receivedAt),
  };
}
export function publication(value: unknown): AgentPublication {
  const v = object(value);
  // Never spread wire results: they also contain private routing fields.
  return {
    id: identifier(v.publication_id),
    sequence: integer(v.publisher_sequence),
    online: integer(v.online_deliveries),
    accepted: integer(v.accepted_deliveries),
    delivered: integer(v.delivered_deliveries),
    failed: integer(v.failed_deliveries),
    expired: integer(v.expired_deliveries),
    skipped: integer(v.skipped_online_only),
    duplicate: v.duplicate === true,
    queued: v.outbox_pending === true,
  };
}
export function streamResult(value: unknown): AgentStreamResult {
  const v = object(value);
  // Never spread wire results: they also contain private routing fields.
  const id = typeof v.publication_id === "string" && v.publication_id ? identifier(v.publication_id) : undefined;
  return { ...(id === undefined ? {} : { id }), bytes: integer(v.bytes ?? 0) };
}
/** Binary frame: version 1, type 1, zero flags, 16-byte resource ID, uint64 sequence, uint32 length, payload. */
export function encodeFrame(resourceId: string, sequence: number, payload: Uint8Array): Uint8Array {
  const frame = new Uint8Array(FRAME_HEADER + payload.length);
  const view = new DataView(frame.buffer);
  frame[0] = 1;
  frame[1] = 1;
  for (let i = 0; i < 16; i++) frame[4 + i] = parseInt(resourceId.slice(i * 2, i * 2 + 2), 16);
  view.setUint32(20, Math.floor(sequence / 2 ** 32));
  view.setUint32(24, sequence >>> 0);
  view.setUint32(28, payload.length);
  frame.set(payload, FRAME_HEADER);
  return frame;
}
export function decodeFrame(data: ArrayBuffer | ArrayBufferView): {
  resourceId: string;
  sequence: number;
  payload: Uint8Array;
} {
  const bytes =
    data instanceof ArrayBuffer ? new Uint8Array(data) : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (
    bytes.length <= FRAME_HEADER ||
    bytes.length > FRAME_HEADER + FRAME_PAYLOAD ||
    bytes[0] !== 1 ||
    bytes[1] !== 1 ||
    bytes[2] !== 0 ||
    bytes[3] !== 0 ||
    view.getUint32(28) !== bytes.length - FRAME_HEADER ||
    view.getUint32(20) >= 2 ** 21
  )
    throw protocolError();
  let resourceId = "";
  for (const value of bytes.subarray(4, 20)) resourceId += value.toString(16).padStart(2, "0");
  return {
    resourceId,
    sequence: view.getUint32(20) * 2 ** 32 + view.getUint32(24),
    payload: bytes.slice(FRAME_HEADER),
  };
}
/** Stream resource IDs are 32 lowercase hexadecimal characters: they are framed as 16 bytes. */
export function streamResourceId(value: unknown): string {
  const id = identifier(value);
  if (!/^[0-9a-f]{32}$/.test(id)) throw protocolError();
  return id;
}
const messages: Record<string, string> = {
  stream_in_progress: "The stream already started; subscribe before the next stream starts.",
  stream_truncated: "The stream ended before its end marker; the received bytes are incomplete.",
  slow_consumer: "The reader fell a full window behind and was closed.",
  invalid_stream_sequence: "The Web Agent rejected an out-of-order stream frame.",
};
export function remoteError(value: unknown): BeamError {
  const v = object(value);
  const codes: Record<string, BeamErrorCode> = {
    forbidden: "permission_denied",
    permission_denied: "permission_denied",
    invalid_request: "invalid_argument",
    invalid_argument: "invalid_argument",
    resource_limit: "resource_exhausted",
    resource_exhausted: "resource_exhausted",
    setup_timeout: "timeout",
    cancelled: "aborted",
    keys_pending: "unavailable",
    unavailable: "unavailable",
    leave_pending: "conflict",
    conflict: "conflict",
    not_found: "not_found",
    slow_consumer: "resource_exhausted",
    unsupported_kind: "invalid_argument",
    unsupported_command: "invalid_argument",
    message_too_large: "invalid_argument",
    gateway_room_studio_only: "permission_denied",
    idempotency_conflict: "conflict",
    unknown_resource: "not_found",
    workload_timeout: "timeout",
    stream_in_progress: "conflict",
    invalid_stream_sequence: "invalid_argument",
    stream_key_unavailable: "unavailable",
    stream_renewal_failed: "unavailable",
    no_active_targets: "unavailable",
    stream_truncated: "unavailable",
  };
  const remote = text(v.code);
  // Own keys only: an inherited name such as "constructor" is not a code.
  const own = (table: object): boolean => Object.prototype.hasOwnProperty.call(table, remote);
  const code = (own(codes) && codes[remote]) || "internal";
  return new BeamApiError((own(messages) && messages[remote]) || "The Web Agent could not complete the operation.", {
    code,
    retryable: v.retryable === true,
  });
}
export function asError(error: unknown): BeamError {
  return error instanceof BeamError ? error : protocolError();
}
export function idempotencyKey(value?: string): string {
  return inputId(value ?? crypto.randomUUID());
}

/** The `media.access` answer: snake_case fields as the Web Agent sends them, checked loosely here and strictly by the SDK when used. */
export function mediaAccess(value: unknown): AgentMediaAccess {
  const record = object(value);
  if (
    typeof record.token !== "string" ||
    typeof record.directory_url !== "string" ||
    typeof record.session_id !== "string"
  )
    throw protocolError();
  const protection = object(record.protection ?? {});
  return {
    token: record.token,
    role: typeof record.role === "string" ? record.role : "subscribe",
    sessionId: record.session_id,
    projectId: typeof record.project_id === "string" ? record.project_id : null,
    directoryUrl: record.directory_url,
    expiresAtMs: typeof record.expires_at_ms === "number" ? record.expires_at_ms : 0,
    deliveryProfile: typeof record.delivery_profile === "string" ? record.delivery_profile : "stage",
    protection: {
      mode: typeof protection.mode === "string" ? protection.mode : "public",
      keyProvider: typeof protection.key_provider === "string" ? protection.key_provider : null,
    },
    keys: record.keys ?? null,
  };
}
