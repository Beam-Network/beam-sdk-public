/**
 * Media errors.
 *
 * Every failure of `connect`, `Call`, `Stage` and `Player` is a `BeamMediaError`.
 * `mediaCode` carries the contract's code (docs/media-delivery.md sections 5.5,
 * 8.3, 8.4, 8.5, 11.3, 12) or an SDK-local one; `code` keeps the SDK-wide
 * vocabulary so generic `BeamError` handling still works.
 */

import type { BeamErrorCode } from "../core/errors/index.js";
import { BeamError, codeFromStatus } from "../core/errors/index.js";
import { mediaApiErrorSchema } from "./contracts/wire.js";

/** Codes the contract defines, plus the SDK's own. Other strings may arrive from newer servers. */
export type KnownMediaErrorCode =
  // Token (section 5.5)
  | "token_malformed"
  | "token_unsupported_version"
  | "token_key_unknown"
  | "token_signature_invalid"
  | "token_claims_invalid"
  | "token_audience_mismatch"
  | "token_project_mismatch"
  | "token_session_mismatch"
  | "token_not_yet_valid"
  | "token_expired"
  | "token_revoked"
  | "token_role_forbidden"
  | "token_track_forbidden"
  // Directory (section 8.3)
  | "invalid_request"
  | "unknown_field"
  | "session_not_found"
  | "session_ended"
  | "topology_pending"
  | "no_capacity"
  | "rate_limited"
  | "e2ee_members_only"
  | "protected_unsupported"
  // Nodes (section 8.5) and playback credentials (section 12.1)
  | "codec_not_allowed"
  | "session_full"
  | "draining"
  | "topology_expired"
  | "not_found"
  | "resource_gone"
  | "credential_malformed"
  | "credential_invalid"
  | "credential_session_mismatch"
  | "credential_expired"
  // Event channel (section 8.4)
  | "invalid_command"
  | "forbidden"
  | "no_slot"
  | "renegotiation_failed"
  // Delivery receipts (sections 8.4, 8.5, 12.4)
  | "receipt_invalid"
  | "receipt_connection"
  | "receipt_unbound"
  | "receipt_missing"
  | "receipt_mismatch"
  // Integrity (section 11.3)
  | "segment_hash_mismatch"
  | "manifest_mismatch"
  | "manifest_stale"
  | "envelope_invalid"
  // SDK-local
  | "network"
  | "timeout"
  | "invalid_response"
  | "ice_failed"
  | "connection_failed"
  | "command_timeout"
  | "kicked"
  | "replaced"
  | "closed"
  | "e2ee_unsupported"
  | "e2ee_key_provider_required"
  | "e2ee_key_provider_mismatch"
  | "e2ee_keys_unavailable"
  | "hls_unsupported"
  | "playback_failed";

// `string & {}` keeps editor completion for the known codes while accepting new ones.
export type MediaErrorCode = KnownMediaErrorCode | (string & {});

const RETRYABLE_MEDIA_CODES: ReadonlySet<string> = new Set([
  "topology_pending",
  "no_capacity",
  "rate_limited",
  "session_full",
  "draining",
  "topology_expired",
  "network",
  "timeout",
  "ice_failed",
  "connection_failed",
  "command_timeout",
  "unavailable",
]);

export interface BeamMediaErrorOptions {
  status?: number;
  detail?: string | null;
  field?: string;
  retryAfterMs?: number;
  retryable?: boolean;
  cause?: unknown;
}

function sdkCode(mediaCode: string, status: number | undefined): BeamErrorCode {
  if (mediaCode === "token_expired") return "auth_expired";
  if (mediaCode === "token_role_forbidden" || mediaCode === "token_track_forbidden") return "permission_denied";
  if (mediaCode.startsWith("token_") || mediaCode.startsWith("credential_")) return "auth_failed";
  if (mediaCode === "network") return "network";
  if (mediaCode === "timeout" || mediaCode === "command_timeout") return "timeout";
  if (mediaCode === "e2ee_unsupported" || mediaCode === "protected_unsupported" || mediaCode === "hls_unsupported") {
    return "unsupported_environment";
  }
  if (mediaCode === "invalid_response") return "protocol";
  if (status !== undefined) return codeFromStatus(status);
  return RETRYABLE_MEDIA_CODES.has(mediaCode) ? "unavailable" : "internal";
}

export class BeamMediaError extends BeamError {
  /** The contract's error code (`token_expired`, `session_full`, `segment_hash_mismatch`, …). */
  readonly mediaCode: MediaErrorCode;
  /** Server-supplied detail, when there was one. */
  readonly detail: string | null;
  /**
   * `400 unknown_field` only (section 9.2): the first request key the route does not define, as a
   * dotted path (`client.foo`, `rtt_hints.0.x`).
   */
  readonly field: string | undefined;
  /** Server-supplied wait before retrying, in milliseconds. */
  readonly retryAfterMs: number | undefined;

  constructor(mediaCode: MediaErrorCode, message: string, options: BeamMediaErrorOptions = {}) {
    super(message, {
      code: sdkCode(mediaCode, options.status),
      ...(options.status !== undefined ? { status: options.status } : {}),
      retryable: options.retryable ?? RETRYABLE_MEDIA_CODES.has(mediaCode),
      ...(options.retryAfterMs !== undefined ? { retryAfterSeconds: Math.ceil(options.retryAfterMs / 1000) } : {}),
      cause: options.cause,
    });
    this.mediaCode = mediaCode;
    this.detail = options.detail ?? null;
    this.field = options.field;
    this.retryAfterMs = options.retryAfterMs;
  }

  override toJSON(): Record<string, unknown> {
    return {
      ...super.toJSON(),
      mediaCode: this.mediaCode,
      detail: this.detail,
      ...(this.field !== undefined ? { field: this.field } : {}),
    };
  }
}

/** Whether `error` is a media error with one of `codes`. */
export function isMediaError(error: unknown, ...codes: MediaErrorCode[]): error is BeamMediaError {
  return error instanceof BeamMediaError && (codes.length === 0 || codes.includes(error.mediaCode));
}

/**
 * Turns a non-2xx media response into a `BeamMediaError`. Reads the media error
 * body (`{"error", "detail", "retry_after_ms"?, "field"?}`) when there is one, else falls
 * back to the HTTP status.
 */
export async function mediaErrorFromResponse(response: Response, what: string): Promise<BeamMediaError> {
  let body: unknown;
  try {
    body = await response.json();
  } catch {
    body = undefined;
  }
  const parsed = mediaApiErrorSchema.safeParse(body);
  const retryHeader = Number(response.headers.get("retry-after"));
  const retryAfterMs = parsed.success
    ? (parsed.data.retry_after_ms ?? (Number.isFinite(retryHeader) && retryHeader > 0 ? retryHeader * 1000 : undefined))
    : Number.isFinite(retryHeader) && retryHeader > 0
      ? retryHeader * 1000
      : undefined;
  const code = parsed.success ? parsed.data.error : statusCode(response.status);
  return new BeamMediaError(code, `${what} failed: ${code} (HTTP ${response.status}).`, {
    status: response.status,
    detail: parsed.success ? parsed.data.detail : null,
    ...(parsed.success && parsed.data.field !== undefined ? { field: parsed.data.field } : {}),
    ...(retryAfterMs !== undefined ? { retryAfterMs } : {}),
  });
}

function statusCode(status: number): string {
  if (status === 400) return "invalid_request";
  if (status === 401) return "unauthorized";
  if (status === 403) return "forbidden";
  if (status === 404) return "not_found";
  if (status === 409) return "session_full";
  if (status === 410) return "resource_gone";
  if (status === 415) return "codec_not_allowed";
  if (status === 429) return "rate_limited";
  if (status === 503) return "unavailable";
  return `http_${status}`;
}
