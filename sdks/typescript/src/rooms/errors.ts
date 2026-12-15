import { BeamApiError } from "../client.js";

/** Which API refused a Rooms call: the coordinator's room API, or the local Beam agent. */
export type RoomsErrorSource = "coordinator" | "agent";

export interface RoomsErrorInput {
  status: number;
  message: string;
  source: RoomsErrorSource;
  code?: string | null;
  retryable?: boolean;
  retryAfter?: number | null;
  /**
   * The fields of the error besides its message and code: the coordinator's flat fields
   * (`reason`, `credits_required`, `permission`, …) or the local agent's `details`.
   */
  details?: Record<string, unknown> | null;
  body?: string;
}

/**
 * An error answer of the Rooms APIs. `code` is the API's error code (`permission_denied`,
 * `stale_channel_revision`, `insufficient_credits`, …), `retryable` whether the same call may
 * succeed later, `retryAfter` the `Retry-After` seconds, `reason` the refusal's reason (an
 * invitation's `invitation_expired`, a credit refusal's `pool_exhausted`, …) and `details` the
 * other fields of the answer. `source` says which API answered. Messages never carry the API key
 * or an invitation token.
 */
export class RoomsError extends BeamApiError {
  readonly source: RoomsErrorSource;
  readonly code: string | null;
  readonly retryable: boolean;
  readonly retryAfter: number | null;
  readonly reason: string | null;
  readonly details: Record<string, unknown> | null;
  /**
   * The `Idempotency-Key` the refused or interrupted change carried (a local agent change):
   * send the change again with it to retry the same change. `null` for a call without one.
   */
  idempotencyKey: string | null = null;

  constructor(input: RoomsErrorInput) {
    super(input.message, input.status, input.body ?? "");
    this.name = "RoomsError";
    this.source = input.source;
    this.code = input.code ?? null;
    this.retryAfter = input.retryAfter ?? null;
    this.retryable = input.retryable ?? defaultRetryable(input.status);
    this.details = input.details ?? null;
    this.reason = text(this.details?.reason);
  }
}

/** 400 or 422: the request is malformed or names something the room does not allow. */
export class RoomsBadRequestError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsBadRequestError";
  }
}

/** 401: no credential, or one the API does not accept (`unauthenticated`, `api_key_invalid`). */
export class RoomsAuthenticationError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsAuthenticationError";
  }
}

/**
 * `insufficient_credits`: the paying key cannot cover the room. `creditsRequired` and
 * `creditsAvailable` are null when the answer omits them; `reason` is `pool_exhausted`,
 * `key_cap_exhausted` or `key_budget_blocked` when given.
 */
export class RoomsInsufficientCreditsError extends RoomsError {
  readonly creditsRequired: number | null;
  readonly creditsAvailable: number | null;

  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsInsufficientCreditsError";
    this.creditsRequired = finiteNumber(this.details?.credits_required);
    this.creditsAvailable = finiteNumber(this.details?.credits_available);
  }
}

/**
 * 403: the key or the member may not do this (`permission_denied`, `permission_required` with
 * `permission`, `organization_blocked`). `requiredPermissions` lists the key permissions it
 * lacks for the refused route (the Rooms API's `required_permissions`, or `[permission]`).
 */
export class RoomsPermissionDeniedError extends RoomsError {
  readonly permission: string | null;
  readonly requiredPermissions: string[];
  /** The app-token scope the refused route needs (`app_token_scope_denied`), or `null`. */
  readonly requiredScope: string | null;

  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsPermissionDeniedError";
    this.permission = text(this.details?.permission);
    const required = this.details?.required_permissions;
    const listed = Array.isArray(required) ? required.map(text).filter((value): value is string => value !== null) : [];
    this.requiredPermissions = listed.length ? listed : this.permission ? [this.permission] : [];
    this.requiredScope = text(this.details?.required_scope);
  }
}

/** 404: no such room, channel, member, invitation, grant or webhook (`not_found`, `room_not_found`). */
export class RoomsNotFoundError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsNotFoundError";
  }
}

/**
 * 409: the room changed or refuses the change: `conflict`, `stale_authorization_epoch`,
 * `stale_channel_revision`, `idempotency_conflict`, `replayed` (an invitation no longer usable),
 * `key_unavailable`, `delivery_unconfirmed`, `room_workload_failed`, …
 */
export class RoomsConflictError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsConflictError";
  }
}

/** 410: the invitation or the publication expired (`expired`, `room_workload_expired`). */
export class RoomsExpiredError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsExpiredError";
  }
}

/** 429: a quota or a verification budget is exhausted (`resource_exhausted`); see `retryAfter`. */
export class RoomsRateLimitError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsRateLimitError";
  }
}

/**
 * 503 or 504: the service cannot answer now (`unavailable`, `CREDIT_UNAVAILABLE`,
 * `channel_rekeying`, `channel_setup_timeout`, `daemon_stopping`, …). Usually retryable.
 */
export class RoomsUnavailableError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsUnavailableError";
  }
}

/**
 * 426 or 501: the local agent does not speak this SDK's local API version
 * (`protocol_incompatible`, `btr_protocol_incompatible`) or runs without Room control
 * (`btr_capability_unavailable`). Upgrade or enroll the agent.
 */
export class RoomsUnsupportedError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsUnsupportedError";
  }
}

/** 500 or another server failure. */
export class RoomsServerError extends RoomsError {
  constructor(input: RoomsErrorInput) {
    super(input);
    this.name = "RoomsServerError";
  }
}

/**
 * The local Beam agent could not be reached: nothing listens on its socket (it is not installed,
 * not running, or not this user's) or on its app listener. `socketPath` is the socket path, or
 * the app listener's origin.
 */
export class LocalAgentUnavailableError extends Error {
  readonly socketPath: string;

  constructor(socketPath: string, cause?: unknown) {
    super(`The local Beam agent is not reachable on ${socketPath}: is it installed and running for this user?`, { cause });
    this.name = "LocalAgentUnavailableError";
    this.socketPath = socketPath;
  }
}

/**
 * The agent does not list the capability an operation needs in `GET /v1/status` (an experimental
 * feature it does not serve, or not in its current state: not enrolled, a runtime not started).
 * Nothing was sent. `capability` names it, also in `details.capability`.
 */
export class RoomsCapabilityUnavailableError extends RoomsUnsupportedError {
  readonly capability: string;

  constructor(capability: string, operation: string) {
    super({
      status: 0,
      source: "agent",
      code: "capability_unavailable",
      retryable: false,
      message: `The local Beam agent does not serve ${operation}: its status does not list the capability ${capability}. Update or enroll the agent, or start the runtime it needs.`,
      details: { capability, operation }
    });
    this.name = "RoomsCapabilityUnavailableError";
    this.capability = capability;
  }
}

/**
 * The agent ended an event stream and said so: it fell too far behind (`code` `lagging`) or could
 * not replay its store (`replay_failed`). Open the stream again with `since: resumeSince` and drop
 * the events already handled by `event_id`; without `resumeSince`, nothing was written or lost.
 */
export class RoomsStreamEndedError extends RoomsError {
  /** Where to resume: an event ID, or an RFC 3339 time from which nothing is lost. */
  readonly resumeSince: string | null;

  constructor(record: Record<string, unknown>) {
    const reason = typeof record.reason === "string" && record.reason ? record.reason : "stream_ended";
    const resumeSince = typeof record.resume_since === "string" && record.resume_since ? record.resume_since : null;
    super({
      status: 200,
      source: "agent",
      code: reason,
      retryable: true,
      message: `The local Beam agent ended the event stream (${reason})${resumeSince ? `; resume with since=${resumeSince}` : ""}.`,
      details: record
    });
    this.name = "RoomsStreamEndedError";
    this.resumeSince = resumeSince;
  }
}

type RoomsErrorClass = new (input: RoomsErrorInput) => RoomsError;

const ERRORS_BY_CODE: Record<string, RoomsErrorClass> = {
  invalid_argument: RoomsBadRequestError,
  invalid_request: RoomsBadRequestError,
  unauthenticated: RoomsAuthenticationError,
  api_key_invalid: RoomsAuthenticationError,
  API_KEY_REQUIRED: RoomsAuthenticationError,
  insufficient_credits: RoomsInsufficientCreditsError,
  permission_denied: RoomsPermissionDeniedError,
  permission_required: RoomsPermissionDeniedError,
  organization_blocked: RoomsPermissionDeniedError,
  billing_account_not_linked: RoomsPermissionDeniedError,
  not_found: RoomsNotFoundError,
  room_not_found: RoomsNotFoundError,
  conflict: RoomsConflictError,
  stale_authorization_epoch: RoomsConflictError,
  stale_channel_revision: RoomsConflictError,
  idempotency_conflict: RoomsConflictError,
  replayed: RoomsConflictError,
  expired: RoomsExpiredError,
  resource_exhausted: RoomsRateLimitError,
  unavailable: RoomsUnavailableError,
  CREDIT_UNAVAILABLE: RoomsUnavailableError,
  protocol_incompatible: RoomsUnsupportedError,
  bundle_version_incompatible: RoomsUnsupportedError,
  btr_protocol_incompatible: RoomsUnsupportedError,
  btr_capability_unavailable: RoomsUnsupportedError,
  btr_persistence_protocol_incompatible: RoomsUnsupportedError,
  message_idempotency_conflict: RoomsConflictError,
  internal: RoomsServerError
};

const ERRORS_BY_STATUS: Record<number, RoomsErrorClass> = {
  400: RoomsBadRequestError,
  401: RoomsAuthenticationError,
  402: RoomsInsufficientCreditsError,
  403: RoomsPermissionDeniedError,
  404: RoomsNotFoundError,
  409: RoomsConflictError,
  410: RoomsExpiredError,
  413: RoomsBadRequestError,
  422: RoomsBadRequestError,
  426: RoomsUnsupportedError,
  429: RoomsRateLimitError,
  501: RoomsUnsupportedError,
  503: RoomsUnavailableError,
  504: RoomsUnavailableError
};

/**
 * Builds the error for an error answer of either Rooms API. The coordinator answers a flat
 * `{"error": "<message>", "code": "<code>", …}`; the local agent answers
 * `{"error": {"code", "message", "retryable", "details"}}`. The class follows the code, then the
 * status.
 */
export function roomsError(
  status: number,
  raw: string,
  source: RoomsErrorSource,
  retryAfter: number | null = null
): RoomsError {
  const payload = jsonObject(raw);
  const nested = record(payload?.error);
  let code: string | null;
  let message: string | null;
  let retryable: boolean | undefined;
  let details: Record<string, unknown> | null;
  if (nested) {
    code = text(nested.code);
    message = text(nested.message);
    retryable = typeof nested.retryable === "boolean" ? nested.retryable : undefined;
    details = record(nested.details);
  } else {
    code = text(payload?.code);
    message = text(payload?.error);
    retryable = typeof payload?.retryable === "boolean" ? payload.retryable : undefined;
    const rest = payload ? Object.fromEntries(Object.entries(payload).filter(([key]) => key !== "error" && key !== "code")) : {};
    details = Object.keys(rest).length ? rest : null;
  }
  if (retryAfter === null) {
    const seconds = finiteNumber(details?.retry_after_seconds);
    if (seconds !== null && seconds >= 0) retryAfter = seconds;
  }
  // The agent answers every route it serves with a JSON error; a bare 404 or 405 comes from its
  // router: an agent too old to serve the route (or method) at all.
  const unserved = source === "agent" && (status === 404 || status === 405) && !payload;
  const ErrorClass = (code ? ERRORS_BY_CODE[code] : undefined)
    ?? (unserved ? RoomsUnsupportedError : undefined)
    ?? ERRORS_BY_STATUS[status]
    ?? (status >= 500 ? RoomsServerError : RoomsError);
  return new ErrorClass({
    status,
    source,
    message: message ?? code ?? (unserved ? "The local Beam agent does not serve this route; update the agent." : `HTTP ${status}`),
    code,
    retryable,
    retryAfter,
    details,
    body: raw
  });
}

/** The seconds of a `Retry-After` header: delay seconds, or an HTTP date (seconds from now, at least 0). */
export function retryAfterSeconds(value: string | null | undefined, now = Date.now()): number | null {
  if (value === null || value === undefined || !value.trim()) return null;
  const text = value.trim();
  if (/^\d+(?:\.\d+)?$/.test(text)) return Number(text);
  if (!/[a-z]/i.test(text)) return null;
  const at = Date.parse(text);
  return Number.isFinite(at) ? Math.max(0, Math.ceil((at - now) / 1000)) : null;
}

function defaultRetryable(status: number): boolean {
  return status === 429 || status === 503 || status === 504;
}

export function jsonObject(raw: string): Record<string, unknown> | null {
  try {
    return record(JSON.parse(raw));
  } catch {
    return null;
  }
}

export function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

function text(value: unknown): string | null {
  return typeof value === "string" && value ? value : null;
}

function finiteNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}
