/** Errors of the media server SDK. */

import type { MediaStreamKey } from "./api.js";

/** A failed Media API or directory call: the media error body of docs/media-delivery.md 9.2. */
export class MediaApiError extends Error {
  /** HTTP status, or 0 when the request never got a response. */
  readonly status: number;
  /** The `error` code of the body (`invalid_request`, `not_found`, `token_expired`, …). */
  readonly code: string;
  readonly detail: string | null;
  /** `retry_after_ms` of 429 and 503 bodies, else the `Retry-After` header, else null. */
  readonly retryAfterMs: number | null;
  /** Set on `402 insufficient_credits`. */
  readonly creditsRequired: number | null;
  readonly creditsAvailable: number | null;
  /**
   * Set on `400 unknown_field` (section 9.2): the first request key the route does not define, as a
   * dotted path (`client.foo`, `rtt_hints.0.x`).
   */
  readonly field: string | null;

  constructor(
    status: number,
    code: string,
    detail: string | null,
    extra: {
      retryAfterMs?: number | null;
      creditsRequired?: number | null;
      creditsAvailable?: number | null;
      field?: string | null;
    } = {},
  ) {
    super(detail ? `${code}: ${detail}` : code);
    this.name = "MediaApiError";
    this.status = status;
    this.code = code;
    this.detail = detail;
    this.retryAfterMs = extra.retryAfterMs ?? null;
    this.creditsRequired = extra.creditsRequired ?? null;
    this.creditsAvailable = extra.creditsAvailable ?? null;
    this.field = extra.field ?? null;
  }
}

/**
 * Why a stream key's ingest cannot become ready by waiting (spec 9.4): `revoked` (the key is revoked or rotated
 * away), `session_ended` (a session key's session ended), `no_session` (a channel key's channel has no open
 * session: publish over its WHIP URL, call `openChannelSession`, or set `ingest_standby`).
 */
export type MediaIngestInactiveReason = "revoked" | "session_ended" | "no_session";

/**
 * Ends `waitForIngestReady` / `waitForChannelIngestReady` at once, as an outcome distinct from a timeout
 * (`ingest_not_ready`): Core answered `ready: false` with `retry_after_ms: null`, so waiting does not help.
 * Code `ingest_inactive`, status 409.
 */
export class MediaIngestInactiveError extends MediaApiError {
  readonly reason: MediaIngestInactiveReason;
  /** The stream key as Core last listed it. */
  readonly streamKey: MediaStreamKey;

  constructor(streamKey: MediaStreamKey) {
    let reason: MediaIngestInactiveReason = "session_ended";
    let detail = `Stream key ${streamKey.id} cannot become ready: its session has ended.`;
    if (streamKey.status === "revoked") {
      reason = "revoked";
      detail = `Stream key ${streamKey.id} is revoked.`;
    } else if (streamKey.channel_id !== undefined) {
      reason = "no_session";
      detail = `Channel ${streamKey.channel_id} has no open session: publish over its WHIP URL, open one (openChannelSession) or set ingest_standby.`;
    }
    super(409, "ingest_inactive", detail);
    this.name = "MediaIngestInactiveError";
    this.reason = reason;
    this.streamKey = streamKey;
  }
}

/** Why a webhook delivery was refused. */
export type MediaWebhookErrorCode = "headers" | "secret" | "timestamp" | "signature" | "body";

export class MediaWebhookError extends Error {
  readonly code: MediaWebhookErrorCode;

  constructor(code: MediaWebhookErrorCode, detail?: string) {
    super(detail ? `webhook ${code}: ${detail}` : `webhook ${code}`);
    this.name = "MediaWebhookError";
    this.code = code;
  }
}

/** A key document could not be issued (bad master secret, counter space of a session used up). */
export class MediaKeyError extends Error {
  readonly code: "master_secret" | "counter_exhausted" | "epoch" | "invalid_document";

  constructor(code: MediaKeyError["code"], detail: string) {
    super(`${code}: ${detail}`);
    this.name = "MediaKeyError";
    this.code = code;
  }
}
