/**
 * Retries for a new WHIP resource (docs/media-delivery.md sections 8.2, 8.5, 9.4). A publisher that starts
 * right after its session was created can meet a node whose host is not reachable yet (no DNS record or no
 * certificate: a network error) or a node that is still starting (`503`); both clear within seconds.
 */

import { BeamMediaError, isMediaError } from "../errors.js";
import { joinRetryDelayMs } from "../directory.js";
import { sleep } from "../http.js";

/** How long a new WHIP resource keeps retrying unreachable or starting nodes before it fails. */
export const PUBLISH_RETRY_MS = 60_000;

/**
 * A publish failure worth another try: the network (DNS, TLS, refused connection), a node starting, full or
 * draining, a gateway error (5xx). Codes in `fatal` (token, session, codec) never are.
 */
export function retryablePublishError(error: unknown, fatal: ReadonlySet<string>): boolean {
  if (!isMediaError(error) || fatal.has(error.mediaCode)) return false;
  return error.retryable || (error.status !== undefined && error.status >= 500);
}

export interface PublishRetryOptions {
  fatal: ReadonlySet<string>;
  signal: AbortSignal;
  /** Stops retrying (the session closed). */
  closed: () => boolean;
  onRetry?: (attempt: number, waitMs: number, error: unknown) => void;
  retryMs?: number;
  now?: () => number;
  random?: () => number;
}

/**
 * Runs `connect(attempt)` until it succeeds, retrying retryable failures with the directory's backoff (the
 * server's `retry_after_ms` is a floor) until `retryMs` has passed; then the last error is thrown.
 */
export async function withPublishRetry<T>(
  connect: (attempt: number) => Promise<T>,
  options: PublishRetryOptions,
): Promise<T> {
  const now = options.now ?? Date.now;
  const deadline = now() + (options.retryMs ?? PUBLISH_RETRY_MS);
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await connect(attempt);
    } catch (error) {
      if (options.closed() || !retryablePublishError(error, options.fatal) || now() >= deadline) throw error;
      const retryAfterMs = isMediaError(error) ? error.retryAfterMs : undefined;
      const wait = Math.min(joinRetryDelayMs(attempt, retryAfterMs, options.random), Math.max(0, deadline - now()));
      options.onRetry?.(attempt, wait, error);
      await sleep(wait, options.signal);
    }
  }
}

/**
 * The error of a join that lists no publish endpoint. A token that may publish waits: its origin is starting or
 * its host is not ready yet (an older directory could answer 200 with an empty `rtc.publish` while
 * relays served subscribers), so the publish retries. A token without the publish role never gets one.
 */
export function noPublishEndpointError(canPublish: boolean): BeamMediaError {
  return canPublish
    ? new BeamMediaError("topology_pending", "The session's origin is not reachable yet.", {
        status: 503,
        retryable: true,
      })
    : new BeamMediaError("token_role_forbidden", "The session gave this token no publish endpoint.");
}
