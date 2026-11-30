/**
 * Request deadlines and re-join pacing of the player.
 *
 * - hls.js hands every loader a load policy whose numbers are not always
 *   finite (the multivariant playlist's `maxTimeToFirstByteMs` is `Infinity`):
 *   `setTimeout` with `Infinity` or `NaN` fires at once, so every number is
 *   checked before it becomes a timer.
 * - An LL-HLS blocking playlist reload (`_HLS_msn`, `_HLS_part`) is held at the
 *   edge until the part it asks for exists, for at most 3 × the target duration
 *   (docs/media-delivery.md section 12). Its deadline is that hold limit plus a
 *   margin, not a time-to-first-byte deadline: a held request is not a slow edge.
 * - Re-joins go to the directory, which is rate-limited per token nonce and per
 *   client address (section 8.1): failure-driven re-joins back off
 *   exponentially, with jitter, and honour the directory's `retry_after_ms`.
 */

/** Largest delay `setTimeout` keeps (a longer one fires at once). */
const MAX_TIMER_MS = 2_147_483_647;
/** Deadline when hls.js gives none at all. */
const DEFAULT_TTFB_MS = 10_000;
/** What a request keeps to read its body after the headers arrived, at least. */
const MIN_BODY_MS = 5_000;
/** Holds last at most this many target durations (section 12). */
const HOLD_TARGET_DURATIONS = 3;
/**
 * Beyond the hold limit: the edge's own upstream request waits this long past
 * its parent's hold (a shield in between), and the answer has to travel.
 */
export const HOLD_MARGIN_MS = 10_000;
/** Target duration assumed before a rendition's playlist was seen: the largest an encoded ladder uses. */
const UNKNOWN_TARGET_DURATION_S = 15;
/** Largest target duration a valid session can have (source ladder, 10 s segments, 10 s GOP). */
const MAX_TARGET_DURATION_S = 30;

const TARGET_DURATION = /^#EXT-X-TARGETDURATION:\s*(\d+(?:\.\d+)?)\s*$/m;
const BLOCKING_PARAMETERS = ["_HLS_msn", "_HLS_part"] as const;

/** `value` as a usable timer delay, or undefined when it is not a positive finite number. */
export function finiteMs(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? Math.min(value, MAX_TIMER_MS) : undefined;
}

/** Whether `url` is an LL-HLS blocking request (it names a media sequence number or part to wait for). */
export function isBlockingRequest(url: string): boolean {
  try {
    const params = new URL(url).searchParams;
    return BLOCKING_PARAMETERS.some((name) => params.has(name));
  } catch {
    return false;
  }
}

/** The target duration a media playlist declares, in seconds (null when it declares none). */
export function targetDurationOf(playlist: string): number | null {
  const match = TARGET_DURATION.exec(playlist);
  const value = match?.[1] === undefined ? Number.NaN : Number(match[1]);
  return Number.isFinite(value) && value > 0 ? Math.min(value, MAX_TARGET_DURATION_S) : null;
}

/**
 * The hold limit of blocking requests per rendition, learned from the media
 * playlists the player loaded (`EXT-X-TARGETDURATION` is constant for a
 * session and the same for every rendition, section 12).
 */
export class HoldLimits {
  readonly #targets = new Map<string, number>();
  #latest: number | undefined;

  /** Records the target duration of `rendition` from its media playlist. */
  note(rendition: string, playlist: string): void {
    const target = targetDurationOf(playlist);
    if (target === null) return;
    this.#targets.set(rendition, target);
    this.#latest = target;
  }

  /** The longest an edge may hold a blocking request for `rendition`, in milliseconds. */
  holdMs(rendition: string | null): number {
    const target =
      (rendition === null ? undefined : this.#targets.get(rendition)) ?? this.#latest ?? UNKNOWN_TARGET_DURATION_S;
    return HOLD_TARGET_DURATIONS * target * 1000;
  }

  /** Deadline of a blocking request for `rendition`: its hold limit plus the margin. */
  blockingTimeoutMs(rendition: string | null): number {
    return this.holdMs(rendition) + HOLD_MARGIN_MS;
  }
}

export interface LoadPolicyInput {
  loadPolicy?: { maxTimeToFirstByteMs?: number; maxLoadTimeMs?: number };
  timeout?: number;
}

export interface RequestDeadlines {
  /** Until the response headers. */
  ttfbMs: number;
  /** Until the whole body, counted from the start of the request. */
  totalMs: number;
}

/**
 * The deadlines of one request from hls.js's load policy (non-finite numbers
 * ignored, as hls.js's own loaders do), stretched to the hold limit for a
 * blocking request.
 */
export function requestDeadlines(config: LoadPolicyInput, blockingTimeoutMs?: number): RequestDeadlines {
  const policy = config.loadPolicy;
  const loadMs = finiteMs(policy?.maxLoadTimeMs) ?? finiteMs(config.timeout);
  let ttfbMs = finiteMs(policy?.maxTimeToFirstByteMs) ?? loadMs ?? DEFAULT_TTFB_MS;
  let totalMs = Math.max(ttfbMs, loadMs ?? ttfbMs * 2);
  const hold = finiteMs(blockingTimeoutMs);
  if (hold !== undefined) {
    // One deadline for a blocking request everywhere (playlists, manifests, mobile): hold limit + margin.
    ttfbMs = Math.max(ttfbMs, hold);
    totalMs = Math.max(totalMs, ttfbMs);
  }
  return { ttfbMs: Math.min(ttfbMs, MAX_TIMER_MS), totalMs: Math.min(totalMs, MAX_TIMER_MS) };
}

/** Time left to read the body once the headers arrived `elapsedMs` after the start. */
export function bodyDeadlineMs(deadlines: RequestDeadlines, elapsedMs: number): number {
  const left = deadlines.totalMs - (Number.isFinite(elapsedMs) ? Math.max(0, elapsedMs) : 0);
  return Math.min(MAX_TIMER_MS, Math.max(MIN_BODY_MS, left));
}

/** `ms` spread by ±`ratio` at random, so viewers that failed together do not come back together. */
export function withJitter(ms: number, ratio = 0.25, random: () => number = Math.random): number {
  const spread = ms * ratio;
  return Math.max(0, Math.round(ms - spread + random() * 2 * spread));
}

export interface RejoinPacingOptions {
  /** Least time between two re-joins, whatever their reason. */
  minIntervalMs?: number;
  /** First back-off after a failure-driven re-join. */
  baseMs?: number;
  /** Longest back-off. */
  maxMs?: number;
  /** Healthy playback for this long since the last failure-driven re-join forgives the failures. */
  healthyAfterMs?: number;
  now?: () => number;
  random?: () => number;
}

/**
 * When the next directory re-join may go out. The directory admits a few
 * dozen joins per token nonce per minute (section 8.1, `rate_limited`): a
 * player that keeps failing slows down (2 s, 4 s, 8 s … 30 s, ±25 %), a
 * `retry_after_ms` from the directory is a floor, and playback that has been
 * healthy for a while resets the back-off.
 */
export class RejoinPacing {
  readonly #minIntervalMs: number;
  readonly #baseMs: number;
  readonly #maxMs: number;
  readonly #healthyAfterMs: number;
  readonly #now: () => number;
  readonly #random: () => number;
  #last = Number.NEGATIVE_INFINITY;
  #lastFailure = Number.NEGATIVE_INFINITY;
  #failures = 0;
  #notBefore = 0;

  constructor(options: RejoinPacingOptions = {}) {
    this.#minIntervalMs = options.minIntervalMs ?? 2_000;
    this.#baseMs = options.baseMs ?? 2_000;
    this.#maxMs = options.maxMs ?? 30_000;
    this.#healthyAfterMs = options.healthyAfterMs ?? 30_000;
    this.#now = options.now ?? Date.now;
    this.#random = options.random ?? Math.random;
  }

  /** Consecutive failure-driven re-joins not yet forgiven. */
  get failures(): number {
    return this.#failures;
  }

  /** How long to wait before the next re-join (`failure`: caused by a failed request, not the join's expiry). */
  delayMs(failure: boolean): number {
    const now = this.#now();
    let interval = this.#minIntervalMs;
    if (failure && this.#failures > 0) {
      interval = Math.max(
        interval,
        withJitter(Math.min(this.#maxMs, this.#baseMs * 2 ** (this.#failures - 1)), 0.25, this.#random),
      );
    }
    const wait = Math.max(this.#notBefore - now, this.#last + interval - now, 0);
    return Number.isFinite(wait) ? Math.min(wait, MAX_TIMER_MS) : 0;
  }

  /** A re-join is going out now. */
  started(failure: boolean): void {
    const now = this.#now();
    this.#last = now;
    if (failure) {
      this.#failures += 1;
      this.#lastFailure = now;
    }
  }

  /** The re-join is over (its directory retries included): the spacing counts from here. */
  finished(): void {
    this.#last = Math.max(this.#last, this.#now());
  }

  /** The directory asked to wait (`retry_after_ms` of `rate_limited`, `topology_pending`, `no_capacity`). */
  retryAfter(ms: number | undefined): void {
    const wait = finiteMs(ms);
    // Never earlier than asked, and spread over the next fifth so a crowd does not come back at once.
    if (wait !== undefined)
      this.#notBefore = Math.max(this.#notBefore, this.#now() + wait + this.#random() * wait * 0.2);
  }

  /** Media arrived: after a healthy stretch, failures are forgiven. */
  healthy(): void {
    if (this.#failures > 0 && this.#now() - this.#lastFailure >= this.#healthyAfterMs) this.#failures = 0;
  }
}
