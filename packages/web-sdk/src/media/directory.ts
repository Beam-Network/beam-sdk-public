/**
 * The edge directory: `POST {directoryUrl}/v1/media/join` (docs/media-delivery.md
 * sections 8.1-8.3).
 *
 * Stateless on the server side; the client keeps two things between joins: the
 * nodes that just failed for it (`exclude_node_ids`) and the RTT it measured per
 * region (`rtt_hints`), so the next ranking is better than geo-IP alone.
 */

import type { Logger } from "../core/logger/index.js";
import { JOIN_SCHEMA, joinResponseSchema } from "./contracts/wire.js";
import type { JoinResponse } from "./contracts/wire.js";
import { BROAD_REGIONS } from "./contracts/token.js";
import type { BroadRegion } from "./contracts/token.js";
import { BeamMediaError, isMediaError } from "./errors.js";
import { bearer, expectOk, mediaFetch, sleep } from "./http.js";
import type { ReceiptIdentity } from "./receipts.js";
import type { MediaTokenSource, TokenRequestReason } from "./token.js";
import { CLIENT_INFO } from "./version.js";

export type { JoinResponse };
export type JoinTransport = "rtc" | "hls" | "record" | "auto";
/** One ranked endpoint of a join response (`rtc.publish`, `rtc.subscribe`, `hls.edges`). */
export type JoinEndpoint = NonNullable<JoinResponse["rtc"]>["subscribe"][number];

const NODE_ID = /^[a-z0-9][a-z0-9-]{0,62}$/;
const MAX_EXCLUDED = 32;
const MAX_HINTS = 16;
/**
 * Client-side join budget per directory and token nonce, shared by every
 * player, call and stage of this JS context: the directory refuses more than
 * `BEAM_MEDIA_DIRECTORY_RATE_TOKEN` (30 by default) joins per nonce per minute
 * (section 8.1), so several players on one token stay below it together.
 */
const JOIN_BUDGET = 20;
const JOIN_BUDGET_WINDOW_MS = 60_000;
const joinsSent = new Map<string, number[]>();
/** Directories from before S68, which refuse `receipt_key`: not sent to them again by this JS context (section 8.1). */
const receiptKeyRefused = new Set<string>();

/** How long until a join to `key` fits the budget (0: now). */
function joinBudgetWaitMs(key: string, now: number): number {
  const sent = joinsSent.get(key);
  if (!sent) return 0;
  while (sent.length > 0 && (sent[0] ?? 0) <= now - JOIN_BUDGET_WINDOW_MS) sent.shift();
  if (sent.length === 0) {
    joinsSent.delete(key);
    return 0;
  }
  return sent.length < JOIN_BUDGET ? 0 : (sent[0] ?? now) + JOIN_BUDGET_WINDOW_MS - now;
}

function spendJoin(key: string, now: number): void {
  if (joinsSent.size > 256) {
    for (const [other, sent] of joinsSent) {
      if ((sent.at(-1) ?? 0) <= now - JOIN_BUDGET_WINDOW_MS) joinsSent.delete(other);
    }
  }
  const sent = joinsSent.get(key) ?? [];
  sent.push(now);
  joinsSent.set(key, sent);
}

/** Codes the directory answers while the session's nodes are being placed or grown. */
const WAIT_CODES = new Set(["topology_pending", "no_capacity", "rate_limited"]);

/**
 * How long to wait before join attempt `attempt + 1` after a wait code: the
 * directory's `retry_after_ms` is a floor, never shortened; the delay doubles
 * from 500 ms up to 10 s so a client waiting out `topology_pending` (whose
 * `retry_after_ms` is short) does not spend the per-token join budget and turn
 * it into `rate_limited`; up to 20 % jitter spreads viewers that started together.
 */
export function joinRetryDelayMs(
  attempt: number,
  retryAfterMs: number | undefined,
  random: () => number = Math.random,
): number {
  const backoff = Math.min(10_000, 500 * 2 ** Math.min(Math.max(0, attempt), 5));
  const floor =
    typeof retryAfterMs === "number" && Number.isFinite(retryAfterMs) && retryAfterMs > 0 ? retryAfterMs : 0;
  const base = Math.max(backoff, floor);
  return Math.round(base + random() * base * 0.2);
}

/** Exponentially weighted RTT per broad region, fed by connection stats. */
export class RttHints {
  readonly #byRegion = new Map<BroadRegion, number>();

  record(region: string, rttMs: number): void {
    if (!(BROAD_REGIONS as readonly string[]).includes(region) || !Number.isFinite(rttMs) || rttMs < 0) return;
    const key = region as BroadRegion;
    const previous = this.#byRegion.get(key);
    const value = previous === undefined ? rttMs : previous * 0.7 + rttMs * 0.3;
    this.#byRegion.set(key, Math.min(60_000, value));
  }

  toRequest(): { region: BroadRegion; rtt_ms: number }[] {
    return [...this.#byRegion].slice(0, MAX_HINTS).map(([region, rtt]) => ({ region, rtt_ms: Math.round(rtt) }));
  }
}

export interface DirectoryOptions {
  /** Base URL of the media directory (`BEAM_MEDIA_DIRECTORY_URL` of the deployment). */
  directoryUrl: string;
  fetch: typeof fetch;
  logger: Logger;
  /** Longest the SDK keeps retrying `topology_pending`, `no_capacity` and `rate_limited`. Default 30 s. */
  maxWaitMs?: number;
  /** The receipt key joins carry (S68); none: the client joins without one. */
  receipts?: ReceiptIdentity;
}

export interface JoinRequestOptions {
  transport: JoinTransport;
  excludeNodeIds?: Iterable<string>;
  /**
   * The `topology_epoch` of the join whose endpoints failed (S56): the directory ignores
   * `excludeNodeIds` once the session's epoch is greater (the node may be re-placed under its id).
   */
  excludeEpoch?: number;
  reason?: TokenRequestReason;
  signal?: AbortSignal;
  /** Longest this join keeps retrying wait codes; defaults to the directory's `maxWaitMs`. */
  maxWaitMs?: number;
}

function validEpoch(epoch: number | undefined): epoch is number {
  return typeof epoch === "number" && Number.isSafeInteger(epoch) && epoch >= 1;
}

export class Directory {
  readonly #url: string;
  readonly #fetch: typeof fetch;
  readonly #logger: Logger;
  readonly #maxWaitMs: number;
  readonly #receipts: ReceiptIdentity | undefined;
  readonly rtt = new RttHints();

  constructor(options: DirectoryOptions) {
    if (typeof options.directoryUrl !== "string" || !/^https?:\/\//.test(options.directoryUrl)) {
      throw new BeamMediaError(
        "invalid_request",
        "`directoryUrl` is required: the media directory base URL of your Beam environment.",
      );
    }
    this.#url = `${options.directoryUrl.replace(/\/+$/, "")}/v1/media/join`;
    this.#fetch = options.fetch;
    this.#logger = options.logger.child("directory");
    this.#receipts = options.receipts;
    const maxWait = options.maxWaitMs;
    this.#maxWaitMs = typeof maxWait === "number" && Number.isFinite(maxWait) && maxWait >= 0 ? maxWait : 30_000;
  }

  /**
   * Joins the session named by the token. Waits out `topology_pending` (first
   * join while nodes start), `no_capacity` (the planner grows the topology) and
   * `rate_limited`, honouring `retry_after_ms`, up to `maxWaitMs`.
   */
  async join(tokens: MediaTokenSource, options: JoinRequestOptions): Promise<JoinResponse> {
    const maxWait = options.maxWaitMs;
    const deadline =
      Date.now() +
      (typeof maxWait === "number" && Number.isFinite(maxWait) && maxWait >= 0 ? maxWait : this.#maxWaitMs);
    for (let attempt = 0; ; attempt += 1) {
      const { token, claims } = await tokens.get(options.reason ?? "join", options.signal);
      const budgetKey = `${this.#url} ${claims.nonce}`;
      const budgetWait = joinBudgetWaitMs(budgetKey, Date.now());
      if (budgetWait > 0) {
        if (Date.now() + budgetWait > deadline) {
          throw new BeamMediaError("rate_limited", "Too many directory joins with this token in the last minute.", {
            retryAfterMs: budgetWait,
          });
        }
        this.#logger.debug("join budget spent, waiting", { waitMs: budgetWait });
        await sleep(budgetWait + Math.round(Math.random() * 500), options.signal);
        attempt -= 1;
        continue;
      }
      spendJoin(budgetKey, Date.now());
      try {
        const join = await this.#joinOnce(token, options, budgetKey);
        if (join.session_id !== claims.session) {
          throw new BeamMediaError("invalid_response", "The directory answered for another session than the token's.");
        }
        return join;
      } catch (error) {
        if (!isMediaError(error) || !WAIT_CODES.has(error.mediaCode)) throw error;
        const wait = joinRetryDelayMs(attempt, error.retryAfterMs);
        if (Date.now() + wait > deadline) throw error;
        this.#logger.debug("directory asked to wait", { code: error.mediaCode, waitMs: wait });
        await sleep(wait, options.signal);
      }
    }
  }

  async #joinOnce(token: string, options: JoinRequestOptions, budgetKey: string): Promise<JoinResponse> {
    const receiptKey = receiptKeyRefused.has(this.#url) ? null : ((await this.#receipts?.publicKey()) ?? null);
    try {
      return await this.#request(token, options, receiptKey);
    } catch (error) {
      if (receiptKey === null || !isMediaError(error, "unknown_field") || error.field !== "receipt_key") throw error;
      // A directory from before S68: joins again at once without the key.
      receiptKeyRefused.add(this.#url);
      spendJoin(budgetKey, Date.now());
      return this.#request(token, options, null);
    }
  }

  async #request(token: string, options: JoinRequestOptions, receiptKey: string | null): Promise<JoinResponse> {
    const exclude = [...new Set(options.excludeNodeIds ?? [])].filter((id) => NODE_ID.test(id)).slice(-MAX_EXCLUDED);
    const hints = this.rtt.toRequest();
    const body = {
      schema_version: JOIN_SCHEMA,
      transport: options.transport,
      ...(hints.length > 0 ? { rtt_hints: hints } : {}),
      ...(exclude.length > 0 ? { exclude_node_ids: exclude } : {}),
      ...(exclude.length > 0 && validEpoch(options.excludeEpoch) ? { exclude_epoch: options.excludeEpoch } : {}),
      client: CLIENT_INFO,
      ...(receiptKey !== null ? { receipt_key: receiptKey } : {}),
    };
    const response = await expectOk(
      await mediaFetch(this.#fetch, this.#url, {
        method: "POST",
        headers: bearer(token, { "Content-Type": "application/json" }),
        body: JSON.stringify(body),
        ...(options.signal ? { signal: options.signal } : {}),
      }),
      "Directory join",
    );
    let json: unknown;
    try {
      json = await response.json();
    } catch (error) {
      throw new BeamMediaError("invalid_response", "The directory answered with something that is not JSON.", {
        cause: error,
      });
    }
    const parsed = joinResponseSchema.safeParse(json);
    if (!parsed.success) {
      this.#logger.warn("directory join response refused", { issues: parsed.error.issues.slice(0, 5) });
      throw new BeamMediaError("invalid_response", "The directory join response does not match media-join/v1.");
    }
    return parsed.data;
  }
}
