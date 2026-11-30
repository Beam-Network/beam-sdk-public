/**
 * QoE beacons `beam-media-qoe/v1` (docs/media-delivery.md section 9.7).
 *
 * One beacon per `beacon.interval_ms` of the join response, never more than one
 * per 5 s. Beacons are one of the three metering sources Core cross-checks, so
 * they report what the viewer actually received, period by period.
 */

import type { Logger } from "../core/logger/index.js";
import { QOE_SCHEMA, qoeBeaconSchema } from "./contracts/wire.js";
import { bearer, mediaFetch } from "./http.js";
import type { MediaTokenSource } from "./token.js";
import { CLIENT_INFO } from "./version.js";

/** What a transport measured over one period. Counters are deltas for the period. */
export interface BeaconSample {
  node_id: string;
  transport: "rtc" | "hls";
  bytes_received: number;
  media_ms: number;
  stalls: number;
  stall_ms: number;
  rtt_ms: number | null;
  jitter_ms: number | null;
  packet_loss_ppm: number | null;
  latency_ms: number | null;
  frames_decoded: number | null;
  frames_dropped: number | null;
  bitrate_bps: number | null;
  rendition_id: string | null;
  edge_switches: number;
}

export interface BeaconTarget {
  url: string;
  interval_ms: number;
  session_id: string;
}

const MIN_INTERVAL_MS = 5_000;
const MAX_ERROR_CODES = 16;

function count(value: number): number {
  return Number.isFinite(value) && value > 0 ? Math.round(value) : 0;
}

function nullableCount(value: number | null): number | null {
  return value === null ? null : count(value);
}

export class BeaconReporter {
  readonly #fetch: typeof fetch;
  readonly #logger: Logger;
  readonly #tokens: MediaTokenSource;
  readonly #sample: () => Promise<BeaconSample | null>;
  #target: BeaconTarget | undefined;
  #timer: ReturnType<typeof setInterval> | undefined;
  #periodStart = Date.now();
  #lastSent = 0;
  #errors = new Map<string, number>();
  #sending = false;

  constructor(deps: {
    fetch: typeof fetch;
    logger: Logger;
    tokens: MediaTokenSource;
    sample: () => Promise<BeaconSample | null>;
  }) {
    this.#fetch = deps.fetch;
    this.#logger = deps.logger.child("beacons");
    this.#tokens = deps.tokens;
    this.#sample = deps.sample;
  }

  /** Starts (or retargets, after a re-join) the periodic beacon. */
  start(target: BeaconTarget): void {
    const changed = this.#target?.url !== target.url || this.#target?.interval_ms !== target.interval_ms;
    this.#target = target;
    if (this.#timer !== undefined && !changed) return;
    if (this.#timer !== undefined) clearInterval(this.#timer);
    this.#periodStart = Date.now();
    this.#timer = setInterval(() => void this.flush(), Math.max(MIN_INTERVAL_MS, target.interval_ms));
  }

  /** Counts an error code for the next beacon (`segment_hash_mismatch`, `ice_failed`, …). */
  countError(code: string, times = 1): void {
    if (!/^[a-z][a-z0-9_]{0,63}$/.test(code)) return;
    if (!this.#errors.has(code) && this.#errors.size >= MAX_ERROR_CODES) return;
    this.#errors.set(code, (this.#errors.get(code) ?? 0) + times);
  }

  /** Sends the current period now (used on leave, and right before a fatal error). */
  async flush(precomputed?: BeaconSample | null): Promise<void> {
    const target = this.#target;
    if (!target || this.#sending) return;
    const now = Date.now();
    if (now - this.#lastSent < MIN_INTERVAL_MS) return;
    this.#sending = true;
    try {
      const sample = precomputed !== undefined ? precomputed : await this.#sample();
      if (!sample) return;
      // A beacon needs a token verifiers still accept; never ask the backend for one just to report.
      if (!this.#tokens.usable()) return;
      const token = this.#tokens.current?.token;
      if (!token) return;
      const errors = [...this.#errors].map(([code, n]) => ({ code, count: Math.max(1, Math.round(n)) }));
      const body = {
        schema_version: QOE_SCHEMA,
        session_id: target.session_id,
        node_id: sample.node_id,
        transport: sample.transport,
        period_start_ms: this.#periodStart,
        period_end_ms: Math.max(this.#periodStart, now),
        bytes_received: count(sample.bytes_received),
        media_ms: count(sample.media_ms),
        stalls: count(sample.stalls),
        stall_ms: count(sample.stall_ms),
        rtt_ms: nullableCount(sample.rtt_ms),
        jitter_ms: nullableCount(sample.jitter_ms),
        packet_loss_ppm: sample.packet_loss_ppm === null ? null : Math.min(1_000_000, count(sample.packet_loss_ppm)),
        latency_ms: nullableCount(sample.latency_ms),
        frames_decoded: nullableCount(sample.frames_decoded),
        frames_dropped: nullableCount(sample.frames_dropped),
        bitrate_bps: nullableCount(sample.bitrate_bps),
        rendition_id: sample.rendition_id,
        edge_switches: count(sample.edge_switches),
        errors,
        client: CLIENT_INFO,
      };
      const parsed = qoeBeaconSchema.safeParse(body);
      if (!parsed.success) {
        this.#logger.debug("beacon skipped: does not match beam-media-qoe/v1", {
          issues: parsed.error.issues.slice(0, 3),
        });
        return;
      }
      this.#periodStart = now;
      this.#lastSent = now;
      this.#errors = new Map();
      const response = await mediaFetch(this.#fetch, target.url, {
        method: "POST",
        headers: bearer(token, { "Content-Type": "application/json" }),
        body: JSON.stringify(parsed.data),
        keepalive: true,
        timeoutMs: 10_000,
      });
      if (!response.ok) this.#logger.debug("beacon refused", { status: response.status });
    } catch (error) {
      this.#logger.debug("beacon failed", error);
    } finally {
      this.#sending = false;
    }
  }

  stop(): void {
    if (this.#timer !== undefined) clearInterval(this.#timer);
    this.#timer = undefined;
    this.#target = undefined;
  }
}
