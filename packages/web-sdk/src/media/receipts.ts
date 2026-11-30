/**
 * Delivery receipts, the client's side (docs/media-delivery.md sections 8.1, 8.2 and 11.7, S68).
 *
 * A call, stage or player generates one Ed25519 key in memory and joins with its public half
 * (`receipt_key`). A directory that has a grant key answers a receipt grant, which the client gives
 * to nodes beside its token; a node that bound it names the connection to sign for, and every
 * `interval_ms` the client signs how long it was connected and the media bytes it counted. Without a
 * grant, or with a directory or a node from before S68, nothing is signed and nothing else changes.
 *
 * Receipts never hold media back: they run beside it, one at a time per connection, and a failure is
 * counted and forgotten. Keys, grants and receipts are never logged.
 */

import { b64url } from "./contracts/encoding.js";
import {
  RECEIPT_INTERVAL_MS,
  RECEIPT_MIN_INTERVAL_MS,
  RtcClientMediaTotal,
  parseReceiptGrant,
  signReceipt,
} from "./contracts/receipts.js";
import type { Receipt, ReceiptBinding, ReceiptGrant } from "./contracts/receipts.js";
import type { JoinResponse } from "./contracts/wire.js";
import { USAGE_CONNECTION_ID_PATTERN } from "./contracts/wire.js";
import { isMediaError } from "./errors.js";
import { sleep } from "./http.js";
import { readToken } from "./token.js";

/** How often the statistics are read: a stream that leaves them keeps its last reading, at most this old. */
const SAMPLE_INTERVAL_MS = 5_000;
/** Longest a receipt on leaving may hold the `DELETE` back. */
const FINAL_RECEIPT_MS = 300;

export const monotonicNow = (): number => performance.now();

/** The grant of a join response, usable with this client's key. */
export interface ReceiptGrantHandle {
  readonly value: string;
  /** The nonce of the token the grant was minted for: the only one it may be presented with. */
  readonly nonce: string;
  readonly session: string;
  readonly intervalMs: number;
}

/** What happened to this client's receipts. For tests and diagnostics only. */
export interface ReceiptCounters {
  accepted: number;
  failed: number;
}

/** The receipt key of one call, stage or player: generated once, kept across its re-joins, never stored. */
export class ReceiptIdentity {
  #pair: Promise<CryptoKeyPair | null> | undefined;
  #publicKey: string | null = null;
  readonly counters: ReceiptCounters = { accepted: 0, failed: 0 };

  /**
   * The public key to join with, or null where the runtime has no WebCrypto Ed25519 (before
   * Chrome 137, Safari 17 and Firefox 129, or an insecure context): such a client joins as an SDK from before S68.
   */
  async publicKey(): Promise<string | null> {
    this.#pair ??= generateKey();
    const pair = await this.#pair;
    if (pair && this.#publicKey === null) {
      try {
        this.#publicKey = b64url(new Uint8Array(await crypto.subtle.exportKey("raw", pair.publicKey)));
      } catch {
        this.#pair = Promise.resolve(null);
        return null;
      }
    }
    return this.#publicKey;
  }

  /** The grant of a join response made with this key; null when it offers none, or one that is not for this client. */
  grantOf(join: Pick<JoinResponse, "session_id" | "receipts">): ReceiptGrantHandle | null {
    const offered = join.receipts;
    if (!offered || this.#publicKey === null) return null;
    let grant: ReceiptGrant;
    try {
      grant = parseReceiptGrant(offered.grant);
    } catch {
      return null;
    }
    if (grant.key !== this.#publicKey || grant.session !== join.session_id) return null;
    return { value: offered.grant, nonce: grant.nonce, session: grant.session, intervalMs: offered.interval_ms };
  }

  async sign(receipt: Receipt): Promise<string> {
    const pair = await this.#pair;
    if (!pair) throw new Error("no receipt key");
    return signReceipt(receipt, pair.privateKey);
  }
}

async function generateKey(): Promise<CryptoKeyPair | null> {
  try {
    // Not extractable: the private key cannot leave this page.
    return (await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"])) as CryptoKeyPair;
  } catch {
    return null;
  }
}

/** The grant to present with `token`: only with the token it names (a renewed token needs a new join). */
export function grantForToken(grant: ReceiptGrantHandle | null, token: string): ReceiptGrantHandle | null {
  if (!grant) return null;
  try {
    return readToken(token).claims.nonce === grant.nonce ? grant : null;
  } catch {
    return null;
  }
}

/**
 * Adds up the time a connection was connected, on the monotonic clock: holes are left out, nothing is
 * ever taken off. Time in which media arrived is connected whatever the state says (11.7).
 */
export class ConnectedClock {
  #total = 0;
  #since: number | null = null;
  #first: number | null = null;
  #mark: { at: number; total: number } | null = null;

  /** Whether the connection was ever connected. */
  get started(): boolean {
    return this.#first !== null;
  }

  set(connected: boolean, now: number): void {
    if (connected === (this.#since !== null)) return;
    if (connected) this.#first ??= now;
    if (this.#since !== null) this.#total += Math.max(0, now - this.#since);
    this.#since = connected ? now : null;
  }

  /** A reading of the statistics; `arrived`: media came since the last one, so that time was connected. */
  sample(arrived: boolean, now: number): void {
    if (this.#first === null) return;
    const from = this.#mark ?? { at: this.#first, total: 0 };
    if (arrived) this.#total += Math.max(0, now - from.at - (this.#sum(now) - from.total));
    this.#mark = { at: now, total: this.#sum(now) };
  }

  totalMs(now: number): number {
    return Math.floor(this.#sum(now));
  }

  #sum(now: number): number {
    return this.#total + (this.#since === null ? 0 : Math.max(0, now - this.#since));
  }
}

export interface RtcReceiptConnection {
  pc: RTCPeerConnection;
  binding: ReceiptBinding;
  /** What the client counts: what it received on a WHEP connection, what it sent on a WHIP one. */
  direction: "inbound" | "outbound";
  intervalMs: number;
  /** Delivers a receipt; rejects with a `BeamMediaError` when the node refused it. */
  send: (receipt: string) => Promise<void>;
}

/** Reads the media streams of a statistics report as `RtcClientMediaTotal` takes them (11.7). */
export function mediaStreams(
  report: { forEach(callback: (stat: Record<string, unknown>) => void): void },
  direction: "inbound" | "outbound",
): { id: string; bytes: number; header_bytes: number; retransmitted_bytes: number; fec_bytes: number }[] {
  const streams: ReturnType<typeof mediaStreams> = [];
  const suffix = direction === "inbound" ? "Received" : "Sent";
  const count = (value: unknown): number => (typeof value === "number" && Number.isFinite(value) ? value : 0);
  report.forEach((stat) => {
    if (stat.type !== `${direction}-rtp`) return;
    const headers = stat[`headerBytes${suffix}`];
    streams.push({
      // The SSRC too: a slot's statistics may keep their id across a new stream.
      id: `${String(stat.id)} ${String(stat.ssrc)}`,
      bytes: count(stat[`bytes${suffix}`]),
      // Without header bytes, at least the fixed header of every packet (11.7).
      header_bytes: typeof headers === "number" ? count(headers) : 12 * count(stat[`packets${suffix}`]),
      retransmitted_bytes: count(stat[`retransmittedBytes${suffix}`]),
      fec_bytes: count(stat[`fecBytes${suffix}`]),
    });
  });
  return streams;
}

/**
 * The receipts of one WebRTC connection. Totals run from the connection's start, through ICE
 * restarts, renegotiations, frozen pages and throttled timers; a new connection has new ones.
 */
export class RtcReceipts {
  readonly #connection: RtcReceiptConnection;
  readonly #identity: ReceiptIdentity;
  readonly #clock = new ConnectedClock();
  readonly #media = new RtcClientMediaTotal();
  readonly #now: () => number;
  #mediaBytes = 0;
  #sequence = 0;
  #lastSentAt = Number.NEGATIVE_INFINITY;
  #busy: Promise<void> | undefined;
  #timer: ReturnType<typeof setInterval> | undefined;
  #stopped = false;
  readonly #onState = (): void => this.#clock.set(this.#connection.pc.connectionState === "connected", this.#now());

  constructor(connection: RtcReceiptConnection, identity: ReceiptIdentity, now: () => number = monotonicNow) {
    this.#connection = connection;
    this.#identity = identity;
    this.#now = now;
    connection.pc.addEventListener("connectionstatechange", this.#onState);
    this.#onState();
    // The first receipt comes one interval after the start, as the next ones.
    this.#lastSentAt = now();
    this.#timer = setInterval(() => void this.poll(), SAMPLE_INTERVAL_MS);
  }

  /** The connection id these receipts are for: `connection_closed.connection_id` names it (8.4). */
  get connectionId(): string {
    return this.#connection.binding.connection;
  }

  /** Reads the statistics and signs when the interval has passed. A turn that is late signs the whole totals. */
  poll(force = false): Promise<void> {
    if (this.#stopped) return Promise.resolve();
    this.#busy ??= this.#turn(force).finally(() => {
      this.#busy = undefined;
    });
    return this.#busy;
  }

  async #turn(force: boolean): Promise<void> {
    try {
      await this.#sample();
      const since = this.#now() - this.#lastSentAt;
      // Nothing to sign before the connection was connected once: the node may not know it yet.
      if (this.#stopped || !this.#clock.started) return;
      if (since < (force ? RECEIPT_MIN_INTERVAL_MS : this.#interval())) return;
      await this.#sign();
    } catch {
      // Counted in #sign; statistics that fail are read again at the next turn.
    }
  }

  /** The interval less half a sample: a turn never waits for one more sample because its timer was early. */
  #interval(): number {
    const interval = this.#connection.intervalMs || RECEIPT_INTERVAL_MS;
    return Math.max(RECEIPT_MIN_INTERVAL_MS, interval - SAMPLE_INTERVAL_MS / 2);
  }

  async #sample(): Promise<void> {
    const report = (await this.#connection.pc.getStats()) as unknown as Parameters<typeof mediaStreams>[0];
    const before = this.#mediaBytes;
    this.#mediaBytes = this.#media.update(mediaStreams(report, this.#connection.direction));
    // A publisher's holes are ICE's alone (11.5).
    this.#clock.sample(this.#connection.direction === "inbound" && this.#mediaBytes > before, this.#now());
  }

  async #sign(): Promise<void> {
    this.#sequence += 1;
    this.#lastSentAt = this.#now();
    try {
      const receipt = await this.#identity.sign({
        ...this.#connection.binding,
        sequence: this.#sequence,
        connected_ms: this.#clock.totalMs(this.#now()),
        media_bytes: Math.floor(this.#mediaBytes),
      });
      await this.#connection.send(receipt);
      this.#identity.counters.accepted += 1;
    } catch (error) {
      this.#identity.counters.failed += 1;
      // The connection ended, or it is not receipt-bound: nothing more to sign for. Anything else, a node that does not
      // know the connection yet included, is tried again at the next interval.
      if (isMediaError(error, "receipt_unbound", "resource_gone")) this.stop();
    }
  }

  /** Signs the last totals before the client closes the connection, for at most a moment. */
  async finish(signal?: AbortSignal): Promise<void> {
    if (this.#stopped || this.#connection.pc.connectionState !== "connected") return;
    await Promise.race([this.poll(true), sleep(FINAL_RECEIPT_MS, signal).catch(() => undefined)]);
  }

  stop(): void {
    this.#stopped = true;
    if (this.#timer !== undefined) clearInterval(this.#timer);
    this.#timer = undefined;
    this.#connection.pc.removeEventListener("connectionstatechange", this.#onState);
  }
}

/** The connection id a node answers when it bound the grant, or null. */
export function receiptConnectionId(header: string | null): string | null {
  return header !== null && USAGE_CONNECTION_ID_PATTERN.test(header) ? header : null;
}
