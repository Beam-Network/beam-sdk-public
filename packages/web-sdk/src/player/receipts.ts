/**
 * Delivery receipts of an HLS player (docs/media-delivery.md sections 11.5, 11.7 and 12.4, S68).
 *
 * The grant of the join response goes on the multivariant playlist, beside the token; the nodes that
 * bound it name the player's connection when asked (`POST /v1/hls/<session>/receipt`), and the
 * player signs, for each node it plays from, its connected time and the body bytes it received.
 *
 * One `HlsReceipts` per player, kept across its hls.js instances, edges and re-joins. Requests are
 * measured, never held: everything here runs beside them and fails silently.
 */

import type { Logger } from "../core/logger/index.js";
import { RECEIPT_MIN_INTERVAL_MS } from "../media/contracts/receipts.js";
import { hlsReceiptAnswerSchema } from "../media/contracts/wire.js";
import { BeamMediaError, isMediaError } from "../media/errors.js";
import { expectOk, mediaFetch } from "../media/http.js";
import { grantForToken, monotonicNow } from "../media/receipts.js";
import type { ReceiptGrantHandle, ReceiptIdentity } from "../media/receipts.js";

/** The target duration assumed before a media playlist declares one. */
const UNKNOWN_TARGET_MS = 6_000;
/** A pause longer than this many target durations ends the connection (11.5). */
const PAUSE_TARGETS = 3;
/** Longest between two attempts on a node whose receipt requests keep failing. */
const MAX_BACKOFF_MS = 60_000;

/**
 * Connected time of one HLS player on one node (11.5), from its own requests: a request in flight is
 * connected time, a pause of at most three target durations too, a longer one ended the connection
 * at its last answer plus one target duration.
 */
export class HlsConnectionClock {
  #ended = 0;
  #start: number | null = null;
  #lastEnd = 0;
  #active = 0;
  targetMs = UNKNOWN_TARGET_MS;

  /** A request starts; true when it opens a connection. */
  begin(now: number): boolean {
    const opens = this.#start === null || (this.#active === 0 && now > this.#lastEnd + PAUSE_TARGETS * this.targetMs);
    if (opens) {
      this.#ended = this.totalMs(now);
      this.#start = now;
      this.#lastEnd = now;
    }
    this.#active += 1;
    return opens;
  }

  /** A request ends: answered, failed or aborted. */
  end(now: number): void {
    this.#active = Math.max(0, this.#active - 1);
    this.#lastEnd = Math.max(this.#lastEnd, now);
  }

  /** Whether the connection may still be going on at `now`. */
  open(now: number): boolean {
    return this.#start !== null && (this.#active > 0 || now <= this.#lastEnd + PAUSE_TARGETS * this.targetMs);
  }

  /** The time of every connection so far. Never goes down. */
  totalMs(now: number): number {
    if (this.#start === null) return this.#ended;
    const until = this.#active > 0 ? now : Math.min(now, this.#lastEnd + this.targetMs);
    return this.#ended + Math.max(0, until - this.#start);
  }
}

/** What this player counted on one node, and the connection it signs for there. */
interface NodeReceipts {
  url: string;
  clock: HlsConnectionClock;
  bytes: number;
  /** Where the connection being signed for starts in the totals. */
  base: { connected: number; bytes: number };
  /** The player opened a connection itself (its first request, a pause, a refusal): where in the totals. */
  opening: { connected: number; bytes: number } | null;
  connection: { id: string; node: string; sequence: number } | null;
  /** The node must be asked which connection is current before signing. */
  ask: boolean;
  asked: boolean;
  lastSentAt: number;
  lastSigned: number;
  answered: boolean;
  /** Failures in a row, and when the next attempt is due after them. */
  failures: number;
  notBefore: number;
  unsupported: boolean;
  busy: boolean;
}

/** The nodes of one grant: another token is another player to the nodes. */
interface Epoch {
  grant: ReceiptGrantHandle;
  nodes: Map<string, NodeReceipts>;
}

/** One request of the player, measured. */
export interface HlsRequestMeter {
  received(bytes: number): void;
  end(): void;
  /** The multivariant playlist was answered: its credential is this grant's player from now on. */
  opened(): void;
}

export class HlsReceipts {
  readonly #identity: ReceiptIdentity;
  readonly #fetch: typeof fetch;
  readonly #logger: Logger;
  readonly #now: () => number;
  #grant: ReceiptGrantHandle | null = null;
  #epoch: Epoch | null = null;
  #timer: ReturnType<typeof setInterval> | undefined;
  #stopped = false;
  readonly #onVisibility = (): void => {
    if (document.visibilityState === "hidden") this.flush();
  };

  constructor(options: { identity: ReceiptIdentity; fetch: typeof fetch; logger: Logger; now?: () => number }) {
    this.#identity = options.identity;
    this.#fetch = options.fetch;
    this.#logger = options.logger.child("receipts");
    this.#now = options.now ?? monotonicNow;
    globalThis.document?.addEventListener("visibilitychange", this.#onVisibility);
  }

  /** The grant of the latest join; null when the directory offers none. */
  setGrant(grant: ReceiptGrantHandle | null): void {
    this.#grant = grant;
  }

  /** The grant to append to a multivariant request made with `token`; null: the request carries none. */
  grantFor(token: string): ReceiptGrantHandle | null {
    return this.#stopped ? null : grantForToken(this.#grant, token);
  }

  /**
   * Measures one request to a node. `grant` is set (null included) for a multivariant request, which
   * decides whose player the next requests are; other requests belong to the current one.
   */
  request(url: string, grant?: ReceiptGrantHandle | null): HlsRequestMeter | undefined {
    if (this.#stopped) return undefined;
    let epoch = this.#epoch;
    if (grant === null) epoch = null;
    else if (grant !== undefined && grant.nonce !== epoch?.grant.nonce) epoch = { grant, nodes: new Map() };
    const node = epoch ? this.#node(epoch, url) : undefined;
    const opened = (): void => {
      if (grant === undefined || this.#stopped) return;
      this.#epoch = epoch;
      if (epoch && grant) epoch.grant = grant;
      // The node may have been upgraded, or have got its receipt keys, since it took none.
      if (node) askAgain(node);
      this.#schedule();
    };
    if (!node) return grant === undefined ? undefined : { received: () => undefined, end: () => undefined, opened };
    const now = this.#now();
    const before = { connected: node.clock.totalMs(now), bytes: node.bytes };
    if (node.clock.begin(now)) {
      node.opening = before;
      node.ask = true;
    }
    let ended = false;
    return {
      received: (bytes) => {
        node.bytes += bytes;
      },
      end: () => {
        if (ended) return;
        ended = true;
        node.clock.end(this.#now());
      },
      opened,
    };
  }

  /** A media playlist was answered: its target duration, and the first time the node can be asked for the connection. */
  playlist(url: string, targetDurationS: number | null): void {
    const epoch = this.#epoch;
    const node = epoch ? this.#node(epoch, url) : undefined;
    if (!epoch || !node || this.#stopped) return;
    if (targetDurationS !== null && targetDurationS > 0) node.clock.targetMs = targetDurationS * 1_000;
    if (node.asked) return;
    node.asked = true;
    void this.#turn(epoch, node, false);
  }

  /** The node refused a media playlist for its receipts (`403`): that connection ended, the next request opens one. */
  refused(url: string): void {
    const node = this.#epoch ? this.#node(this.#epoch, url) : undefined;
    if (!node) return;
    node.opening = { connected: node.clock.totalMs(this.#now()), bytes: node.bytes };
    node.ask = true;
    // A node that refuses for receipts takes them.
    askAgain(node);
  }

  /** Signs now for every node, at most one receipt per 5 s each (a hidden page, the end of playback). */
  flush(): void {
    const epoch = this.#epoch;
    if (epoch) for (const node of epoch.nodes.values()) void this.#turn(epoch, node, true);
  }

  stop(): void {
    if (this.#stopped) return;
    this.flush();
    this.#stopped = true;
    if (this.#timer !== undefined) clearInterval(this.#timer);
    this.#timer = undefined;
    globalThis.document?.removeEventListener("visibilitychange", this.#onVisibility);
  }

  #schedule(): void {
    if (!this.#epoch || this.#timer !== undefined) return;
    this.#timer = setInterval(() => this.flush(), this.#epoch.grant.intervalMs);
  }

  #node(epoch: Epoch, requestUrl: string): NodeReceipts | undefined {
    let origin: string;
    let url: string;
    try {
      const parsed = new URL(requestUrl);
      const match = /^.*\/v1\/hls\/[A-Za-z0-9_-]{1,64}\//.exec(parsed.pathname);
      if (!match) return undefined;
      origin = parsed.origin;
      url = `${origin}${match[0]}receipt`;
    } catch {
      return undefined;
    }
    let node = epoch.nodes.get(origin);
    if (!node) {
      node = {
        url,
        clock: new HlsConnectionClock(),
        bytes: 0,
        base: { connected: 0, bytes: 0 },
        opening: null,
        connection: null,
        ask: true,
        asked: false,
        lastSentAt: Number.NEGATIVE_INFINITY,
        lastSigned: -1,
        answered: false,
        failures: 0,
        notBefore: Number.NEGATIVE_INFINITY,
        unsupported: false,
        busy: false,
      };
      epoch.nodes.set(origin, node);
    }
    return node;
  }

  /** One turn for one node: asks for the connection when it has to, then signs (`sign`) what changed. */
  async #turn(epoch: Epoch, node: NodeReceipts, sign: boolean): Promise<void> {
    if (node.busy || node.unsupported) return;
    const before = this.#now();
    if (before < node.notBefore) return;
    if (sign && node.clock.totalMs(before) + node.bytes === node.lastSigned && !node.clock.open(before)) return;
    node.busy = true;
    try {
      if (node.ask || !node.connection) this.#adopt(node, await this.#post(epoch, node, null));
      const connection = node.connection;
      const now = this.#now();
      // `ask`: a request opened another connection meanwhile, signed for at the next turn.
      if (!sign || !connection || node.ask || now - node.lastSentAt < RECEIPT_MIN_INTERVAL_MS) return;
      const connected = node.clock.totalMs(now);
      const bytes = node.bytes;
      const { base } = node;
      connection.sequence += 1;
      node.lastSentAt = now;
      const receipt = await this.#identity.sign({
        session: epoch.grant.session,
        node: connection.node,
        connection: connection.id,
        nonce: epoch.grant.nonce,
        sequence: connection.sequence,
        connected_ms: Math.floor(Math.max(0, connected - base.connected)),
        media_bytes: Math.floor(Math.max(0, bytes - base.bytes)),
      });
      await this.#post(epoch, node, receipt);
      node.lastSigned = connected + bytes;
      this.#identity.counters.accepted += 1;
    } catch (error) {
      this.#identity.counters.failed += 1;
      this.#failed(node, error, epoch.grant.intervalMs);
    } finally {
      node.busy = false;
    }
  }

  async #post(
    epoch: Epoch,
    node: NodeReceipts,
    receipt: string | null,
  ): Promise<{ node_id: string; connection_id: string; sequence: number }> {
    const response = await expectOk(
      await mediaFetch(this.#fetch, node.url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ grant: epoch.grant.value, receipt }),
        cache: "no-store",
        keepalive: true,
        timeoutMs: 10_000,
      }),
      "Receipt",
    );
    const parsed = hlsReceiptAnswerSchema.safeParse(await response.json());
    if (!parsed.success) throw new BeamMediaError("invalid_response", "The receipt answer is not one.");
    node.answered = true;
    forgive(node);
    return parsed.data;
  }

  #adopt(node: NodeReceipts, answer: { node_id: string; connection_id: string; sequence: number }): void {
    if (node.connection?.id === answer.connection_id) {
      node.connection.sequence = Math.max(node.connection.sequence, answer.sequence);
    } else {
      node.connection = { id: answer.connection_id, node: answer.node_id, sequence: answer.sequence };
      // Opened by a request of this player: its totals start there. Replaced by the node (a late bind): they go on.
      if (node.opening) node.base = node.opening;
    }
    node.opening = null;
    node.ask = false;
  }

  #failed(node: NodeReceipts, error: unknown, intervalMs: number): void {
    if (isMediaError(error, "receipt_connection", "receipt_unbound", "receipt_invalid")) {
      node.answered = true;
      node.ask = true;
    }
    // A node from before S68 takes no receipts: nothing else says so for good.
    const old =
      (isMediaError(error, "not_found") && error.status === 404) ||
      (isMediaError(error, "invalid_request") && error.status === 400);
    if (old && !node.answered) {
      node.unsupported = true;
      this.#logger.debug("node takes no receipts");
      return;
    }
    // Asks again at the next tick, then less and less often.
    node.failures += 1;
    if (node.failures === 1) return;
    const backoff = Math.min(MAX_BACKOFF_MS, intervalMs * 2 ** Math.min(6, node.failures - 1));
    node.notBefore = this.#now() + backoff - intervalMs / 2;
  }
}

/** Asks a node again, whatever it answered before: at its next playlist or tick. */
function askAgain(node: NodeReceipts): void {
  if (node.unsupported) node.asked = false;
  node.unsupported = false;
  forgive(node);
}

function forgive(node: NodeReceipts): void {
  node.failures = 0;
  node.notBefore = Number.NEGATIVE_INFINITY;
}
