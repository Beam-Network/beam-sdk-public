/**
 * One WHIP or WHEP resource (RFC 9725, docs/media-delivery.md section 8.5):
 * the offer `POST`, trickle ICE and ICE restart by `PATCH`
 * (`application/trickle-ice-sdpfrag`), `DELETE` on close, and the node's ICE
 * servers from `GET /v1/rtc/<session_id>/ice`.
 */

import { waitForIceGathering } from "../../core/webrtc.js";
import type { Logger } from "../../core/logger/index.js";
import { RECEIPT_CONNECTION_HEADER, RECEIPT_GRANT_QUERY_PARAMETER } from "../contracts/wire.js";
import { BeamMediaError } from "../errors.js";
import { bearer, expectOk, hostOf, mediaFetch } from "../http.js";
import { receiptConnectionId } from "../receipts.js";
import type { RtcReceipts } from "../receipts.js";
import { parseFragment, trickleFragment, withIceCredentials } from "./sdp.js";

/** A connection whose node bound the receipt grant (S68), as the session signs for it. */
export interface BoundConnection {
  connectionId: string;
  pc: RTCPeerConnection;
  /** `POST <resource>/receipt`: for a client without an event channel on that node (section 8.5). */
  post: (receipt: string) => Promise<void>;
}

/** The receipt grant of a connection, and what the session does once the node bound it. */
export interface ReceiptOffer {
  grant: string;
  bound: (connection: BoundConnection) => RtcReceipts;
}

/** How long the SDK lets the browser gather before sending the offer; the rest trickles. */
const INITIAL_GATHER_MS = 250;
const TRICKLE_DEBOUNCE_MS = 40;

/**
 * Sets a local offer with the connection's own SDP parameters (stereo Opus, S64). A browser that refuses the rewritten
 * offer gets the offer as it created it: the connection works, in mono.
 */
export async function setLocalOffer(
  pc: RTCPeerConnection,
  offer: RTCSessionDescriptionInit,
  transform: ((sdp: string) => string) | undefined,
  logger: Logger,
): Promise<void> {
  const rewritten = transform && offer.sdp ? transform(offer.sdp) : undefined;
  if (rewritten === undefined || rewritten === offer.sdp) {
    await pc.setLocalDescription(offer);
    return;
  }
  try {
    await pc.setLocalDescription({ type: "offer", sdp: rewritten });
  } catch (error) {
    logger.debug("rewritten offer refused, using the browser's own", error);
    await pc.setLocalDescription(offer);
  }
}

export interface RtcResourceOptions {
  /** The `whip` or `whep` endpoint URL from the join response. */
  endpoint: string;
  fetch: typeof fetch;
  logger: Logger;
  /** The token the resource was created with; reused on PATCH and DELETE. */
  token: string;
  what: "WHIP" | "WHEP";
  /** Rewrites every local offer before it is set (initial and ICE restart). */
  transformOffer?: (sdp: string) => string;
  /** Rewrites the node's answer before it is applied. */
  transformAnswer?: (sdp: string) => string;
  /** The receipt grant to give to the node beside the token (S68). */
  receipts?: ReceiptOffer;
}

/**
 * The node's ICE servers (STUN/TURN with coturn REST credentials), or an empty
 * list when the node has no ICE route (ingest WHIP) or does not answer.
 */
export async function fetchNodeIceServers(
  fetchImpl: typeof fetch,
  endpoint: string,
  token: string,
  logger: Logger,
  signal?: AbortSignal,
): Promise<RTCIceServer[]> {
  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    return [];
  }
  const match = /^(\/v1\/rtc\/[A-Za-z0-9_-]{1,64})\/(whip|whep)$/.exec(url.pathname);
  if (!match) return [];
  url.pathname = `${match[1]}/ice`;
  url.search = "";
  try {
    const response = await mediaFetch(fetchImpl, url.toString(), {
      method: "GET",
      headers: bearer(token),
      timeoutMs: 5_000,
      ...(signal ? { signal } : {}),
    });
    if (!response.ok) return [];
    const body = (await response.json()) as { ice_servers?: unknown };
    if (!Array.isArray(body.ice_servers)) return [];
    const servers: RTCIceServer[] = [];
    for (const item of body.ice_servers as Array<Record<string, unknown>>) {
      const urls = Array.isArray(item.urls)
        ? item.urls.filter((value): value is string => typeof value === "string")
        : [];
      if (urls.length === 0) continue;
      servers.push({
        urls,
        ...(typeof item.username === "string" ? { username: item.username } : {}),
        ...(typeof item.credential === "string" ? { credential: item.credential } : {}),
      });
    }
    return servers;
  } catch (error) {
    logger.debug("node ICE servers unavailable", { host: hostOf(endpoint), error });
    return [];
  }
}

export class RtcResource {
  readonly #options: RtcResourceOptions;
  readonly #logger: Logger;
  #location: string | undefined;
  #etag: string | undefined;
  #pending: { candidate: string; sdpMid: string | null }[] = [];
  #endOfCandidates = false;
  #flushTimer: ReturnType<typeof setTimeout> | undefined;
  #trickle = true;
  /**
   * An ICE restart is in flight: candidates wait for its answer. Sent earlier, a trickle `PATCH` carries the
   * restart offer's new ufrag ahead of the restart itself, and a node that tells a restart from a trickle by
   * the ufrag (RFC 9725 leaves it to `If-Match`) restarts on the trickle, answers the real restart with a
   * `204` and leaves the two sides with different credentials: the connection never comes back.
   */
  #restarting = false;
  #pc: RTCPeerConnection | undefined;
  #closed = false;
  #receipts: RtcReceipts | undefined;

  constructor(options: RtcResourceOptions) {
    this.#options = options;
    this.#logger = options.logger;
  }

  get location(): string | undefined {
    return this.#location;
  }

  /** The receipts of this connection; undefined when the node bound no grant. */
  get receipts(): RtcReceipts | undefined {
    return this.#receipts;
  }

  /**
   * Creates the resource: local offer, short gathering window, `POST`, answer.
   * Candidates found later go out in `PATCH` requests. `headers` is called after
   * the local description is set, so it can read the negotiated mids.
   */
  async create(
    pc: RTCPeerConnection,
    headers: () => Record<string, string> = () => ({}),
    signal?: AbortSignal,
  ): Promise<void> {
    this.#pc = pc;
    pc.addEventListener("icecandidate", (event) => {
      if (event.candidate) {
        if (event.candidate.candidate === "") return;
        this.#pending.push({ candidate: event.candidate.candidate, sdpMid: event.candidate.sdpMid });
      } else {
        this.#endOfCandidates = true;
      }
      this.#scheduleFlush();
    });

    const offer = await pc.createOffer();
    await setLocalOffer(pc, offer, this.#options.transformOffer, this.#logger);
    await waitForIceGathering(pc, INITIAL_GATHER_MS, signal);
    // Candidates already in the offer are not trickled again.
    this.#pending = [];
    const sdp = pc.localDescription?.sdp ?? offer.sdp ?? "";

    const response = await expectOk(
      await mediaFetch(this.#options.fetch, this.#postUrl(), {
        method: "POST",
        headers: bearer(this.#options.token, { "Content-Type": "application/sdp", ...headers() }),
        body: sdp,
        ...(signal ? { signal } : {}),
      }),
      this.#options.what,
    );
    if (response.status !== 201) {
      throw new BeamMediaError("invalid_response", `${this.#options.what} answered ${response.status} instead of 201.`);
    }
    const location = response.headers.get("location");
    if (!location) throw new BeamMediaError("invalid_response", `${this.#options.what} answer carries no Location.`);
    this.#location = new URL(location, this.#options.endpoint).toString();
    this.#etag = response.headers.get("etag") ?? undefined;
    this.#bindReceipts(pc, response.headers.get(RECEIPT_CONNECTION_HEADER));
    const answer = await response.text();
    if (!answer.startsWith("v="))
      throw new BeamMediaError("invalid_response", `${this.#options.what} answer is not SDP.`);
    await pc.setRemoteDescription({ type: "answer", sdp: this.#options.transformAnswer?.(answer) ?? answer });
    this.#scheduleFlush();
  }

  /** The endpoint with the receipt grant: a query parameter, which nodes from before S68 ignore. */
  #postUrl(): string {
    const offer = this.#options.receipts;
    if (!offer) return this.#options.endpoint;
    const url = new URL(this.#options.endpoint);
    url.searchParams.set(RECEIPT_GRANT_QUERY_PARAMETER, offer.grant);
    return url.toString();
  }

  #bindReceipts(pc: RTCPeerConnection, header: string | null): void {
    const connectionId = this.#options.receipts ? receiptConnectionId(header) : null;
    if (connectionId === null) return;
    this.#receipts = this.#options.receipts?.bound({
      connectionId,
      pc,
      post: (receipt) => this.#postReceipt(receipt),
    });
  }

  async #postReceipt(receipt: string): Promise<void> {
    if (!this.#location || this.#closed) throw new BeamMediaError("closed", "The connection is closed.");
    const url = new URL(this.#location);
    url.pathname += "/receipt";
    await expectOk(
      await mediaFetch(this.#options.fetch, url.toString(), {
        method: "POST",
        headers: bearer(this.#options.token, { "Content-Type": "application/json" }),
        body: JSON.stringify({ receipt }),
        keepalive: true,
        timeoutMs: 10_000,
      }),
      "Receipt",
    );
  }

  #scheduleFlush(): void {
    if (!this.#location || !this.#trickle || this.#closed || this.#restarting || this.#flushTimer !== undefined) return;
    if (this.#pending.length === 0 && !this.#endOfCandidates) return;
    this.#flushTimer = setTimeout(() => {
      this.#flushTimer = undefined;
      void this.#flush();
    }, TRICKLE_DEBOUNCE_MS);
  }

  async #flush(): Promise<void> {
    const pc = this.#pc;
    const location = this.#location;
    if (!pc || !location || this.#closed) return;
    const candidates = this.#pending;
    const end = this.#endOfCandidates;
    this.#pending = [];
    this.#endOfCandidates = false;
    if (candidates.length === 0 && !end) return;
    const local = pc.localDescription?.sdp ?? "";
    try {
      const response = await mediaFetch(this.#options.fetch, location, {
        method: "PATCH",
        headers: bearer(this.#options.token, {
          "Content-Type": "application/trickle-ice-sdpfrag",
          ...(this.#etag ? { "If-Match": this.#etag } : {}),
        }),
        body: trickleFragment(local, candidates, end),
        timeoutMs: 10_000,
      });
      if (response.status === 405 || response.status === 501) {
        // The node does not trickle: every later candidate would fail the same way.
        this.#trickle = false;
        return;
      }
      if (!response.ok) {
        this.#logger.debug("trickle PATCH refused", { status: response.status });
        return;
      }
      if (response.status === 200) await this.#applyRemoteCandidates(await response.text());
    } catch (error) {
      this.#logger.debug("trickle PATCH failed", error);
    }
  }

  async #applyRemoteCandidates(fragment: string): Promise<void> {
    const pc = this.#pc;
    if (!pc) return;
    for (const candidate of parseFragment(fragment).candidates) {
      try {
        await pc.addIceCandidate(candidate);
      } catch (error) {
        this.#logger.debug("remote candidate refused", error);
      }
    }
  }

  /**
   * ICE restart (RFC 9725 section 4.4): new local credentials in a `PATCH` with
   * `If-Match: "*"`; the answer fragment carries the node's new credentials,
   * applied to the previous remote description.
   */
  async restartIce(signal?: AbortSignal): Promise<void> {
    const pc = this.#pc;
    const location = this.#location;
    if (!pc || !location || this.#closed) throw new BeamMediaError("closed", "The connection is closed.");
    const previousRemote = pc.remoteDescription?.sdp;
    if (!previousRemote) throw new BeamMediaError("ice_failed", "No remote description to restart from.");
    if (pc.signalingState !== "stable") throw new BeamMediaError("ice_failed", "Negotiation in progress.");
    if (this.#restarting) throw new BeamMediaError("ice_failed", "An ICE restart is already in progress.");
    this.#restarting = true;
    if (this.#flushTimer !== undefined) {
      clearTimeout(this.#flushTimer);
      this.#flushTimer = undefined;
    }
    let restarted = false;
    try {
      await this.#restart(pc, location, previousRemote, signal);
      restarted = true;
    } finally {
      if (!restarted) {
        // An offer left in place (the PATCH never got an answer) would refuse every later restart.
        // (`signalingState` was `stable` before the restart; TypeScript keeps that narrowing.)
        if ((pc.signalingState as RTCSignalingState) === "have-local-offer")
          await pc.setLocalDescription({ type: "rollback" }).catch(() => undefined);
        // Candidates of a restart that failed carry credentials the node does not run.
        this.#pending = [];
        this.#endOfCandidates = false;
      }
      this.#restarting = false;
    }
    // Candidates found after the restart offer went out now trickle with the credentials the node runs.
    this.#scheduleFlush();
  }

  async #restart(
    pc: RTCPeerConnection,
    location: string,
    previousRemote: string,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    this.#pending = [];
    this.#endOfCandidates = false;
    const offer = await pc.createOffer({ iceRestart: true });
    await setLocalOffer(pc, offer, this.#options.transformOffer, this.#logger);
    await waitForIceGathering(pc, INITIAL_GATHER_MS, signal);
    this.#pending = [];
    const local = pc.localDescription?.sdp ?? offer.sdp ?? "";
    const response = await mediaFetch(this.#options.fetch, location, {
      method: "PATCH",
      headers: bearer(this.#options.token, { "Content-Type": "application/trickle-ice-sdpfrag", "If-Match": "*" }),
      body: trickleFragment(local, candidatesOf(local), false),
      timeoutMs: 10_000,
      ...(signal ? { signal } : {}),
    });
    if (response.status !== 200) {
      await pc.setLocalDescription({ type: "rollback" }).catch(() => undefined);
      if (!response.ok) await expectOk(response, `${this.#options.what} ICE restart`);
      throw new BeamMediaError("ice_failed", `${this.#options.what} ICE restart answered ${response.status}.`);
    }
    this.#etag = response.headers.get("etag") ?? this.#etag;
    const fragment = await response.text();
    const parsed = parseFragment(fragment);
    if (!parsed.credentials) {
      await pc.setLocalDescription({ type: "rollback" }).catch(() => undefined);
      throw new BeamMediaError("ice_failed", "ICE restart answer carries no ICE credentials.");
    }
    await pc.setRemoteDescription({ type: "answer", sdp: withIceCredentials(previousRemote, parsed.credentials) });
    for (const candidate of parsed.candidates) {
      await pc.addIceCandidate(candidate).catch(() => undefined);
    }
  }

  /** Ends the resource. Best effort: the node also times out an abandoned resource. */
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#receipts?.stop();
    if (this.#flushTimer !== undefined) clearTimeout(this.#flushTimer);
    const location = this.#location;
    if (!location) return;
    try {
      await mediaFetch(this.#options.fetch, location, {
        method: "DELETE",
        headers: bearer(this.#options.token),
        keepalive: true,
        timeoutMs: 5_000,
      });
    } catch (error) {
      this.#logger.debug("resource DELETE failed", error);
    }
  }
}

function candidatesOf(sdp: string): { candidate: string; sdpMid: string | null }[] {
  const out: { candidate: string; sdpMid: string | null }[] = [];
  let mid: string | null = null;
  for (const line of sdp.split(/\r?\n/)) {
    if (line.startsWith("m=")) mid = null;
    else if (line.startsWith("a=mid:")) mid = line.slice(6).trim();
    else if (line.startsWith("a=candidate:")) out.push({ candidate: line.slice(2), sdpMid: mid });
  }
  return out;
}
