import { readFileSync } from "node:fs";
import { resolve } from "node:path";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createLogger } from "../src/core/logger/index.js";
import { b64url } from "../src/media/contracts/encoding.js";
import {
  ReceiptConnection,
  mintReceiptGrant,
  parseReceipt,
  parseReceiptGrant,
  receiptGrantFor,
  receiptWireError,
  verifyReceiptGrant,
} from "../src/media/contracts/receipts.js";
import type { Receipt, ReceiptError } from "../src/media/contracts/receipts.js";
import { mintToken, parseTokenUnverified } from "../src/media/contracts/token.js";
import { hlsPlayerIntervals } from "../src/media/contracts/usage.js";
import type { JoinResponse } from "../src/media/contracts/wire.js";
import { createMediaContext } from "../src/media/context.js";
import { ReceiptIdentity } from "../src/media/receipts.js";
import type { ReceiptGrantHandle } from "../src/media/receipts.js";
import { playbackTagOf } from "../src/player/loader.js";
import { Player } from "../src/player/player.js";
import { HlsConnectionClock, HlsReceipts } from "../src/player/receipts.js";
import type { HlsLoader, HlsLoaderContext } from "../src/player/hls.js";

const SESSION = "msn_test0000000000000000000000";
const read = (name: string): unknown =>
  JSON.parse(readFileSync(resolve(import.meta.dirname, "vectors/media", name), "utf8"));

const wait = (ms = 10): Promise<void> => new Promise((done) => setTimeout(done, ms));

let signingKey: CryptoKeyPair | undefined;
let nonces = 0;

async function viewerToken(): Promise<string> {
  signingKey ??= (await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"])) as CryptoKeyPair;
  const now = Math.floor(Date.now() / 1000);
  nonces += 1;
  return mintToken(
    {
      aud: "beam-media",
      kid: "test-k1",
      project: "mprj_test0000000000000000000000",
      session: SESSION,
      role: "subscribe",
      identity: "user-42",
      iat: now,
      exp: now + 3_600,
      nonce: `n0nce-receipts-${String(nonces).padStart(6, "0")}`,
    },
    signingKey.privateKey,
  );
}

async function grantKeys(): Promise<{ pair: CryptoKeyPair; keys: { kid: string; public_key: string }[] }> {
  const pair = (await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const raw = new Uint8Array(await crypto.subtle.exportKey("raw", pair.publicKey));
  return { pair, keys: [{ kid: "rgk-1", public_key: b64url(raw) }] };
}

/** The receipt side of an HLS node: one current connection per (nonce, key), answered as section 12.4 says. */
class FakeEdge {
  connection: { id: string; receipts: ReceiptConnection; accepted: Receipt[] } | null = null;
  counter = 0;
  requests: (string | null)[] = [];
  mode: "s68" | "old" = "s68";
  fault: { status: number; code: string } | null = null;

  constructor(
    readonly nodeId: string,
    readonly now: () => number,
  ) {}

  open(nonce: string, key: string): void {
    this.counter += 1;
    const id = `c_${this.nodeId.replace(/[^a-z0-9]/g, "")}${String(this.counter).padStart(16, "0")}`.slice(0, 40);
    this.connection = {
      id,
      receipts: new ReceiptConnection({ session: SESSION, node: this.nodeId, connection: id, nonce }, key, this.now()),
      accepted: [],
    };
  }

  async post(body: { grant: string; receipt: string | null }): Promise<Response> {
    this.requests.push(body.receipt);
    const error = (status: number, code: string) =>
      new Response(JSON.stringify({ error: code, detail: null }), { status });
    if (this.fault) return error(this.fault.status, this.fault.code);
    if (this.mode === "old") return error(404, "not_found");
    parseReceiptGrant(body.grant);
    if (!this.connection) return error(404, "receipt_unbound");
    if (body.receipt !== null) {
      try {
        await this.connection.receipts.accept(body.receipt, this.now(), { connected_ms: 0, media_bytes: 0 });
        this.connection.accepted.push(parseReceipt(body.receipt));
      } catch (failure) {
        const code = receiptWireError((failure as ReceiptError).code);
        return error(code === "receipt_connection" ? 409 : code === "rate_limited" ? 429 : 400, code);
      }
    }
    return new Response(
      JSON.stringify({
        node_id: this.nodeId,
        connection_id: this.connection.id,
        sequence: this.connection.accepted.at(-1)?.sequence ?? 0,
      }),
      { status: 200 },
    );
  }
}

describe("connected time of an HLS player", () => {
  it("is the contract's on the hls_players vectors", () => {
    const file = read("media-usage-definitions-v1.json") as {
      hls_players: {
        name: string;
        target_ms: number;
        cuts: number[];
        requests: { start_ms: number; end_ms: number; opens?: boolean }[];
        connections: [number, number][][];
      }[];
    };
    let checked = 0;
    for (const vector of file.hls_players) {
      // A player cannot know what the node replaced; a node's cuts only shorten what it reports.
      if (vector.requests.some((request) => request.opens)) continue;
      const expected = hlsPlayerIntervals(vector.requests, vector.target_ms, []);
      if (vector.cuts.length === 0) expect(expected, vector.name).toEqual(vector.connections);
      const clock = new HlsConnectionClock();
      clock.targetMs = vector.target_ms;
      const events = vector.requests
        .flatMap((request) => [
          { at: request.start_ms, begin: true },
          { at: request.end_ms, begin: false },
        ])
        .sort((left, right) => left.at - right.at || Number(right.begin) - Number(left.begin));
      let connections = 0;
      for (const event of events) {
        if (!event.begin) clock.end(event.at);
        else if (clock.begin(event.at)) connections += 1;
      }
      const total = expected.flat().reduce((sum, [start, end]) => sum + end - start, 0);
      expect(clock.totalMs(Number.MAX_SAFE_INTEGER), vector.name).toBe(total);
      expect(connections, vector.name).toBe(expected.length);
      checked += 1;
    }
    expect(checked).toBeGreaterThan(8);
  });
});

describe("the receipts of an HLS player", () => {
  let clock = 0;
  let edges: Record<string, FakeEdge>;
  let identity: ReceiptIdentity;
  let receipts: HlsReceipts;
  let grant: ReceiptGrantHandle;
  let token: string;
  let hang = false;
  let fail = false;
  let attempts = 0;
  const EDGE_A = `https://edge-a.example/v1/hls/${SESSION}`;
  const EDGE_B = `https://edge-b.example/v1/hls/${SESSION}`;
  const now = (): number => clock;

  beforeEach(async () => {
    clock = 1_000_000;
    hang = false;
    fail = false;
    attempts = 0;
    edges = { "edge-a.example": new FakeEdge("edge-a", now), "edge-b.example": new FakeEdge("edge-b", now) };
    identity = new ReceiptIdentity();
    const key = (await identity.publicKey())!;
    token = await viewerToken();
    const { pair } = await grantKeys();
    const value = await mintReceiptGrant(receiptGrantFor(parseTokenUnverified(token), "rgk-1", key), pair.privateKey);
    grant = identity.grantOf({ session_id: SESSION, receipts: { grant: value, interval_ms: 20_000 } })!;
    receipts = new HlsReceipts({
      identity,
      fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
        attempts += 1;
        if (hang) return new Promise(() => undefined);
        if (fail) throw new TypeError("Failed to fetch");
        const url = new URL(String(input));
        expect(url.pathname).toBe(`/v1/hls/${SESSION}/receipt`);
        expect(new Headers(init?.headers).get("authorization")).toBeNull();
        return edges[url.hostname]!.post(JSON.parse(String(init?.body)) as { grant: string; receipt: string | null });
      }) as typeof fetch,
      logger: createLogger({ level: "silent", scope: "test" }),
      now,
    });
    receipts.setGrant(grant);
  });

  afterEach(() => receipts.stop());

  const key = async (): Promise<string> => (await identity.publicKey())!;

  function load(url: string, bytes: number, ms: number, master = false): void {
    const meter = receipts.request(url, master ? receipts.grantFor(token) : undefined)!;
    clock += ms;
    meter.received(bytes);
    if (master) meter.opened();
    meter.end();
  }

  async function start(): Promise<FakeEdge> {
    const edge = edges["edge-a.example"]!;
    edge.open(grant.nonce, await key());
    load(`${EDGE_A}/master.m3u8`, 500, 50, true);
    load(`${EDGE_A}/720p/playlist.m3u8`, 800, 50);
    receipts.playlist(`${EDGE_A}/720p/playlist.m3u8`, 6);
    await wait();
    return edge;
  }

  it("asks for its connection after the first playlist, then signs its time and body bytes", async () => {
    const edge = await start();
    expect(edge.requests).toEqual([null]);
    load(`${EDGE_A}/720p/seg_1.m4s?v=7BvNR78rWltTVtrg`, 90_000, 900);
    clock += 17_000; // live: the next request comes within three target durations
    load(`${EDGE_A}/720p/playlist.m3u8`, 800, 100);
    load(`${EDGE_A}/720p/seg_2.m4s?v=7BvNR78rWltTVtrg`, 90_000, 0);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([
      expect.objectContaining({ session: SESSION, node: "edge-a", sequence: 1, media_bytes: 182_100 }),
    ]);
  });

  it("stays on one connection through short pauses and signs cumulative totals", async () => {
    const edge = await start();
    for (let turn = 1; turn <= 3; turn += 1) {
      for (let request = 0; request < 5; request += 1) {
        clock += 3_900;
        load(`${EDGE_A}/720p/seg_${turn * 10 + request}.m4s`, 10_000, 100);
      }
      receipts.flush();
      await wait();
    }
    expect(edge.connection!.accepted.map((item) => [item.sequence, item.connected_ms, item.media_bytes])).toEqual([
      [1, 20_100, 51_300],
      [2, 40_100, 101_300],
      [3, 60_100, 151_300],
    ]);
  });

  it("a pause that ended the connection starts new totals with the connection the node names", async () => {
    const edge = await start();
    receipts.flush();
    await wait();
    clock += 60_000;
    edge.open(grant.nonce, await key()); // the node's own rule
    load(`${EDGE_A}/720p/playlist.m3u8`, 700, 100);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([
      expect.objectContaining({ connection: edge.connection!.id, sequence: 1, connected_ms: 100, media_bytes: 700 }),
    ]);
  });

  it("keeps its totals when the node kept the connection it thought ended", async () => {
    const edge = await start();
    receipts.flush();
    await wait();
    clock += 18_100; // just above three target durations here, not for the node
    load(`${EDGE_A}/720p/playlist.m3u8`, 700, 100);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted.map((item) => [item.sequence, item.media_bytes])).toEqual([
      [1, 1_300],
      [2, 2_000],
    ]);
  });

  it("on 409 asks again, starts a new sequence and keeps counting (a late bind)", async () => {
    const edge = await start();
    receipts.flush();
    await wait();
    edge.open(grant.nonce, await key()); // replaced by the node, not by a request of this player
    clock += 6_000;
    load(`${EDGE_A}/720p/seg_9.m4s`, 1_000, 10);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([]);
    clock += 6_000;
    load(`${EDGE_A}/720p/seg_10.m4s`, 1_000, 10);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([expect.objectContaining({ sequence: 1, media_bytes: 3_300 })]);
  });

  it("signs for each node it plays from, with the totals of that node", async () => {
    const edge = await start();
    load(`${EDGE_A}/720p/seg_1.m4s`, 5_000, 100);
    const next = edges["edge-b.example"]!;
    load(`${EDGE_B}/720p/playlist.m3u8`, 900, 100); // failover: the credential, no multivariant request
    next.open(grant.nonce, await key());
    receipts.playlist(`${EDGE_B}/720p/playlist.m3u8`, 6);
    await wait();
    load(`${EDGE_B}/720p/seg_2.m4s`, 5_000, 100);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([expect.objectContaining({ node: "edge-a", media_bytes: 6_300 })]);
    expect(next.connection!.accepted).toEqual([
      expect.objectContaining({ node: "edge-b", sequence: 1, media_bytes: 5_900 }),
    ]);
    // edge A is left: once its time is over, nothing more is signed for it.
    clock += 60_000;
    load(`${EDGE_B}/720p/seg_3.m4s`, 5_000, 100);
    receipts.flush();
    await wait();
    const asked = edge.requests.length;
    clock += 60_000;
    receipts.flush();
    await wait();
    expect(edge.requests.length).toBe(asked);
  });

  it("a refusal for receipts opens a new connection, totals from 0", async () => {
    const edge = await start();
    receipts.flush();
    await wait();
    clock += 6_000;
    receipts.refused(`${EDGE_A}/720p/playlist.m3u8`);
    edge.open(grant.nonce, await key());
    load(`${EDGE_A}/master.m3u8`, 500, 50, true);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([expect.objectContaining({ sequence: 1, media_bytes: 500 })]);
  });

  it("a refusal clears what a node from before S68 left behind, and asks again", async () => {
    const edge = edges["edge-a.example"]!;
    edge.mode = "old";
    await start();
    edge.mode = "s68"; // the node was updated, and enforces
    clock += 6_000;
    receipts.refused(`${EDGE_A}/720p/playlist.m3u8`);
    edge.open(grant.nonce, await key());
    load(`${EDGE_A}/720p/playlist.m3u8`, 500, 50);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toEqual([expect.objectContaining({ sequence: 1 })]);
  });

  it("asks a node that took no receipts again after a multivariant request with a grant succeeded (A3)", async () => {
    const edge = edges["edge-a.example"]!;
    edge.mode = "old";
    await start();
    edge.mode = "s68"; // upgraded, or its receipt keys came
    clock += 6_000;
    load(`${EDGE_A}/720p/playlist.m3u8`, 800, 50);
    receipts.playlist(`${EDGE_A}/720p/playlist.m3u8`, 6);
    receipts.flush();
    await wait();
    expect(edge.requests).toEqual([null]); // nothing but a multivariant request asks again
    edge.open(grant.nonce, await key());
    load(`${EDGE_A}/master.m3u8`, 500, 50, true);
    receipts.playlist(`${EDGE_A}/720p/playlist.m3u8`, 6);
    await wait();
    expect(edge.requests).toEqual([null, null]);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toHaveLength(1);
  });

  it("network errors never give a node up: attempts get rarer, then everything is signed", async () => {
    const edge = edges["edge-a.example"]!;
    fail = true;
    await start();
    for (let tick = 0; tick < 30; tick += 1) {
      for (let request = 0; request < 4; request += 1) {
        clock += 4_900;
        load(`${EDGE_A}/720p/seg_${tick}_${request}.m4s`, 1_000, 100);
      }
      receipts.flush();
      await wait(1);
    }
    expect(attempts).toBeGreaterThan(8);
    expect(attempts).toBeLessThan(14); // 600 s, at most one a minute after the first ones
    fail = false;
    for (let tick = 0; tick < 4; tick += 1) {
      for (let request = 0; request < 4; request += 1) {
        clock += 4_900;
        load(`${EDGE_A}/720p/late_${tick}_${request}.m4s`, 1_000, 100);
      }
      receipts.flush();
      await wait();
    }
    expect(edge.connection!.accepted.at(-1)!.media_bytes).toBeGreaterThan(130_000);
  });

  it.each([
    [503, "unavailable"],
    [429, "rate_limited"],
    [403, "forbidden"],
    [400, "receipt_invalid"],
    [404, "session_not_found"],
    [409, "invalid_request"],
  ])("a %i %s does not disable a node", async (status, code) => {
    const edge = edges["edge-a.example"]!;
    edge.fault = { status, code };
    await start();
    edge.fault = null;
    edge.open(grant.nonce, await key());
    for (let tick = 0; tick < 4; tick += 1) {
      clock += 14_000;
      load(`${EDGE_A}/720p/seg_${tick}.m4s`, 1_000, 10);
      receipts.flush();
      await wait();
    }
    expect(edge.connection!.accepted.length).toBeGreaterThan(0);
  });

  it("an unbound answer does not disable a node", async () => {
    const edge = edges["edge-a.example"]!;
    edge.open(grant.nonce, await key());
    const bound = edge.connection;
    edge.connection = null; // 404 receipt_unbound
    load(`${EDGE_A}/master.m3u8`, 500, 50, true);
    load(`${EDGE_A}/720p/playlist.m3u8`, 800, 50);
    receipts.playlist(`${EDGE_A}/720p/playlist.m3u8`, 6);
    await wait();
    edge.connection = bound;
    clock += 6_000;
    load(`${EDGE_A}/720p/seg_1.m4s`, 1_000, 10);
    receipts.flush();
    await wait();
    expect(edge.connection!.accepted).toHaveLength(1);
  });

  it("leaves a node from before S68 alone", async () => {
    const edge = edges["edge-a.example"]!;
    edge.mode = "old";
    await start();
    for (let turn = 0; turn < 3; turn += 1) {
      clock += 6_000;
      load(`${EDGE_A}/720p/seg_${turn}.m4s`, 1_000, 10);
      receipts.flush();
      await wait();
    }
    expect(edge.requests).toEqual([null]);
  });

  it("never holds a request back, and one answer at a time", async () => {
    hang = true;
    await start();
    for (let turn = 0; turn < 5; turn += 1) {
      clock += 6_000;
      load(`${EDGE_A}/720p/seg_${turn}.m4s`, 1_000, 10);
      receipts.flush();
    }
    expect(edges["edge-a.example"]!.requests).toEqual([]);
  });

  it("presents a grant only with the token it names", async () => {
    expect(receipts.grantFor(token)).toBe(grant);
    expect(receipts.grantFor(await viewerToken())).toBeNull();
    receipts.setGrant(null);
    expect(receipts.grantFor(token)).toBeNull();
  });
});

describe("the player's requests", () => {
  /** hls.js, as far as the player needs it: the test drives the loader it was given. */
  class FakeHls {
    static last: FakeHls | undefined;
    static isSupported(): boolean {
      return true;
    }
    static readonly Events = {};
    static readonly ErrorTypes = {};
    readonly levels = [];
    currentLevel = -1;
    nextLevel = -1;
    readonly autoLevelEnabled = true;
    readonly latency = 1;
    constructor(readonly config: Record<string, unknown> = {}) {
      FakeHls.last = this;
    }
    on(): void {}
    loadSource(): void {}
    attachMedia(): void {}
    startLoad(): void {}
    stopLoad(): void {}
    recoverMediaError(): void {}
    destroy(): void {}
  }

  function join(receiptsOf?: JoinResponse["receipts"]): JoinResponse {
    return {
      schema_version: "media-join/v1",
      session_id: SESSION,
      project_id: "mprj_test0000000000000000000000",
      delivery_profile: "broadcast",
      role: "subscribe",
      identity: "user-42",
      topology_epoch: 2,
      expires_at_ms: Date.now() + 3_600_000,
      protection: { mode: "public", frame_scheme: null, key_provider: null, segment_encryption: null },
      rtc: null,
      hls: {
        edges: [
          {
            node_id: "edge-a",
            role: "edge",
            region: "weur",
            url: `https://edge-a.example/v1/hls/${SESSION}/master.m3u8`,
            rank: 1,
          },
        ],
        manifest_keys: [
          { node_id: "package-1", session_id: SESSION, public_key: "MMsOZpF_QBdgLnDCnHGnbtxKTDypdnpXyHLrOulBiTM" },
        ],
        content_key_url: null,
      },
      beacon: { url: "https://directory.example/v1/media/beacons", interval_ms: 600_000 },
      ...(receiptsOf ? { receipts: receiptsOf } : {}),
    } as unknown as JoinResponse;
  }

  const TAG = "7BvNR78rWltTVtrg";
  const MASTER = `#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n720p/playlist.m3u8?pc=bpc1.AAAA.BBBB\n`;
  const LIVE = `#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:1\n#EXTINF:2,\nseg_1.m4s?v=${TAG}\n`;

  async function play(options: { grant: boolean; refuse?: number }): Promise<{
    urls: string[];
    posts: { grant: string; receipt: string | null }[];
    request: (context: HlsLoaderContext) => Promise<{ url: string; code: number }>;
    player: Player;
    token: string;
    keys: { kid: string; public_key: string }[];
  }> {
    const urls: string[] = [];
    const posts: { grant: string; receipt: string | null }[] = [];
    let refusals = options.refuse ?? 0;
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input));
      urls.push(url.toString());
      if (url.pathname.endsWith("/receipt")) {
        posts.push(JSON.parse(String(init?.body)) as { grant: string; receipt: string | null });
        return new Response(JSON.stringify({ node_id: "edge-a", connection_id: "c_5Wq0mYb1kT3xZ8aR", sequence: 0 }), {
          status: 200,
        });
      }
      if (url.pathname.endsWith("master.m3u8")) return new Response(MASTER);
      if (url.pathname.endsWith("playlist.m3u8")) {
        if (refusals-- > 0)
          return new Response(JSON.stringify({ error: "receipt_missing", detail: null }), { status: 403 });
        return new Response(LIVE);
      }
      if (url.pathname.endsWith("manifest.json")) return new Response("{}");
      return new Response(new Uint8Array(1_000));
    }) as typeof fetch;
    const token = await viewerToken();
    const { pair, keys } = await grantKeys();
    const video = Object.assign(new EventTarget(), {
      play: async () => undefined,
      pause: () => undefined,
      paused: true,
    });
    const playerOptions = {
      directoryUrl: "https://directory.example",
      fetch: fetchImpl,
      video: video as unknown as HTMLVideoElement,
      hls: FakeHls as never,
      logLevel: "silent" as const,
    };
    const context = createMediaContext(token, playerOptions, "player");
    const receiptKey = (await context.receipts.publicKey())!;
    const value = await mintReceiptGrant(
      receiptGrantFor(parseTokenUnverified(token), "rgk-1", receiptKey),
      pair.privateKey,
    );
    const player = await Player.fromJoin(
      context,
      join(options.grant ? { grant: value, interval_ms: 20_000 } : undefined),
      playerOptions,
    );
    const Loader = FakeHls.last!.config.loader as new (config: unknown) => HlsLoader;
    const request = (loaderContext: HlsLoaderContext) =>
      new Promise<{ url: string; code: number }>((done) => {
        new Loader({}).load(
          loaderContext,
          { timeout: 2_000 },
          {
            onSuccess: (response) => done({ url: response.url, code: response.code ?? 0 }),
            onError: (error) => done({ url: "", code: error.code }),
            onTimeout: () => done({ url: "", code: -1 }),
          },
        );
      });
    return { urls, posts, request, player, token, keys };
  }

  const master = (): HlsLoaderContext => ({
    url: `https://edge-a.example/v1/hls/${SESSION}/master.m3u8`,
    type: "manifest",
    responseType: "text",
  });
  const playlist = (): HlsLoaderContext => ({
    url: `https://edge-a.example/v1/hls/${SESSION}/720p/playlist.m3u8`,
    type: "level",
    responseType: "text",
  });
  const segment = (): HlsLoaderContext => ({
    url: `https://edge-a.example/v1/hls/${SESSION}/720p/seg_1.m4s?v=${TAG}`,
    responseType: "arraybuffer",
    frag: { sn: 1 },
  });

  it("gives the grant on the multivariant playlist only, and keeps the tag on every media fetch", async () => {
    const { urls, posts, request, player, token, keys } = await play({ grant: true });
    const answered = await request(master());
    expect(answered.url).not.toMatch(/token=|receipt_grant=/); // what hls.js sees and resolves URIs against
    await request(playlist());
    await request(segment());
    await wait(30);
    const sent = new URL(urls[0]!);
    const value = sent.searchParams.get("receipt_grant")!;
    const claims = parseTokenUnverified(token);
    await verifyReceiptGrant(value, {
      keys,
      session: SESSION,
      nonce: claims.nonce,
      identity: claims.identity,
      role: claims.role,
      kind: "human",
      now: Math.floor(Date.now() / 1000),
    });
    expect(sent.searchParams.get("token")).toBe(token);
    const others = urls.slice(1);
    expect(others.some((url) => url.includes("receipt_grant") || url.includes("token="))).toBe(false);
    const media = others.filter((url) => /seg_1\.m4s|manifest\.json/.test(url));
    expect(media.length).toBeGreaterThanOrEqual(2);
    for (const url of media) expect(new URL(url).searchParams.getAll("v"), url).toEqual([TAG]);
    expect(posts).toEqual([{ grant: value, receipt: null }]);
    player.destroy();
  });

  it("on 403 receipt_missing opens a new connection with the multivariant playlist, its token and grant", async () => {
    const { urls, request, player } = await play({ grant: true, refuse: 1 });
    await request(master());
    expect((await request(playlist())).code).toBe(200);
    const masters = urls.filter((url) => url.includes("master.m3u8"));
    expect(masters).toHaveLength(2);
    expect(new URL(masters[1]!).searchParams.get("receipt_grant")).toBe(
      new URL(masters[0]!).searchParams.get("receipt_grant"),
    );
    player.destroy();
  });

  it("without a grant asks nothing of the node and changes no URL, the tag apart", async () => {
    const { urls, posts, request, player } = await play({ grant: false });
    await request(master());
    await request(playlist());
    await request(segment());
    await wait(30);
    expect(urls.some((url) => url.includes("receipt"))).toBe(false);
    expect(posts).toEqual([]);
    player.destroy();
  });

  it("reads the tag of every tagged playlist of the vectors, and none of an untagged one", () => {
    const file = read("media-playback-tag-v1.json") as {
      playlists: { name: string; body: string; tag: string; tagged: string }[];
    };
    for (const vector of file.playlists) {
      expect(playbackTagOf(vector.body), vector.name).toBeNull();
      if (vector.tagged !== vector.body) expect(playbackTagOf(vector.tagged), vector.name).toBe(vector.tag);
    }
  });

  it("time after the last answer is not connected time, whatever the kind of request", async () => {
    const { posts, request, player } = await play({ grant: true });
    await request(master());
    await request(playlist());
    await request(segment());
    await wait(30);
    const now = performance.now.bind(performance);
    const spy = vi.spyOn(performance, "now").mockImplementation(() => now() + 100_000);
    player.destroy(); // and the last totals go out when the player stops
    await vi.waitFor(() => expect(posts.some((post) => post.receipt !== null)).toBe(true));
    spy.mockRestore();
    const receipt = parseReceipt(posts.find((post) => post.receipt !== null)!.receipt!);
    expect(receipt.connected_ms).toBeLessThan(10_000);
    expect(receipt.media_bytes).toBeGreaterThan(1_000);
  });

  it("a closed player leaves no timer behind", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const { request, player } = await play({ grant: true });
    const before = vi.getTimerCount();
    await request(master());
    expect(vi.getTimerCount()).toBe(before + 1);
    player.destroy();
    await wait(20);
    expect(vi.getTimerCount()).toBe(0);
    vi.useRealTimers();
  });

  it("a hidden page signs what it counted so far", async () => {
    const { posts, request, player } = await play({ grant: true });
    await request(master());
    await request(playlist());
    await wait(30);
    Object.defineProperty(document, "visibilityState", { value: "hidden", configurable: true });
    document.dispatchEvent(new Event("visibilitychange"));
    await vi.waitFor(() => expect(posts.some((post) => post.receipt !== null)).toBe(true));
    delete (document as { visibilityState?: unknown }).visibilityState;
    player.destroy();
  });
});
