import { readFileSync } from "node:fs";
import { resolve } from "node:path";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { Call } from "../src/media/call.js";
import { b64url } from "../src/media/contracts/encoding.js";
import {
  ReceiptConnection,
  parseReceipt,
  receiptSigningInput,
  signReceipt,
  verifyReceipt,
} from "../src/media/contracts/receipts.js";
import type { Receipt, ReceiptBinding } from "../src/media/contracts/receipts.js";
import { ed25519PublicKey, importEd25519Seed } from "../src/media/contracts/webcrypto.js";
import { createLogger } from "../src/core/logger/index.js";
import { Directory } from "../src/media/directory.js";
import { BeamMediaError } from "../src/media/errors.js";
import { ConnectedClock, ReceiptIdentity, RtcReceipts, mediaStreams } from "../src/media/receipts.js";
import { MediaTokenSource } from "../src/media/token.js";
import { MediaWorld, localTrack, publishToken, settle } from "./media-world.js";

const BINDING: ReceiptBinding = {
  session: "msn_test0000000000000000000000",
  node: "sfu-1",
  connection: "c_5Wq0mYb1kT3xZ8aR",
  nonce: "n0nce-subscribe-0001",
};

const vectors = JSON.parse(
  readFileSync(resolve(import.meta.dirname, "vectors/media/beam-media-receipt-v1.json"), "utf8"),
) as {
  keys: { client: { seed: string; public_key: string } };
  sign: { name: string; receipt: Receipt; signing_input: string; value: string }[];
  client_bytes: { name: string; streams: Record<string, number>[]; media_bytes: number }[];
};

/** A peer connection whose state and statistics the test sets. */
class FakePc extends EventTarget {
  connectionState: RTCPeerConnectionState = "new";
  stats: Record<string, unknown>[] = [];

  set(state: RTCPeerConnectionState): void {
    this.connectionState = state;
    this.dispatchEvent(new Event("connectionstatechange"));
  }

  async getStats(): Promise<Map<string, unknown>> {
    return new Map(this.stats.map((stat, index) => [String(index), stat]));
  }
}

const inbound = (id: string, bytes: number, headers = 0, retransmitted = 0): Record<string, unknown> => ({
  type: "inbound-rtp",
  id,
  ssrc: 1,
  bytesReceived: bytes,
  headerBytesReceived: headers,
  retransmittedBytesReceived: retransmitted,
});

const outbound = (id: string, bytes: number): Record<string, unknown> => ({
  type: "outbound-rtp",
  id,
  ssrc: 1,
  bytesSent: bytes,
  headerBytesSent: 0,
});

interface Harness {
  pc: FakePc;
  receipts: RtcReceipts;
  sent: string[];
  key: string;
  at: (ms: number) => void;
  now: () => number;
}

async function harness(
  send?: (receipt: string) => Promise<void>,
  identity = new ReceiptIdentity(),
  binding = BINDING,
  direction: "inbound" | "outbound" = "inbound",
): Promise<Harness> {
  let clock = 1_000_000;
  const key = (await identity.publicKey())!;
  const pc = new FakePc();
  const sent: string[] = [];
  const receipts = new RtcReceipts(
    {
      pc: pc as unknown as RTCPeerConnection,
      binding,
      direction,
      intervalMs: 20_000,
      send: async (receipt) => {
        sent.push(receipt);
        await send?.(receipt);
      },
    },
    identity,
    () => clock,
  );
  return { pc, receipts, sent, key, at: (ms) => (clock = 1_000_000 + ms), now: () => clock };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
});

afterEach(() => {
  vi.useRealTimers();
});

describe("receipt vectors", () => {
  it("signs exactly what the contract signs", async () => {
    const key = await importEd25519Seed(
      Uint8Array.from(vectors.keys.client.seed.match(/../g)!.map((byte) => parseInt(byte, 16))),
    );
    expect(b64url(await ed25519PublicKey(key))).toBe(vectors.keys.client.public_key);
    for (const vector of vectors.sign) {
      expect(receiptSigningInput(vector.receipt)).toBe(vector.signing_input);
      expect(await signReceipt(vector.receipt, key)).toBe(vector.value);
    }
  });

  it("reads the statistics of a browser as the client_bytes vectors", () => {
    for (const vector of vectors.client_bytes) {
      const stats = vector.streams.map((stream, index) => ({
        type: "inbound-rtp",
        id: `s${index}`,
        ssrc: index,
        bytesReceived: stream.bytes,
        headerBytesReceived: stream.header_bytes ?? 0,
        retransmittedBytesReceived: stream.retransmitted_bytes ?? 0,
        fecBytesReceived: stream.fec_bytes ?? 0,
      }));
      const total = mediaStreams(stats, "inbound").reduce(
        (sum, item) => sum + Math.max(0, item.bytes + item.header_bytes - item.retransmitted_bytes - item.fec_bytes),
        0,
      );
      expect(total, vector.name).toBe(vector.media_bytes);
    }
  });

  it("counts what a publisher sent, and 12 bytes a packet without header statistics", () => {
    const stats = [
      { type: "outbound-rtp", id: "o", ssrc: 7, bytesSent: 1_000, headerBytesSent: 120, retransmittedBytesSent: 20 },
      { type: "outbound-rtp", id: "p", ssrc: 8, bytesSent: 1_000, packetsSent: 10 },
      { type: "inbound-rtp", id: "i", ssrc: 9, bytesReceived: 5 },
    ];
    expect(
      mediaStreams(stats, "outbound").map((item) => item.bytes + item.header_bytes - item.retransmitted_bytes),
    ).toEqual([1_100, 1_120]);
  });
});

describe("the receipts of one connection", () => {
  it("signs cumulative totals every 20 s, taken by a node, and keeps vanished and restarted streams", async () => {
    const { pc, receipts, sent, key, at } = await harness();
    pc.set("connected");
    const node = new ReceiptConnection(BINDING, key, 1_000_000);
    const steps: [number, Record<string, unknown>[], number][] = [
      [20_000, [inbound("a", 1_000, 100), inbound("b", 500, 50)], 1_650],
      [40_000, [inbound("a", 1_500, 150)], 2_200], // b left the statistics
      [60_000, [inbound("a", 200, 20)], 2_420], // a restarted
    ];
    for (const [ms, stats, bytes] of steps) {
      at(ms - 10_000);
      await receipts.poll(); // between two receipts: statistics only
      at(ms);
      pc.stats = stats;
      await receipts.poll();
      const receipt = parseReceipt(sent.at(-1)!);
      expect(receipt).toMatchObject({ ...BINDING, connected_ms: ms, media_bytes: bytes });
      expect(await node.accept(sent.at(-1)!, 1_000_000 + ms, { connected_ms: ms, media_bytes: bytes })).toBe(
        "accepted",
      );
    }
    expect(sent.map((value) => parseReceipt(value).sequence)).toEqual([1, 2, 3]);
    receipts.stop();
  });

  it("leaves a hole out of connected time and goes on through an ICE restart", async () => {
    const { pc, receipts, sent, at } = await harness();
    pc.set("connected");
    at(20_000);
    pc.set("disconnected");
    at(31_500);
    pc.set("connected");
    at(50_000);
    await receipts.poll();
    expect(parseReceipt(sent[0]!).connected_ms).toBe(38_500);
    receipts.stop();
  });

  it("a throttled tab signs about once a minute, and no node closes it", async () => {
    const { pc, receipts, sent, key, at } = await harness();
    pc.set("connected");
    const node = new ReceiptConnection(BINDING, key, 1_000_000);
    for (let minute = 1; minute <= 5; minute += 1) {
      at(minute * 60_000);
      pc.stats = [inbound("a", minute * 4_000_000, minute * 100_000)];
      await receipts.poll();
      await node.accept(sent.at(-1)!, 1_000_000 + minute * 60_000, {
        connected_ms: minute * 60_000,
        media_bytes: minute * 4_100_000,
      });
      expect(node.refusal(1_000_000 + minute * 60_000)).toBeNull();
    }
    expect(sent).toHaveLength(5);
    receipts.stop();
  });

  it("the first receipt after a frozen page carries the whole totals", async () => {
    const { pc, receipts, sent, at } = await harness();
    pc.set("connected");
    at(20_000);
    pc.stats = [inbound("a", 1_000)];
    await receipts.poll();
    at(110_000); // frozen meanwhile: the connection stayed up
    pc.stats = [inbound("a", 900_000)];
    await receipts.poll();
    expect(parseReceipt(sent[1]!)).toMatchObject({ sequence: 2, connected_ms: 110_000, media_bytes: 900_000 });
    receipts.stop();
  });

  it("another node is another connection: its totals start again, with the same key", async () => {
    const identity = new ReceiptIdentity();
    const first = await harness(undefined, identity);
    first.pc.set("connected");
    first.at(20_000);
    first.pc.stats = [inbound("a", 5_000)];
    await first.receipts.poll();
    const binding = { ...BINDING, node: "relay-weur-1", connection: "c_8XN-ySdxeiKd65DH" };
    const second = await harness(undefined, identity, binding);
    second.pc.set("connected");
    second.at(20_000);
    second.pc.stats = [inbound("a", 700)];
    await second.receipts.poll();
    expect(parseReceipt(second.sent[0]!)).toMatchObject({ ...binding, sequence: 1, media_bytes: 700 });
    expect(await verifyReceipt(second.sent[0]!, first.key, binding)).toBeTruthy();
    first.receipts.stop();
    second.receipts.stop();
  });

  it("never sends two receipts within 5 s, and one at a time", async () => {
    let release: () => void = () => undefined;
    const { pc, receipts, sent, at } = await harness(() => new Promise((done) => (release = done)));
    pc.set("connected");
    at(20_000);
    const turn = receipts.poll();
    await settle(5);
    expect(sent).toHaveLength(1);
    at(41_000);
    void receipts.poll(); // the node has not answered: no second one
    await settle(5);
    expect(sent).toHaveLength(1);
    release();
    await turn;
    at(43_000);
    await settle(5);
    void receipts.poll();
    await settle(5);
    expect(sent).toHaveLength(2);
    release();
    at(46_000);
    await settle(5);
    await receipts.poll(true); // 3 s after the last one
    expect(sent).toHaveLength(2);
    receipts.stop();
  });

  it("signs nothing before the connection was connected", async () => {
    const { pc, receipts, sent, at } = await harness();
    at(40_000);
    await receipts.poll();
    expect(sent).toHaveLength(0);
    pc.set("connected");
    at(45_000);
    await receipts.poll();
    expect(parseReceipt(sent[0]!)).toMatchObject({ sequence: 1, connected_ms: 5_000 });
    receipts.stop();
  });

  it("time with media arriving is connected whatever the state says (A2); a publisher's holes are not", async () => {
    for (const direction of ["inbound", "outbound"] as const) {
      const { pc, receipts, sent, at } = await harness(undefined, undefined, BINDING, direction);
      const stream = (bytes: number) => (direction === "inbound" ? inbound("a", bytes) : outbound("a", bytes));
      pc.set("connected");
      at(10_000);
      pc.stats = [stream(1_000)];
      await receipts.poll();
      at(12_000);
      pc.set("disconnected");
      at(15_000);
      pc.stats = [stream(2_000)]; // consent withheld, media arrives
      await receipts.poll();
      at(20_000);
      pc.stats = [stream(2_000)]; // nothing arrives: a hole
      await receipts.poll();
      expect(parseReceipt(sent[0]!).connected_ms, direction).toBe(direction === "inbound" ? 15_000 : 12_000);
      receipts.stop();
    }
  });

  it("swallows and counts failures, and stops where the node knows no such connection", async () => {
    const identity = new ReceiptIdentity();
    let code = "rate_limited";
    const { pc, receipts, sent, at } = await harness(
      () => Promise.reject(new BeamMediaError(code, "refused")),
      identity,
    );
    pc.set("connected");
    at(20_000);
    await receipts.poll();
    code = "receipt_unbound";
    at(40_000);
    await receipts.poll();
    at(60_000);
    await receipts.poll();
    expect(sent).toHaveLength(2);
    expect(identity.counters).toEqual({ accepted: 0, failed: 2 });
  });

  it.each(["receipt_connection", "receipt_invalid", "command_timeout", "network"])(
    "tries again at the next interval after %s",
    async (code) => {
      const { pc, receipts, sent, at } = await harness(() => Promise.reject(new BeamMediaError(code, "refused")));
      pc.set("connected");
      for (const ms of [20_000, 40_000, 60_000]) {
        at(ms);
        await receipts.poll();
      }
      expect(sent.map((value) => parseReceipt(value).sequence)).toEqual([1, 2, 3]);
      receipts.stop();
    },
  );

  it("generates a key that cannot be extracted", async () => {
    const spy = vi.spyOn(crypto.subtle, "generateKey");
    await new ReceiptIdentity().publicKey();
    expect(spy.mock.calls[0]![1]).toBe(false);
    spy.mockRestore();
  });

  it("the last receipt of a leave holds it for a moment at most", async () => {
    const { pc, receipts, sent, at } = await harness(() => new Promise(() => undefined));
    pc.set("connected");
    at(12_000);
    const started = performance.now();
    await receipts.finish();
    expect(performance.now() - started).toBeLessThan(1_000);
    expect(parseReceipt(sent[0]!).connected_ms).toBe(12_000);
    receipts.stop();
  });

  it("a page that goes away does not wait for the last receipt", async () => {
    const { pc, receipts, at } = await harness(() => new Promise(() => undefined));
    pc.set("connected");
    at(12_000);
    const gone = new AbortController();
    const finished = receipts.finish(gone.signal);
    const started = performance.now();
    gone.abort();
    await finished;
    expect(performance.now() - started).toBeLessThan(100);
    receipts.stop();
  });

  it("a clock never goes back", () => {
    const clock = new ConnectedClock();
    clock.set(true, 100);
    clock.set(true, 150);
    expect(clock.totalMs(90)).toBe(0);
    clock.set(false, 200);
    expect(clock.totalMs(1_000)).toBe(100);
  });
});

describe("a call with receipts", () => {
  let world: MediaWorld;
  let call: Call | undefined;

  beforeEach(() => {
    vi.useRealTimers();
    world = new MediaWorld();
    world.install();
  });

  afterEach(async () => {
    vi.restoreAllMocks();
    await call?.leave();
    call = undefined;
    world.uninstall();
  });

  async function join(identity: string, options: Record<string, unknown> = {}): Promise<Call> {
    call = await Call.join(await publishToken(identity), {
      directoryUrl: MediaWorld.directoryUrl,
      fetch: world.fetch,
      autoSubscribe: "none",
      logLevel: "silent",
      ...options,
    });
    return call;
  }

  const boundOf = (kind: "whip" | "whep") =>
    world.placements.flatMap((item) => [...item.bound.values()].filter((entry) => entry.kind === kind));

  it("joins with its key and signs for its WHEP and WHIP connections over the event channel", async () => {
    world.receipts = "on";
    const session = await join("rec-1");
    expect(world.joins[0]!.body.receipt_key).toMatch(/^[A-Za-z0-9_-]{43}$/);
    await session.publishMicrophone({ track: localTrack("audio") });
    expect(boundOf("whep")).toHaveLength(1);
    expect(boundOf("whip")).toHaveLength(1);
    world.peerConnections[0]!.stats.set("i", inbound("i", 4_000, 400));
    world.peerConnections[1]!.stats.set("o", {
      type: "outbound-rtp",
      id: "o",
      ssrc: 1,
      bytesSent: 9_000,
      headerBytesSent: 900,
    });
    await vi.waitFor(
      () => {
        expect(boundOf("whep")[0]!.accepted.length).toBeGreaterThan(0);
        expect(boundOf("whip")[0]!.accepted.length).toBeGreaterThan(0);
      },
      { timeout: 12_000 },
    );
    expect(boundOf("whep")[0]!.accepted[0]).toMatchObject({ media_bytes: 4_400 });
    expect(boundOf("whip")[0]!.accepted[0]).toMatchObject({ media_bytes: 9_900 });
    expect(boundOf("whep")[0]!.accepted[0]!.connected_ms).toBeGreaterThan(4_500);
    expect(new Set(world.placements[0]!.receiptsBy)).toEqual(new Set(["channel"]));
  }, 20_000);

  it("posts to the resource when it has no event channel there", async () => {
    world.receipts = "on";
    const session = await join("rec-2");
    await session.publishMicrophone({ track: localTrack("audio") });
    const publisher = world.peerConnections[1]!;
    await settle(20);
    // The WHIP receipts with the channel gone, as with an event connection on another node.
    world.placements[0]!.channels[0]!.channel.readyState = "closed";
    publisher.stats.set("o", { type: "outbound-rtp", id: "o", ssrc: 1, bytesSent: 100, headerBytesSent: 12 });
    await vi.waitFor(() => expect(boundOf("whip")[0]!.accepted).toHaveLength(1), { timeout: 12_000 });
    expect(new Set(world.placements[0]!.receiptsBy)).toEqual(new Set(["http"]));
  }, 20_000);

  /** The monotonic clock of receipts jumps ahead: the 5 s between two are over. */
  function later(ms = 6_000): void {
    const now = performance.now.bind(performance);
    vi.spyOn(performance, "now").mockImplementation(() => now() + ms);
  }

  it("a publisher the node closed for its receipts is opened again, and nothing else", async () => {
    world.receipts = "on";
    const session = await join("rec-8");
    await session.publishMicrophone({ track: localTrack("audio") });
    await session.publishScreen({
      stream: { getVideoTracks: () => [localTrack("video")], getAudioTracks: () => [] } as never,
    });
    await settle(50);
    const states: string[] = [];
    session.on("state.changed", ({ state }) => states.push(state));
    const sfu = world.placements[0]!;
    const refused = [...sfu.bound].find(([, entry]) => entry.kind === "whip")![0];
    sfu.refusePublisher(refused);
    await vi.waitFor(() => expect(boundOf("whip")).toHaveLength(3));
    await settle(50);
    expect(states).toEqual([]);
    expect(boundOf("whep")).toHaveLength(1);
    expect(world.joins).toHaveLength(2); // the node's answer is a re-join
    expect(Object.keys(sfu.tracksOf("rec-8")).sort()).toEqual(["microphone", "screen", "camera"].sort());
    // A connection replaced since, or another one's: ignored.
    sfu.refusePublisher(refused);
    sfu.refusePublisher("c_0000000000000000unknown");
    await settle(100);
    expect(boundOf("whip")).toHaveLength(3);
    expect(session.state).toBe("connected");
    expect(world.joins).toHaveLength(2);
  }, 15_000);

  it("a track swapped while its publisher is opened again goes to the new one", async () => {
    world.receipts = "on";
    const session = await join("rec-15");
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(20);
    world.whipDelayMs = 60;
    const sfu = world.placements[0]!;
    sfu.refusePublisher([...sfu.bound].find(([, entry]) => entry.kind === "whip")![0]);
    await settle(30);
    const swapped = localTrack("audio");
    await session.publishMicrophone({ track: swapped });
    await vi.waitFor(() => expect(boundOf("whip")).toHaveLength(2));
    await settle(30);
    const senders = world.peerConnections
      .at(-1)!
      .getTransceivers()
      .map((item) => item.sender.track);
    expect(senders).toContain(swapped);
    expect(session.localTracks.get("microphone")).toBe(swapped);
  });

  it.each([false, true])(
    "a publisher opened again during a recovery ends as one connection on the right origin (moved: %s)",
    async (moved) => {
      world.receipts = "on";
      const session = await join(`rec-17-${moved}`);
      await session.publishMicrophone({ track: localTrack("audio") });
      await settle(20);
      const old = world.placements[0]!;
      world.whipDelayMs = 100;
      old.refusePublisher([...old.bound].find(([, entry]) => entry.kind === "whip")![0]);
      await settle(40); // the reopened publisher's POST is in flight
      if (moved) {
        world.placement = world.place("worker-sfu-2");
        world.epoch += 1;
      } else world.peerConnections[1]!.fail();
      await session.reconnect();
      await settle(250);
      const open = world.placements.flatMap((item) =>
        [...item.resources].filter(([, resource]) => !resource.deleted).map(([id]) => [item, id] as const),
      );
      const whips = open.filter(([item, id]) => item.whipResources().includes(id));
      expect(whips.map(([item]) => item)).toEqual([world.placements.at(-1)]);
      expect(session.localTracks.has("microphone")).toBe(true);
    },
  );

  it("a publisher unpublished while a recovery opens it again leaves nothing behind", async () => {
    const session = await join("rec-18");
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(20);
    world.whipDelayMs = 100;
    world.placement = world.place("worker-sfu-2");
    world.epoch += 1;
    const reconnected = session.reconnect();
    await settle(60); // the new WHIP POST is in flight
    await session.unpublish("microphone");
    await reconnected;
    await settle(30);
    expect(world.placements.flatMap((item) => item.whipResources())).toEqual([]);
  });

  it("an unknown id is the event connection's when the client holds no receipts for it", async () => {
    world.receipts = "on";
    world.unboundWhep = true;
    const session = await join("rec-16");
    const reconnected = new Promise((done) => session.on("reconnected", done));
    world.placements[0]!.refuse("receipt_missing", "c_0000000000000000unknown");
    await reconnected;
    expect(world.joins).toHaveLength(2);
  });

  it("a hidden page signs what its connections counted so far", async () => {
    world.receipts = "on";
    world.receiptIntervalMs = 60_000;
    await join("rec-9");
    await settle(20);
    later();
    Object.defineProperty(document, "visibilityState", { value: "hidden", configurable: true });
    document.dispatchEvent(new Event("visibilitychange"));
    await vi.waitFor(() => expect(boundOf("whep")[0]!.accepted).toHaveLength(1));
    delete (document as { visibilityState?: unknown }).visibilityState;
  });

  it("leave() signs the last totals before its DELETEs", async () => {
    world.receipts = "on";
    world.receiptIntervalMs = 60_000;
    const session = await join("rec-10");
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(20);
    later();
    await session.leave();
    expect(boundOf("whep")[0]!.accepted).toHaveLength(1);
    expect(boundOf("whip")[0]!.accepted).toHaveLength(1);
    expect([...world.placements[0]!.resources.values()].every((item) => item.deleted)).toBe(true);
  });

  it("pagehide ends the wait for the last receipts: the DELETEs go at once", async () => {
    world.receipts = "on";
    world.receiptIntervalMs = 60_000;
    world.hangReceipts = true;
    world.publishOn = world.place("worker-other"); // a receipt POST, which nothing else ends
    const session = await join("rec-11");
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(20);
    later();
    const started = Date.now();
    const left = session.leave();
    await settle(10);
    const open = () => world.placements.flatMap((item) => [...item.resources.values()]).filter((item) => !item.deleted);
    expect(open()).toHaveLength(2); // the last receipts are on their way
    window.dispatchEvent(new Event("pagehide"));
    await settle(5);
    expect(open()).toHaveLength(0);
    await left;
    expect(Date.now() - started).toBeLessThan(200);
  });

  it("a closed WHIP resource stops reading statistics", async () => {
    world.receipts = "on";
    const session = await join("rec-12");
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    await session.publishMicrophone({ track: localTrack("audio") });
    expect(vi.getTimerCount()).toBe(1);
    await session.unpublish("microphone");
    expect(vi.getTimerCount()).toBe(0);
    vi.useRealTimers();
  });

  it("a node of the same id on another Worker does not get its receipts over this channel", async () => {
    world.receipts = "on";
    world.receiptIntervalMs = 60_000;
    world.publishOn = world.place("worker-other");
    const session = await join("rec-13");
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(20);
    later();
    await session.unpublish("microphone");
    expect(world.placements[0]!.receiptsBy).toEqual([]);
    expect(world.placements[1]!.receiptsBy).toEqual(["http"]);
    expect(boundOf("whip")[0]!.accepted).toHaveLength(1);
  });

  it("a join repeated without the key spends the join budget", async () => {
    let calls = 0;
    const tokens = new MediaTokenSource(await publishToken("rec-14"));
    const directory = new Directory({
      directoryUrl: "https://directory.test/budget",
      receipts: new ReceiptIdentity(),
      logger: createLogger({ level: "silent", scope: "test" }),
      fetch: (async (_input: RequestInfo | URL, init?: RequestInit) => {
        calls += 1;
        const refused = String(init?.body).includes("receipt_key");
        return new Response(
          JSON.stringify(
            refused
              ? { error: "unknown_field", detail: null, field: "receipt_key" }
              : { error: "session_ended", detail: null },
          ),
          { status: refused ? 400 : 410 },
        );
      }) as typeof fetch,
    });
    const once = () =>
      directory.join(tokens, { transport: "rtc", maxWaitMs: 0 }).catch((error: BeamMediaError) => error.mediaCode);
    const codes = [];
    for (let index = 0; index < 20; index += 1) codes.push(await once());
    expect(calls).toBe(20);
    expect(codes.slice(0, 19)).toEqual(Array(19).fill("session_ended"));
    expect(codes[19]).toBe("rate_limited");
  });

  it("joins again on receipt_missing, without excluding the node, with the same key and new totals", async () => {
    world.receipts = "on";
    const session = await join("rec-3");
    const reconnected = new Promise((done) => session.on("reconnected", done));
    // Its own id, and its ICE fails with it: the node answered, it is not excluded.
    world.placements[0]!.refuse("receipt_missing", [...world.placements[0]!.bound.keys()][0]);
    world.peerConnections[0]!.fail();
    await reconnected;
    await settle(50);
    expect(session.state).toBe("connected");
    for (const item of world.joins.slice(1)) expect(item.body).not.toHaveProperty("exclude_node_ids");
    expect(world.joins[1]!.body.receipt_key).toBe(world.joins[0]!.body.receipt_key);
    expect(boundOf("whep")).toHaveLength(2);
  }, 15_000);

  it("with a directory from before S68: joins again at once without the key, and never sends it there again", async () => {
    world.receipts = "old";
    const session = await join("rec-4", { directoryUrl: `${MediaWorld.directoryUrl}/old` });
    expect(world.joins.map((item) => [item.status, "receipt_key" in item.body])).toEqual([
      [400, true],
      [200, false],
    ]);
    await session.reconnect();
    expect(world.joins.slice(2).every((item) => !("receipt_key" in item.body))).toBe(true);
    expect(boundOf("whep")).toHaveLength(0);
  }, 15_000);

  it("with a directory that offers no grant: nothing is signed and no node sees a grant", async () => {
    const urls: string[] = [];
    const session = await join("rec-5", {
      fetch: (input: RequestInfo | URL, init?: RequestInit) => {
        urls.push(String(input));
        return world.fetch(input, init);
      },
    });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(50);
    await session.leave();
    expect(urls.some((url) => url.includes("receipt"))).toBe(false);
    expect(world.placements[0]!.commands.some((command) => command.type === "receipt")).toBe(false);
  });

  it("without WebCrypto Ed25519: joins as an SDK from before S68", async () => {
    world.receipts = "on";
    const token = await publishToken("rec-6");
    const spy = vi.spyOn(crypto.subtle, "generateKey").mockRejectedValue(new DOMException("no", "NotSupportedError"));
    try {
      call = await Call.join(token, {
        directoryUrl: MediaWorld.directoryUrl,
        fetch: world.fetch,
        autoSubscribe: "none",
        logLevel: "silent",
      });
    } finally {
      spy.mockRestore();
    }
    expect(world.joins[0]!.body).not.toHaveProperty("receipt_key");
    expect(call.state).toBe("connected");
  });

  it("never logs a key, a grant, a receipt or a token", async () => {
    world.receipts = "on";
    const lines: string[] = [];
    const session = await join("rec-7", {
      logLevel: "debug",
      logSink: (...args: unknown[]) => lines.push(JSON.stringify(args)),
    });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(5_400);
    await session.reconnect();
    await session.leave();
    const text = lines.join("\n");
    expect(lines.length).toBeGreaterThan(0);
    expect(text).not.toMatch(/brg1\.|bmr1\.|bmt1\.|receipt_grant/);
    expect(text).not.toContain(world.joins[0]!.body.receipt_key);
  }, 15_000);
});
