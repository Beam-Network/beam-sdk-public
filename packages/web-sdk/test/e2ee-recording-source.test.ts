import { describe, expect, it } from "vitest";

import { silentLogger } from "../src/core/logger/index.js";
import { decodeB64url, fromHex, utf8 } from "../src/media/contracts/encoding.js";
import type { RecordTimelineEvent } from "../src/media/contracts/record.js";
import { RECORD_INDEX_SCHEMA, signEnvelope } from "../src/media/contracts/signed.js";
import { RecordSource } from "../src/player/record/source.js";
import type { RecordJoin } from "../src/player/record/source.js";
import {
  edges,
  fakeCdn,
  fixedTokens,
  GenerationFixture,
  newSender,
  nodeKey,
  opusPacket,
  protectFrames,
  RECORDING_ID,
  RECORDING_KEY,
  T0,
} from "./record-world.js";

const KEY = fromHex("000102030405060708090a0b0c0d0e0f");
const STARTED_MS = Number(T0 / 1000n);

const opening: RecordTimelineEvent = {
  type: "state",
  at_ms: STARTED_MS,
  participants: [{ participant_id: "p_a", identity: "user-a", kind: "human", role: "publish" }],
  tracks: [
    { track_id: "t_mic", participant_id: "p_a", kind: "audio", source: "microphone", codec: "opus", muted: false },
  ],
};

async function generation(number: number, seed: number, nodeId = `record-${number}`): Promise<GenerationFixture> {
  const fixture = new GenerationFixture(number, nodeId, await nodeKey(seed));
  const records = await protectFrames(
    newSender("opus"),
    1,
    KEY,
    [0, 1, 2].map((index) => ({ atUs: T0 + BigInt(index) * 20_000n, rtp: index * 960, plain: opusPacket() })),
  );
  fixture.addChunk("t_mic", records);
  fixture.addTimeline([opening]);
  return fixture;
}

function join(fixtures: GenerationFixture[], hosts = ["edge-a.example", "edge-b.example"]): RecordJoin {
  return {
    edges: edges(...hosts),
    manifest_keys: fixtures.map((fixture) => fixture.manifestKey()),
    generations: fixtures.length,
    recording_key_id: RECORDING_KEY.keyId,
    sealed_keys: [],
  };
}

function source(
  record: RecordJoin,
  fetchImpl: typeof fetch,
  events: { edges: string[]; integrity: string[] },
  tokens = fixedTokens(),
) {
  return new RecordSource({
    recordingId: RECORDING_ID,
    record,
    fetch: fetchImpl,
    tokens: tokens as never,
    logger: silentLogger,
    onEdge: (edge) => events.edges.push(`${edge.region}#${edge.rank}`),
    onIntegrityFailed: (failure) => events.integrity.push(`${failure.code} ${failure.uri}`),
  });
}

describe("reading a recording from the CDN", () => {
  it("verifies each generation and sends the media token on every GET", async () => {
    const fixture = await (await generation(1, 1)).finish({ startedAtMs: STARTED_MS, durationMs: 60_000 });
    const cdn = fakeCdn([fixture]);
    const events = { edges: [] as string[], integrity: [] as string[] };
    const reader = source(join([fixture]), cdn.fetch, events);
    const [loaded] = await reader.load();
    expect(loaded?.generation).toBe(1);
    expect(loaded?.sessionId).toBe("msn_test0000000000000000000000");
    expect(loaded?.startUs).toBe(T0);
    expect(loaded?.endUs).toBe(T0 + 60_000_000n);
    expect([...(loaded?.tracks ?? [])]).toEqual([["t_mic", 1]]);
    expect(loaded?.timeline[0]?.events[0]?.type).toBe("state");
    const records = await reader.chunk(1, "t_mic", 0);
    expect(records.map((record) => record.rtp_timestamp)).toEqual([0, 960, 1_920]);
    expect(cdn.requests.map((request) => request.path)).toEqual([
      "g1/recording.json",
      "g1/index-0.json",
      "g1/timeline/t0.json",
      "g1/tracks/t_mic/c0.sfr",
    ]);
    expect(new Set(cdn.requests.map((request) => request.authorization))).toEqual(new Set(["Bearer viewer-token"]));
    expect(new Set(cdn.requests.map((request) => request.edge))).toEqual(new Set(["edge-a.example"]));
    expect(events).toEqual({ edges: ["weur#1"], integrity: [] });
    // Cached: read again without a request.
    await reader.chunk(1, "t_mic", 0);
    expect(cdn.requests).toHaveLength(4);
  });

  it("refuses a tampered chunk and reads the next edge's", async () => {
    const fixture = await (await generation(1, 1)).finish({ startedAtMs: STARTED_MS, durationMs: 60_000 });
    const cdn = fakeCdn([fixture], (edge, path, body) => {
      if (edge !== "edge-a.example" || !path.endsWith(".sfr")) return undefined;
      const tampered = body.slice();
      tampered.set([(tampered.at(-1) ?? 0) ^ 0x01], tampered.length - 1);
      return tampered;
    });
    const events = { edges: [] as string[], integrity: [] as string[] };
    const reader = source(join([fixture]), cdn.fetch, events);
    await reader.load();
    const records = await reader.chunk(1, "t_mic", 0);
    expect(records).toHaveLength(3);
    expect(events.integrity).toEqual(["segment_hash_mismatch g1/tracks/t_mic/c0.sfr"]);
    expect(events.edges).toEqual(["weur#1", "eeur#2"]);
    expect(cdn.requests.slice(-2).map((request) => request.edge)).toEqual(["edge-a.example", "edge-b.example"]);
  });

  it("fails when every edge serves a chunk that does not match the signed index", async () => {
    const fixture = await (await generation(1, 1)).finish({ startedAtMs: STARTED_MS, durationMs: 60_000 });
    const cdn = fakeCdn([fixture], (_edge, path, body) =>
      path.endsWith(".sfr") ? body.subarray(0, body.length - 1) : undefined,
    );
    const events = { edges: [] as string[], integrity: [] as string[] };
    const reader = source(join([fixture]), cdn.fetch, events);
    await reader.load();
    await expect(reader.chunk(1, "t_mic", 0)).rejects.toMatchObject({ mediaCode: "segment_hash_mismatch" });
    expect(events.integrity).toHaveLength(2);
  });

  it("refuses an index page another key signed, and a recording.json naming another node", async () => {
    const fixture = await (await generation(1, 1)).finish({ startedAtMs: STARTED_MS, durationMs: 60_000 });
    const forged = {
      ...join([fixture]),
      manifest_keys: [{ ...fixture.manifestKey(), public_key: (await nodeKey(9)).publicKey }],
    };
    const events = { edges: [] as string[], integrity: [] as string[] };
    // The join's key differs from recording.json's: refused before the index.
    await expect(source(forged, fakeCdn([fixture]).fetch, events).load()).rejects.toMatchObject({
      mediaCode: "manifest_mismatch",
    });
    // recording.json agrees with the join, the index page is signed by another key.
    const envelope = JSON.parse(new TextDecoder().decode(fixture.objects.get("index-0.json"))) as { payload: string };
    const payload = decodeB64url(envelope.payload) as Uint8Array;
    const resigned = utf8(
      JSON.stringify(await signEnvelope(RECORD_INDEX_SCHEMA, payload, (await nodeKey(9)).privateKey)),
    );
    const wrongIndex = fakeCdn([fixture], (_edge, path) => (path === "g1/index-0.json" ? resigned : undefined));
    await expect(source(join([fixture]), wrongIndex.fetch, events).load()).rejects.toMatchObject({
      mediaCode: "envelope_invalid",
    });
    expect(events.integrity.filter((failure) => failure.endsWith("index-0.json"))).toEqual([
      "envelope_invalid g1/index-0.json",
      "envelope_invalid g1/index-0.json",
    ]);
  });

  it("asks for a new token once on 401, and skips a generation that wrote nothing", async () => {
    const first = await (await generation(1, 1)).finish({ startedAtMs: STARTED_MS, durationMs: 60_000 });
    const second = await (await generation(2, 2)).finish({ startedAtMs: STARTED_MS + 55_000, durationMs: 60_000 });
    let refused = false;
    const cdn = fakeCdn([first, second], (_edge, path) => {
      if (path === "g1/recording.json" && !refused) {
        refused = true;
        return 401;
      }
      return path === "g2/recording.json" ? 404 : undefined;
    });
    const tokens = fixedTokens();
    const events = { edges: [] as string[], integrity: [] as string[] };
    const loaded = await source(join([first, second]), cdn.fetch, events, tokens).load();
    expect(loaded.map((generation) => generation.generation)).toEqual([1]);
    expect(tokens.forced).toBe(1);
    expect(cdn.requests.find((request) => request.path === "g1/index-0.json")?.authorization).toBe(
      "Bearer viewer-token-1",
    );
  });
});
