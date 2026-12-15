/**
 * Fixtures for end-to-end encrypted recordings (docs/media-delivery.md 9.14): protected VP8 and Opus frames, chunks,
 * timeline pages, signed index pages and `recording.json` of each generation, and a CDN of edges serving them.
 */

import { readFileSync } from "node:fs";
import { resolve } from "node:path";

import { b64url, fromHex, hex, utf8 } from "../src/media/contracts/encoding.js";
import {
  encodeSFrameChunk,
  recordChunkUri,
  recordIndexUri,
  recordTimelineUri,
  SFRAME_CHUNK_FLAG_DISCONTINUITY,
  SFRAME_CHUNK_FLAG_KEY_FRAME,
} from "../src/media/contracts/record.js";
import type { RecordTimelineEvent, SFrameChunkRecord } from "../src/media/contracts/record.js";
import { RECORD_INDEX_SCHEMA, signEnvelope } from "../src/media/contracts/signed.js";
import { SFrameSender } from "../src/media/contracts/sframe.js";
import type { SFrameCodec } from "../src/media/contracts/sframe.js";
import { ed25519PublicKey, importEd25519Seed, sha256 } from "../src/media/contracts/webcrypto.js";
import type { RecordJoin } from "../src/player/record/source.js";

interface RecordVectors {
  recording_key: { private_key: string; public_key: string; recording_key_id: string };
  sealed: {
    name: string;
    session_id: string;
    epoch: string;
    base_key: string;
    ephemeral: string;
    enc: string;
    ciphertext: string;
  }[];
  open_failures: { name: string; session_id: string; epoch: string; enc: string; ciphertext: string }[];
  chunks: { valid: { name: string; chunk: string }[]; invalid: { name: string; chunk: string }[] };
}

/** The vendored beam-media-record-v1 vectors. */
export const recordVectors = JSON.parse(
  readFileSync(resolve(import.meta.dirname, "vectors/media/beam-media-record-v1.json"), "utf8"),
) as RecordVectors;
const vectors = recordVectors;

export const RECORDING_ID = "mrec_0123456789abcdefghijklmnop";
export const LIVE_SESSION = "msn_test0000000000000000000000";
export const RECORDING_KEY = {
  privateKey: fromHex(vectors.recording_key.private_key),
  publicKey: vectors.recording_key.public_key,
  keyId: vectors.recording_key.recording_key_id,
};
/** The recording's first moment in the fixtures (unix µs). */
export const T0 = 1_798_761_600_000_000n;

export function vp8Key(payload = 8, width = 640, height = 360): Uint8Array {
  const frame = new Uint8Array(10 + payload);
  frame.set([0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a, width & 0xff, width >> 8, height & 0xff, height >> 8]);
  frame.fill(0xab, 10);
  return frame;
}

export function vp8Delta(payload = 8): Uint8Array {
  const frame = new Uint8Array(3 + payload);
  frame.set([0x31, 0x01, 0x00]);
  frame.fill(0xcd, 3);
  return frame;
}

export function opusPacket(stereo = true): Uint8Array {
  return Uint8Array.of(stereo ? 0xfc : 0xf8, 0xff, 0xfe, 0x01, 0x02);
}

export interface PlainFrame {
  atUs: bigint;
  rtp: number;
  plain: Uint8Array;
  key?: boolean;
  discontinuity?: boolean;
  layer?: number;
}

/** A sender's frames protected with `baseKey` at `epoch`, as a record node stores them. */
export async function protectFrames(
  sender: SFrameSender,
  epoch: number,
  baseKey: Uint8Array,
  frames: readonly PlainFrame[],
): Promise<SFrameChunkRecord[]> {
  const out: SFrameChunkRecord[] = [];
  for (const frame of frames) {
    out.push({
      at_us: frame.atUs,
      rtp_timestamp: frame.rtp,
      layer: frame.layer ?? 0,
      flags:
        (frame.key ? SFRAME_CHUNK_FLAG_KEY_FRAME : 0) | (frame.discontinuity ? SFRAME_CHUNK_FLAG_DISCONTINUITY : 0),
      frame: await sender.protect(epoch, baseKey, frame.plain),
    });
  }
  return out;
}

export function newSender(codec: SFrameCodec, senderIndex = 1, instance = 0x0a0b0c): SFrameSender {
  return new SFrameSender(codec, senderIndex, 0, instance);
}

/** A record node's signing key. */
export async function nodeKey(seed: number): Promise<{ privateKey: CryptoKey; publicKey: string }> {
  const privateKey = await importEd25519Seed(new Uint8Array(32).fill(seed));
  return { privateKey, publicKey: b64url(await ed25519PublicKey(privateKey)) };
}

/** One generation's objects, as its record node uploads them. */
export class GenerationFixture {
  readonly objects = new Map<string, Uint8Array>();
  readonly #tracks = new Map<string, number>();
  #timelinePages = 0;

  constructor(
    readonly generation: number,
    readonly nodeId: string,
    readonly key: { privateKey: CryptoKey; publicKey: string },
  ) {}

  addChunk(trackId: string, records: readonly SFrameChunkRecord[]): void {
    const chunk = this.#tracks.get(trackId) ?? 0;
    this.objects.set(recordChunkUri(trackId, chunk), encodeSFrameChunk(records));
    this.#tracks.set(trackId, chunk + 1);
  }

  addTimeline(events: RecordTimelineEvent[]): void {
    const page = this.#timelinePages++;
    const document = {
      schema_version: "beam-media-record-timeline/v1",
      recording_id: RECORDING_ID,
      generation: this.generation,
      page,
      events,
    };
    this.objects.set(recordTimelineUri(page), utf8(JSON.stringify(document)));
  }

  /** Signs the index and writes `recording.json`. */
  async finish(
    times: { startedAtMs: number; durationMs: number },
    overrides: Record<string, unknown> = {},
  ): Promise<this> {
    const entries = [];
    for (const [uri, body] of this.objects) {
      entries.push({ uri, sha256: hex(await sha256(body)), bytes: body.length });
    }
    const page = {
      schema_version: RECORD_INDEX_SCHEMA,
      recording_id: RECORDING_ID,
      session_id: LIVE_SESSION,
      node_id: this.nodeId,
      generation: this.generation,
      page: 0,
      ended: true,
      entries,
    };
    const envelope = await signEnvelope(RECORD_INDEX_SCHEMA, utf8(JSON.stringify(page)), this.key.privateKey);
    this.objects.set(recordIndexUri(0), utf8(JSON.stringify(envelope)));
    const file = {
      schema_version: "beam-media-sframe-recording/v1",
      recording_id: RECORDING_ID,
      session_id: LIVE_SESSION,
      generation: this.generation,
      record_node_id: this.nodeId,
      record_node_key: this.key.publicKey,
      complete: true,
      started_at_ms: times.startedAtMs,
      duration_ms: times.durationMs,
      bytes: [...this.objects.values()].reduce((total, body) => total + body.length, 0),
      tracks: [...this.#tracks].map(([track_id, chunks]) => ({ track_id, chunks })),
      timeline_pages: this.#timelinePages,
      index_pages: 1,
      updated_at_ms: times.startedAtMs + times.durationMs,
      ...overrides,
    };
    this.objects.set("recording.json", utf8(JSON.stringify(file)));
    return this;
  }

  manifestKey(): { node_id: string; session_id: string; public_key: string; generation: number } {
    return {
      node_id: this.nodeId,
      session_id: LIVE_SESSION,
      public_key: this.key.publicKey,
      generation: this.generation,
    };
  }
}

export interface CdnRequest {
  edge: string;
  path: string;
  authorization: string | null;
}

/**
 * Edges serving `/v1/rec/<recording_id>/g<g>/<path>` from the generations' objects. `tamper` changes what one edge
 * answers for a path (another body, or a status).
 */
export function fakeCdn(
  generations: readonly GenerationFixture[],
  tamper: (edge: string, path: string, body: Uint8Array) => Uint8Array | number | undefined = () => undefined,
): { fetch: typeof fetch; requests: CdnRequest[] } {
  const requests: CdnRequest[] = [];
  const fetchImpl = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
    const authorization = new Headers(init?.headers).get("authorization");
    const match = /^\/v1\/rec\/([^/]+)\/g(\d+)\/(.+)$/.exec(url.pathname);
    const path = match ? `g${match[2]}/${match[3]}` : url.pathname;
    requests.push({ edge: url.host, path, authorization });
    if (!match || match[1] !== RECORDING_ID) return new Response(null, { status: 404 });
    const body = generations
      .find((generation) => generation.generation === Number(match[2]))
      ?.objects.get(match[3] ?? "");
    if (!body) return new Response(null, { status: 404 });
    const answer = tamper(url.host, path, body) ?? body;
    if (typeof answer === "number") return new Response(null, { status: answer });
    return new Response(answer.slice(), { status: 200 });
  };
  return { fetch: fetchImpl as typeof fetch, requests };
}

export function edges(...hosts: string[]): RecordJoin["edges"] {
  return hosts.map((host, index) => ({
    node_id: `edge-${index + 1}`,
    role: "edge",
    region: index === 0 ? "weur" : "eeur",
    url: `https://${host}/v1/rec/${RECORDING_ID}/`,
    rank: index + 1,
  }));
}

/** A media token source that hands out `token` (and counts forced refreshes). */
export function fixedTokens(token = "viewer-token"): {
  get: (reason?: string, signal?: AbortSignal, force?: boolean) => Promise<{ token: string }>;
  refreshable: boolean;
  forced: number;
} {
  const tokens = {
    refreshable: true,
    forced: 0,
    get: async (_reason?: string, _signal?: AbortSignal, force?: boolean) => {
      if (force) tokens.forced += 1;
      return { token: tokens.forced > 0 ? `${token}-${tokens.forced}` : token };
    },
  };
  return tokens;
}
