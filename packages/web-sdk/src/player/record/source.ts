/**
 * The objects of an end-to-end encrypted recording on the Beam CDN (docs/media-delivery.md 9.14).
 *
 * The join response's `record` section ranks the edges serving `/v1/rec/<recording_id>/`. Every request carries the
 * viewer's media token as `Authorization: Bearer`, and fails over to the next edge on a network error, a 5xx or 429,
 * or an object that fails its check. Each generation (one per record workload, under `g<g>/`) is read as:
 * - `recording.json`, which must name the record node and key the join lists for that generation;
 * - its signed index pages, opened with that key (`openRecordIndexPage`);
 * - its timeline pages and, while playing, its chunks, each checked against the index (`checkRecordObject`) before use.
 */

import type { Logger } from "../../core/logger/index.js";
import { decodeB64url } from "../../media/contracts/encoding.js";
import {
  checkRecordObject,
  openRecordIndexPage,
  parseSFrameChunk,
  recordChunkUri,
  recordIndexUri,
  RecordIndexError,
  recordTimelinePageSchema,
  recordTimelineUri,
  SFRAME_CHUNK_CLOSE_BYTES,
  SFRAME_CHUNK_MAX_FRAME_BYTES,
  sframeRecordingFileSchema,
} from "../../media/contracts/record.js";
import type {
  RecordIndexPage,
  RecordTimelinePage,
  SFrameChunkRecord,
  SFrameRecordingFile,
} from "../../media/contracts/record.js";
import { signedEnvelopeSchema } from "../../media/contracts/wire.js";
import type { JoinResponse } from "../../media/contracts/wire.js";
import { BeamMediaError, isMediaError } from "../../media/errors.js";
import type { MediaErrorCode } from "../../media/errors.js";
import { bearer, mediaFetchBody } from "../../media/http.js";
import type { MediaTokenSource } from "../../media/token.js";
import { EdgeSet } from "../edges.js";

export type RecordJoin = NonNullable<JoinResponse["record"]>;

const RECORDING_FILE_MAX_BYTES = 1 << 20;
const INDEX_PAGE_MAX_BYTES = 2 << 20;
const TIMELINE_PAGE_MAX_BYTES = 4 << 20;
/** A chunk closes past 4 MiB of records: its last frame may add up to 1 MiB. */
const CHUNK_MAX_BYTES = SFRAME_CHUNK_CLOSE_BYTES + SFRAME_CHUNK_MAX_FRAME_BYTES + (64 << 10);
const REQUEST_TIMEOUT_MS = 30_000;
/** Requests in flight at once, every generation and track together. */
const MAX_CONCURRENT_REQUESTS = 6;
/** Decoded chunks kept for seeking back and for other tracks' readers. */
const CHUNK_CACHE_BYTES = 96 << 20;

/** One generation of the recording, ready to read: its tracks, its timeline and its verified index. */
export interface RecordGeneration {
  generation: number;
  /** The live session it recorded (the AAD of its sealed keys). */
  sessionId: string;
  file: SFrameRecordingFile;
  /** Its first and last moments, from `recording.json` (unix µs). */
  startUs: bigint;
  endUs: bigint;
  /** Chunk counts by track id. */
  tracks: ReadonlyMap<string, number>;
  timeline: RecordTimelinePage[];
}

/** An object that came back but failed its check: the next edge is asked. */
class Refused {
  constructor(
    readonly code: MediaErrorCode,
    readonly message: string,
  ) {}
}

interface GenerationIndex {
  entries: RecordIndexPage["entries"];
}

export interface RecordSourceDeps {
  recordingId: string;
  record: RecordJoin;
  fetch: typeof fetch;
  tokens: MediaTokenSource;
  logger: Logger;
  /** The edge now serving the recording, when it changes. */
  onEdge?: (edge: { region: string; rank: number }) => void;
  /** An object failed its check (`uri` relative to the recording); it is fetched from another edge. */
  onIntegrityFailed?: (failure: { code: string; uri: string }) => void;
}

export class RecordSource {
  readonly #deps: RecordSourceDeps;
  readonly #edges: EdgeSet;
  readonly #indexes = new Map<number, GenerationIndex>();
  readonly #chunks = new Map<string, { records: Promise<SFrameChunkRecord[]>; bytes: number }>();
  #cachedBytes = 0;
  #inFlight = 0;
  readonly #waiting: (() => void)[] = [];
  #reportedEdge: string | undefined;

  constructor(deps: RecordSourceDeps) {
    this.#deps = deps;
    this.#edges = new EdgeSet(deps.record.edges);
  }

  /** The edge serving the recording now, or null before the first answer. */
  get edge(): { region: string; rank: number } | null {
    const edge = this.#edges.current;
    return edge && this.#reportedEdge !== undefined ? { region: edge.region, rank: edge.rank } : null;
  }

  /**
   * Reads every generation the join lists, in order. A generation whose record node wrote nothing (`recording.json`
   * not found) is skipped; any other failure is thrown.
   */
  async load(signal?: AbortSignal): Promise<RecordGeneration[]> {
    const { record, logger } = this.#deps;
    if (record.edges.length === 0)
      throw new BeamMediaError("invalid_response", "The join lists no edge for this recording.");
    const loaded = await Promise.all(
      record.manifest_keys.map(async (key) => {
        if (key.generation === undefined) return null;
        try {
          return await this.#loadGeneration(key.generation, key, signal);
        } catch (error) {
          if (isMediaError(error, "not_found")) {
            logger.warn("a generation of the recording has no recording.json; skipped", { generation: key.generation });
            return null;
          }
          throw error;
        }
      }),
    );
    const generations = loaded.filter((generation): generation is RecordGeneration => generation !== null);
    if (generations.length === 0) {
      throw new BeamMediaError("not_found", "The recording holds no generation the player can read.");
    }
    return generations;
  }

  async #loadGeneration(
    generation: number,
    key: RecordJoin["manifest_keys"][number],
    signal: AbortSignal | undefined,
  ): Promise<RecordGeneration> {
    const { recordingId } = this.#deps;
    const publicKey = decodeB64url(key.public_key);
    if (!publicKey) throw new BeamMediaError("invalid_response", "The join's record key is not B64URL.");
    const file = await this.#get(generation, "recording.json", RECORDING_FILE_MAX_BYTES, signal, async (body) => {
      const parsed = sframeRecordingFileSchema.safeParse(parseJson(body));
      if (!parsed.success) return new Refused("invalid_response", "recording.json does not match its schema");
      const value = parsed.data;
      if (
        value.recording_id !== recordingId ||
        value.generation !== generation ||
        value.session_id !== key.session_id ||
        value.record_node_id !== key.node_id ||
        value.record_node_key !== key.public_key
      ) {
        return new Refused("manifest_mismatch", "recording.json names another recording, generation or record node");
      }
      return value;
    });
    // Index pages first: every other object is checked against them.
    const pages = await Promise.all(
      Array.from({ length: file.index_pages }, (_, page) =>
        this.#get(generation, recordIndexUri(page), INDEX_PAGE_MAX_BYTES, signal, async (body) => {
          const envelope = signedEnvelopeSchema.safeParse(parseJson(body));
          if (!envelope.success) return new Refused("envelope_invalid", "the index page is not a signed envelope");
          try {
            const opened = await openRecordIndexPage(envelope.data, {
              recording_id: recordingId,
              session_id: key.session_id,
              node_id: key.node_id,
              public_key: publicKey,
              generation,
            });
            return opened.page === page
              ? opened
              : new Refused("manifest_mismatch", "the index page has another number");
          } catch (error) {
            if (error instanceof RecordIndexError) {
              return new Refused(
                error.code === "index_mismatch" ? "manifest_mismatch" : "envelope_invalid",
                error.message,
              );
            }
            throw error;
          }
        }),
      ),
    );
    // Pages are in upload order: a later page's entry for the same object wins.
    const entries = new Map<string, RecordIndexPage["entries"][number]>();
    for (const page of pages) for (const entry of page.entries) entries.set(entry.uri, entry);
    this.#indexes.set(generation, { entries: [...entries.values()] });
    const timeline = await Promise.all(
      Array.from({ length: file.timeline_pages }, (_, page) =>
        this.#getChecked(generation, recordTimelineUri(page), TIMELINE_PAGE_MAX_BYTES, signal, (body) => {
          const parsed = recordTimelinePageSchema.safeParse(parseJson(body));
          if (!parsed.success) return new Refused("invalid_response", "a timeline page does not match its schema");
          const value = parsed.data;
          if (value.recording_id !== recordingId || value.generation !== generation || value.page !== page) {
            return new Refused("manifest_mismatch", "a timeline page names another recording, generation or page");
          }
          return value;
        }),
      ),
    );
    const startUs = BigInt(file.started_at_ms) * 1000n;
    return {
      generation,
      sessionId: key.session_id,
      file,
      startUs,
      endUs: startUs + BigInt(file.duration_ms) * 1000n,
      tracks: new Map(file.tracks.map((track) => [track.track_id, track.chunks])),
      timeline,
    };
  }

  /** The records of chunk `chunk` of a track, checked against the generation's index; cached. */
  chunk(generation: number, trackId: string, chunk: number, signal?: AbortSignal): Promise<SFrameChunkRecord[]> {
    const uri = recordChunkUri(trackId, chunk);
    const cacheKey = `g${generation}/${uri}`;
    const cached = this.#chunks.get(cacheKey);
    if (cached) {
      // Most recently used last.
      this.#chunks.delete(cacheKey);
      this.#chunks.set(cacheKey, cached);
      return cached.records;
    }
    const entry = { records: Promise.resolve<SFrameChunkRecord[]>([]), bytes: 0 };
    entry.records = this.#getChecked(generation, uri, CHUNK_MAX_BYTES, signal, (body) => {
      const records = parseSFrameChunk(body);
      if (!records) return new Refused("invalid_response", "the chunk is not a beam-sframe-chunk/v1 chunk");
      entry.bytes = body.length;
      return records;
    }).then(
      (records) => {
        this.#cachedBytes += entry.bytes;
        this.#evict();
        return records;
      },
      (error: unknown) => {
        if (this.#chunks.get(cacheKey) === entry) this.#chunks.delete(cacheKey);
        throw error;
      },
    );
    this.#chunks.set(cacheKey, entry);
    return entry.records;
  }

  #evict(): void {
    for (const [key, entry] of this.#chunks) {
      if (this.#cachedBytes <= CHUNK_CACHE_BYTES) return;
      if (entry.bytes === 0) continue;
      this.#chunks.delete(key);
      this.#cachedBytes -= entry.bytes;
    }
  }

  /** `#get`, the body first checked against the generation's index. */
  #getChecked<T>(
    generation: number,
    uri: string,
    maxBytes: number,
    signal: AbortSignal | undefined,
    accept: (body: Uint8Array) => T | Refused,
  ): Promise<T> {
    return this.#get(generation, uri, maxBytes, signal, async (body) => {
      const index = this.#indexes.get(generation);
      if (!index || !(await checkRecordObject(index, uri, body))) {
        return new Refused("segment_hash_mismatch", `${uri} does not match the recording's signed index`);
      }
      return accept(body);
    });
  }

  /**
   * GETs `g<generation>/<path>` from the current edge, then from each other edge: on a network error, a 5xx or 429,
   * or a body `accept` refuses. 401 asks the token source for a new token once; 401, 403 and 404 end the request.
   */
  async #get<T>(
    generation: number,
    path: string,
    maxBytes: number,
    signal: AbortSignal | undefined,
    accept: (body: Uint8Array) => Promise<T | Refused>,
  ): Promise<T> {
    const { tokens, onIntegrityFailed } = this.#deps;
    const object = `g${generation}/${path}`;
    const tried = new Set<string>();
    let refreshed = false;
    let failure: BeamMediaError | undefined;
    for (let edge = this.#edges.current; edge && !tried.has(edge.node_id); edge = this.#edges.current) {
      const base = edge.url.endsWith("/") ? edge.url : `${edge.url}/`;
      const url = new URL(object, base).toString();
      let response: { status: number; ok: boolean; body: Uint8Array };
      try {
        const { token } = await tokens.get("refresh", signal);
        response = await this.#limited(() =>
          mediaFetchBody(this.#deps.fetch, url, {
            method: "GET",
            headers: bearer(token),
            maxBytes,
            timeoutMs: REQUEST_TIMEOUT_MS,
            ...(signal ? { signal } : {}),
          }),
        );
      } catch (error) {
        if (!isMediaError(error, "network", "timeout", "invalid_response")) throw error;
        failure = error;
        tried.add(edge.node_id);
        this.#edges.fail(edge.node_id);
        continue;
      }
      if (response.status === 401 && !refreshed && tokens.refreshable) {
        refreshed = true;
        await tokens.get("refresh", signal, true);
        continue;
      }
      if (response.status === 401 || response.status === 403) {
        throw new BeamMediaError("credential_invalid", "The CDN refused the media token for this recording.", {
          status: response.status,
        });
      }
      if (response.status === 404) {
        throw new BeamMediaError("not_found", `The recording has no ${object}.`, { status: 404 });
      }
      if (!response.ok) {
        failure = new BeamMediaError(
          response.status === 429 ? "rate_limited" : "unavailable",
          `${object}: HTTP ${response.status}.`,
          {
            status: response.status,
          },
        );
        tried.add(edge.node_id);
        this.#edges.fail(edge.node_id);
        continue;
      }
      const accepted = await accept(response.body);
      if (accepted instanceof Refused) {
        onIntegrityFailed?.({ code: accepted.code, uri: object });
        failure = new BeamMediaError(accepted.code, `${object}: ${accepted.message}.`);
        tried.add(edge.node_id);
        this.#edges.fail(edge.node_id);
        continue;
      }
      this.#noteEdge(edge.node_id, edge.region, edge.rank);
      return accepted;
    }
    // Every edge failed this object: the next request starts over from the best one.
    this.#edges.clearFailures();
    this.#edges.update(this.#deps.record.edges);
    throw failure ?? new BeamMediaError("network", "No edge serves this recording.");
  }

  #noteEdge(nodeId: string, region: string, rank: number): void {
    if (this.#reportedEdge === nodeId) return;
    this.#reportedEdge = nodeId;
    this.#deps.onEdge?.({ region, rank });
  }

  async #limited<T>(run: () => Promise<T>): Promise<T> {
    while (this.#inFlight >= MAX_CONCURRENT_REQUESTS) {
      await new Promise<void>((resolve) => this.#waiting.push(resolve));
    }
    this.#inFlight += 1;
    try {
      return await run();
    } finally {
      this.#inFlight -= 1;
      this.#waiting.shift()?.();
    }
  }
}

function parseJson(body: Uint8Array): unknown {
  try {
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
  } catch {
    return undefined;
  }
}
