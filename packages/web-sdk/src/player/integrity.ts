/**
 * Segment integrity (docs/media-delivery.md section 11.3).
 *
 * Edges are miners, so nothing they serve is trusted until a manifest signed by
 * the packager's node key vouches for it. For every init segment, segment and
 * part the player plays, this module finds (or fetches) a verified
 * `beam-segment-manifest/v1` for its rendition and compares SHA-256 of the body
 * with the manifest entry.
 *
 * Manifests are verified with `verifySegmentManifest` against the join
 * response's `manifest_keys` entries: the packager key, the `session_id` the
 * manifests carry (for a recording, the live session) and the packager
 * `node_id`. Live manifests must not go below the highest sequence already
 * accepted for the rendition; VOD pages must be the page asked for.
 *
 * - Live: one key (the join lists exactly one entry, without `generation`).
 *   A segment is checked against the window at its msn (`_HLS_msn`); an init
 *   segment against the window at the msn of a segment that uses it, taken from
 *   the media playlist, so a window never spans an init change (S34).
 * - Recording (VOD): the playlist stitches packager generations; the objects of
 *   generation `g` live under `<rendition>/g<g>/` and their pages are
 *   `<rendition>/g<g>/manifest.json?page=<k>`, signed with the `manifest_keys`
 *   entry of generation `g` (S32). Page `k` is local to the generation: each run
 *   of segments with the same EXT-X-MAP is cut into chunks of 256, so the page
 *   of a segment comes from the playlist alone.
 * - Init segments are named after their content (`init_<first 16 hex of the
 *   SHA-256>.mp4`): a body that does not match its own name is refused too.
 */

import type { Logger } from "../core/logger/index.js";
import { decodeB64url } from "../media/contracts/encoding.js";
import { ManifestError, checkSegment, segmentInitUri, verifySegmentManifest } from "../media/contracts/signed.js";
import type { SignedEnvelope } from "../media/contracts/signed.js";
import {
  INIT_URI_PATTERN,
  MANIFEST_VOD_PAGE_SEGMENTS,
  segmentManifestSchema,
  signedEnvelopeSchema,
} from "../media/contracts/wire.js";
import type { SegmentManifest } from "../media/contracts/wire.js";
import { BeamMediaError } from "../media/errors.js";

export interface ManifestKey {
  node_id: string;
  session_id: string;
  public_key: string;
  /** Recordings only: the packager generation whose pages (under `g<generation>/`) this key signed. */
  generation?: number;
}

/** What the verifier asks the loader for: a manifest JSON of `rendition` with `query`, from the current edge. */
export type ManifestFetcher = (manifestUrl: string, signal?: AbortSignal) => Promise<unknown>;

interface VerifyKey {
  key: Uint8Array;
  entry: ManifestKey;
}

interface RenditionState {
  live: SegmentManifest[];
  /** Highest live sequence accepted. */
  minSequence: number;
  /** first_msn of the newest live window accepted; older segments are a DVR seek. */
  newestWindowFirst: number;
  pages: Map<number, SegmentManifest>;
  firstMsn: number | undefined;
  pageCount: number | undefined;
}

/** What a media playlist says about its objects (URIs relative to the rendition directory). */
interface PlaylistIndex {
  /** Live: init URI → msn of the newest segment that uses it. */
  initMsn: Map<string, number>;
  /** VOD: object URI (`g<g>/seg_<msn>.m4s`, `g<g>/init_<v>.mp4`) → generation and page. */
  pages: Map<string, { generation: number | null; page: number }>;
}

const LIVE_CACHE = 8;
/** `detail` of the `manifest_mismatch` thrown for a manifest windowed elsewhere than its blocking point. */
export const MANIFEST_WRONG_WINDOW = "manifest_window";
const FILE = /^seg_(\d+)(?:\.(\d+))?\.m4s$/;
const GENERATION_DIR = /^g([1-9][0-9]?)\/(.+)$/;
const MAP_URI = /#EXT-X-MAP:.*?URI="([^"]+)"/;

/** `seg_<msn>.m4s` → {msn, part: null}, `seg_<msn>.<part>.m4s` → {msn, part}, else null (init). */
export function segmentPosition(uri: string): { msn: number; part: number | null } | null {
  const match = FILE.exec(uri);
  if (!match) return null;
  return { msn: Number(match[1]), part: match[2] === undefined ? null : Number(match[2]) };
}

/** `g<g>/<file>` → {generation, file}; any other URI → {generation: null, file: uri}. */
export function splitGeneration(uri: string): { generation: number | null; file: string } {
  const match = GENERATION_DIR.exec(uri);
  if (!match?.[1] || !match[2]) return { generation: null, file: uri };
  return { generation: Number(match[1]), file: match[2] };
}

/** A playlist URI made relative to the rendition directory (absolute URIs and queries reduced to the path tail). */
function relativeUri(raw: string): string {
  let uri = raw.trim().replace(/[?#].*$/, "");
  const scheme = /^[a-z][a-z0-9+.-]*:\/\/[^/]*/i.exec(uri);
  if (scheme) uri = uri.slice(scheme[0].length);
  // Keep `g<g>/<file>` or `<file>`: the part below the rendition directory.
  const parts = uri.split("/").filter((part) => part !== "" && part !== ".");
  const file = parts.at(-1) ?? "";
  const parent = parts.at(-2);
  return parent && /^g[1-9][0-9]?$/.test(parent) ? `${parent}/${file}` : file;
}

/**
 * Indexes a media playlist: for a live one, the newest msn of each init; for a
 * VOD one, the generation and the page of every segment and init (section 11.3:
 * each run of segments with the same init, within one generation, is cut into
 * chunks of 256; pages are numbered from 0 in each generation).
 */
export function indexPlaylist(text: string): PlaylistIndex {
  const index: PlaylistIndex = { initMsn: new Map(), pages: new Map() };
  let map: string | undefined;
  let runMap: string | undefined;
  let generation: number | null | undefined;
  let pagesBefore = 0;
  let inRun = 0;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line === "") continue;
    if (line.startsWith("#")) {
      const mapMatch = MAP_URI.exec(line);
      if (mapMatch?.[1]) map = relativeUri(mapMatch[1]);
      continue;
    }
    const uri = relativeUri(line);
    const { generation: segmentGeneration, file } = splitGeneration(uri);
    const position = segmentPosition(file);
    if (!position || position.part !== null) continue;
    if (map !== undefined) index.initMsn.set(map, position.msn);
    if (segmentGeneration !== generation) {
      generation = segmentGeneration;
      pagesBefore = 0;
      inRun = 0;
      runMap = map;
    } else if (map !== runMap) {
      pagesBefore += Math.ceil(inRun / MANIFEST_VOD_PAGE_SEGMENTS);
      inRun = 0;
      runMap = map;
    }
    const page = pagesBefore + Math.floor(inRun / MANIFEST_VOD_PAGE_SEGMENTS);
    inRun += 1;
    index.pages.set(uri, { generation: segmentGeneration, page });
    if (map !== undefined && !index.pages.has(map)) index.pages.set(map, { generation: segmentGeneration, page });
  }
  return index;
}

export class SegmentVerifier {
  #keys: VerifyKey[] = [];
  readonly #vod: boolean;
  readonly #fetch: ManifestFetcher;
  readonly #logger: Logger;
  readonly #renditions = new Map<string, RenditionState>();
  /** The latest media playlist of each rendition, indexed (kept across re-joins). */
  readonly #playlists = new Map<string, PlaylistIndex>();

  constructor(options: { keys: readonly ManifestKey[]; vod: boolean; fetchManifest: ManifestFetcher; logger: Logger }) {
    this.#vod = options.vod;
    this.#fetch = options.fetchManifest;
    this.#logger = options.logger.child("integrity");
    this.setKeys(options.keys);
  }

  /**
   * New `manifest_keys` from a re-join: forgets verified manifests and resets
   * the sequence floor. A live join uses exactly one key (the entry without
   * `generation`); a recording keeps one key per generation.
   */
  setKeys(keys: readonly ManifestKey[]): void {
    const usable = this.#vod ? keys : keys.filter((entry) => entry.generation === undefined).slice(0, 1);
    this.#keys = usable.flatMap((entry) => {
      const key = decodeB64url(entry.public_key);
      return key && key.length === 32 ? [{ key, entry }] : [];
    });
    this.#renditions.clear();
  }

  get hasKeys(): boolean {
    return this.#keys.length > 0;
  }

  /** Records the media playlist of `rendition` (live: init → msn; VOD: generation and page of each object). */
  notePlaylist(rendition: string, text: string): void {
    this.#playlists.set(rendition, indexPlaylist(text));
  }

  /**
   * Whether `body` is what the packager signed for `uri` (relative to the
   * rendition directory whose URL is `renditionUrl`, ending with `/`; for a
   * recording `g<g>/<file>`). Throws `BeamMediaError` with a manifest code when
   * no manifest verifies.
   */
  async check(
    renditionUrl: string,
    rendition: string,
    uri: string,
    body: Uint8Array,
    signal?: AbortSignal,
  ): Promise<boolean> {
    const { generation, file } = splitGeneration(uri);
    const manifest = await this.#manifestFor(renditionUrl, rendition, uri, generation, file, signal);
    if (INIT_URI_PATTERN.test(file) && manifest.init.uri === file && (await segmentInitUri(body)) !== file)
      return false;
    return checkSegment(manifest, file, body);
  }

  async #manifestFor(
    renditionUrl: string,
    rendition: string,
    uri: string,
    generation: number | null,
    file: string,
    signal?: AbortSignal,
  ): Promise<SegmentManifest> {
    const stateKey = generation === null ? rendition : `${rendition}/g${generation}`;
    const state = this.#state(stateKey);
    const position = segmentPosition(file);
    const cached = this.#cached(state, file);
    if (cached) return cached;
    if (this.#vod) {
      const base = generation === null ? renditionUrl : `${renditionUrl}g${generation}/`;
      const keys = this.#keysFor(generation);
      const page = this.#playlists.get(rendition)?.pages.get(uri)?.page;
      return this.#vodManifest(base, rendition, keys, state, file, position?.msn ?? null, page, signal);
    }

    // An init is checked with the window at a segment that uses it (a window never spans an init change).
    const msn = position?.msn ?? this.#playlists.get(rendition)?.initMsn.get(file);
    const query =
      msn === undefined
        ? ""
        : `?_HLS_msn=${msn}${position && position.part !== null ? `&_HLS_part=${position.part}` : ""}`;
    const minSequence = liveMinSequence(state, msn);
    const manifest = await this.#verify(
      `${renditionUrl}manifest.json${query}`,
      rendition,
      this.#keys,
      null,
      minSequence,
      signal,
    );
    // Asked at a blocking point, the answer must be windowed at it (section 11.3, S53): another window is
    // the edge answering another request, so another edge is asked (no re-join: the keys are fine).
    if (msn !== undefined && manifest.window.last_msn !== msn) {
      throw new BeamMediaError(
        "manifest_mismatch",
        `The segment manifest asked at msn ${msn} is windowed at ${manifest.window.last_msn}.`,
        { detail: MANIFEST_WRONG_WINDOW },
      );
    }
    if (!listed(manifest, file)) {
      throw new BeamMediaError("manifest_mismatch", `The signed manifest does not list ${uri}.`);
    }
    // Only a manifest that served its purpose sets floors.
    if (manifest.sequence >= state.minSequence) {
      state.minSequence = manifest.sequence;
      state.newestWindowFirst = Math.max(state.newestWindowFirst, manifest.window.first_msn);
    }
    state.live.push(manifest);
    if (state.live.length > LIVE_CACHE) state.live.shift();
    return manifest;
  }

  /** The keys that may sign generation `generation`'s pages (all keys for an object outside a generation directory). */
  #keysFor(generation: number | null): VerifyKey[] {
    if (generation === null) return this.#keys;
    const keys = this.#keys.filter(({ entry }) => entry.generation === generation);
    if (keys.length === 0) {
      throw new BeamMediaError(
        "manifest_mismatch",
        `The join response gave no manifest key for generation ${generation}.`,
      );
    }
    return keys;
  }

  async #vodManifest(
    base: string,
    rendition: string,
    keys: VerifyKey[],
    state: RenditionState,
    file: string,
    msn: number | null,
    knownPage: number | undefined,
    signal?: AbortSignal,
  ): Promise<SegmentManifest> {
    const page = async (index: number): Promise<SegmentManifest> => {
      const known = state.pages.get(index);
      if (known) return known;
      const manifest = await this.#verify(`${base}manifest.json?page=${index}`, rendition, keys, index, 0, signal);
      state.pages.set(index, manifest);
      if (index === 0) {
        state.firstMsn = manifest.window.first_msn;
        state.pageCount = manifest.page?.count;
      }
      return manifest;
    };
    if (knownPage !== undefined) {
      const manifest = await page(knownPage);
      if (listed(manifest, file)) return manifest;
      throw new BeamMediaError("manifest_mismatch", `Signed manifest page ${knownPage} does not list ${file}.`);
    }
    // No playlist seen for this object: search around the page its msn suggests.
    const first = await page(0);
    if (msn === null || listed(first, file)) return first;
    const count = state.pageCount ?? 1;
    const guess = Math.min(
      count - 1,
      Math.max(0, Math.floor((msn - (state.firstMsn ?? 0)) / MANIFEST_VOD_PAGE_SEGMENTS)),
    );
    for (const index of [guess, guess + 1, guess - 1]) {
      if (index < 0 || index >= count) continue;
      const manifest = await page(index);
      if (listed(manifest, file)) return manifest;
    }
    throw new BeamMediaError("manifest_mismatch", `No signed manifest page lists ${file}.`);
  }

  #cached(state: RenditionState, uri: string): SegmentManifest | undefined {
    for (let index = state.live.length - 1; index >= 0; index -= 1) {
      const manifest = state.live[index];
      if (manifest && listed(manifest, uri)) return manifest;
    }
    for (const manifest of state.pages.values()) if (listed(manifest, uri)) return manifest;
    return undefined;
  }

  async #verify(
    url: string,
    rendition: string,
    keys: readonly VerifyKey[],
    page: number | null,
    minSequence: number,
    signal?: AbortSignal,
  ): Promise<SegmentManifest> {
    if (keys.length === 0) throw new BeamMediaError("envelope_invalid", "The join response gave no manifest key.");
    const json = await this.#fetch(url, signal);
    const parsed = signedEnvelopeSchema.safeParse(json);
    if (!parsed.success) throw new BeamMediaError("envelope_invalid", "The segment manifest is not a signed envelope.");
    const envelope: SignedEnvelope = parsed.data;
    let failure: ManifestError | undefined;
    for (const { key, entry } of keys) {
      try {
        return await verifySegmentManifest(
          envelope,
          key,
          {
            session_id: entry.session_id,
            node_id: entry.node_id,
            rendition_id: rendition,
            min_sequence: minSequence,
            page,
          },
          (value) => segmentManifestSchema.parse(value),
        );
      } catch (error) {
        if (!(error instanceof ManifestError)) throw error;
        // A wrong key fails the signature; keep the most specific failure of the others.
        if (!failure || error.code !== "envelope_invalid") failure = error;
      }
    }
    const code = failure?.code ?? "envelope_invalid";
    this.#logger.warn("segment manifest refused", { code, rendition });
    throw new BeamMediaError(code, `The segment manifest of ${rendition} did not verify: ${code}.`);
  }

  #state(key: string): RenditionState {
    let state = this.#renditions.get(key);
    if (!state) {
      state = {
        live: [],
        minSequence: 0,
        newestWindowFirst: 0,
        pages: new Map(),
        firstMsn: undefined,
        pageCount: undefined,
      };
      this.#renditions.set(key, state);
    }
    return state;
  }
}

/**
 * The lowest `sequence` a live manifest windowed at `msn` may have
 * (docs/media-delivery.md 11.3, S53).
 *
 * - No blocking point (`manifest.json` without `_HLS_msn`, the newest window):
 *   the highest sequence accepted for the rendition (section 11.3).
 * - A segment older than the newest accepted window is a DVR seek: its
 *   manifest is legitimately older (0).
 * - Otherwise the highest sequence among accepted manifests windowed at a
 *   later segment. Edges and shields cache a blocking manifest response per
 *   blocking point (section 12: "as the playlist", shared): the answer for
 *   `_HLS_msn=m+1&_HLS_part=0` was signed when that part appeared, while the
 *   answer for an already passed `_HLS_msn=m` is signed now, so it can carry a
 *   higher sequence. Holding the later point to the earlier point's sequence
 *   refused valid manifests (`manifest_stale`) and failed edges over at every
 *   start. An edge still cannot answer for a segment with a manifest older
 *   than one accepted for a later segment.
 */
function liveMinSequence(state: RenditionState, msn: number | undefined): number {
  if (msn === undefined) return state.minSequence;
  if (msn < state.newestWindowFirst) return 0;
  let floor = 0;
  for (const manifest of state.live) {
    if (manifest.window.last_msn > msn) floor = Math.max(floor, manifest.sequence);
  }
  return floor;
}

function listed(manifest: SegmentManifest, uri: string): boolean {
  return manifest.init.uri === uri || manifest.entries.some((entry) => entry.uri === uri);
}
