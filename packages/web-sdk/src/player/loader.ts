/**
 * The Beam loader for hls.js.
 *
 * Every request hls.js makes goes through here, so the player can:
 *
 * - steer: send each request to the edge the directory ranked best for this
 *   viewer, and fail over to the next one (then re-join the directory,
 *   excluding failed edges) without the viewer doing anything;
 * - authorise: put the media token on the multivariant playlist only, and keep
 *   the edge's playback credential (`pc=`) fresh on media playlists
 *   (docs/media-delivery.md section 12.1);
 * - verify: check every init segment, segment and part against the packager's
 *   signed manifest before hls.js sees a byte, and fetch a tampered object
 *   again from another edge (section 11.3).
 *
 * A recording played with an intro or an outro (`clips.ts`) gets each media
 * playlist composed with the app's clips after the verifier indexed Beam's own;
 * the clips' objects are the app's and go straight to their URLs.
 *
 * Deadlines come from hls.js's load policy, checked for non-finite numbers,
 * except for LL-HLS blocking playlist reloads: those wait up to the edge's hold
 * limit (3 × the target duration, section 12) plus a margin (`timeouts.ts`).
 */

import type { Logger } from "../core/logger/index.js";
import { HLS_TOKEN_QUERY_PARAMETER, RECEIPT_GRANT_QUERY_PARAMETER } from "../media/contracts/wire.js";
import { PLAYBACK_QUERY_PARAMETER, PLAYBACK_TAG_QUERY_PARAMETER } from "../media/contracts/signed.js";
import { BeamMediaError, isMediaError, mediaErrorFromResponse } from "../media/errors.js";
import type { MediaTokenSource } from "../media/token.js";
import type { EdgeSet } from "./edges.js";
import type { ClipTimeline } from "./clips.js";
import type { HlsLoader, HlsLoaderCallbacks, HlsLoaderConfiguration, HlsLoaderContext, HlsLoaderStats } from "./hls.js";
import { newStats } from "./hls.js";
import { MANIFEST_WRONG_WINDOW } from "./integrity.js";
import type { SegmentVerifier } from "./integrity.js";
import type { HlsReceipts, HlsRequestMeter } from "./receipts.js";
import { bodyDeadlineMs, isBlockingRequest, requestDeadlines, targetDurationOf } from "./timeouts.js";
import type { HoldLimits, RequestDeadlines } from "./timeouts.js";

export interface LoaderRuntime {
  edges: EdgeSet;
  tokens: MediaTokenSource;
  verifier: SegmentVerifier;
  /** Hold limits of blocking playlist reloads, from the target duration of each rendition's playlist. */
  holds: HoldLimits;
  fetch: typeof fetch;
  logger: Logger;
  /** The playback credential the edges issued with the latest multivariant playlist. */
  credential: { value: string | null };
  /** The playback tag of the latest media playlist (section 12.4); null: its node tags nothing. */
  tag: { value: string | null };
  receipts: HlsReceipts;
  /** The app's intro and outro around a recording, or null. */
  clips: ClipTimeline | null;
  /** Re-joins the directory (new edges, new manifest keys). Resolves false when it could not. */
  rejoin(reason: string): Promise<boolean>;
  /** Fetches the multivariant playlist again with a fresh token to renew the credential. */
  refreshCredential(): Promise<boolean>;
  onBytes(bytes: number): void;
  /** A segment or part arrived and verified: playback is making progress. */
  onMedia(): void;
  onIntegrityFailure(code: string, uri: string): void;
  onEdgeFailover(): void;
  /** The multivariant playlist loaded from the current edge (the first one: the player's first edge). */
  onMasterLoaded(): void;
  onFatal(error: BeamMediaError): void;
}

type RequestKind = "master" | "playlist" | "fragment" | "other";

/** `/v1/hls/<session>/<rendition>/<file>`, or `<rendition>/g<generation>/<file>` for a recording (section 9.5). */
const HLS_PATH = /\/v1\/hls\/[A-Za-z0-9_-]{1,64}\/([a-z0-9_-]{1,32})\/((?:g[1-9][0-9]?\/)?[A-Za-z0-9._-]{1,128})$/;
const MANIFEST_CODES = new Set(["envelope_invalid", "manifest_mismatch", "manifest_stale"]);

function classify(context: HlsLoaderContext): RequestKind {
  if (context.type === "manifest") return "master";
  if (context.type === "level" || context.type === "audioTrack" || context.type === "subtitleTrack") return "playlist";
  if (context.frag !== undefined || context.type === "media-fragment") return "fragment";
  return "other";
}

function withParam(url: string, name: string, value: string | null): string {
  try {
    const parsed = new URL(url);
    if (value === null) parsed.searchParams.delete(name);
    else parsed.searchParams.set(name, value);
    return parsed.toString();
  } catch {
    return url;
  }
}

/** The credential the edge wrote into the variant URIs of a multivariant playlist. */
export function credentialOf(playlist: string): string | null {
  const match = new RegExp(`[?&]${PLAYBACK_QUERY_PARAMETER}=([^&\\s"#]+)`).exec(playlist);
  if (!match?.[1]) return null;
  try {
    return decodeURIComponent(match[1]);
  } catch {
    return null;
  }
}

const TAGGED_URI = new RegExp(`[?&]${PLAYBACK_TAG_QUERY_PARAMETER}=([A-Za-z0-9_-]{16})(?=["&\\s]|$)`);

/** The playback tag the node put on the object URIs of a media playlist (section 12.4), or null. */
export function playbackTagOf(playlist: string): string | null {
  return TAGGED_URI.exec(playlist)?.[1] ?? null;
}

/** The whole body, its bytes counted as they arrive when the player signs receipts. */
async function readBody(response: Response, meter: HlsRequestMeter | undefined): Promise<ArrayBuffer> {
  const reader = meter ? response.body?.getReader() : undefined;
  if (!meter || !reader) {
    const body = await response.arrayBuffer();
    meter?.received(body.byteLength);
    return body;
  }
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    meter.received(value.byteLength);
    chunks.push(value);
    total += value.byteLength;
  }
  const body = new Uint8Array(new ArrayBuffer(total));
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body.buffer;
}

interface Fetched {
  status: number;
  headers: Headers;
  body: ArrayBuffer;
}

export function createBeamLoader(runtime: LoaderRuntime): new (config: unknown) => HlsLoader {
  return class BeamLoader implements HlsLoader {
    context: HlsLoaderContext | null = null;
    stats: HlsLoaderStats = newStats();
    #callbacks: HlsLoaderCallbacks | undefined;
    #controller: AbortController | undefined;
    #headers: Headers | undefined;
    #done = false;

    constructor(_config: unknown) {}

    load(context: HlsLoaderContext, config: HlsLoaderConfiguration, callbacks: HlsLoaderCallbacks): void {
      this.context = context;
      this.#callbacks = callbacks;
      this.stats = newStats();
      this.stats.loading.start = performance.now();
      this.#done = false;
      void this.#run(context, config).catch((error: unknown) => {
        if (this.#done || this.stats.aborted) return;
        runtime.logger.debug("loader failed", error);
        this.#fail({ code: 0, text: error instanceof Error ? error.message : "load failed" });
      });
    }

    abort(): void {
      if (this.#done || this.stats.aborted) return;
      this.stats.aborted = true;
      this.#controller?.abort();
      const context = this.context;
      const callbacks = this.#callbacks;
      this.#done = true;
      if (context) callbacks?.onAbort?.(this.stats, context, null);
    }

    destroy(): void {
      this.#done = true;
      this.#controller?.abort();
      this.#callbacks = undefined;
      this.context = null;
    }

    getResponseHeader(name: string): string | null {
      return this.#headers?.get(name) ?? null;
    }

    #fail(error: { code: number; text: string }): void {
      if (this.#done) return;
      this.#done = true;
      const context = this.context;
      if (context) this.#callbacks?.onError(error, context, null, this.stats);
    }

    #timeout(): void {
      if (this.#done) return;
      this.#done = true;
      const context = this.context;
      if (context) this.#callbacks?.onTimeout(this.stats, context, null);
    }

    #succeed(url: string, data: string | ArrayBuffer, status: number): void {
      if (this.#done) return;
      this.#done = true;
      const context = this.context;
      this.stats.loading.end = performance.now();
      if (context) this.#callbacks?.onSuccess({ url, data, code: status }, this.stats, context, null);
    }

    async #fetch(url: string, deadlines: RequestDeadlines, meter?: HlsRequestMeter): Promise<Fetched> {
      const controller = new AbortController();
      this.#controller = controller;
      let timedOut = false;
      const started = performance.now();
      let timer = setTimeout(() => {
        timedOut = true;
        controller.abort();
      }, deadlines.ttfbMs);
      try {
        const response = await runtime.fetch(url, { signal: controller.signal, cache: "no-store" });
        clearTimeout(timer);
        const first = performance.now();
        if (this.stats.loading.first === 0) this.stats.loading.first = first;
        timer = setTimeout(
          () => {
            timedOut = true;
            controller.abort();
          },
          bodyDeadlineMs(deadlines, first - started),
        );
        const body = await readBody(response, meter);
        return { status: response.status, headers: response.headers, body };
      } catch (error) {
        if (this.stats.aborted) throw new BeamMediaError("closed", "aborted");
        throw new BeamMediaError(timedOut ? "timeout" : "network", timedOut ? "Edge timed out." : "Edge unreachable.", {
          cause: error,
        });
      } finally {
        clearTimeout(timer);
        meter?.end();
      }
    }

    async #run(context: HlsLoaderContext, config: HlsLoaderConfiguration): Promise<void> {
      const kind = classify(context);
      // A blocking playlist reload is held at the edge up to its hold limit: that is its deadline.
      const blocking = kind === "playlist" && isBlockingRequest(context.url);
      const deadlines = requestDeadlines(
        config,
        blocking ? runtime.holds.blockingTimeoutMs(renditionOf(context.url)) : undefined,
      );
      if (
        context.url.startsWith("data:") ||
        runtime.clips?.owns(context.url) ||
        (kind === "other" && !HLS_PATH.test(new URL(context.url).pathname))
      ) {
        return this.#plain(context, deadlines);
      }
      let rejoined = false;
      let rekeyed = false;
      let tokenRefreshed = false;
      let credentialRefreshed = false;
      const maxAttempts = Math.max(3, runtime.edges.size + 2);
      for (let attempt = 0; attempt < maxAttempts && !this.#done; attempt += 1) {
        this.stats.retry = attempt;
        const edge = runtime.edges.current;
        let url = runtime.edges.rewrite(context.url);
        let meter: HlsRequestMeter | undefined;
        if (kind === "master") {
          let token: string;
          try {
            token = (await runtime.tokens.get("refresh")).token;
          } catch (error) {
            const failure = isMediaError(error) ? error : new BeamMediaError("token_expired", "No usable media token.");
            // An aborted or finished load (the instance was replaced or closed) reports nothing.
            if (this.#done || this.stats.aborted) return;
            runtime.onFatal(failure);
            this.#fail({ code: 401, text: failure.mediaCode });
            return;
          }
          const grant = runtime.receipts.grantFor(token);
          url = withParam(url, HLS_TOKEN_QUERY_PARAMETER, token);
          if (grant) url = withParam(url, RECEIPT_GRANT_QUERY_PARAMETER, grant.value);
          meter = runtime.receipts.request(url, grant);
        } else {
          if (kind === "playlist" && runtime.credential.value)
            url = withParam(url, PLAYBACK_QUERY_PARAMETER, runtime.credential.value);
          meter = runtime.receipts.request(url);
        }

        const failover = async (reason: string): Promise<boolean> => {
          if (runtime.edges.fail(edge?.node_id)) {
            runtime.onEdgeFailover();
            runtime.logger.info("edge failover", { reason });
            return true;
          }
          if (!rejoined) {
            rejoined = true;
            return runtime.rejoin(reason);
          }
          return false;
        };

        let fetched: Fetched;
        try {
          fetched = await this.#fetch(url, deadlines, meter);
        } catch (error) {
          if (this.stats.aborted || this.#done) return;
          if (await failover(isMediaError(error) ? error.mediaCode : "network")) continue;
          if (isMediaError(error, "timeout")) this.#timeout();
          else this.#fail({ code: 0, text: "network error" });
          return;
        }
        this.#headers = fetched.headers;

        if (fetched.status >= 200 && fetched.status < 300) {
          this.stats.loaded = fetched.body.byteLength;
          this.stats.total = fetched.body.byteLength;
          this.stats.chunkCount += 1;
          runtime.onBytes(fetched.body.byteLength);
          const responseUrl = withParam(
            withParam(url, HLS_TOKEN_QUERY_PARAMETER, null),
            RECEIPT_GRANT_QUERY_PARAMETER,
            null,
          );
          if (kind === "fragment") {
            const verdict = await this.#verify(responseUrl, fetched.body, this.#controller?.signal);
            if (this.stats.aborted || this.#done) return;
            if (verdict === "ok") {
              runtime.onMedia();
              this.#succeed(responseUrl, slice(fetched.body, context), fetched.status);
              return;
            }
            if (verdict === "rekey" && !rekeyed) {
              rekeyed = true;
              // The packager may have moved (new node or key): new manifest_keys first (section 11.3).
              if (await runtime.rejoin("manifest keys")) continue;
            }
            if (await failover(verdict === "mismatch" ? "segment_hash_mismatch" : "manifest")) continue;
            this.#fail({ code: 0, text: verdict === "mismatch" ? "segment_hash_mismatch" : "manifest_mismatch" });
            return;
          }
          const text = new TextDecoder().decode(fetched.body);
          let served = text;
          if (kind === "master") {
            const credential = credentialOf(text);
            if (credential) runtime.credential.value = credential;
            runtime.clips?.noteMaster(text);
            meter?.opened();
            runtime.onMasterLoaded();
          } else if (kind === "playlist") {
            // Which init each segment uses (live) and the page of each object (VOD), for the verifier:
            // Beam's own playlist, never the one composed with the app's clips.
            const rendition = renditionOf(responseUrl);
            runtime.tag.value = playbackTagOf(text);
            runtime.receipts.playlist(url, targetDurationOf(text));
            if (rendition) {
              runtime.verifier.notePlaylist(rendition, text);
              runtime.holds.note(rendition, text);
              if (runtime.clips) served = runtime.clips.compose(rendition, text);
            }
          }
          this.#succeed(responseUrl, context.responseType === "arraybuffer" ? fetched.body : served, fetched.status);
          return;
        }

        const status = fetched.status;
        if (status === 401 || status === 403) {
          // The body was read already: the error is parsed from it.
          const error = await mediaErrorFromResponse(
            new Response(fetched.body, { status, headers: fetched.headers }),
            "Playlist",
          );
          if (isMediaError(error, "receipt_missing", "receipt_mismatch")) runtime.receipts.refused(url);
          if (kind === "master") {
            if (error.mediaCode === "token_expired" && runtime.tokens.refreshable && !tokenRefreshed) {
              tokenRefreshed = true;
              await runtime.tokens.get("refresh", undefined, true);
              continue;
            }
            // An aborted or finished load (the instance was replaced or closed) reports nothing.
            if (this.#done || this.stats.aborted) return;
            runtime.onFatal(error);
            this.#fail({ code: status, text: error.mediaCode });
            return;
          }
          if (kind === "playlist" && !credentialRefreshed) {
            credentialRefreshed = true;
            if (await runtime.refreshCredential()) continue;
            // An aborted or finished load (the instance was replaced or closed) reports nothing.
            if (this.#done || this.stats.aborted) return;
            runtime.onFatal(error);
            this.#fail({ code: status, text: error.mediaCode });
            return;
          }
        }
        if (status === 410) {
          // An aborted or finished load (the instance was replaced or closed) reports nothing.
          if (this.#done || this.stats.aborted) return;
          runtime.onFatal(new BeamMediaError("session_ended", "The broadcast ended.", { status }));
          this.#fail({ code: status, text: "session_ended" });
          return;
        }
        if (status === 429 || status >= 500 || status === 401 || status === 403) {
          if (await failover(`http ${status}`)) continue;
        }
        this.#fail({ code: status, text: `HTTP ${status}` });
        return;
      }
      this.#fail({ code: 0, text: "every edge failed" });
    }

    /** `signal`: the request's own (aborting the load aborts its manifest fetch too). */
    async #verify(
      url: string,
      body: ArrayBuffer,
      signal: AbortSignal | undefined,
    ): Promise<"ok" | "mismatch" | "rekey" | "manifest"> {
      let path: string;
      try {
        path = new URL(url).pathname;
      } catch {
        return "manifest";
      }
      const match = HLS_PATH.exec(path);
      if (!match?.[1] || !match[2]) return "manifest";
      const rendition = match[1];
      const uri = match[2];
      const renditionUrl = url.slice(0, url.indexOf(path) + path.length - uri.length).replace(/\?.*$/, "");
      try {
        const ok = await runtime.verifier.check(renditionUrl, rendition, uri, new Uint8Array(body), signal);
        if (ok) return "ok";
        runtime.onIntegrityFailure("segment_hash_mismatch", uri);
        return "mismatch";
      } catch (error) {
        if (isMediaError(error) && MANIFEST_CODES.has(error.mediaCode)) {
          runtime.onIntegrityFailure(error.mediaCode, uri);
          // A stale manifest or one windowed elsewhere is the edge's: ask another edge. Anything else may be a
          // new packager key: re-join for new manifest_keys first (section 11.3).
          const edgeOnly =
            error.mediaCode === "manifest_stale" ||
            (error.mediaCode === "manifest_mismatch" && error.detail === MANIFEST_WRONG_WINDOW);
          return edgeOnly ? "manifest" : "rekey";
        }
        return "manifest";
      }
    }

    async #plain(context: HlsLoaderContext, deadlines: RequestDeadlines): Promise<void> {
      try {
        const fetched = await this.#fetch(context.url, deadlines);
        this.#headers = fetched.headers;
        if (fetched.status < 200 || fetched.status >= 300) {
          this.#fail({ code: fetched.status, text: `HTTP ${fetched.status}` });
          return;
        }
        this.stats.loaded = fetched.body.byteLength;
        this.stats.total = fetched.body.byteLength;
        this.#succeed(
          context.url,
          context.responseType === "arraybuffer" ? fetched.body : new TextDecoder().decode(fetched.body),
          fetched.status,
        );
      } catch (error) {
        if (this.stats.aborted) return;
        if (isMediaError(error, "timeout")) this.#timeout();
        else this.#fail({ code: 0, text: "network error" });
      }
    }
  };
}

/** The rendition of a media playlist URL (`/v1/hls/<session>/<rendition>/playlist.m3u8`). */
export function renditionOf(url: string): string | null {
  try {
    return HLS_PATH.exec(new URL(url).pathname)?.[1] ?? null;
  } catch {
    return null;
  }
}

/**
 * The byte range hls.js asked for, cut from the verified whole object. hls.js
 * sets `rangeStart: 0, rangeEnd: 0` on every fragment and part context and
 * means a range only when `rangeEnd` is non-zero (end exclusive), as its own
 * loaders read it: `0` is not an empty range.
 */
function slice(body: ArrayBuffer, context: HlsLoaderContext): ArrayBuffer {
  const end = context.rangeEnd;
  if (end === undefined || !Number.isFinite(end) || end <= 0) return body;
  const start = context.rangeStart !== undefined && Number.isFinite(context.rangeStart) ? context.rangeStart : 0;
  return body.slice(start, end);
}
