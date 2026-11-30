/**
 * HTTP for media endpoints: deadlines, abort propagation and the media error
 * body. Directory, WHIP/WHEP, ICE, beacons, key and content-key requests all go
 * through `mediaFetch`.
 */

import { BeamAbortError } from "../core/errors/index.js";
import { BeamMediaError, mediaErrorFromResponse } from "./errors.js";

export interface MediaFetchOptions extends RequestInit {
  /** Deadline for the whole request, headers and body. Default 15 s. */
  timeoutMs?: number;
}

/**
 * `fetch` with a deadline. Rejects with `BeamMediaError("network")` when no
 * response arrives, `("timeout")` past the deadline, `BeamAbortError` when the
 * caller's signal fires. Never throws on an HTTP status: see `expectOk`.
 */
export async function mediaFetch(
  fetchImpl: typeof fetch,
  url: string,
  options: MediaFetchOptions = {},
): Promise<Response> {
  const { timeoutMs = 15_000, signal, ...init } = options;
  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);
  const onAbort = (): void => controller.abort();
  if (signal) {
    if (signal.aborted) controller.abort();
    else signal.addEventListener("abort", onAbort, { once: true });
  }
  try {
    return await fetchImpl(url, { ...init, signal: controller.signal });
  } catch (error) {
    if (signal?.aborted) throw new BeamAbortError(undefined, error);
    if (timedOut) throw new BeamMediaError("timeout", `No answer from ${hostOf(url)} within ${timeoutMs} ms.`);
    throw new BeamMediaError("network", `Could not reach ${hostOf(url)}.`, { cause: error });
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onAbort);
  }
}

export interface MediaFetchBodyOptions extends MediaFetchOptions {
  /** Largest body accepted; a longer one (or a longer `Content-Length`) fails with `invalid_response`. */
  maxBytes: number;
}

/**
 * `mediaFetch` whose deadline covers the body too, read up to `maxBytes`.
 * Resolves with the status and the body bytes, whatever the status.
 */
export async function mediaFetchBody(
  fetchImpl: typeof fetch,
  url: string,
  options: MediaFetchBodyOptions,
): Promise<{ status: number; ok: boolean; body: Uint8Array }> {
  const { timeoutMs = 15_000, signal, maxBytes, ...init } = options;
  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);
  const onAbort = (): void => controller.abort();
  if (signal) {
    if (signal.aborted) controller.abort();
    else signal.addEventListener("abort", onAbort, { once: true });
  }
  const tooLarge = (): BeamMediaError =>
    new BeamMediaError("invalid_response", `${hostOf(url)} answered more than ${maxBytes} bytes.`);
  try {
    const response = await fetchImpl(url, { ...init, signal: controller.signal });
    const announced = Number(response.headers.get("content-length"));
    if (Number.isFinite(announced) && announced > maxBytes) {
      controller.abort();
      throw tooLarge();
    }
    const reader = response.body?.getReader();
    if (!reader) {
      const whole = new Uint8Array(await response.arrayBuffer());
      if (whole.byteLength > maxBytes) throw tooLarge();
      return { status: response.status, ok: response.ok, body: whole };
    }
    const chunks: Uint8Array[] = [];
    let total = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw tooLarge();
      }
      chunks.push(value);
    }
    const body = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      body.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return { status: response.status, ok: response.ok, body };
  } catch (error) {
    if (error instanceof BeamMediaError && !timedOut) throw error;
    if (signal?.aborted) throw new BeamAbortError(undefined, error);
    if (timedOut) throw new BeamMediaError("timeout", `No answer from ${hostOf(url)} within ${timeoutMs} ms.`);
    throw new BeamMediaError("network", `Could not reach ${hostOf(url)}.`, { cause: error });
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onAbort);
  }
}

/** Returns the response when it is 2xx, else throws the media error it carries. */
export async function expectOk(response: Response, what: string): Promise<Response> {
  if (response.ok) return response;
  throw await mediaErrorFromResponse(response, what);
}

/** `Authorization: Bearer …` plus any extra headers. */
export function bearer(token: string, extra: Record<string, string> = {}): Record<string, string> {
  return { Authorization: `Bearer ${token}`, ...extra };
}

/** Host part of a URL for messages: never the path or query, which may hold credentials. */
export function hostOf(url: string): string {
  try {
    return new URL(url).host;
  } catch {
    return "the media server";
  }
}

export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new BeamAbortError());
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(new BeamAbortError());
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
