/**
 * Sealing key epochs to a session's recording key (docs/media-delivery.md 9.14, S85).
 *
 * A publisher of a recorded `e2ee` session gets `recording_key` in its join response. Its SDK seals the 16-byte base
 * key of every epoch it installs to that X25519 key (HPKE base mode) and posts it once to `recording_key.url`, the
 * Media API's `/v1/media/recording-keys`, with its media token. Core keeps the sealed keys with the recording and cannot open
 * them; only the holder of the recording's private key can, when it plays the recording.
 *
 * The join response comes from Beam, so a key in it proves nothing about who holds its private key: whoever can add
 * `recording_key` to a join (Core, the directory, or the app server that created the session) would receive every
 * publisher's base keys. The SDK therefore seals only to a key the app pinned (`e2ee.recording.expectedKey`) or
 * approved (`e2ee.recording.approve`); `RecordingKeyGate` is the one place that decides, for every join that can start
 * sealing (the first join, a re-join, a stage promotion).
 */

import type { Logger } from "../../core/logger/index.js";
import { b64url, decodeB64url } from "../contracts/encoding.js";
import { recordingKeyId, sealRecordingKey } from "../contracts/record.js";
import type { JoinResponse } from "../contracts/wire.js";
import { bearer, hostOf, mediaFetch } from "../http.js";
import type { MediaTokenSource } from "../token.js";

export type JoinRecordingKey = NonNullable<JoinResponse["recording_key"]>;

/** A recording key a join offered, as `e2ee.recording.approve` receives it and `e2ee.recording_key_refused` reports it. */
export interface OfferedRecordingKey {
  sessionId: string;
  /** The X25519 public key, B64URL without padding (the `public_key` the session was created with). */
  publicKey: string;
  /** `recording_key_id`: the first 16 hex digits of SHA-256 of the key's 32 bytes. */
  recordingKeyId: string;
}

/**
 * Which recording key a publisher of an `e2ee` session may seal its key epochs to (S85). Without either field the SDK
 * seals to no key: a recorded session's join is refused its recording key (`e2ee.recording_key_refused`, reason
 * `not_configured`) and its recording cannot be played. When both are given, both must agree.
 */
export interface E2eeRecordingOptions {
  /**
   * The recording public key the app expects: the 32-byte X25519 key, as bytes or B64URL (the encoding of the join's
   * `recording_key.public_key` and of `createSession`'s `recording.public_key`). Any other key is refused (`mismatch`).
   */
  expectedKey?: Uint8Array | string;
  /**
   * Decides on a key the join offers; `true` seals to it. Called once per distinct key and session (the join waits
   * for it); `false`, a rejection or a throw refuses it (`rejected`).
   */
  approve?: (key: OfferedRecordingKey) => boolean | Promise<boolean>;
  /**
   * Called for every key refused, the first join's included (it is decided before `Call.join` or `Stage.join`
   * resolves, so before a listener of the session event `e2ee.recording_key_refused` can be added).
   */
  onRefused?: (refused: RecordingKeyRefused) => void;
}

/** Why the SDK sealed no key epoch to a join's recording key. */
export type RecordingKeyRefusalReason =
  /** The app gave neither `expectedKey` nor `approve`. */
  | "not_configured"
  /** The key is not `expectedKey` (or `expectedKey` is not a 32-byte key). */
  | "mismatch"
  /** `approve` returned false, rejected or threw. */
  | "rejected"
  /** The join's `recording_key_id` is not its key's. */
  | "invalid";

/** Payload of the session event `e2ee.recording_key_refused`. */
export interface RecordingKeyRefused extends OfferedRecordingKey {
  reason: RecordingKeyRefusalReason;
}

export interface RecordingKeyGateDeps {
  options: E2eeRecordingOptions | undefined;
  logger: Logger;
  onRefused: (refused: RecordingKeyRefused) => void;
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  a.forEach((byte, index) => {
    diff |= byte ^ (b[index] ?? 0);
  });
  return diff === 0;
}

/**
 * Decides whether the SDK may seal key epochs to a join's recording key: only to a key the app pinned or approved
 * (default deny). Each distinct key of a session is decided once; a refusal is reported once (warn log without the
 * key, and `onRefused`).
 */
export class RecordingKeyGate {
  readonly #deps: RecordingKeyGateDeps;
  readonly #decisions = new Map<string, Promise<boolean>>();

  constructor(deps: RecordingKeyGateDeps) {
    this.#deps = deps;
  }

  /** True when the app pinned or approved `key` for `sessionId`. Never throws. */
  allows(sessionId: string, key: JoinRecordingKey): Promise<boolean> {
    const id = `${sessionId} ${key.public_key} ${key.recording_key_id}`;
    let decision = this.#decisions.get(id);
    if (!decision) {
      decision = this.#decide({ sessionId, publicKey: key.public_key, recordingKeyId: key.recording_key_id });
      this.#decisions.set(id, decision);
    }
    return decision;
  }

  async #decide(offered: OfferedRecordingKey): Promise<boolean> {
    const reason = await this.#refusal(offered);
    if (reason === null) {
      this.#deps.logger.debug("recording key approved", { recording_key_id: offered.recordingKeyId });
      return true;
    }
    this.#deps.logger.warn("recording key refused: no key epoch is sealed to it", {
      reason,
      recording_key_id: offered.recordingKeyId,
    });
    for (const listener of [this.#deps.options?.onRefused, this.#deps.onRefused]) {
      try {
        listener?.({ ...offered, reason });
      } catch (error) {
        this.#deps.logger.warn("a recording key refusal listener threw", error);
      }
    }
    return false;
  }

  async #refusal(offered: OfferedRecordingKey): Promise<RecordingKeyRefusalReason | null> {
    const bytes = decodeB64url(offered.publicKey);
    if (!bytes || bytes.length !== 32 || (await recordingKeyId(bytes)) !== offered.recordingKeyId) return "invalid";
    const { expectedKey, approve } = this.#deps.options ?? {};
    if (expectedKey === undefined && approve === undefined) return "not_configured";
    if (expectedKey !== undefined) {
      const expected = typeof expectedKey === "string" ? decodeB64url(expectedKey) : expectedKey;
      if (!expected || expected.length !== 32 || !sameBytes(expected, bytes)) return "mismatch";
    }
    if (approve !== undefined) {
      try {
        if ((await approve({ ...offered })) !== true) return "rejected";
      } catch (error) {
        this.#deps.logger.warn("recording key approval failed", { error: String(error) });
        return "rejected";
      }
    }
    return null;
  }
}

/** Attempts per epoch before the SDK gives up on it (429, 5xx and network errors are retried). */
export const RECORDING_KEY_POST_ATTEMPTS = 8;
const BACKOFF_FIRST_MS = 1_000;
const BACKOFF_MAX_MS = 30_000;

export interface RecordingKeySealerDeps {
  sessionId: string;
  recordingKey: JoinRecordingKey;
  tokens: MediaTokenSource;
  fetch: typeof fetch;
  logger: Logger;
  /** Waits between attempts; tests pass a fake. */
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
}

function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const timer = setTimeout(done, ms);
    function done(): void {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    }
    signal.addEventListener("abort", done, { once: true });
  });
}

/** Seconds of a `Retry-After` header, in ms; null when absent or not a number of seconds. */
function retryAfterMs(response: Response): number | null {
  const value = response.headers.get("retry-after");
  if (value === null || !/^[0-9]{1,6}$/.test(value.trim())) return null;
  return Number(value.trim()) * 1_000;
}

/**
 * Seals and posts each epoch once. `seal` returns immediately; posts run in the background, one at a time, in the order
 * epochs were installed. A post answered 2xx is done; 429 (after its `Retry-After`), 5xx and network errors are
 * retried with exponential backoff; any other 4xx is final, as is a recording key whose id does not match it.
 */
export class RecordingKeySealer {
  readonly #deps: RecordingKeySealerDeps;
  readonly #sleep: (ms: number, signal: AbortSignal) => Promise<void>;
  readonly #abort = new AbortController();
  readonly #sealed = new Set<number>();
  readonly #queue: { epoch: number; baseKey: Uint8Array }[] = [];
  #running: Promise<void> | undefined;
  #keyChecked: Promise<Uint8Array | null> | undefined;

  constructor(deps: RecordingKeySealerDeps) {
    this.#deps = deps;
    this.#sleep = deps.sleep ?? abortableSleep;
  }

  /** Queues `epoch` for sealing unless it already was. */
  seal(epoch: number, baseKey: Uint8Array): void {
    if (this.#abort.signal.aborted || this.#sealed.has(epoch)) return;
    this.#sealed.add(epoch);
    this.#queue.push({ epoch, baseKey: baseKey.slice() });
    this.#running ??= this.#drain().finally(() => {
      this.#running = undefined;
    });
  }

  /** Resolves once every queued epoch was posted or given up on. */
  async idle(): Promise<void> {
    while (this.#running) await this.#running;
  }

  close(): void {
    this.#abort.abort();
    this.#queue.length = 0;
  }

  /** The recording key's bytes once its id checks out; null (never post) otherwise. */
  #publicKey(): Promise<Uint8Array | null> {
    this.#keyChecked ??= (async () => {
      const bytes = decodeB64url(this.#deps.recordingKey.public_key);
      if (!bytes || bytes.length !== 32 || (await recordingKeyId(bytes)) !== this.#deps.recordingKey.recording_key_id) {
        this.#deps.logger.error("recording key refused: its recording_key_id does not match it; no key is sealed");
        return null;
      }
      return bytes;
    })();
    return this.#keyChecked;
  }

  async #drain(): Promise<void> {
    for (let next = this.#queue.shift(); next; next = this.#queue.shift()) {
      if (this.#abort.signal.aborted) return;
      const publicKey = await this.#publicKey();
      if (!publicKey) return;
      try {
        await this.#post(publicKey, next.epoch, next.baseKey);
      } finally {
        next.baseKey.fill(0);
      }
    }
  }

  async #post(publicKey: Uint8Array, epoch: number, baseKey: Uint8Array): Promise<void> {
    const { sessionId, recordingKey, tokens, logger } = this.#deps;
    const sealed = await sealRecordingKey(publicKey, sessionId, epoch, baseKey);
    const body = JSON.stringify({
      session_id: sessionId,
      epoch,
      recording_key_id: recordingKey.recording_key_id,
      enc: b64url(sealed.enc),
      ciphertext: b64url(sealed.ciphertext),
    });
    const signal = this.#abort.signal;
    let backoff = BACKOFF_FIRST_MS;
    for (let attempt = 1; attempt <= RECORDING_KEY_POST_ATTEMPTS && !signal.aborted; attempt += 1) {
      let wait: number | null = backoff;
      try {
        const { token } = await tokens.get("refresh", signal);
        const response = await mediaFetch(this.#deps.fetch, recordingKey.url, {
          method: "POST",
          headers: bearer(token, { "Content-Type": "application/json" }),
          body,
          signal,
        });
        if (response.ok) {
          logger.debug("recording key sealed", { epoch });
          return;
        }
        if (response.status === 429) wait = retryAfterMs(response) ?? backoff;
        else if (response.status < 500) {
          logger.warn("recording key refused", { epoch, status: response.status, host: hostOf(recordingKey.url) });
          return;
        }
      } catch (error) {
        if (signal.aborted) return;
        logger.debug("recording key post failed; retrying", { epoch, error: String(error) });
      }
      if (attempt === RECORDING_KEY_POST_ATTEMPTS) break;
      await this.#sleep(wait, signal);
      backoff = Math.min(backoff * 2, BACKOFF_MAX_MS);
    }
    if (!signal.aborted)
      logger.warn("recording key not posted after retries", { epoch, attempts: RECORDING_KEY_POST_ATTEMPTS });
  }
}
