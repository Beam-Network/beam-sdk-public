/**
 * E2EE on the page side: one SFrame worker per session, the key document
 * schedule, and attaching the worker to every sender and receiver through
 * `RTCRtpScriptTransform` or, where only that exists, Chrome's legacy
 * insertable streams (`createEncodedStreams`).
 */

import sframeWorkerSource from "virtual:beam-sframe-worker";
import type { Logger } from "../../core/logger/index.js";
import { BeamMediaError } from "../errors.js";
import type { MediaTokenSource } from "../token.js";
import type { KeyProvider, KeyRequest } from "./keys.js";
import { documentKeys } from "./keys.js";
import { TRACK_NUMBERS } from "./protocol.js";
import type { FromWorkerMessage, KeysMessage, TransformOptions } from "./protocol.js";
import type { E2eeRecordingOptions, RecordingKeySealer } from "./recording-keys.js";

export type E2eeMode = "script-transform" | "insertable-streams";

interface LegacyEncodedStreams {
  readable: ReadableStream;
  writable: WritableStream;
}

type WithLegacyStreams<T> = T & { createEncodedStreams?: () => LegacyEncodedStreams };

/** Which browser mechanism can run the SFrame worker, or null when none can. */
export function e2eeSupport(): E2eeMode | null {
  if (typeof globalThis.Worker !== "function") return null;
  if (typeof (globalThis as { RTCRtpScriptTransform?: unknown }).RTCRtpScriptTransform === "function") {
    return "script-transform";
  }
  const sender = (globalThis as { RTCRtpSender?: { prototype: object } }).RTCRtpSender;
  if (sender && "createEncodedStreams" in sender.prototype) return "insertable-streams";
  return null;
}

export interface E2eeOptions {
  keyProvider: KeyProvider;
  /**
   * URL of `dist/media/sframe-worker.js` served by your app. Default: the
   * worker is started from an inline blob, which needs `worker-src blob:` in a
   * Content Security Policy.
   */
  workerUrl?: string;
  /**
   * A recorded session (S85): the recording key this publisher may seal its key epochs to, pinned (`expectedKey`) or
   * approved (`approve`). Without it, no key epoch is sealed to the key a join offers
   * (`e2ee.recording_key_refused`, reason `not_configured`).
   */
  recording?: E2eeRecordingOptions;
}

const REFETCH_DEBOUNCE_MS = 250;

export class E2eeController {
  readonly mode: E2eeMode;
  readonly #provider: KeyProvider;
  readonly #sessionId: string;
  readonly #tokens: MediaTokenSource;
  readonly #logger: Logger;
  readonly #onErrors: (errors: Record<string, number>) => void;
  readonly #worker: Worker;
  readonly #blobUrl: string | undefined;
  #epoch: number | null = null;
  #again: KeyRequest["reason"] | undefined;
  #refreshTimer: ReturnType<typeof setTimeout> | undefined;
  #refetchTimer: ReturnType<typeof setTimeout> | undefined;
  #unsubscribe: (() => void) | undefined;
  #customTracks = 0;
  #closed = false;
  #fetching: Promise<void> | undefined;
  #sealer: RecordingKeySealer | undefined;

  constructor(deps: {
    options: E2eeOptions;
    sessionId: string;
    tokens: MediaTokenSource;
    logger: Logger;
    onErrors: (errors: Record<string, number>) => void;
    /**
     * A publisher of a recorded session (its join carried a `recording_key` the app pinned or approved): seals every
     * epoch it installs (S85). Made only by the session, after `RecordingKeyGate` allowed the key.
     */
    sealer?: RecordingKeySealer;
  }) {
    const mode = e2eeSupport();
    if (!mode) {
      throw new BeamMediaError(
        "e2ee_unsupported",
        "This browser cannot run end-to-end encrypted media: it has neither RTCRtpScriptTransform nor encoded insertable streams.",
      );
    }
    this.mode = mode;
    this.#provider = deps.options.keyProvider;
    this.#sessionId = deps.sessionId;
    this.#tokens = deps.tokens;
    this.#logger = deps.logger.child("e2ee");
    this.#onErrors = deps.onErrors;
    this.#sealer = deps.sealer;
    if (deps.options.workerUrl) {
      this.#worker = new Worker(deps.options.workerUrl, { name: "beam-sframe" });
    } else {
      this.#blobUrl = URL.createObjectURL(new Blob([sframeWorkerSource], { type: "text/javascript" }));
      this.#worker = new Worker(this.#blobUrl, { name: "beam-sframe" });
    }
    this.#worker.onmessage = (event: MessageEvent<FromWorkerMessage>) => {
      if (event.data?.type === "stats") this.#onErrors(event.data.errors);
    };
    this.#worker.onerror = (event) => this.#logger.error("SFrame worker failed", { message: event.message });
  }

  /** Extra RTCPeerConnection configuration the mode needs. */
  get peerConnectionConfig(): Record<string, unknown> {
    return this.mode === "insertable-streams" ? { encodedInsertableStreams: true } : {};
  }

  /** The current epoch, or null before the first document. */
  get epoch(): number | null {
    return this.#epoch;
  }

  /** True once this controller seals the epochs it installs to a recording key (S85). */
  get sealing(): boolean {
    return this.#sealer !== undefined;
  }

  /**
   * Starts sealing for a participant that became a publisher of a recorded session after it started (a stage
   * listener promoted to speak: its new join carries `recording_key`), once `RecordingKeyGate` allowed the key. Base
   * keys live in the worker only, so it fetches a key document again: every epoch that document installs is sealed,
   * as at start.
   */
  async startSealing(sealer: RecordingKeySealer): Promise<void> {
    if (this.#closed || this.#sealer) {
      sealer.close();
      return;
    }
    this.#sealer = sealer;
    await this.#fetch("refresh");
  }

  /** Fetches the first key document; frames are neither sent nor played before it. */
  async start(signal?: AbortSignal): Promise<void> {
    await this.#fetch("start", signal);
    this.#unsubscribe = this.#provider.subscribe?.(() => this.#scheduleRefetch("provider"));
  }

  /** A participant left: the customer backend may have moved to a new epoch (section 7.5). */
  participantLeft(): void {
    this.#scheduleRefetch("participant_left");
  }

  attachSender(sender: RTCRtpSender, source: string, kind: "audio" | "video"): void {
    // custom and music (S64) take the next unused number from 4 upward (section 7.3), shared by both sources.
    const dynamic = source === "custom" || source === "music";
    const trackNumber = dynamic
      ? (TRACK_NUMBERS.custom ?? 4) + this.#customTracks++
      : (TRACK_NUMBERS[source] ?? 0x7fff);
    const key = dynamic ? `${source}-${trackNumber}` : source;
    this.#attach(sender as WithLegacyStreams<RTCRtpSender>, { role: "sender", kind, key, trackNumber });
  }

  attachReceiver(receiver: RTCRtpReceiver, kind: "audio" | "video"): void {
    this.#attach(receiver as WithLegacyStreams<RTCRtpReceiver>, { role: "receiver", kind, key: "", trackNumber: 0 });
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#refreshTimer !== undefined) clearTimeout(this.#refreshTimer);
    if (this.#refetchTimer !== undefined) clearTimeout(this.#refetchTimer);
    this.#unsubscribe?.();
    this.#sealer?.close();
    this.#worker.postMessage({ type: "close" });
    this.#worker.terminate();
    if (this.#blobUrl) URL.revokeObjectURL(this.#blobUrl);
  }

  #attach(
    target: WithLegacyStreams<RTCRtpSender> | WithLegacyStreams<RTCRtpReceiver>,
    options: TransformOptions,
  ): void {
    if (this.mode === "script-transform") {
      target.transform = new RTCRtpScriptTransform(this.#worker, options);
      return;
    }
    const streams = target.createEncodedStreams?.();
    if (!streams) throw new BeamMediaError("e2ee_unsupported", "Encoded streams are unavailable on this connection.");
    this.#worker.postMessage({ type: "stream", readable: streams.readable, writable: streams.writable, options }, [
      streams.readable as unknown as Transferable,
      streams.writable as unknown as Transferable,
    ]);
  }

  #scheduleRefetch(reason: KeyRequest["reason"]): void {
    if (this.#closed || this.#refetchTimer !== undefined) return;
    this.#refetchTimer = setTimeout(() => {
      this.#refetchTimer = undefined;
      void this.#fetch(reason).catch((error) => this.#logger.warn("key refresh failed", error));
    }, REFETCH_DEBOUNCE_MS);
  }

  /**
   * Fetches a key document and hands it to the worker. A fetch requested while
   * another runs (a participant left during a refresh) runs again afterwards
   * instead of reusing the older answer. Only the current epoch number stays on
   * the page; base keys live in the worker.
   */
  async #fetch(reason: KeyRequest["reason"], signal?: AbortSignal): Promise<void> {
    if (this.#fetching) {
      if (reason !== "refresh") this.#again = reason;
      return this.#fetching;
    }
    this.#fetching = (async () => {
      try {
        const { token } = await this.#tokens.get("refresh", signal);
        const document = await this.#provider.fetchKeys({
          sessionId: this.#sessionId,
          token,
          knownEpoch: this.#epoch,
          reason,
          ...(signal ? { signal } : {}),
        });
        if (this.#closed) return;
        if (this.#epoch !== null && document.current_epoch < this.#epoch) {
          this.#logger.warn("key document older than the current one ignored", {
            current: this.#epoch,
            received: document.current_epoch,
          });
        } else {
          const keys = documentKeys(document);
          const message: KeysMessage = {
            type: "keys",
            sessionId: this.#sessionId,
            senderIndex: document.sender_index,
            senderSlot: document.sender_slot,
            currentEpoch: document.current_epoch,
            keys,
          };
          // A recorded session: each installed epoch is sealed to the recording key once (9.14).
          for (const key of keys) this.#sealer?.seal(key.epoch, key.baseKey);
          this.#worker.postMessage(message);
          if (this.#epoch !== document.current_epoch) {
            this.#logger.debug("key epoch installed", { epoch: document.current_epoch });
          }
          this.#epoch = document.current_epoch;
        }
        this.#scheduleRefresh(document.refresh_after_ms);
      } finally {
        this.#fetching = undefined;
        const again = this.#again;
        this.#again = undefined;
        if (again && !this.#closed) {
          void this.#fetch(again).catch((error) => this.#logger.warn("key refresh failed", error));
        }
      }
    })();
    return this.#fetching;
  }

  #scheduleRefresh(afterMs: number): void {
    if (this.#closed) return;
    if (this.#refreshTimer !== undefined) clearTimeout(this.#refreshTimer);
    this.#refreshTimer = setTimeout(() => {
      this.#refreshTimer = undefined;
      void this.#fetch("refresh").catch((error) => {
        this.#logger.warn("key refresh failed; retrying", error);
        this.#scheduleRefresh(5_000);
      });
    }, afterMs);
  }
}
