/**
 * The SFrame worker (beam-sframe-v1, docs/media-delivery.md section 7).
 *
 * Runs every encoded frame of an E2EE session through the vendored
 * `SFrameSender` / `SFrameReceiver`. Reached two ways:
 *
 * - `RTCRtpScriptTransform` (Safari, Firefox, recent Chrome): the browser fires
 *   `rtctransform` here with the transformer's readable and writable streams;
 * - legacy insertable streams (Chrome's `createEncodedStreams`): the page
 *   transfers both streams in a `stream` message.
 *
 * Key schedule (section 7.5): receivers install a new epoch at once, senders
 * switch 1 s later, receivers drop the previous epoch 5 s after the new one.
 * Receiver lifetime (section 7.5, S40): the worker is the session's key context
 * (one worker per session, started with its key provider). It owns one
 * `SFrameSessionReceivers`, so one bounded receiver per codec (256 live KIDs,
 * least recently used ones kept as tombstones, removed epochs never
 * reinstalled) is shared by every inbound track, the RTCRtpReceivers created
 * after a reconnect included: a frame received before a reconnect is refused as
 * a replay after it. Only a new session or key context (`close`, a new worker)
 * starts new receivers.
 * Frames that find no key wait up to 1 s (or 32 frames) for it; any other
 * failure drops the frame silently and is counted for the QoE beacon.
 */

import {
  SFRAME_PREVIOUS_EPOCH_GRACE_MS,
  SFRAME_SENDER_SWITCH_DELAY_MS,
  SFrameError,
  SFrameSender,
  SFrameSessionReceivers,
  randomSFrameInstance,
} from "../contracts/sframe.js";
import type { SFrameCodec, SFrameReceiver } from "../contracts/sframe.js";
import type { KeysMessage, ToWorkerMessage, TransformOptions } from "./protocol.js";

interface EncodedFrame {
  data: ArrayBuffer;
  getMetadata?: () => { mimeType?: string };
}

interface Transformer {
  readable: ReadableStream<EncodedFrame>;
  writable: WritableStream<EncodedFrame>;
  options: unknown;
}

interface WorkerScope {
  onmessage: ((event: MessageEvent<ToWorkerMessage>) => void) | null;
  onrtctransform?: ((event: { transformer: Transformer }) => void) | null;
  postMessage(message: unknown): void;
}

const scope = globalThis as unknown as WorkerScope;

const NO_KEY_WAIT_MS = 1_000;
const NO_KEY_MAX_FRAMES = 32;
const STATS_INTERVAL_MS = 2_000;

/** Drawn once per worker (one worker per session in a page). */
const instanceStart = randomSFrameInstance();

let senderPair: { index: number; slot: number } | undefined;
/** Base keys by epoch, as the latest document gave them. */
const epochKeys = new Map<number, Uint8Array>();
let senderEpoch: number | undefined;
let senderSwitchTimer: ReturnType<typeof setTimeout> | undefined;
let dropTimer: ReturnType<typeof setTimeout> | undefined;
/** Epochs below this were dropped after their grace period and are never installed again. */
let floor = Number.NEGATIVE_INFINITY;

const senders = new Map<string, SFrameSender>();
/**
 * The receive state of this session's key context: one receiver per codec, kept
 * across reconnects. Created by the first key document (with its session id),
 * dropped only by `close`. Before it exists, inbound frames wait as without a key.
 */
let receiveContext: SFrameSessionReceivers | undefined;
/** Inbound tracks being transformed; each holds its codec and its frames waiting for a key. */
const receivers = new Set<ReceiverState>();
const errors = new Map<string, number>();

/** The session's receiver for a track's codec, once the first key document arrived. */
function receiverOf(state: ReceiverState): SFrameReceiver | undefined {
  return receiveContext?.receiver(state.codec);
}

interface ReceiverState {
  codec: SFrameCodec;
  waiting: { frame: EncodedFrame; at: number; controller: TransformStreamDefaultController<EncodedFrame> }[];
}

function count(code: string): void {
  errors.set(code, (errors.get(code) ?? 0) + 1);
}

setInterval(() => {
  if (errors.size === 0) return;
  scope.postMessage({ type: "stats", errors: Object.fromEntries(errors) });
  errors.clear();
}, STATS_INTERVAL_MS);

function codecOf(kind: "audio" | "video", frame: EncodedFrame): SFrameCodec | null {
  const mime = frame.getMetadata?.().mimeType?.toLowerCase();
  if (mime === undefined || mime === "") return kind === "audio" ? "opus" : "vp8";
  if (mime === "audio/opus") return "opus";
  if (mime === "video/vp8") return "vp8";
  return null;
}

/**
 * Installs a key document. At most the current epoch and the one before it are
 * held (section 7.5); an epoch once dropped is never installed again, even when
 * a later document still lists it (`floor`).
 */
function installKeys(message: KeysMessage): void {
  senderPair ??= { index: message.senderIndex, slot: message.senderSlot };
  receiveContext ??= new SFrameSessionReceivers(message.sessionId);
  const receive = receiveContext;
  const previousCurrent = senderEpoch;
  const current = message.currentEpoch;
  if (current < floor) return;
  const rotated = previousCurrent !== undefined && current > previousCurrent;
  if (rotated) {
    // Only the new epoch and the one it replaces stay live: anything older goes now,
    // so two rotations within the grace period never leave three epochs.
    raiseFloor(previousCurrent);
  }
  const older = message.keys
    .map((key) => key.epoch)
    .filter((epoch) => epoch < current && epoch >= floor)
    .sort((left, right) => right - left)[0];
  for (const { epoch, baseKey } of message.keys) {
    if (epoch !== current && epoch !== older) continue;
    epochKeys.set(epoch, baseKey);
    // A re-installed epoch (the document fetched again after a reconnect) changes nothing;
    // a removed one stays removed.
    receive.setEpoch(epoch, baseKey);
  }
  for (const state of receivers) void retryWaiting(state);

  if (senderEpoch === undefined) {
    senderEpoch = current;
  } else if (current > senderEpoch) {
    if (senderSwitchTimer !== undefined) clearTimeout(senderSwitchTimer);
    senderSwitchTimer = setTimeout(() => {
      senderEpoch = current;
      senderSwitchTimer = undefined;
    }, SFRAME_SENDER_SWITCH_DELAY_MS);
  }

  if (rotated) {
    if (dropTimer !== undefined) clearTimeout(dropTimer);
    dropTimer = setTimeout(() => {
      dropTimer = undefined;
      raiseFloor(current);
    }, SFRAME_PREVIOUS_EPOCH_GRACE_MS);
  }
}

/** Drops every epoch below `epoch` and never installs one again. */
function raiseFloor(epoch: number): void {
  floor = Math.max(floor, epoch);
  for (const held of [...epochKeys.keys()]) {
    if (held >= floor) continue;
    epochKeys.delete(held);
    receiveContext?.removeEpoch(held);
  }
}

function senderFor(options: TransformOptions, codec: SFrameCodec): SFrameSender | undefined {
  if (!senderPair) return undefined;
  const key = `${options.key}:${codec}`;
  let sender = senders.get(key);
  if (!sender) {
    sender = new SFrameSender(
      codec,
      senderPair.index,
      senderPair.slot,
      (instanceStart + options.trackNumber) & 0xffffff,
    );
    senders.set(key, sender);
  }
  return sender;
}

function senderTransform(options: TransformOptions): TransformStream<EncodedFrame, EncodedFrame> {
  return new TransformStream({
    async transform(frame, controller) {
      const codec = codecOf(options.kind, frame);
      if (!codec) {
        count("sframe_codec_refused");
        return;
      }
      const sender = senderFor(options, codec);
      const epoch = senderEpoch;
      const baseKey = epoch === undefined ? undefined : epochKeys.get(epoch);
      if (!sender || epoch === undefined || !baseKey) {
        // No key yet: sending clear frames would break E2EE, so nothing leaves.
        count("sframe_no_key");
        return;
      }
      try {
        const data = await sender.protect(epoch, baseKey, new Uint8Array(frame.data));
        frame.data = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer;
        controller.enqueue(frame);
      } catch (error) {
        count(error instanceof SFrameError ? `sframe_${error.code}` : "sframe_encrypt_failed");
      }
    },
  });
}

async function decryptInto(
  state: ReceiverState,
  frame: EncodedFrame,
  controller: TransformStreamDefaultController<EncodedFrame>,
): Promise<"done" | "no_key"> {
  const receiver = receiverOf(state);
  if (!receiver) return "no_key";
  try {
    const { frame: plain } = await receiver.unprotect(new Uint8Array(frame.data));
    frame.data = plain.buffer.slice(plain.byteOffset, plain.byteOffset + plain.byteLength) as ArrayBuffer;
    try {
      controller.enqueue(frame);
    } catch {
      // The stream closed while the frame was decrypting.
    }
    return "done";
  } catch (error) {
    if (error instanceof SFrameError && error.code === "no_key") return "no_key";
    count(receiveErrorCode(error));
    return "done";
  }
}

/**
 * The QoE error a dropped inbound frame counts as (section 9.7): `kid_limit` (the
 * receiver's KID and tombstone bounds are full, section 7.5) and `replay` (a
 * frame seen already, for example delivered by both the old and the new
 * connection while a reconnect overlaps them) have their own codes, every other
 * failure is `sframe_decrypt_failed`.
 */
function receiveErrorCode(error: unknown): string {
  if (error instanceof SFrameError && error.code === "kid_limit") return "sframe_kid_limit";
  if (error instanceof SFrameError && error.code === "replay") return "sframe_replay";
  return "sframe_decrypt_failed";
}

async function retryWaiting(state: ReceiverState): Promise<void> {
  const waiting = state.waiting;
  state.waiting = [];
  const now = Date.now();
  for (const item of waiting) {
    if (now - item.at > NO_KEY_WAIT_MS) {
      count("sframe_no_key");
      continue;
    }
    if ((await decryptInto(state, item.frame, item.controller)) === "no_key") state.waiting.push(item);
  }
}

function receiverTransform(options: TransformOptions): {
  stream: TransformStream<EncodedFrame, EncodedFrame>;
  release: () => void;
} {
  // Every inbound track of the session, before or after a reconnect, shares the context's
  // receiver for its codec: its replay windows and removed epochs survive the connection.
  const state: ReceiverState = { codec: options.kind === "audio" ? "opus" : "vp8", waiting: [] };
  receivers.add(state);
  const release = (): void => {
    receivers.delete(state);
    state.waiting = [];
  };
  const stream = new TransformStream<EncodedFrame, EncodedFrame>({
    async transform(frame, controller) {
      const codec = codecOf(options.kind, frame);
      if (!codec || codec !== state.codec) {
        count("sframe_codec_refused");
        return;
      }
      if ((await decryptInto(state, frame, controller)) === "no_key") {
        state.waiting.push({ frame, at: Date.now(), controller });
        while (state.waiting.length > NO_KEY_MAX_FRAMES) {
          state.waiting.shift();
          count("sframe_no_key");
        }
      }
    },
    flush() {
      release();
    },
  });
  return { stream, release };
}

function isOptions(value: unknown): value is TransformOptions {
  const options = value as Partial<TransformOptions> | null;
  return (
    !!options &&
    (options.role === "sender" || options.role === "receiver") &&
    (options.kind === "audio" || options.kind === "video") &&
    typeof options.key === "string" &&
    typeof options.trackNumber === "number"
  );
}

function pipe(readable: ReadableStream<EncodedFrame>, writable: WritableStream<EncodedFrame>, options: unknown): void {
  if (!isOptions(options)) return;
  const { stream, release } =
    options.role === "sender"
      ? { stream: senderTransform(options), release: () => undefined }
      : receiverTransform(options);
  // A stream that errors (the receiver went away) must not keep its waiting frames alive; the
  // receive state itself belongs to the session key context and stays.
  readable
    .pipeThrough(stream)
    .pipeTo(writable)
    .catch(() => undefined)
    .finally(release);
}

scope.onrtctransform = (event) => {
  pipe(event.transformer.readable, event.transformer.writable, event.transformer.options);
};

scope.onmessage = (event) => {
  const message = event.data;
  if (message.type === "keys") installKeys(message);
  else if (message.type === "stream") pipe(message.readable, message.writable, message.options);
  else if (message.type === "close") {
    epochKeys.clear();
    floor = Number.NEGATIVE_INFINITY;
    senders.clear();
    receivers.clear();
    receiveContext = undefined;
  }
};
