/**
 * Messages between the page and the SFrame worker. Kept free of imports so the
 * worker bundle stays small.
 */

/** Options of one transform (RTCRtpScriptTransform options, or the legacy stream message). */
export interface TransformOptions {
  role: "sender" | "receiver";
  kind: "audio" | "video";
  /**
   * Sender: a stable key per published source (`camera`, `microphone`, …). A
   * new RTCRtpSender for the same source after a reconnect reuses the worker's
   * encryptor, so its counters continue and (KID, CTR) is never reused.
   */
  key: string;
  /** Sender: the track number added to the per-process instance start (section 7.3). */
  trackNumber: number;
}

export interface KeysMessage {
  type: "keys";
  /** The session whose key context the worker holds (one worker per session). */
  sessionId: string;
  senderIndex: number;
  senderSlot: number;
  currentEpoch: number;
  keys: { epoch: number; baseKey: Uint8Array }[];
}

export interface StreamMessage {
  type: "stream";
  readable: ReadableStream;
  writable: WritableStream;
  options: TransformOptions;
}

export interface CloseMessage {
  type: "close";
}

export type ToWorkerMessage = KeysMessage | StreamMessage | CloseMessage;

/** Error counts since the previous report (`sframe_decrypt_failed`, `sframe_no_key`, …). */
export interface StatsMessage {
  type: "stats";
  errors: Record<string, number>;
}

export type FromWorkerMessage = StatsMessage;

/** Track numbers of the KID instance field (docs/media-delivery.md section 7.3). */
export const TRACK_NUMBERS: Record<string, number> = {
  camera: 0,
  microphone: 1,
  screen: 2,
  screen_audio: 3,
  custom: 4,
};
