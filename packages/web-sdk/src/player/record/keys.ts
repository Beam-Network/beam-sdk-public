/**
 * The keys of an end-to-end encrypted recording (docs/media-delivery.md 9.14): Core keeps every sealed base key its
 * publishers posted, up to four per epoch, and cannot open them. The player unseals them with the recording's private
 * key, or with the app's `unseal` function so that the key can stay elsewhere, and decrypts frames with one SFrame
 * receiver per codec, as a live client does (7.5).
 *
 * One faulty or hostile publisher cannot spoil an epoch: every entry is tried, and the key whose frames authenticate
 * (SFrame's AEAD) is kept; an entry that opens no frame is ignored.
 */

import type { Logger } from "../../core/logger/index.js";
import { decodeB64url, equalBytes } from "../../media/contracts/encoding.js";
import { openRecordingKey, recordingKeyId, RECORDING_BASE_KEY_BYTES } from "../../media/contracts/record.js";
import { SFrameError, SFrameReceiver } from "../../media/contracts/sframe.js";
import type { SFrameCodec } from "../../media/contracts/sframe.js";
import { x25519PublicKey } from "../../media/contracts/webcrypto.js";
import type { SealedKey } from "../../media/contracts/wire.js";
import { BeamMediaError } from "../../media/errors.js";

/** One sealed key of a recording, as `unseal` receives it: the body publishers post (B64URL `enc` and `ciphertext`). */
export interface SealedRecordingKey {
  /** The live session the key belongs to (part of the sealed key's AAD). */
  session_id: string;
  epoch: number;
  recording_key_id: string;
  enc: string;
  ciphertext: string;
}

/**
 * Opens a sealed key wherever the recording's private key is kept: the 16-byte base key, or null (or undefined) when
 * this entry does not open.
 */
export type RecordingUnseal = (
  key: SealedRecordingKey,
) => Promise<Uint8Array | null | undefined> | Uint8Array | null | undefined;

export interface RecordingKeyOptions {
  /** The recording's X25519 private key: 32 bytes, or B64URL. */
  privateKey?: Uint8Array | string;
  /** Opens one sealed key; used instead of `privateKey`. */
  unseal?: RecordingUnseal;
}

type Opener = (entry: SealedKey) => Promise<Uint8Array | null>;

/** Unseals one entry at a time, as `options` says; refuses a private key that is not the recording's. */
export async function recordingKeyOpener(
  options: RecordingKeyOptions,
  sessionId: string,
  keyId: string,
  logger: Logger,
): Promise<Opener> {
  const { privateKey, unseal } = options;
  if (unseal) {
    return async (entry) => {
      try {
        const key = await unseal({
          session_id: sessionId,
          epoch: entry.epoch,
          recording_key_id: keyId,
          enc: entry.enc,
          ciphertext: entry.ciphertext,
        });
        return key instanceof Uint8Array && key.length === RECORDING_BASE_KEY_BYTES ? Uint8Array.from(key) : null;
      } catch (error) {
        logger.warn("unseal failed for a key entry", { epoch: entry.epoch, error: String(error) });
        return null;
      }
    };
  }
  if (privateKey === undefined) {
    throw new BeamMediaError(
      "invalid_request",
      "This recording is end-to-end encrypted: pass its private key as `privateKey`, or an `unseal` function.",
    );
  }
  const secret = typeof privateKey === "string" ? decodeB64url(privateKey) : Uint8Array.from(privateKey);
  if (!secret || secret.length !== 32) {
    throw new BeamMediaError("invalid_request", "`privateKey` must be a 32-byte X25519 private key (bytes or B64URL).");
  }
  if ((await recordingKeyId(await x25519PublicKey(secret))) !== keyId) {
    throw new BeamMediaError(
      "invalid_request",
      "`privateKey` is not this recording's key: its recording_key_id differs.",
    );
  }
  return async (entry) => {
    const enc = decodeB64url(entry.enc);
    const ciphertext = decodeB64url(entry.ciphertext);
    if (!enc || !ciphertext) return null;
    return openRecordingKey(secret, sessionId, entry.epoch, keyId, enc, ciphertext);
  };
}

/**
 * The base keys of every epoch, unsealed when first needed (and the next epoch's then), each epoch's entries in the
 * order Core lists them, without repeats. Once a key authenticated a frame, it comes first.
 */
export class RecordingKeyRing {
  readonly #entries = new Map<number, SealedKey[]>();
  readonly #byBits = new Map<number, number[]>();
  readonly #keys = new Map<number, Promise<Uint8Array[]>>();
  readonly #chosen = new Map<number, Uint8Array>();
  readonly #open: Opener;

  constructor(sealed: readonly SealedKey[], open: Opener) {
    this.#open = open;
    for (const entry of sealed) {
      const list = this.#entries.get(entry.epoch);
      if (list) list.push(entry);
      else this.#entries.set(entry.epoch, [entry]);
    }
    for (const epoch of [...this.#entries.keys()].sort((left, right) => left - right)) {
      const bits = epoch & 0xff;
      const list = this.#byBits.get(bits);
      if (list) list.push(epoch);
      else this.#byBits.set(bits, [epoch]);
    }
  }

  /** Epochs with sealed keys. */
  get epochs(): number {
    return this.#entries.size;
  }

  /** The epochs whose low 8 bits (an SFrame KID's) are `bits`, ascending. */
  epochsFor(bits: number): readonly number[] {
    return this.#byBits.get(bits) ?? [];
  }

  /** The distinct base keys an epoch's entries open, the one that authenticated frames first. */
  async keys(epoch: number): Promise<Uint8Array[]> {
    const keys = await this.#unseal(epoch);
    void this.#unseal(epoch + 1).catch(() => undefined);
    const chosen = this.#chosen.get(epoch);
    return chosen ? [chosen, ...keys.filter((key) => key !== chosen)] : keys;
  }

  /** Keeps `key` as the epoch's: it authenticated a frame. */
  choose(epoch: number, key: Uint8Array): void {
    this.#chosen.set(epoch, key);
  }

  #unseal(epoch: number): Promise<Uint8Array[]> {
    let pending = this.#keys.get(epoch);
    if (!pending) {
      const entries = this.#entries.get(epoch) ?? [];
      pending = Promise.all(entries.map((entry) => this.#open(entry))).then((opened) => {
        const distinct: Uint8Array[] = [];
        for (const key of opened) if (key && !distinct.some((known) => equalBytes(known, key))) distinct.push(key);
        return distinct;
      });
      this.#keys.set(epoch, pending);
    }
    return pending;
  }
}

/** Why a frame was not decrypted; counted by the player. */
export type DecryptFailure = "no_key" | "authentication_failed" | "frame_invalid";

/**
 * Decrypts the frames of a recording: one SFrame receiver per codec, the epoch of each KID found by trying the
 * epochs that share its low 8 bits (nearest to the last one that authenticated first) and each of their keys.
 * Decryption is serialised, so one frame's key trials never disturb another's. `reset` starts new receivers (a seek:
 * frames already decrypted come again).
 */
export class RecordDecryptor {
  readonly #ring: RecordingKeyRing;
  readonly #receivers = new Map<SFrameCodec, ReceiverState>();
  readonly #kidEpochs = new Map<bigint, number>();
  #lastEpoch: number | null = null;
  #queue: Promise<unknown> = Promise.resolve();
  readonly failures = new Map<DecryptFailure, number>();

  constructor(ring: RecordingKeyRing) {
    this.#ring = ring;
  }

  reset(): void {
    this.#receivers.clear();
  }

  /** The decrypted frame, or null when no key opens it. */
  decrypt(codec: SFrameCodec, frame: Uint8Array, kid: bigint): Promise<Uint8Array | null> {
    const run = this.#queue.then(() => this.#decrypt(codec, frame, kid));
    this.#queue = run.catch(() => undefined);
    return run;
  }

  async #decrypt(codec: SFrameCodec, frame: Uint8Array, kid: bigint): Promise<Uint8Array | null> {
    const bits = Number(kid & 0xffn);
    const known = this.#kidEpochs.get(kid);
    const near = known ?? this.#lastEpoch ?? 0;
    const epochs = [...this.#ring.epochsFor(bits)].sort(
      (left, right) =>
        Number(right === known) - Number(left === known) || Math.abs(left - near) - Math.abs(right - near),
    );
    let failure: DecryptFailure = "no_key";
    for (const epoch of epochs) {
      for (const key of await this.#ring.keys(epoch)) {
        const receiver = this.#install(codec, bits, epoch, key);
        try {
          const { frame: plain } = await receiver.unprotect(frame);
          this.#ring.choose(epoch, key);
          this.#kidEpochs.set(kid, epoch);
          this.#lastEpoch = epoch;
          return plain;
        } catch (error) {
          if (!(error instanceof SFrameError)) throw error;
          if (error.code === "authentication_failed") failure = "authentication_failed";
          else if (error.code !== "no_key") {
            this.#count("frame_invalid");
            return null;
          }
        }
      }
    }
    this.#count(failure);
    return null;
  }

  #count(failure: DecryptFailure): void {
    this.failures.set(failure, (this.failures.get(failure) ?? 0) + 1);
  }

  /**
   * The codec's receiver with `epoch`'s `key` installed for its low bits. A receiver never goes back to an older epoch
   * for the same bits (7.5), so going back starts a new one with the other bits' keys.
   */
  #install(codec: SFrameCodec, bits: number, epoch: number, key: Uint8Array): SFrameReceiver {
    let state = this.#receivers.get(codec);
    const held = state?.held.get(bits);
    if (held && held.epoch === epoch && held.key === key && state) return state.receiver;
    if (!state || (held && held.epoch > epoch) || state.replaced.has(epoch)) {
      const previous = state;
      state = { receiver: new SFrameReceiver(codec), held: new Map(), replaced: new Set() };
      for (const [otherBits, other] of previous?.held ?? []) {
        if (otherBits === bits) continue;
        state.receiver.setEpoch(other.epoch, other.key);
        state.held.set(otherBits, other);
      }
      this.#receivers.set(codec, state);
    }
    const current = state.held.get(bits);
    if (current && current.epoch !== epoch) state.replaced.add(current.epoch);
    state.receiver.setEpoch(epoch, key);
    state.held.set(bits, { epoch, key });
    return state.receiver;
  }
}

interface ReceiverState {
  receiver: SFrameReceiver;
  held: Map<number, { epoch: number; key: Uint8Array }>;
  /** Epochs this receiver replaced: it never installs them again. */
  replaced: Set<number>;
}
