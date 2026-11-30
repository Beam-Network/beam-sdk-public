/**
 * beam-sframe-v1 (docs/media-delivery.md section 7): RFC 9605 SFrame with cipher suite
 * AES_128_GCM_SHA256_128 (0x0004), base keys from the MLS exporter (RFC 9605 section 5.2) or a
 * customer key provider, KID = sender slot (16 bits) | instance (24) | sender index (16) |
 * epoch (8), and a codec clear prefix authenticated as SFrame metadata. KIDs and counters are
 * bigint (64-bit).
 */
import { concat, equalBytes, utf8 } from "./encoding.js";
import { aesGcmOpen, aesGcmSeal, hkdfExpand, hkdfExtract, sha256 } from "./webcrypto.js";

export const SFRAME_SCHEME = "beam-sframe-v1";
export const SFRAME_CIPHER_SUITE = 0x0004;
export const SFRAME_KEY_BYTES = 16;
export const SFRAME_NONCE_BYTES = 12;
export const SFRAME_TAG_BYTES = 16;
export const SFRAME_EPOCH_BITS = 8;
export const SFRAME_SENDER_INDEX_BITS = 16;
export const SFRAME_INSTANCE_BITS = 24;
export const SFRAME_SENDER_SLOT_BITS = 16;
/** Counters tracked below the highest seen, per KID (section 7.5). */
export const SFRAME_REPLAY_WINDOW = 1024;
/**
 * Receiver bounds (section 7.5): live KIDs with state (derived key and replay window), created only
 * after a frame of the KID authenticates; the least recently used KID is evicted beyond this bound
 * and leaves a tombstone (KID -> highest authenticated CTR) so it cannot be replayed below it.
 */
export const SFRAME_RECEIVER_MAX_KIDS = 256;
/** Tombstones of evicted KIDs; when they are full a new KID is refused (`kid_limit`). */
export const SFRAME_RECEIVER_MAX_TOMBSTONES = 4_096;
/** Removed or replaced epochs a receiver remembers, so it never reinstalls one (older ones are below its floor). */
export const SFRAME_RECEIVER_REMOVED_EPOCHS = 64;
export const SFRAME_MLS_EXPORTER_LABEL = "SFrame 1.0 Base Key";
export const SFRAME_CUSTOMER_KEY_SALT = "beam-sframe-v1 customer key";
/** A sender switches to a new epoch this long after installing it (section 7.5). */
export const SFRAME_SENDER_SWITCH_DELAY_MS = 1_000;
/** A receiver keeps the previous epoch's key this long after a new one is installed. */
export const SFRAME_PREVIOUS_EPOCH_GRACE_MS = 5_000;

export type SFrameCodec = "opus" | "vp8";
export const SFRAME_CODECS: readonly SFrameCodec[] = ["opus", "vp8"];

export type SFrameErrorCode = "authentication_failed" | "no_key" | "header_invalid" | "frame_invalid" | "replay" | "counter_exhausted" | "kid_limit";

export class SFrameError extends Error {
	constructor(readonly code: SFrameErrorCode) {
		super(`sframe: ${code}`);
		this.name = "SFrameError";
	}
}

const MAX_U64 = (1n << 64n) - 1n;

function minimalBigEndian(value: bigint): Uint8Array {
	const bytes: number[] = [];
	let rest = value;
	do {
		bytes.unshift(Number(rest & 0xffn));
		rest >>= 8n;
	} while (rest > 0n);
	return Uint8Array.from(bytes);
}

function bigEndian(value: bigint, length: number): Uint8Array {
	const out = new Uint8Array(length);
	let rest = value;
	for (let index = length - 1; index >= 0; index -= 1) {
		out[index] = Number(rest & 0xffn);
		rest >>= 8n;
	}
	return out;
}

/** RFC 9605 section 4.3 header with minimal field lengths. */
export function encodeSFrameHeader(kid: bigint, ctr: bigint): Uint8Array {
	if (kid < 0n || kid > MAX_U64 || ctr < 0n || ctr > MAX_U64) throw new RangeError("sframe: KID and CTR are 64-bit unsigned");
	let config = 0;
	let kidBytes: Uint8Array = new Uint8Array(0);
	let ctrBytes: Uint8Array = new Uint8Array(0);
	if (kid < 8n) config |= Number(kid) << 4;
	else {
		kidBytes = minimalBigEndian(kid);
		config |= 0x80 | ((kidBytes.length - 1) << 4);
	}
	if (ctr < 8n) config |= Number(ctr);
	else {
		ctrBytes = minimalBigEndian(ctr);
		config |= 0x08 | (ctrBytes.length - 1);
	}
	return concat(Uint8Array.of(config), kidBytes, ctrBytes);
}

/** Parses the header at the start of data; extended fields must be minimal. */
export function decodeSFrameHeader(data: Uint8Array): { kid: bigint; ctr: bigint; length: number } {
	if (data.length < 1) throw new SFrameError("header_invalid");
	const config = data[0]!;
	let offset = 1;
	const field = (extended: boolean, value: number): bigint => {
		if (!extended) return BigInt(value);
		const size = value + 1;
		if (data.length < offset + size) throw new SFrameError("header_invalid");
		let result = 0n;
		for (const byte of data.subarray(offset, offset + size)) result = (result << 8n) | BigInt(byte);
		if (result < 8n || minimalBigEndian(result).length !== size) throw new SFrameError("header_invalid");
		offset += size;
		return result;
	};
	const kid = field((config & 0x80) !== 0, (config >> 4) & 0x07);
	const ctr = field((config & 0x08) !== 0, config & 0x07);
	return { kid, ctr, length: offset };
}

/** RFC 9605 section 4.4.2 for cipher suite 0x0004. */
export async function deriveSFrameKeySalt(kid: bigint, baseKey: Uint8Array): Promise<{ key: Uint8Array; salt: Uint8Array }> {
	const secret = await hkdfExtract(new Uint8Array(0), baseKey);
	const suffix = concat(bigEndian(kid, 8), bigEndian(BigInt(SFRAME_CIPHER_SUITE), 2));
	const key = await hkdfExpand(secret, concat(utf8("SFrame 1.0 Secret key "), suffix), SFRAME_KEY_BYTES);
	const salt = await hkdfExpand(secret, concat(utf8("SFrame 1.0 Secret salt "), suffix), SFRAME_NONCE_BYTES);
	return { key, salt };
}

function nonce(salt: Uint8Array, ctr: bigint): Uint8Array {
	const out = bigEndian(ctr, SFRAME_NONCE_BYTES);
	for (let index = 0; index < out.length; index += 1) out[index] = out[index]! ^ salt[index]!;
	return out;
}

/** RFC 9605 section 4.4.3: header || ciphertext || tag. */
export async function sframeEncrypt(baseKey: Uint8Array, kid: bigint, ctr: bigint, metadata: Uint8Array, plaintext: Uint8Array): Promise<Uint8Array> {
	if (baseKey.length !== SFRAME_KEY_BYTES) throw new RangeError("sframe: base key must be 16 bytes");
	const { key, salt } = await deriveSFrameKeySalt(kid, baseKey);
	const header = encodeSFrameHeader(kid, ctr);
	return concat(header, await aesGcmSeal(key, nonce(salt, ctr), concat(header, metadata), plaintext));
}

/** Returns the base key of a KID, or null when none is known. */
export type SFrameKeyLookup = (kid: bigint) => Uint8Array | null | undefined;

/** RFC 9605 section 4.4.4. Throws SFrameError. */
export async function sframeDecrypt(keyFor: SFrameKeyLookup, metadata: Uint8Array, ciphertext: Uint8Array): Promise<{ plaintext: Uint8Array; kid: bigint; ctr: bigint }> {
	const { kid, ctr, length } = decodeSFrameHeader(ciphertext);
	const baseKey = keyFor(kid);
	if (!baseKey || baseKey.length !== SFRAME_KEY_BYTES) throw new SFrameError("no_key");
	if (ciphertext.length - length < SFRAME_TAG_BYTES) throw new SFrameError("authentication_failed");
	const { key, salt } = await deriveSFrameKeySalt(kid, baseKey);
	const plaintext = await aesGcmOpen(key, nonce(salt, ctr), concat(ciphertext.subarray(0, length), metadata), ciphertext.subarray(length));
	if (!plaintext) throw new SFrameError("authentication_failed");
	return { plaintext, kid, ctr };
}

/** Composes a KID: sender slot (16) | instance (24) | sender index (16) | epoch low 8 bits. */
export function sframeKid(senderSlot: number, instance: number, senderIndex: number, epoch: bigint | number): bigint {
	if (!Number.isInteger(senderSlot) || senderSlot < 0 || senderSlot > 0xffff) throw new RangeError("sframe: sender slot is 16-bit");
	if (!Number.isInteger(instance) || instance < 0 || instance > 0xffffff) throw new RangeError("sframe: instance is 24-bit");
	if (!Number.isInteger(senderIndex) || senderIndex < 0 || senderIndex > 0xffff) throw new RangeError("sframe: sender index is 16-bit");
	return (BigInt(senderSlot) << 48n) | (BigInt(instance) << 24n) | (BigInt(senderIndex) << 8n) | (BigInt(epoch) & 0xffn);
}

export function splitSFrameKid(kid: bigint): { senderSlot: number; instance: number; senderIndex: number; epochBits: number } {
	return { senderSlot: Number((kid >> 48n) & 0xffffn), instance: Number((kid >> 24n) & 0xffffffn),
		senderIndex: Number((kid >> 8n) & 0xffffn), epochBits: Number(kid & 0xffn) };
}

/** A random 24-bit instance start, drawn once per process; add the track number (section 7.3). */
export function randomSFrameInstance(): number {
	const value = new Uint32Array(1);
	(globalThis as { crypto: Crypto }).crypto.getRandomValues(value);
	return value[0]! & 0xffffff;
}

function mlsVarint(length: number): Uint8Array {
	if (length < 1 << 6) return Uint8Array.of(length);
	if (length < 1 << 14) return Uint8Array.of(0x40 | (length >> 8), length & 0xff);
	return Uint8Array.of(0x80 | (length >>> 24), (length >> 16) & 0xff, (length >> 8) & 0xff, length & 0xff);
}

async function mlsExpandWithLabel(secret: Uint8Array, label: Uint8Array, context: Uint8Array, length: number): Promise<Uint8Array> {
	const fullLabel = concat(utf8("MLS 1.0 "), label);
	const info = concat(Uint8Array.of(length >> 8, length & 0xff), mlsVarint(fullLabel.length), fullLabel, mlsVarint(context.length), context);
	return hkdfExpand(secret, info, length);
}

/** RFC 9420 section 8.5 MLS-Exporter for SHA-256 MLS cipher suites. */
export async function mlsExporter(exporterSecret: Uint8Array, label: Uint8Array, context: Uint8Array, length: number): Promise<Uint8Array> {
	if (!Number.isInteger(length) || length < 1 || length > 255 * 32 || label.length + 8 >= 2 ** 30 || context.length >= 2 ** 30) {
		throw new RangeError("mls exporter: length out of range");
	}
	const derived = await mlsExpandWithLabel(exporterSecret, label, new Uint8Array(0), 32);
	return mlsExpandWithLabel(derived, utf8("exported"), await sha256(context), length);
}

/** The base key of an MLS epoch: MLS-Exporter("SFrame 1.0 Base Key", "", 16). */
export async function sframeBaseKeyFromMls(exporterSecret: Uint8Array): Promise<Uint8Array> {
	return mlsExporter(exporterSecret, utf8(SFRAME_MLS_EXPORTER_LABEL), new Uint8Array(0), SFRAME_KEY_BYTES);
}

/** Recommended customer-backend base key of a session epoch (section 7.6). */
export async function deriveCustomerBaseKey(masterSecret: Uint8Array, sessionId: string, epoch: bigint | number): Promise<Uint8Array> {
	const info = concat(utf8(sessionId), Uint8Array.of(0), bigEndian(BigInt(epoch), 8));
	return hkdfExpand(await hkdfExtract(utf8(SFRAME_CUSTOMER_KEY_SALT), masterSecret), info, SFRAME_KEY_BYTES);
}

/** Leading bytes of an encoded frame left in clear (section 7.4). Throws frame_invalid. */
export function sframeClearPrefixLength(codec: string, frame: Uint8Array): number {
	if (frame.length === 0) throw new SFrameError("frame_invalid");
	if (codec === "opus") return 0;
	if (codec === "vp8") {
		const prefix = (frame[0]! & 0x01) === 0 ? 10 : 3;
		if (frame.length < prefix) throw new SFrameError("frame_invalid");
		return prefix;
	}
	throw new SFrameError("frame_invalid");
}

/** Encrypts one encoded frame: clear prefix || SFrame header || ciphertext || tag. */
export async function sframeProtectFrame(codec: SFrameCodec, baseKey: Uint8Array, kid: bigint, ctr: bigint, frame: Uint8Array): Promise<Uint8Array> {
	const prefix = sframeClearPrefixLength(codec, frame);
	const clear = frame.subarray(0, prefix);
	return concat(clear, await sframeEncrypt(baseKey, kid, ctr, clear, frame.subarray(prefix)));
}

/** Reverses sframeProtectFrame. Throws SFrameError. */
export async function sframeUnprotectFrame(codec: SFrameCodec, keyFor: SFrameKeyLookup, protectedFrame: Uint8Array): Promise<{ frame: Uint8Array; kid: bigint; ctr: bigint }> {
	const prefix = sframeClearPrefixLength(codec, protectedFrame);
	const clear = protectedFrame.subarray(0, prefix);
	const { plaintext, kid, ctr } = await sframeDecrypt(keyFor, clear, protectedFrame.subarray(prefix));
	return { frame: concat(clear, plaintext), kid, ctr };
}

interface CachedKey { baseKey: Uint8Array; key: Uint8Array; salt: Uint8Array }

/** Derived key and salt per KID, refreshed when the epoch's base key changes. */
class SFrameKeyCache {
	private readonly entries = new Map<bigint, CachedKey>();
	async get(kid: bigint, baseKey: Uint8Array): Promise<CachedKey> {
		const cached = this.entries.get(kid);
		if (cached && cached.baseKey.length === baseKey.length && cached.baseKey.every((byte, index) => byte === baseKey[index])) return cached;
		const derived = { baseKey: Uint8Array.from(baseKey), ...(await deriveSFrameKeySalt(kid, baseKey)) };
		this.entries.set(kid, derived);
		return derived;
	}
}

/**
 * One encryptor instance (one outbound track): the provider's sender index and slot, a 24-bit
 * instance and a counter per KID. It refuses to reuse a counter.
 */
export class SFrameSender {
	private readonly counters = new Map<bigint, bigint>();
	private readonly keys = new SFrameKeyCache();

	constructor(readonly codec: SFrameCodec, readonly senderIndex: number, readonly senderSlot: number,
		readonly instance = randomSFrameInstance()) {
		sframeKid(senderSlot, instance, senderIndex, 0);
	}

	/**
	 * Encrypts one frame. The counter is reserved synchronously, before any await, so overlapping
	 * calls on one sender always get distinct counters (a refused frame still consumes its counter).
	 */
	async protect(epoch: bigint | number, baseKey: Uint8Array, frame: Uint8Array): Promise<Uint8Array> {
		if (baseKey.length !== SFRAME_KEY_BYTES) throw new RangeError("sframe: base key must be 16 bytes");
		const prefix = sframeClearPrefixLength(this.codec, frame);
		const kid = sframeKid(this.senderSlot, this.instance, this.senderIndex, epoch);
		const ctr = this.counters.get(kid) ?? 0n;
		if (ctr > MAX_U64) throw new SFrameError("counter_exhausted");
		this.counters.set(kid, ctr + 1n);
		const { key, salt } = await this.keys.get(kid, baseKey);
		const clear = frame.subarray(0, prefix);
		const header = encodeSFrameHeader(kid, ctr);
		return concat(clear, header, await aesGcmSeal(key, nonce(salt, ctr), concat(header, clear), frame.subarray(prefix)));
	}
}

/**
 * Per-KID replay window: the highest counter seen and the counters seen within the window. A window
 * revived from a tombstone refuses every counter at or below `floor`.
 */
class ReplayWindow {
	private highest = -1n;
	private readonly seen = new Set<bigint>();
	constructor(readonly floor = -1n) {}
	/** The highest authenticated counter (or the floor): what a tombstone keeps. */
	get top(): bigint {
		return this.highest > this.floor ? this.highest : this.floor;
	}
	accept(ctr: bigint): boolean {
		if (ctr <= this.floor) return false;
		if (this.highest >= 0n && (ctr + BigInt(SFRAME_REPLAY_WINDOW) <= this.highest || this.seen.has(ctr))) return false;
		this.seen.add(ctr);
		if (ctr > this.highest) {
			this.highest = ctr;
			for (const old of this.seen) if (old + BigInt(SFRAME_REPLAY_WINDOW) <= this.highest) this.seen.delete(old);
		}
		return true;
	}
}

/** What a receiver keeps per KID once a frame of it authenticated: the derived key and the replay window. */
interface ReceiverKidState { baseKey: Uint8Array; key: Uint8Array; salt: Uint8Array; window: ReplayWindow }

/** Bounds of an SFrameReceiver; the defaults are the contract's (vectors may lower them to test the rules). */
export interface SFrameReceiverBounds { maxKids?: number; maxTombstones?: number }

/**
 * Decrypts the frames of one inbound track or receive slot (rotating speakers included): base keys by
 * epoch (one per low 8 bits), and per KID a derived key and a replay window (section 7.5).
 * - Per-KID state is created only after a frame of that KID authenticates: forged frames with arbitrary
 *   KIDs cost CPU, never memory.
 * - At most `maxKids` live KIDs: beyond, the least recently used one is evicted into a tombstone
 *   (KID -> highest authenticated CTR), so when it returns only counters above it are accepted. A new
 *   KID is refused (`kid_limit`) only when `maxTombstones` tombstones are held.
 * - Removing or replacing an epoch drops its KIDs and tombstones, and the receiver never installs that
 *   epoch again (the removed epochs are remembered, older ones fall below a floor), so a dropped replay
 *   window can never be reopened. A new session uses a new receiver; a reconnect within the session
 *   keeps it (one receiver per session key context and codec: SFrameSessionReceivers).
 */
export class SFrameReceiver {
	private readonly epochs = new Map<number, { epoch: bigint; baseKey: Uint8Array }>();
	/** Live KIDs in least-recently-used order (Map insertion order, refreshed on every accepted frame). */
	private readonly kids = new Map<bigint, ReceiverKidState>();
	private readonly tombstones = new Map<bigint, bigint>();
	private readonly removed: bigint[] = [];
	private removedFloor = -1n;
	readonly maxKids: number;
	readonly maxTombstones: number;

	constructor(readonly codec: SFrameCodec, bounds: SFrameReceiverBounds = {}) {
		// Like the Go reference: a bound that is not a positive integer falls back to the contract's.
		const positive = (value: number | undefined) => value !== undefined && Number.isSafeInteger(value) && value > 0;
		this.maxKids = positive(bounds.maxKids) ? bounds.maxKids! : SFRAME_RECEIVER_MAX_KIDS;
		this.maxTombstones = positive(bounds.maxTombstones) ? bounds.maxTombstones! : SFRAME_RECEIVER_MAX_TOMBSTONES;
	}

	/** Live KIDs with state (for tests and metrics). */
	get kidCount(): number {
		return this.kids.size;
	}

	/** Tombstones of evicted KIDs (for tests and metrics). */
	get tombstoneCount(): number {
		return this.tombstones.size;
	}

	/**
	 * Installs an epoch's key. Installing the epoch already held (same epoch, same key) changes
	 * nothing; an older epoch with the same low 8 bits is replaced (and remembered as removed). An
	 * epoch this receiver removed or replaced, or older than the one it holds for those low bits, is
	 * ignored.
	 */
	setEpoch(epoch: bigint | number, baseKey: Uint8Array): void {
		const value = BigInt(epoch);
		if (this.wasRemoved(value)) return;
		const bits = Number(value & 0xffn);
		const current = this.epochs.get(bits);
		if (current && current.epoch > value) return;
		if (current && current.epoch === value && equalBytes(current.baseKey, baseKey)) return;
		this.epochs.set(bits, { epoch: value, baseKey: Uint8Array.from(baseKey) });
		if (current && current.epoch !== value) {
			this.markRemoved(current.epoch);
			this.dropKids(bits);
		}
	}

	/** Drops an epoch's key and its KIDs' state (after the previous-epoch grace); it is never installed again. */
	removeEpoch(epoch: bigint | number): void {
		const value = BigInt(epoch);
		const bits = Number(value & 0xffn);
		if (this.epochs.get(bits)?.epoch !== value) return;
		this.epochs.delete(bits);
		this.dropKids(bits);
		this.markRemoved(value);
	}

	private wasRemoved(epoch: bigint): boolean {
		return epoch <= this.removedFloor || this.removed.includes(epoch);
	}

	private markRemoved(epoch: bigint): void {
		if (this.removed.includes(epoch)) return;
		this.removed.push(epoch);
		if (this.removed.length > SFRAME_RECEIVER_REMOVED_EPOCHS) {
			const oldest = this.removed.shift()!;
			if (oldest > this.removedFloor) this.removedFloor = oldest;
		}
	}

	private dropKids(bits: number): void {
		for (const kid of [...this.kids.keys()]) if (Number(kid & 0xffn) === bits) this.kids.delete(kid);
		for (const kid of [...this.tombstones.keys()]) if (Number(kid & 0xffn) === bits) this.tombstones.delete(kid);
	}

	async unprotect(protectedFrame: Uint8Array): Promise<{ frame: Uint8Array; kid: bigint; ctr: bigint }> {
		const prefix = sframeClearPrefixLength(this.codec, protectedFrame);
		const { kid, ctr, length } = decodeSFrameHeader(protectedFrame.subarray(prefix));
		const epoch = this.epochs.get(Number(kid & 0xffn));
		if (!epoch) throw new SFrameError("no_key");
		const body = protectedFrame.subarray(prefix + length);
		if (body.length < SFRAME_TAG_BYTES) throw new SFrameError("authentication_failed");
		// The cached derivation is used only while the epoch's key is the one it came from; a new KID is
		// derived without being kept until its frame authenticates.
		const known = this.kids.get(kid);
		const derived = known && equalBytes(known.baseKey, epoch.baseKey) ? known : await deriveSFrameKeySalt(kid, epoch.baseKey);
		const clear = protectedFrame.subarray(0, prefix);
		const plaintext = await aesGcmOpen(derived.key, nonce(derived.salt, ctr), concat(protectedFrame.subarray(prefix, prefix + length), clear), body);
		if (!plaintext) throw new SFrameError("authentication_failed");
		// The epoch may have changed while the frame was being opened: its state goes with the key in force.
		if (this.epochs.get(Number(kid & 0xffn)) !== epoch) throw new SFrameError("no_key");
		let state = this.kids.get(kid);
		if (!state) {
			const tombstone = this.tombstones.get(kid);
			if (tombstone !== undefined && ctr <= tombstone) throw new SFrameError("replay");
			if (tombstone !== undefined) this.tombstones.delete(kid);
			if (this.kids.size >= this.maxKids) {
				if (this.tombstones.size >= this.maxTombstones) {
					if (tombstone !== undefined) this.tombstones.set(kid, tombstone);
					throw new SFrameError("kid_limit");
				}
				const [lruKid, lruState] = this.kids.entries().next().value as [bigint, ReceiverKidState];
				this.kids.delete(lruKid);
				this.tombstones.set(lruKid, lruState.window.top);
			}
			state = { baseKey: Uint8Array.from(epoch.baseKey), key: derived.key, salt: derived.salt, window: new ReplayWindow(tombstone ?? -1n) };
			this.kids.set(kid, state);
		} else if (state !== derived) {
			state.baseKey = Uint8Array.from(epoch.baseKey);
			state.key = derived.key;
			state.salt = derived.salt;
		}
		if (!state.window.accept(ctr)) throw new SFrameError("replay");
		// Most recently used last.
		this.kids.delete(kid);
		this.kids.set(kid, state);
		return { frame: concat(clear, plaintext), kid, ctr };
	}
}

/**
 * The SFrame receive state of one session key context (section 7.5, S40): one bounded receiver per
 * codec, shared by every receive slot and RTCRtpReceiver of the session, and kept across reconnects.
 *
 * Receiver state belongs to the session's key context, not to a connection. KIDs are unique per sender
 * and epoch, so one receiver per codec serves every slot; a receiver made per connection would start
 * with empty replay windows after a reconnect that an untrusted SFU can force, and accept again every
 * frame of the current epoch. Owners: the E2EE worker (browser), the key manager (Go, Python server
 * participants), the session object (Swift, Kotlin, agents, Studio).
 *
 * - Create it when the session's key context starts (joining a session with a new key provider
 *   instance), install and remove epochs through it, and hand `receiver(codec)` to every receive
 *   slot of every connection of that session, the ones opened after a reconnect included.
 * - Drop it only when the session ends for this client or the key context changes (a new key
 *   provider instance, leaving the session); the next session uses a new one.
 * - Reinstalling the epochs held after a reconnect (a key document fetched again) changes nothing,
 *   and an epoch removed before the reconnect stays removed (vectors `reconnect`).
 */
export class SFrameSessionReceivers {
	private readonly receivers = new Map<SFrameCodec, SFrameReceiver>();

	constructor(readonly sessionId: string, bounds: SFrameReceiverBounds = {}) {
		for (const codec of SFRAME_CODECS) this.receivers.set(codec, new SFrameReceiver(codec, bounds));
	}

	/** The receiver every slot of this session uses for `codec` (the same object on every call). */
	receiver(codec: SFrameCodec): SFrameReceiver {
		const receiver = this.receivers.get(codec);
		if (!receiver) throw new SFrameError("frame_invalid");
		return receiver;
	}

	/** Installs an epoch's key in every codec's receiver (SFrameReceiver.setEpoch). */
	setEpoch(epoch: bigint | number, baseKey: Uint8Array): void {
		for (const receiver of this.receivers.values()) receiver.setEpoch(epoch, baseKey);
	}

	/** Removes an epoch from every codec's receiver; it is never installed again in this session. */
	removeEpoch(epoch: bigint | number): void {
		for (const receiver of this.receivers.values()) receiver.removeEpoch(epoch);
	}

	unprotect(codec: SFrameCodec, protectedFrame: Uint8Array): Promise<{ frame: Uint8Array; kid: bigint; ctr: bigint }> {
		return this.receiver(codec).unprotect(protectedFrame);
	}
}
