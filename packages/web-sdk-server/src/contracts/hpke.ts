/**
 * HPKE base mode, single shot (RFC 9180): DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, AES-128-GCM, sequence 0. Nodes
 * seal token proofs to Core with it (docs/media-delivery.md section 11.6); only Core opens. Checked against the RFC
 * vectors of appendix A.1 (vectors/beam-media-proof-v1.json).
 */
import { concat, utf8 } from "./encoding.js";
import { aesGcmOpen, aesGcmSeal, hkdfExpand, hkdfExtract, x25519, x25519PublicKey } from "./webcrypto.js";

const VERSION = utf8("HPKE-v1");
const KEM_SUITE = concat(utf8("KEM"), Uint8Array.of(0x00, 0x20));
const HPKE_SUITE = concat(utf8("HPKE"), Uint8Array.of(0x00, 0x20, 0x00, 0x01, 0x00, 0x01));
const EMPTY = new Uint8Array(0);

/** Bytes of `enc`, at the start of a sealed value. */
export const HPKE_ENC_BYTES = 32;
export const HPKE_TAG_BYTES = 16;

async function labeledExtract(suite: Uint8Array, salt: Uint8Array, label: string, ikm: Uint8Array): Promise<Uint8Array> {
	return hkdfExtract(salt, concat(VERSION, suite, utf8(label), ikm));
}

async function labeledExpand(suite: Uint8Array, prk: Uint8Array, label: string, info: Uint8Array, length: number): Promise<Uint8Array> {
	return hkdfExpand(prk, concat(Uint8Array.of(length >> 8, length & 0xff), VERSION, suite, utf8(label), info), length);
}

/** KDF of DHKEM: the shared secret from the DH output and the two public keys. */
async function sharedSecret(dh: Uint8Array, enc: Uint8Array, recipient: Uint8Array): Promise<Uint8Array> {
	const prk = await labeledExtract(KEM_SUITE, EMPTY, "eae_prk", dh);
	return labeledExpand(KEM_SUITE, prk, "shared_secret", concat(enc, recipient), 32);
}

/** Key and nonce of sequence 0 (base mode: empty psk and psk_id). */
async function keySchedule(shared: Uint8Array, info: Uint8Array): Promise<{ key: Uint8Array; nonce: Uint8Array }> {
	const pskIdHash = await labeledExtract(HPKE_SUITE, EMPTY, "psk_id_hash", EMPTY);
	const infoHash = await labeledExtract(HPKE_SUITE, EMPTY, "info_hash", info);
	const context = concat(Uint8Array.of(0x00), pskIdHash, infoHash);
	const secret = await labeledExtract(HPKE_SUITE, shared, "secret", EMPTY);
	return { key: await labeledExpand(HPKE_SUITE, secret, "key", context, 16), nonce: await labeledExpand(HPKE_SUITE, secret, "base_nonce", context, 12) };
}

/**
 * enc || ciphertext. `ephemeral` (a 32-byte X25519 private key) is for vectors only: a sender never passes it, so
 * each seal has a fresh key.
 */
export async function hpkeSeal(recipient: Uint8Array, info: Uint8Array, aad: Uint8Array, plaintext: Uint8Array, ephemeral?: Uint8Array): Promise<Uint8Array> {
	const secret = ephemeral ?? globalThis.crypto.getRandomValues(new Uint8Array(32));
	const enc = await x25519PublicKey(secret);
	const { key, nonce } = await keySchedule(await sharedSecret(await x25519(secret, recipient), enc, recipient), info);
	return concat(enc, await aesGcmSeal(key, nonce, aad, plaintext));
}

/** The plaintext, or null when it does not open (another key, info or aad, or a modified value). */
export async function hpkeOpen(privateKey: Uint8Array, info: Uint8Array, aad: Uint8Array, sealed: Uint8Array): Promise<Uint8Array | null> {
	if (sealed.length < HPKE_ENC_BYTES + HPKE_TAG_BYTES) return null;
	const enc = sealed.subarray(0, HPKE_ENC_BYTES);
	let dh: Uint8Array;
	try {
		dh = await x25519(privateKey, enc);
	} catch {
		return null;
	}
	const { key, nonce } = await keySchedule(await sharedSecret(dh, enc, await x25519PublicKey(privateKey)), info);
	return aesGcmOpen(key, nonce, aad, sealed.subarray(HPKE_ENC_BYTES));
}
