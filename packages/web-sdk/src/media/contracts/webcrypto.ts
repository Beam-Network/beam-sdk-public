/**
 * The WebCrypto primitives the contracts use: Ed25519, HMAC-SHA256, HKDF-SHA256 (built on
 * HMAC so Extract and Expand are separate steps), AES-128-GCM and SHA-256. Every function is
 * asynchronous because WebCrypto is; they run in browsers, workers and Node 20+.
 */
import { concat, utf8 } from "./encoding.js";

function subtle(): SubtleCrypto {
	const value = (globalThis as { crypto?: Crypto }).crypto?.subtle;
	if (!value) throw new Error("media-contracts: WebCrypto (crypto.subtle) is not available");
	return value;
}

/** A copy in a fresh ArrayBuffer, the BufferSource WebCrypto accepts in every runtime. */
export function buffer(bytes: Uint8Array): ArrayBuffer {
	const out = new ArrayBuffer(bytes.length);
	new Uint8Array(out).set(bytes);
	return out;
}

/** PKCS #8 prefix of an Ed25519 private key (RFC 8410): the 32-byte seed follows. */
const ED25519_PKCS8_PREFIX = Uint8Array.from([0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20]);

/** Imports an Ed25519 signing key from its 32-byte seed. */
export async function importEd25519Seed(seed: Uint8Array): Promise<CryptoKey> {
	if (seed.length !== 32) throw new Error("media-contracts: an Ed25519 seed is 32 bytes");
	return subtle().importKey("pkcs8", buffer(concat(ED25519_PKCS8_PREFIX, seed)), { name: "Ed25519" }, true, ["sign"]);
}

/** The raw 32-byte public key of an Ed25519 signing key. */
export async function ed25519PublicKey(privateKey: CryptoKey): Promise<Uint8Array> {
	const jwk = await subtle().exportKey("jwk", privateKey);
	const x = jwk.x ?? "";
	const padded = x.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (x.length % 4)) % 4);
	return Uint8Array.from(atob(padded), (char) => char.charCodeAt(0));
}

export async function ed25519Sign(privateKey: CryptoKey, message: Uint8Array): Promise<Uint8Array> {
	return new Uint8Array(await subtle().sign({ name: "Ed25519" }, privateKey, buffer(message)));
}

export async function ed25519Verify(publicKey: Uint8Array, message: Uint8Array, signature: Uint8Array): Promise<boolean> {
	if (publicKey.length !== 32 || signature.length !== 64) return false;
	try {
		const key = await subtle().importKey("raw", buffer(publicKey), { name: "Ed25519" }, false, ["verify"]);
		return await subtle().verify({ name: "Ed25519" }, key, buffer(signature), buffer(message));
	} catch {
		return false;
	}
}

/** PKCS #8 prefix of an X25519 private key (RFC 8410): the 32-byte scalar follows. */
const X25519_PKCS8_PREFIX = Uint8Array.from([0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, 0x04, 0x22, 0x04, 0x20]);

async function importX25519(privateKey: Uint8Array): Promise<CryptoKey> {
	if (privateKey.length !== 32) throw new Error("media-contracts: an X25519 key is 32 bytes");
	return subtle().importKey("pkcs8", buffer(concat(X25519_PKCS8_PREFIX, privateKey)), { name: "X25519" }, true, ["deriveBits"]);
}

/** The raw 32-byte public key of an X25519 private key (as a shared secret with the base point, RFC 7748). */
export async function x25519PublicKey(privateKey: Uint8Array): Promise<Uint8Array> {
	const basePoint = new Uint8Array(32);
	basePoint[0] = 9;
	return x25519(privateKey, basePoint);
}

/** X25519 (RFC 7748); throws when the shared secret is all zero (a small-order public key). */
export async function x25519(privateKey: Uint8Array, publicKey: Uint8Array): Promise<Uint8Array> {
	if (publicKey.length !== 32) throw new Error("media-contracts: an X25519 key is 32 bytes");
	const peer = await subtle().importKey("raw", buffer(publicKey), { name: "X25519" }, true, []);
	const algorithm = { name: "X25519", public: peer } as unknown as Parameters<SubtleCrypto["deriveBits"]>[0];
	const shared = new Uint8Array(await subtle().deriveBits(algorithm, await importX25519(privateKey), 256));
	if (shared.every((byte) => byte === 0)) throw new Error("media-contracts: X25519 shared secret is zero");
	return shared;
}

export async function hmacSha256(key: Uint8Array, message: Uint8Array): Promise<Uint8Array> {
	// An empty HMAC key is valid (RFC 2104) but WebCrypto refuses zero-length keys; HMAC pads
	// keys with zeros to the block size, so one zero byte is the same key.
	const material = key.length === 0 ? new Uint8Array(1) : key;
	const imported = await subtle().importKey("raw", buffer(material), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
	return new Uint8Array(await subtle().sign("HMAC", imported, buffer(message)));
}

export async function sha256(message: Uint8Array): Promise<Uint8Array> {
	return new Uint8Array(await subtle().digest("SHA-256", buffer(message)));
}

/** HKDF-Extract (RFC 5869) with SHA-256. */
export async function hkdfExtract(salt: Uint8Array, ikm: Uint8Array): Promise<Uint8Array> {
	return hmacSha256(salt, ikm);
}

/** HKDF-Expand (RFC 5869) with SHA-256. */
export async function hkdfExpand(prk: Uint8Array, info: Uint8Array, length: number): Promise<Uint8Array> {
	if (!Number.isInteger(length) || length < 0 || length > 255 * 32) throw new RangeError("hkdf: length out of range");
	const blocks: Uint8Array[] = [];
	let previous: Uint8Array = new Uint8Array(0);
	let total = 0;
	for (let counter = 1; total < length; counter += 1) {
		previous = await hmacSha256(prk, concat(previous, info, Uint8Array.of(counter)));
		blocks.push(previous);
		total += previous.length;
	}
	return concat(...blocks).subarray(0, length);
}

async function aesKey(key: Uint8Array, usage: "encrypt" | "decrypt"): Promise<CryptoKey> {
	return subtle().importKey("raw", buffer(key), { name: "AES-GCM" }, false, [usage]);
}

/** AES-GCM seal: ciphertext followed by the 16-byte tag. */
export async function aesGcmSeal(key: Uint8Array, nonce: Uint8Array, aad: Uint8Array, plaintext: Uint8Array): Promise<Uint8Array> {
	const sealed = await subtle().encrypt({ name: "AES-GCM", iv: buffer(nonce), additionalData: buffer(aad), tagLength: 128 },
		await aesKey(key, "encrypt"), buffer(plaintext));
	return new Uint8Array(sealed);
}

/** AES-GCM open; null when authentication fails. */
export async function aesGcmOpen(key: Uint8Array, nonce: Uint8Array, aad: Uint8Array, sealed: Uint8Array): Promise<Uint8Array | null> {
	try {
		const opened = await subtle().decrypt({ name: "AES-GCM", iv: buffer(nonce), additionalData: buffer(aad), tagLength: 128 },
			await aesKey(key, "decrypt"), buffer(sealed));
		return new Uint8Array(opened);
	} catch {
		return null;
	}
}

export { utf8 };
