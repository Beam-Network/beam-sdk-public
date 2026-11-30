/**
 * Byte helpers shared by the media contracts. They run unchanged in browsers, workers and Node
 * (no Buffer, no node: imports), so the browser and mobile-web SDKs can vendor them.
 */

const B64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const B64STD = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

function encodeBase64(bytes: Uint8Array, alphabet: string, pad: boolean): string {
	let out = "";
	let index = 0;
	for (; index + 2 < bytes.length; index += 3) {
		const value = (bytes[index]! << 16) | (bytes[index + 1]! << 8) | bytes[index + 2]!;
		out += alphabet[(value >> 18) & 63]! + alphabet[(value >> 12) & 63]! + alphabet[(value >> 6) & 63]! + alphabet[value & 63]!;
	}
	const rest = bytes.length - index;
	if (rest === 1) {
		const value = bytes[index]! << 16;
		out += alphabet[(value >> 18) & 63]! + alphabet[(value >> 12) & 63]! + (pad ? "==" : "");
	} else if (rest === 2) {
		const value = (bytes[index]! << 16) | (bytes[index + 1]! << 8);
		out += alphabet[(value >> 18) & 63]! + alphabet[(value >> 12) & 63]! + alphabet[(value >> 6) & 63]! + (pad ? "=" : "");
	}
	return out;
}

function decodeBase64(text: string, alphabet: string): Uint8Array | null {
	if (text.length % 4 === 1) return null;
	const out = new Uint8Array(Math.floor((text.length * 3) / 4));
	let bits = 0;
	let value = 0;
	let offset = 0;
	for (const char of text) {
		const digit = alphabet.indexOf(char);
		if (digit < 0) return null;
		value = (value << 6) | digit;
		bits += 6;
		if (bits >= 8) {
			bits -= 8;
			out[offset++] = (value >> bits) & 0xff;
		}
	}
	return out.subarray(0, offset);
}

/** Unpadded base64url (RFC 4648 section 5). */
export function b64url(bytes: Uint8Array): string {
	return encodeBase64(bytes, B64URL, false);
}

/** Strict unpadded base64url: no padding, alphabet only, canonical (zero) trailing bits. */
export function decodeB64url(text: string): Uint8Array | null {
	const decoded = decodeBase64(text, B64URL);
	return decoded && b64url(decoded) === text ? decoded : null;
}

/** Standard padded base64 (RFC 4648 section 4). */
export function b64std(bytes: Uint8Array): string {
	return encodeBase64(bytes, B64STD, true);
}

/** Strict standard padded base64. */
export function decodeB64std(text: string): Uint8Array | null {
	if (text.length % 4 !== 0) return null;
	const body = text.replace(/={1,2}$/, "");
	const decoded = decodeBase64(body, B64STD);
	return decoded && b64std(decoded) === text ? decoded : null;
}

/** Lowercase hexadecimal. */
export function hex(bytes: Uint8Array): string {
	let out = "";
	for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
	return out;
}

/** Lowercase hexadecimal only. */
export function fromHex(text: string): Uint8Array {
	if (!/^(?:[0-9a-f]{2})*$/.test(text)) throw new Error("expected lowercase hex");
	const out = new Uint8Array(text.length / 2);
	for (let index = 0; index < out.length; index += 1) out[index] = Number.parseInt(text.slice(index * 2, index * 2 + 2), 16);
	return out;
}

const encoder = new TextEncoder();
const fatalDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export function utf8(text: string): Uint8Array {
	return encoder.encode(text);
}

/** UTF-8 decoding that refuses invalid sequences. */
export function decodeUtf8(bytes: Uint8Array): string | null {
	try {
		return fatalDecoder.decode(bytes);
	} catch {
		return null;
	}
}

export function concat(...parts: Uint8Array[]): Uint8Array {
	const out = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
	let offset = 0;
	for (const part of parts) {
		out.set(part, offset);
		offset += part.length;
	}
	return out;
}

export function equalBytes(left: Uint8Array, right: Uint8Array): boolean {
	if (left.length !== right.length) return false;
	let difference = 0;
	for (let index = 0; index < left.length; index += 1) difference |= left[index]! ^ right[index]!;
	return difference === 0;
}

/** A well-formed string has no lone UTF-16 surrogate. */
export function isWellFormed(text: string): boolean {
	return !/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(text);
}
