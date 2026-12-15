/**
 * Signed media envelopes (docs/media-delivery.md section 11), Standard Webhooks signatures
 * (section 9.6) and edge host names (section 13).
 */
import { b64std, b64url, decodeB64std, decodeB64url, equalBytes, fromHex, hex, utf8 } from "./encoding.js";
import { ed25519Sign, ed25519Verify, hmacSha256, sha256 } from "./webcrypto.js";

export const USAGE_REPORT_SCHEMA = "beam-media-usage/v1";
export const USAGE_REPORT_V2_SCHEMA = "beam-media-usage/v2";
export const SEGMENT_MANIFEST_SCHEMA = "beam-segment-manifest/v1";
/** Index page of an SFrame recording generation (section 9.14, S85), signed by its record node. */
export const RECORD_INDEX_SCHEMA = "beam-media-record-index/v1";
export type EnvelopeSchema = typeof USAGE_REPORT_SCHEMA | typeof USAGE_REPORT_V2_SCHEMA | typeof SEGMENT_MANIFEST_SCHEMA | typeof RECORD_INDEX_SCHEMA;

/** {"schema", "payload": B64URL(JSON bytes), "signature": B64URL(Ed25519(schema + "." + payload))}. */
export interface SignedEnvelope {
	schema: string;
	payload: string;
	signature: string;
}

export async function signEnvelope(schema: EnvelopeSchema, payload: Uint8Array, privateKey: CryptoKey): Promise<SignedEnvelope> {
	const encoded = b64url(payload);
	return { schema, payload: encoded, signature: b64url(await ed25519Sign(privateKey, utf8(`${schema}.${encoded}`))) };
}

/** Checks the schema and the signature; returns the payload bytes, or null. */
export async function openEnvelope(envelope: SignedEnvelope, schema: EnvelopeSchema, publicKey: Uint8Array): Promise<Uint8Array | null> {
	if (envelope.schema !== schema || publicKey.length !== 32) return null;
	const payload = decodeB64url(envelope.payload);
	const signature = decodeB64url(envelope.signature);
	if (!payload || !signature || signature.length !== 64) return null;
	return (await ed25519Verify(publicKey, utf8(`${schema}.${envelope.payload}`), signature)) ? payload : null;
}

export interface SegmentManifestEntries {
	init: { uri: string; sha256: string };
	entries: { uri: string; sha256: string }[];
}

const SEGMENT_URI = /^[A-Za-z0-9._-]{1,128}$/;

/**
 * The name of an init segment (section 12, D-C6): "init_" + the first 16 hex digits of its SHA-256
 * + ".mp4". Every distinct init gets its own immutable URI, so edges never serve a stale one after
 * an encoder change or a packager replacement.
 */
export async function segmentInitUri(init: Uint8Array): Promise<string> {
	return `init_${hex((await sha256(init)).subarray(0, 8))}.mp4`;
}

/** Whether body is the segment or part a verified manifest lists under uri. */
export async function checkSegment(manifest: SegmentManifestEntries, uri: string, body: Uint8Array): Promise<boolean> {
	let expected = manifest.init.uri === uri ? manifest.init.sha256 : "";
	for (const entry of manifest.entries) if (entry.uri === uri) expected = entry.sha256;
	if (!SEGMENT_URI.test(uri) || !/^[0-9a-f]{64}$/.test(expected)) return false;
	return equalBytes(await sha256(body), fromHex(expected));
}

// ---- Standard Webhooks (symmetric v1) ----

export const WEBHOOK_SECRET_PREFIX = "whsec_";
export const WEBHOOK_TOLERANCE_SECONDS = 300;
export type WebhookErrorCode = "signature" | "timestamp" | "secret";

export class WebhookError extends Error {
	constructor(readonly code: WebhookErrorCode) {
		super(`webhook: ${code}`);
		this.name = "WebhookError";
	}
}

function webhookKey(secret: string): Uint8Array {
	if (!secret.startsWith(WEBHOOK_SECRET_PREFIX)) throw new WebhookError("secret");
	const key = decodeB64std(secret.slice(WEBHOOK_SECRET_PREFIX.length));
	if (!key || key.length < 24 || key.length > 64) throw new WebhookError("secret");
	return key;
}

/** The webhook-signature value of one secret: "v1," + base64(HMAC-SHA256(id.timestamp.body)). */
export async function signWebhook(secret: string, messageId: string, timestamp: number, body: Uint8Array): Promise<string> {
	const mac = await hmacSha256(webhookKey(secret), new Uint8Array([...utf8(`${messageId}.${timestamp}.`), ...body]));
	return `v1,${b64std(mac)}`;
}

/** Verifies the webhook-id, webhook-timestamp and webhook-signature headers at now (unix seconds). */
export async function verifyWebhook(secret: string, messageId: string, timestampHeader: string, signatureHeader: string,
	body: Uint8Array, now: number): Promise<void> {
	if (!/^(0|[1-9][0-9]{0,15})$/.test(timestampHeader)) throw new WebhookError("timestamp");
	const timestamp = Number(timestampHeader);
	if (timestamp < now - WEBHOOK_TOLERANCE_SECONDS || timestamp > now + WEBHOOK_TOLERANCE_SECONDS) throw new WebhookError("timestamp");
	const expected = utf8(await signWebhook(secret, messageId, timestamp, body));
	for (const candidate of signatureHeader.split(/\s+/).filter(Boolean)) {
		if (equalBytes(utf8(candidate), expected)) return;
	}
	throw new WebhookError("signature");
}

// ---- Edge host names ----

const DNS_LABEL = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;
const HOSTNAME = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$/;
const BASE32 = "abcdefghijklmnopqrstuvwxyz234567";

function base32Lower(bytes: Uint8Array): string {
	let out = "";
	let value = 0;
	let bits = 0;
	for (const byte of bytes) {
		value = (value << 8) | byte;
		bits += 8;
		while (bits >= 5) {
			out += BASE32[(value >>> (bits - 5)) & 31]!;
			bits -= 5;
		}
	}
	if (bits > 0) out += BASE32[(value << (5 - bits)) & 31]!;
	return out;
}

/** The DNS label of a Worker: its id when it is a plain label, else "x-" + base32(SHA-256(id)[0:20]). */
export async function edgeLabel(workerId: string): Promise<string> {
	if (DNS_LABEL.test(workerId) && !workerId.startsWith("x-") && workerId.slice(2, 4) !== "--") return workerId;
	return `x-${base32Lower((await sha256(utf8(workerId))).subarray(0, 20))}`;
}

export function validHostname(value: string): boolean {
	return value.length <= 253 && HOSTNAME.test(value);
}

/** <label>.edge.<BEAM_MEDIA_EDGE_DOMAIN>; throws on an invalid domain. */
export async function edgeHostname(workerId: string, domain: string): Promise<string> {
	if (!validHostname(domain)) throw new Error("media-contracts: invalid edge domain");
	const host = `${await edgeLabel(workerId)}.edge.${domain}`;
	if (!validHostname(host)) throw new Error("media-contracts: invalid edge domain");
	return host;
}

// ---- Channel ingest names and URLs (section 13, S60) ----

/** Fixed ingest ports (S25, section 9.4). */
export const INGEST_PORTS = { whip: 443, rtmp: 1935, rtmps: 1936, srt: 9000 } as const;
/** Placeholder of the key in a SRT URL listed without its key (section 9.4). */
export const SRT_STREAM_KEY_PLACEHOLDER = "{stream_key}";
const CHANNEL_ID = /^mch_([0-9a-z]{26})$/;

function channelLabel(channelId: string): string {
	const match = CHANNEL_ID.exec(channelId);
	if (!match) throw new Error("media-contracts: invalid channel id");
	return match[1]!;
}

function checkedDomain(domain: string): string {
	if (!validHostname(domain)) throw new Error("media-contracts: invalid edge domain");
	return domain;
}

/** `<channel label>.ingest.<domain>`: the channel id without `mch_` (always a plain DNS label); throws on a bad id or domain. */
export function channelIngestHostname(channelId: string, domain: string): string {
	return `${channelLabel(channelId)}.ingest.${checkedDomain(domain)}`;
}

/**
 * The stable URLs of a channel stream key (section 9.4): WHIP on Core's `ingest.<domain>` (a 307 to the current
 * ingest node with a one-use grant), RTMP and SRT on the channel ingest name Core points at the current ingest
 * Worker. The SRT URL holds `key`, or the placeholder when the key is not known (list responses).
 */
export function channelIngestUrls(channelId: string, domain: string, key: string | null): { whip_url: string; rtmp_server_url: string; srt_url: string } {
	const host = channelIngestHostname(channelId, domain);
	return {
		whip_url: `https://ingest.${domain}/v1/channels/${channelId}/whip`,
		rtmp_server_url: `rtmp://${host}:${INGEST_PORTS.rtmp}/live`,
		srt_url: `srt://${host}:${INGEST_PORTS.srt}?streamid=#!::r=${channelId},m=publish,s=${key ?? SRT_STREAM_KEY_PLACEHOLDER}`,
	};
}

export type ManifestErrorCode = "envelope_invalid" | "manifest_mismatch" | "manifest_stale";

export class ManifestError extends Error {
	constructor(readonly code: ManifestErrorCode) {
		super(`manifest: ${code}`);
		this.name = "ManifestError";
	}
}

export interface ManifestExpectation {
	/** session_id of the join response's manifest_keys entry (for a recording, the live session). */
	session_id: string;
	rendition_id: string;
	/** node_id of that manifest_keys entry (the packager; for a recording, the recording packager). */
	node_id: string;
	/** Live only: highest sequence already accepted for the rendition (0: none). */
	min_sequence: number;
	/** VOD only: the page index requested; null for live manifests. */
	page: number | null;
}

/**
 * Opens a manifest envelope with the packager key, validates its shape with `parse` (pass
 * `segmentManifestSchema.parse` from wire.ts) and binds it to the expected session, rendition and
 * package node, then to the live freshness rule or to the requested VOD page.
 */
export async function verifySegmentManifest<T extends { session_id: string; rendition_id: string; node_id: string; sequence: number;
	ended: boolean; page: { index: number } | null }>(
	envelope: SignedEnvelope, packagerKey: Uint8Array, expect: ManifestExpectation, parse: (value: unknown) => T): Promise<T> {
	const payload = await openEnvelope(envelope, SEGMENT_MANIFEST_SCHEMA, packagerKey);
	if (!payload) throw new ManifestError("envelope_invalid");
	let manifest: T;
	try {
		manifest = parse(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(payload)));
	} catch {
		throw new ManifestError("envelope_invalid");
	}
	if (manifest.session_id !== expect.session_id || manifest.rendition_id !== expect.rendition_id || manifest.node_id !== expect.node_id) {
		throw new ManifestError("manifest_mismatch");
	}
	if (expect.page === null) {
		// Live: no page, and never older than a manifest already used.
		if (manifest.page !== null) throw new ManifestError("manifest_mismatch");
		if (manifest.sequence < expect.min_sequence) throw new ManifestError("manifest_stale");
		return manifest;
	}
	// VOD: the requested page of an ended recording; seeking back never fails on sequence.
	if (manifest.page === null || manifest.page.index !== expect.page || !manifest.ended) throw new ManifestError("manifest_mismatch");
	return manifest;
}

// ---- Playback tags (section 12.4, S67) ----

export const PLAYBACK_TAG_DOMAIN = "bpv1.";
export const PLAYBACK_TAG_QUERY_PARAMETER = "v";
const PLAYBACK_TAG = /^[A-Za-z0-9_-]{16}$/;

/** B64URL(first 12 bytes of HMAC-SHA256(playback secret, "bpv1." + token nonce)): attribution only, never a credential. */
export async function playbackTag(secret: Uint8Array, nonce: string): Promise<string> {
	if (secret.length !== 32) throw new Error("media-contracts: a playback secret is 32 bytes");
	return b64url((await hmacSha256(secret, utf8(PLAYBACK_TAG_DOMAIN + nonce))).subarray(0, 12));
}

/** The tag of a request: the one `v` value when it has the form of a tag, else null (the request is anonymous). */
export function requestPlaybackTag(values: readonly string[]): string | null {
	return values.length === 1 && PLAYBACK_TAG.test(values[0]!) ? values[0]! : null;
}

const TAGGED_URI_TAGS = ["#EXT-X-MAP:", "#EXT-X-PART:", "#EXT-X-PRELOAD-HINT:"];

/**
 * A media playlist with the viewer's tag on every object URI: segments, inits (EXT-X-MAP), parts (EXT-X-PART) and
 * preload hints. Playlist URIs (EXT-X-RENDITION-REPORT, EXT-X-MEDIA) and keys are left alone. Nodes tag when they
 * answer a player, never what they cache and never an answer to a child node. Not for multivariant playlists.
 */
export function tagMediaPlaylist(body: string, tag: string): string {
	if (!PLAYBACK_TAG.test(tag)) throw new Error("media-contracts: invalid playback tag");
	const tagged = (uri: string) => `${uri}${uri.includes("?") ? "&" : "?"}${PLAYBACK_TAG_QUERY_PARAMETER}=${tag}`;
	return body.split("\n").map((raw) => {
		const line = raw.endsWith("\r") ? raw.slice(0, -1) : raw;
		const end = raw.slice(line.length);
		if (line === "") return raw;
		if (!line.startsWith("#")) return tagged(line) + end;
		if (!TAGGED_URI_TAGS.some((name) => line.startsWith(name))) return raw;
		return line.replace(/([:,]URI=")([^"]*)(")/, (_, open: string, uri: string, close: string) => open + tagged(uri) + close) + end;
	}).join("\n");
}

// ---- Playback credentials (section 12.1) ----

export const PLAYBACK_CREDENTIAL_PREFIX = "bpc1.";
export const PLAYBACK_CREDENTIAL_LIFETIME_MS = 86_400_000;
export const PLAYBACK_CREDENTIAL_SKEW_MS = 60_000;
export const PLAYBACK_QUERY_PARAMETER = "pc";

export type PlaybackCredentialErrorCode = "credential_malformed" | "credential_invalid" | "credential_session_mismatch" | "credential_expired";

export class PlaybackCredentialError extends Error {
	constructor(readonly code: PlaybackCredentialErrorCode) {
		super(`playback credential: ${code}`);
		this.name = "PlaybackCredentialError";
	}
}

export interface PlaybackCredential {
	session_id: string;
	identity: string;
	nonce: string;
	iat_ms: number;
}

async function playbackMac(secret: Uint8Array, signed: string): Promise<Uint8Array> {
	return hmacSha256(secret, utf8(signed));
}

/** "bpc1." + B64URL(payload) + "." + B64URL(HMAC-SHA256(secret, "bpc1." + B64URL(payload))). */
export async function mintPlaybackCredential(secret: Uint8Array, credential: PlaybackCredential): Promise<string> {
	if (secret.length !== 32) throw new PlaybackCredentialError("credential_malformed");
	const payload = JSON.stringify({ session_id: credential.session_id, identity: credential.identity, nonce: credential.nonce, iat_ms: credential.iat_ms });
	const signed = PLAYBACK_CREDENTIAL_PREFIX + b64url(utf8(payload));
	return `${signed}.${b64url(await playbackMac(secret, signed))}`;
}

/** Checks a credential for a session at now (ms); the caller then applies the deny list (TokenVerifier.revoked). */
export async function verifyPlaybackCredential(value: string, secret: Uint8Array, sessionId: string, nowMs: number): Promise<PlaybackCredential> {
	if (value.length > 1024 || !value.startsWith(PLAYBACK_CREDENTIAL_PREFIX) || secret.length !== 32) throw new PlaybackCredentialError("credential_malformed");
	const parts = value.slice(PLAYBACK_CREDENTIAL_PREFIX.length).split(".");
	if (parts.length !== 2) throw new PlaybackCredentialError("credential_malformed");
	const payload = decodeB64url(parts[0]!);
	const mac = decodeB64url(parts[1]!);
	if (!payload || !mac || mac.length !== 32) throw new PlaybackCredentialError("credential_malformed");
	if (!equalBytes(mac, await playbackMac(secret, PLAYBACK_CREDENTIAL_PREFIX + parts[0]!))) throw new PlaybackCredentialError("credential_invalid");
	let record: Record<string, unknown>;
	try {
		record = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(payload)) as Record<string, unknown>;
	} catch {
		throw new PlaybackCredentialError("credential_malformed");
	}
	const keys = record && typeof record === "object" && !Array.isArray(record) ? Object.keys(record).sort().join(",") : "";
	if (keys !== "iat_ms,identity,nonce,session_id" || typeof record.session_id !== "string" || typeof record.identity !== "string" ||
		!/^[\x21-\x7e]{1,128}$/.test(record.identity) || typeof record.nonce !== "string" || !/^[A-Za-z0-9_-]{16,64}$/.test(record.nonce) ||
		typeof record.iat_ms !== "number" || !Number.isSafeInteger(record.iat_ms)) {
		throw new PlaybackCredentialError("credential_malformed");
	}
	const credential = record as unknown as PlaybackCredential;
	// Edges mint the canonical form only; anything else is malformed in every implementation.
	const canonical = JSON.stringify({ session_id: credential.session_id, identity: credential.identity, nonce: credential.nonce, iat_ms: credential.iat_ms });
	if (canonical !== new TextDecoder().decode(payload)) throw new PlaybackCredentialError("credential_malformed");
	if (credential.session_id !== sessionId) throw new PlaybackCredentialError("credential_session_mismatch");
	if (credential.iat_ms > nowMs + PLAYBACK_CREDENTIAL_SKEW_MS || nowMs - credential.iat_ms >= PLAYBACK_CREDENTIAL_LIFETIME_MS) {
		throw new PlaybackCredentialError("credential_expired");
	}
	return credential;
}
