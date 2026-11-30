/**
 * Delivery receipts (docs/media-delivery.md section 11.7, S68): receipt grants (`brg1.`), signed by the directory,
 * that bind a client's Ed25519 receipt key to its admission, and the receipts (`bmr1.`) the client signs per
 * connection. Neither is a credential: a grant counts only beside the token it names, a receipt only for the one
 * connection it names.
 */
import { b64url, decodeB64url, decodeUtf8, utf8 } from "./encoding.js";
import { PARTICIPANT_KINDS, TOKEN_CLOCK_SKEW_SECONDS, TOKEN_MAX_LIFETIME_SECONDS, TOKEN_ROLES, participantKind, type ParticipantKind, type TokenClaims,
	type TokenRole } from "./token.js";
import { RECEIPT_GRANT_KEY_ID_PATTERN } from "./topology.js";
import { ed25519Sign, ed25519Verify } from "./webcrypto.js";
import { RECEIPT_GRANT_MAX_LENGTH, RECEIPT_MAX_LENGTH, USAGE_CONNECTION_ID_PATTERN } from "./wire.js";

export const RECEIPT_GRANT_PREFIX = "brg1.";
export const RECEIPT_PREFIX = "bmr1.";
export const RECEIPT_SCHEMA = "beam-media-receipt/v1";
/** How often a client signs (`receipts.interval_ms` of the join response). */
export const RECEIPT_INTERVAL_MS = 20_000;
/** A node takes at most one receipt of a connection in this time (accepted ones count, refused ones do not). */
export const RECEIPT_MIN_INTERVAL_MS = 5_000;
/** Without an accepted receipt that agrees over the whole connection for this long, a receipt-bound connection is refused where receipts are enforced. */
export const RECEIPT_MISSING_AFTER_MS = 120_000;
/** A receipt is compared with what the node counted over at least this long. */
export const RECEIPT_MISMATCH_WINDOW_MS = 60_000;
export const RECEIPT_MISMATCH_BYTES = 2_000_000;
export const RECEIPT_MISMATCH_CONNECTED_MS = 10_000;
/** A disagreement is above one fifth (20 %) of what the node counted. */
export const RECEIPT_MISMATCH_DIVISOR = 5;

const ID = /^[A-Za-z0-9_-]{1,64}$/;
const NODE_ID = /^[a-z0-9][a-z0-9-]{0,62}$/;
const NONCE = /^[A-Za-z0-9_-]{16,64}$/;
const IDENTITY = /^[\x21-\x7e]{1,128}$/;

const integer = (value: unknown, min: number): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= min;

/** The parts of `<prefix>B64URL(payload).B64URL(signature)`, or null. The payload is checked as canonical JSON by the caller. */
function splitSigned(value: string, prefix: string, maxLength: number): { signed: string; text: string; record: Record<string, unknown>; signature: Uint8Array } | null {
	if (value.length > maxLength || !value.startsWith(prefix)) return null;
	const parts = value.slice(prefix.length).split(".");
	if (parts.length !== 2) return null;
	const payload = decodeB64url(parts[0]!);
	const signature = decodeB64url(parts[1]!);
	if (!payload || payload.length === 0 || !signature || signature.length !== 64) return null;
	const text = decodeUtf8(payload);
	if (text === null) return null;
	try {
		const record: unknown = JSON.parse(text);
		if (typeof record !== "object" || record === null || Array.isArray(record)) return null;
		return { signed: prefix + parts[0]!, text, record: record as Record<string, unknown>, signature };
	} catch {
		return null;
	}
}

// ---- Receipt grants ----

export interface ReceiptGrant {
	/** The directory's grant key (`rgk-…`, `usage.grant_keys` of a node's view). */
	kid: string;
	session: string;
	nonce: string;
	identity: string;
	role: TokenRole;
	kind: ParticipantKind;
	/** The token's `iat` and `exp` (unix seconds). */
	iat: number;
	exp: number;
	/** The client's Ed25519 receipt public key, B64URL. */
	key: string;
}

export type ReceiptGrantErrorCode = "receipt_grant_malformed" | "receipt_grant_key_unknown" | "receipt_grant_signature_invalid" |
	"receipt_grant_mismatch" | "receipt_grant_expired";

export class ReceiptGrantError extends Error {
	constructor(readonly code: ReceiptGrantErrorCode) {
		super(code);
		this.name = "ReceiptGrantError";
	}
}

function canonicalGrant(grant: ReceiptGrant): string {
	return JSON.stringify({ kid: grant.kid, session: grant.session, nonce: grant.nonce, identity: grant.identity, role: grant.role, kind: grant.kind,
		iat: grant.iat, exp: grant.exp, key: grant.key });
}

function validGrant(record: Record<string, unknown>): record is Record<string, unknown> & ReceiptGrant {
	const key = typeof record.key === "string" ? decodeB64url(record.key) : null;
	return typeof record.kid === "string" && RECEIPT_GRANT_KEY_ID_PATTERN.test(record.kid) && typeof record.session === "string" && ID.test(record.session) &&
		typeof record.nonce === "string" && NONCE.test(record.nonce) && typeof record.identity === "string" && IDENTITY.test(record.identity) &&
		(TOKEN_ROLES as readonly unknown[]).includes(record.role) && (PARTICIPANT_KINDS as readonly unknown[]).includes(record.kind) &&
		integer(record.iat, 0) && integer(record.exp, 1) && record.exp > record.iat && record.exp - record.iat <= TOKEN_MAX_LIFETIME_SECONDS &&
		key !== null && key.length === 32;
}

/** The grant of a verified token and the client's receipt key. */
export function receiptGrantFor(claims: TokenClaims, kid: string, receiptKey: string): ReceiptGrant {
	return { kid, session: claims.session, nonce: claims.nonce, identity: claims.identity, role: claims.role, kind: participantKind(claims), iat: claims.iat,
		exp: claims.exp, key: receiptKey };
}

/** `brg1.` B64URL(canonical JSON) `.` B64URL(Ed25519 of "brg1." B64URL(payload)), by the directory's grant key. */
export async function mintReceiptGrant(grant: ReceiptGrant, grantKey: CryptoKey): Promise<string> {
	if (!validGrant(grant as unknown as Record<string, unknown>)) throw new ReceiptGrantError("receipt_grant_malformed");
	const signed = RECEIPT_GRANT_PREFIX + b64url(utf8(canonicalGrant(grant)));
	return `${signed}.${b64url(await ed25519Sign(grantKey, utf8(signed)))}`;
}

/** The grant's claims and signature, no check but its form (a node finds the nonce of a receipt POST with it). */
export function parseReceiptGrant(value: string): ReceiptGrant {
	const parts = splitSigned(value, RECEIPT_GRANT_PREFIX, RECEIPT_GRANT_MAX_LENGTH);
	if (!parts || !validGrant(parts.record)) throw new ReceiptGrantError("receipt_grant_malformed");
	const grant = parts.record as unknown as ReceiptGrant;
	// One form only: the canonical one the directory writes.
	if (canonicalGrant(grant) !== parts.text) throw new ReceiptGrantError("receipt_grant_malformed");
	return { kid: grant.kid, session: grant.session, nonce: grant.nonce, identity: grant.identity, role: grant.role, kind: grant.kind, iat: grant.iat, exp: grant.exp,
		key: grant.key };
}

export interface ReceiptGrantContext {
	/** `usage.grant_keys` of the node's view (Core: every grant key a live lease may name). */
	keys: readonly { kid: string; public_key: string }[];
	session: string;
	/** What the token presented beside the grant says. */
	nonce: string;
	identity: string;
	role: TokenRole;
	kind: ParticipantKind;
	/** Unix seconds; null: the expiry is not checked (a grant presented again for a connection already admitted). */
	now: number | null;
}

/** Verifies a grant beside a verified token. A node ignores a grant this refuses, and serves the client without receipts. */
export async function verifyReceiptGrant(value: string, context: ReceiptGrantContext): Promise<ReceiptGrant> {
	const grant = parseReceiptGrant(value);
	const key = context.keys.find((entry) => entry.kid === grant.kid);
	const publicKey = key ? decodeB64url(key.public_key) : null;
	if (!publicKey || publicKey.length !== 32) throw new ReceiptGrantError("receipt_grant_key_unknown");
	const cut = value.lastIndexOf(".");
	if (!(await ed25519Verify(publicKey, utf8(value.slice(0, cut)), decodeB64url(value.slice(cut + 1))!))) {
		throw new ReceiptGrantError("receipt_grant_signature_invalid");
	}
	if (grant.session !== context.session || grant.nonce !== context.nonce || grant.identity !== context.identity || grant.role !== context.role ||
		grant.kind !== context.kind) throw new ReceiptGrantError("receipt_grant_mismatch");
	if (context.now !== null && (context.now + TOKEN_CLOCK_SKEW_SECONDS < grant.iat || context.now - TOKEN_CLOCK_SKEW_SECONDS >= grant.exp)) {
		throw new ReceiptGrantError("receipt_grant_expired");
	}
	return grant;
}

// ---- Receipts ----

/** What a client signs for one connection: totals since the connection started, never reset (11.7). */
export interface Receipt {
	session: string;
	node: string;
	connection: string;
	nonce: string;
	/** From 1, increasing. */
	sequence: number;
	connected_ms: number;
	media_bytes: number;
}

export type ReceiptErrorCode = "receipt_malformed" | "receipt_connection" | "receipt_stale" | "rate_limited" | "receipt_signature_invalid";

export class ReceiptError extends Error {
	constructor(readonly code: ReceiptErrorCode) {
		super(code);
		this.name = "ReceiptError";
	}
}

/** What a node answers for a refused receipt (event channel `error`, HTTP body): 8.4, 8.5. */
export function receiptWireError(code: ReceiptErrorCode): "receipt_invalid" | "receipt_connection" | "rate_limited" {
	return code === "receipt_connection" || code === "rate_limited" ? code : "receipt_invalid";
}

/** The canonical payload: these keys in this order, compact, plain integers. */
export function canonicalReceipt(receipt: Receipt): string {
	return JSON.stringify({ session: receipt.session, node: receipt.node, connection: receipt.connection, nonce: receipt.nonce, sequence: receipt.sequence,
		connected_ms: receipt.connected_ms, media_bytes: receipt.media_bytes });
}

function validReceipt(record: Record<string, unknown>): record is Record<string, unknown> & Receipt {
	return typeof record.session === "string" && ID.test(record.session) && typeof record.node === "string" && NODE_ID.test(record.node) &&
		typeof record.connection === "string" && USAGE_CONNECTION_ID_PATTERN.test(record.connection) && typeof record.nonce === "string" && NONCE.test(record.nonce) &&
		integer(record.sequence, 1) && integer(record.connected_ms, 0) && integer(record.media_bytes, 0);
}

/** The ASCII bytes a receipt's signature covers: "bmr1." B64URL(canonical payload). */
export function receiptSigningInput(receipt: Receipt): string {
	if (!validReceipt(receipt as unknown as Record<string, unknown>)) throw new ReceiptError("receipt_malformed");
	return RECEIPT_PREFIX + b64url(utf8(canonicalReceipt(receipt)));
}

export async function signReceipt(receipt: Receipt, receiptKey: CryptoKey): Promise<string> {
	const signed = receiptSigningInput(receipt);
	return `${signed}.${b64url(await ed25519Sign(receiptKey, utf8(signed)))}`;
}

export function parseReceipt(value: string): Receipt {
	const parts = splitSigned(value, RECEIPT_PREFIX, RECEIPT_MAX_LENGTH);
	if (!parts || !validReceipt(parts.record)) throw new ReceiptError("receipt_malformed");
	const receipt = parts.record as unknown as Receipt;
	if (canonicalReceipt(receipt) !== parts.text) throw new ReceiptError("receipt_malformed");
	return { session: receipt.session, node: receipt.node, connection: receipt.connection, nonce: receipt.nonce, sequence: receipt.sequence,
		connected_ms: receipt.connected_ms, media_bytes: receipt.media_bytes };
}

export type ReceiptBinding = Pick<Receipt, "session" | "node" | "connection" | "nonce">;

/** Form, binding, then signature with the key of the connection's grant (B64URL). Nodes use ReceiptConnection; Core checks the receipts of reports with this. */
export async function verifyReceipt(value: string, key: string, binding: ReceiptBinding): Promise<Receipt> {
	const receipt = parseReceipt(value);
	if (receipt.session !== binding.session || receipt.node !== binding.node || receipt.connection !== binding.connection || receipt.nonce !== binding.nonce) {
		throw new ReceiptError("receipt_connection");
	}
	const publicKey = decodeB64url(key);
	const cut = value.lastIndexOf(".");
	if (!publicKey || !(await ed25519Verify(publicKey, utf8(value.slice(0, cut)), decodeB64url(value.slice(cut + 1))!))) {
		throw new ReceiptError("receipt_signature_invalid");
	}
	return receipt;
}

interface ReceiptPoint {
	at_ms: number;
	receipt_connected_ms: number;
	receipt_bytes: number;
	node_connected_ms: number;
	node_bytes: number;
}

/** A disagreement: more than 20 % and the floor below what the node counted over the window (11.7). */
export function receiptDisagrees(reference: ReceiptPoint, point: ReceiptPoint): boolean {
	const below = (node: number, receipt: number, floor: number) => node - receipt > floor && RECEIPT_MISMATCH_DIVISOR * (node - receipt) > node;
	return below(point.node_bytes - reference.node_bytes, point.receipt_bytes - reference.receipt_bytes, RECEIPT_MISMATCH_BYTES) ||
		below(point.node_connected_ms - reference.node_connected_ms, point.receipt_connected_ms - reference.receipt_connected_ms, RECEIPT_MISMATCH_CONNECTED_MS);
}

/**
 * A node's receipt state of one receipt-bound connection: what it accepts, the latest receipt for the report, and
 * when it stops serving where receipts are enforced. Checks that cost a signature come last.
 */
export class ReceiptConnection {
	private last: { value: string; receipt: Receipt; at_ms: number } | null = null;
	private points: ReceiptPoint[];
	private disagrees = false;
	/** When the last receipt that agrees over the whole connection came: what renews the 120 s. */
	private renewedMs: number;
	private tail: Promise<unknown> = Promise.resolve();

	private readonly start: ReceiptPoint;

	constructor(private readonly binding: ReceiptBinding, private readonly key: string, private readonly startMs: number) {
		this.start = { at_ms: startMs, receipt_connected_ms: 0, receipt_bytes: 0, node_connected_ms: 0, node_bytes: 0 };
		this.points = [this.start];
		this.renewedMs = startMs;
	}

	/** The latest accepted receipt and when it came (the row's `receipt`). */
	get latest(): { value: string; received_ms: number } | null {
		return this.last && { value: this.last.value, received_ms: this.last.at_ms };
	}

	/**
	 * Takes a receipt at nowMs, with the node's own totals of the connection; "duplicate": the last one again, a no-op.
	 * Concurrent calls run one after the other: a receipt is judged against the one accepted before it.
	 */
	accept(value: string, nowMs: number, node: { connected_ms: number; media_bytes: number }): Promise<"accepted" | "duplicate"> {
		const result = this.tail.then(() => this.take(value, nowMs, node));
		this.tail = result.catch(() => undefined);
		return result;
	}

	private async take(value: string, nowMs: number, node: { connected_ms: number; media_bytes: number }): Promise<"accepted" | "duplicate"> {
		if (this.last && value === this.last.value) return "duplicate";
		const receipt = parseReceipt(value);
		const { binding } = this;
		if (receipt.session !== binding.session || receipt.node !== binding.node || receipt.connection !== binding.connection || receipt.nonce !== binding.nonce) {
			throw new ReceiptError("receipt_connection");
		}
		if (this.last) {
			const previous = this.last.receipt;
			if (receipt.sequence <= previous.sequence || receipt.connected_ms < previous.connected_ms || receipt.media_bytes < previous.media_bytes) {
				throw new ReceiptError("receipt_stale");
			}
			if (nowMs - this.last.at_ms < RECEIPT_MIN_INTERVAL_MS) throw new ReceiptError("rate_limited");
		}
		await verifyReceipt(value, this.key, binding);
		this.last = { value, receipt, at_ms: nowMs };
		const point: ReceiptPoint = { at_ms: nowMs, receipt_connected_ms: receipt.connected_ms, receipt_bytes: receipt.media_bytes,
			node_connected_ms: node.connected_ms, node_bytes: node.media_bytes };
		// Only a receipt that agrees over the whole connection renews the 120 s. In the first 60 s this is the judgement due
		// at 60 s, taken with the same totals: nothing depends on it before.
		if (!receiptDisagrees(this.start, point)) this.renewedMs = nowMs;
		// The reference is the newest point at least a window old; without one it is too early to compare.
		while (this.points.length > 1 && this.points[1]!.at_ms <= nowMs - RECEIPT_MISMATCH_WINDOW_MS) this.points.shift();
		// Over the window, and over the whole connection: a low bitrate never reaches the floor in one window.
		this.disagrees = this.points[0]!.at_ms <= nowMs - RECEIPT_MISMATCH_WINDOW_MS &&
			(receiptDisagrees(this.points[0]!, point) || receiptDisagrees(this.start, point));
		this.points.push(point);
		return "accepted";
	}

	/** Why the connection must be refused now where receipts are enforced, or null. */
	refusal(nowMs: number): "receipt_missing" | "receipt_mismatch" | null {
		if (this.disagrees) return "receipt_mismatch";
		return nowMs - this.renewedMs > RECEIPT_MISSING_AFTER_MS ? "receipt_missing" : null;
	}
}

/**
 * Media bytes of a WebRTC client's connection from its RTP statistics, summed over the streams (11.7): payload and
 * headers, without retransmissions and FEC. Padding a browser counts with its headers stays: a receipt above what the
 * node sent changes nothing.
 */
export function rtcClientMediaBytes(streams: readonly { bytes: number; header_bytes?: number; retransmitted_bytes?: number; fec_bytes?: number }[]): number {
	return streams.reduce((sum, stream) => sum + Math.max(0, stream.bytes + (stream.header_bytes ?? 0) - (stream.retransmitted_bytes ?? 0) - (stream.fec_bytes ?? 0)), 0);
}

/**
 * A client's running total for one connection: each stream adds what it grew since its last reading, so a stream that
 * disappears from the statistics (a renegotiation, a new SSRC) keeps its part, one whose `bytes` counter restarts adds
 * its new value, and the total never goes down.
 */
export class RtcClientMediaTotal {
	private readonly streams = new Map<string, { bytes: number; media: number }>();
	private total = 0;

	/** Takes one reading of the statistics and returns the total. */
	update(streams: readonly { id: string; bytes: number; header_bytes?: number; retransmitted_bytes?: number; fec_bytes?: number }[]): number {
		for (const stream of streams) {
			const media = rtcClientMediaBytes([stream]);
			const last = this.streams.get(stream.id);
			this.total += last === undefined || stream.bytes < last.bytes ? media : Math.max(0, media - last.media);
			this.streams.set(stream.id, { bytes: stream.bytes, media });
		}
		return this.total;
	}
}
