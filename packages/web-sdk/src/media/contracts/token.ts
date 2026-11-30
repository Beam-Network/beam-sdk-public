/**
 * beam-media-token/v1 (docs/media-delivery.md section 5): customer-signed media access tokens
 * that Workers, edges and the directory verify offline.
 *
 * token = "bmt1." + B64URL(payload) + "." + B64URL(Ed25519(signing input))
 * signing input = ASCII bytes of "bmt1." + B64URL(payload); payload = UTF-8 JSON claims.
 */
import { b64url, decodeB64url, decodeUtf8, isWellFormed, utf8 } from "./encoding.js";
import { ed25519Sign, ed25519Verify } from "./webcrypto.js";

export const TOKEN_PREFIX = "bmt1.";
export const TOKEN_MAX_LENGTH = 4096;
export const TOKEN_MAX_PAYLOAD_BYTES = 2048;
export const TOKEN_CLOCK_SKEW_SECONDS = 60;
export const TOKEN_MAX_LIFETIME_SECONDS = 86_400;
export const DEFAULT_TOKEN_AUDIENCE = "beam-media";
/** Integer claims are at most 2^53 - 1. */
export const MAX_TOKEN_INTEGER = Number.MAX_SAFE_INTEGER;
/** Reserved key ids and identities (section 5.2). */
export const SERVICE_KEY_ID_PREFIX = "beam-svc-";
export const MANAGED_KEY_ID_PREFIX = "mk-";
export const NODE_IDENTITY_PREFIX = "node:";
export const AUDIT_IDENTITY_PREFIX = "audit:";
export const MEMBER_IDENTITY_PREFIX = "member:";
/**
 * Identity of an ingest grant (S60, section 9.4): `stream_key:<msk_…>`. Reserved like `member:*`: valid only with a
 * managed key (`mk-*`), and accepted only as an ingest grant (`?grant=` on the ingest WHIP POST); every other use of
 * such a token is refused `token_grant_only`.
 */
export const STREAM_KEY_IDENTITY_PREFIX = "stream_key:";
const SERVICE_KID = /^beam-svc-[a-z0-9-]{1,48}$/;
const MANAGED_KID = /^mk-[0-9a-z]{26}$/;

export const TOKEN_ROLES = ["subscribe", "publish", "admin"] as const;
export type TokenRole = typeof TOKEN_ROLES[number];
/**
 * Track sources a publish may carry. `music` (S64) is an audio source allowed wherever `custom` is: nodes negotiate it
 * as stereo Opus without DTX (OPUS_FMTP_MUSIC in wire.ts) and never count it as a speaker.
 */
export const TRACK_SOURCES = ["microphone", "camera", "screen", "screen_audio", "custom", "music"] as const;
export type TrackSource = typeof TRACK_SOURCES[number];
/**
 * Participant kinds (S63): the optional `kind` claim, set by whoever signs the token. Absent = `human`, so every token
 * from before S63 is a human's. A `bot` is a server-side participant (D14); it is announced even when it only
 * subscribes and may set the activities `recording` and `transcribing` (S65).
 */
export const PARTICIPANT_KINDS = ["human", "bot"] as const;
export type ParticipantKind = typeof PARTICIPANT_KINDS[number];
export const BROAD_REGIONS = ["wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me"] as const;
export type BroadRegion = typeof BROAD_REGIONS[number];

/** Error codes, in the order the verifier checks them. */
export const TOKEN_ERROR_CODES = [
	"token_malformed",
	"token_unsupported_version",
	"token_key_unknown",
	"token_signature_invalid",
	"token_claims_invalid",
	"token_audience_mismatch",
	"token_project_mismatch",
	"token_session_mismatch",
	"token_not_yet_valid",
	"token_expired",
	"token_revoked",
	"token_role_forbidden",
	"token_grant_only",
	"token_track_forbidden",
] as const;
export type TokenErrorCode = typeof TOKEN_ERROR_CODES[number];

export class TokenError extends Error {
	constructor(readonly code: TokenErrorCode, readonly detail = "") {
		super(detail ? `${code}: ${detail}` : code);
		this.name = "TokenError";
	}
}

export interface TokenClaims {
	aud: string;
	kid: string;
	project: string;
	session: string;
	role: TokenRole;
	identity: string;
	name?: string;
	tracks?: TrackSource[];
	region?: BroadRegion;
	meta?: string;
	/** S63: `human` (also when absent) or `bot`. */
	kind?: ParticipantKind;
	iat: number;
	nbf?: number;
	exp: number;
	nonce: string;
}

/** A project (or Beam service) public key as a topology lease carries it. */
export interface TokenKey {
	kid: string;
	/** Unpadded base64url of the 32-byte Ed25519 public key. */
	public_key: string;
	/** Caps the role of the tokens this key signs (room token audiences); absent: no cap. */
	max_role?: TokenRole;
}

export interface TokenDenyList {
	nonces: { nonce: string; exp: number }[];
	identities: { identity: string; until: number }[];
}

export interface TokenVerifyContext {
	audience: string;
	project: string;
	session: string;
	keys: TokenKey[];
	deny: TokenDenyList;
	/** Unix seconds. */
	now: number;
}

const KID_PATTERN = /^[A-Za-z0-9._-]{1,64}$/;
const ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
const NONCE_PATTERN = /^[A-Za-z0-9_-]{16,64}$/;
const PRINTABLE_PATTERN = /^[\x21-\x7e]{1,128}$/;
const VERSION_PATTERN = /^bmt[0-9]+\./;
const CLAIM_NAMES = new Set(["aud", "kid", "project", "session", "role", "identity", "name", "tracks", "region", "meta", "kind", "iat", "nbf", "exp", "nonce"]);
/** Canonical claim order of a minted payload (section 5.3). */
const CLAIM_ORDER = ["aud", "kid", "project", "session", "role", "identity", "name", "tracks", "region", "meta", "kind", "iat", "nbf", "exp", "nonce"] as const;

function invalid(detail: string): TokenError {
	return new TokenError("token_claims_invalid", detail);
}

/** Free text (name, meta): no control characters, U+2028, U+2029 or U+FFFD. */
function textAllowed(value: string): boolean {
	if (!isWellFormed(value)) return false;
	for (const char of value) {
		const code = char.codePointAt(0)!;
		if (code < 0x20 || (code >= 0x7f && code <= 0x9f) || code === 0x2028 || code === 0x2029 || code === 0xfffd) return false;
	}
	return true;
}

function isInteger(value: unknown): value is number {
	return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

/** Throws token_claims_invalid when a claim breaks the rules of section 5.2. */
export function validateTokenClaims(claims: TokenClaims): void {
	if (!PRINTABLE_PATTERN.test(claims.aud)) throw invalid("aud");
	if (!KID_PATTERN.test(claims.kid)) throw invalid("kid");
	if ((claims.kid.startsWith(SERVICE_KEY_ID_PREFIX) && !SERVICE_KID.test(claims.kid)) ||
		(claims.kid.startsWith(MANAGED_KEY_ID_PREFIX) && !MANAGED_KID.test(claims.kid))) throw invalid("kid");
	if (!ID_PATTERN.test(claims.project)) throw invalid("project");
	if (!ID_PATTERN.test(claims.session)) throw invalid("session");
	if (!(TOKEN_ROLES as readonly string[]).includes(claims.role)) throw invalid("role");
	if (!PRINTABLE_PATTERN.test(claims.identity)) throw invalid("identity");
	const serviceKey = claims.kid.startsWith(SERVICE_KEY_ID_PREFIX);
	const serviceIdentity = claims.identity.startsWith(NODE_IDENTITY_PREFIX) || claims.identity.startsWith(AUDIT_IDENTITY_PREFIX);
	if (serviceKey !== serviceIdentity) throw invalid("identity");
	if (claims.identity.startsWith(MEMBER_IDENTITY_PREFIX) && !claims.kid.startsWith(MANAGED_KEY_ID_PREFIX)) throw invalid("identity");
	if (claims.identity.startsWith(STREAM_KEY_IDENTITY_PREFIX) && !claims.kid.startsWith(MANAGED_KEY_ID_PREFIX)) throw invalid("identity");
	if (claims.name !== undefined) {
		const count = [...claims.name].length;
		if (count < 1 || count > 64 || !textAllowed(claims.name)) throw invalid("name");
	}
	if (claims.tracks !== undefined) {
		if (claims.role === "subscribe" || claims.tracks.length < 1 || claims.tracks.length > TRACK_SOURCES.length) throw invalid("tracks");
		const seen = new Set<string>();
		for (const track of claims.tracks) {
			if (!(TRACK_SOURCES as readonly string[]).includes(track) || seen.has(track)) throw invalid("tracks");
			seen.add(track);
		}
	}
	if (claims.region !== undefined && !(BROAD_REGIONS as readonly string[]).includes(claims.region)) throw invalid("region");
	if (claims.meta !== undefined && (utf8(claims.meta).length > 512 || !textAllowed(claims.meta))) throw invalid("meta");
	if (claims.kind !== undefined && !(PARTICIPANT_KINDS as readonly string[]).includes(claims.kind)) throw invalid("kind");
	if (!isInteger(claims.iat) || !isInteger(claims.exp) || claims.exp <= claims.iat ||
		claims.exp - claims.iat > TOKEN_MAX_LIFETIME_SECONDS) throw invalid("exp");
	if (claims.nbf !== undefined && (!isInteger(claims.nbf) || claims.nbf < claims.iat || claims.nbf >= claims.exp)) throw invalid("nbf");
	if (!NONCE_PATTERN.test(claims.nonce)) throw invalid("nonce");
}

/** The canonical payload bytes of claims: claim order of section 5.3, no whitespace. */
export function canonicalTokenPayload(claims: TokenClaims): Uint8Array {
	const ordered: Record<string, unknown> = {};
	for (const name of CLAIM_ORDER) {
		const value = claims[name];
		if (value !== undefined) ordered[name] = value;
	}
	return utf8(JSON.stringify(ordered));
}

/** Mints a token; the same claims and key give the same token in every implementation. */
export async function mintToken(claims: TokenClaims, privateKey: CryptoKey): Promise<string> {
	validateTokenClaims(claims);
	const payload = canonicalTokenPayload(claims);
	if (payload.length > TOKEN_MAX_PAYLOAD_BYTES) throw invalid("payload too large");
	const signingInput = TOKEN_PREFIX + b64url(payload);
	return `${signingInput}.${b64url(await ed25519Sign(privateKey, utf8(signingInput)))}`;
}

interface ParsedToken {
	claims: TokenClaims;
	kid: string;
	payload: Uint8Array;
	payloadText: string;
	signature: Uint8Array;
	/** A claim error found while parsing, reported only after the signature check. */
	deferred: TokenError | null;
}

function parse(token: string): ParsedToken {
	if (utf8(token).length > TOKEN_MAX_LENGTH) throw new TokenError("token_malformed", "too long");
	if (!token.startsWith(TOKEN_PREFIX)) {
		if (VERSION_PATTERN.test(token)) throw new TokenError("token_unsupported_version");
		throw new TokenError("token_malformed", "prefix");
	}
	const parts = token.slice(TOKEN_PREFIX.length).split(".");
	if (parts.length !== 2) throw new TokenError("token_malformed", "parts");
	const payload = decodeB64url(parts[0]!);
	if (!payload || payload.length === 0 || payload.length > TOKEN_MAX_PAYLOAD_BYTES) throw new TokenError("token_malformed", "payload");
	const text = decodeUtf8(payload);
	if (text === null) throw new TokenError("token_malformed", "payload");
	const signature = decodeB64url(parts[1]!);
	if (!signature || signature.length !== 64) throw new TokenError("token_malformed", "signature");
	let object: unknown;
	try {
		object = JSON.parse(text);
	} catch {
		throw new TokenError("token_malformed", "payload JSON");
	}
	if (typeof object !== "object" || object === null || Array.isArray(object)) throw new TokenError("token_malformed", "payload JSON");
	if (hasDuplicateTopLevelKey(text)) throw new TokenError("token_malformed", "duplicate claim");
	const record = object as Record<string, unknown>;
	const kid = record.kid;
	if (typeof kid !== "string" || !KID_PATTERN.test(kid)) throw invalid("kid");
	let deferred: TokenError | null = null;
	let claims = {} as TokenClaims;
	try {
		claims = claimsFromObject(record);
	} catch (error) {
		if (!(error instanceof TokenError)) throw error;
		deferred = error;
	}
	return { claims, kid, payload, payloadText: parts[0]!, signature, deferred };
}

function claimsFromObject(record: Record<string, unknown>): TokenClaims {
	for (const name of Object.keys(record)) if (!CLAIM_NAMES.has(name)) throw invalid(`unknown claim ${name}`);
	const text = (name: string): string => {
		const value = record[name];
		if (typeof value !== "string") throw invalid(name);
		return value;
	};
	const optionalText = (name: string): string | undefined => (name in record ? text(name) : undefined);
	const integer = (name: string): number => {
		const value = record[name];
		if (!isInteger(value)) throw invalid(name);
		return value;
	};
	const claims: TokenClaims = { aud: text("aud"), kid: text("kid"), project: text("project"), session: text("session"),
		role: text("role") as TokenRole, identity: text("identity"), iat: 0, exp: 0, nonce: text("nonce") };
	const name = optionalText("name");
	if (name !== undefined) claims.name = name;
	const region = optionalText("region");
	if (region !== undefined) claims.region = region as BroadRegion;
	const meta = optionalText("meta");
	if (meta !== undefined) claims.meta = meta;
	const kind = optionalText("kind");
	if (kind !== undefined) claims.kind = kind as ParticipantKind;
	if ("tracks" in record) {
		const tracks = record.tracks;
		if (!Array.isArray(tracks) || tracks.some((track) => typeof track !== "string")) throw invalid("tracks");
		claims.tracks = tracks as TrackSource[];
	}
	claims.iat = integer("iat");
	claims.exp = integer("exp");
	if ("nbf" in record) claims.nbf = integer("nbf");
	return claims;
}

/** The participant kind a token gives its holder (S63): its `kind` claim, `human` when absent. */
export function participantKind(claims: Pick<TokenClaims, "kind">): ParticipantKind {
	return claims.kind ?? "human";
}

/** Decodes a token's claims without checking its signature (diagnostics only). */
export function parseTokenUnverified(token: string): TokenClaims {
	const parsed = parse(token);
	if (parsed.deferred) throw parsed.deferred;
	return parsed.claims;
}

/** A verify context with its keys and deny list indexed; build one per topology revision. */
export class TokenVerifier {
	private readonly keys = new Map<string, Uint8Array | null>();
	private readonly maxRoles = new Map<string, TokenRole>();
	private readonly deniedNonces: Set<string>;
	private readonly deniedIdentities = new Map<string, number>();

	constructor(private readonly context: Omit<TokenVerifyContext, "now">) {
		for (const key of context.keys) {
			if (this.keys.has(key.kid)) continue;
			const decoded = decodeB64url(key.public_key);
			this.keys.set(key.kid, decoded && decoded.length === 32 ? decoded : null);
			if (key.max_role) this.maxRoles.set(key.kid, key.max_role);
		}
		this.deniedNonces = new Set(context.deny.nonces.map((entry) => entry.nonce));
		for (const entry of context.deny.identities) {
			if (entry.until > (this.deniedIdentities.get(entry.identity) ?? -1)) this.deniedIdentities.set(entry.identity, entry.until);
		}
	}

	/**
	 * Verifies a token at now (unix seconds). Checks run in the order of TOKEN_ERROR_CODES and the
	 * first failure is thrown as a TokenError. An ingest grant (`stream_key:*` identity) is refused
	 * `token_grant_only`: grants are checked only by `verifyIngestGrant`.
	 */
	async verify(token: string, now: number): Promise<TokenClaims> {
		const claims = await this.verifyAny(token, now);
		if (claims.identity.startsWith(STREAM_KEY_IDENTITY_PREFIX)) throw new TokenError("token_grant_only");
		return claims;
	}

	/**
	 * Verifies an ingest grant taken from `?grant=` of an ingest WHIP POST (section 9.4): the token steps of `verify`
	 * (but `token_grant_only`), then `checkIngestGrant`, which spends the nonce. Returns the claims and the stream
	 * key id the connection belongs to.
	 */
	async verifyIngestGrant(token: string, now: number, node: IngestGrantNode): Promise<{ claims: TokenClaims; streamKeyId: string }> {
		const claims = await this.verifyAny(token, now);
		return { claims, streamKeyId: checkIngestGrant(claims, node, now) };
	}

	private async verifyAny(token: string, now: number): Promise<TokenClaims> {
		const parsed = parse(token);
		const publicKey = this.keys.get(parsed.kid);
		if (!publicKey) throw new TokenError("token_key_unknown", parsed.kid);
		if (!(await ed25519Verify(publicKey, utf8(TOKEN_PREFIX + parsed.payloadText), parsed.signature))) {
			throw new TokenError("token_signature_invalid");
		}
		if (parsed.deferred) throw parsed.deferred;
		const claims = parsed.claims;
		validateTokenClaims(claims);
		if (claims.aud !== this.context.audience) throw new TokenError("token_audience_mismatch");
		if (claims.project !== this.context.project) throw new TokenError("token_project_mismatch");
		if (claims.session !== this.context.session) throw new TokenError("token_session_mismatch");
		if (now + TOKEN_CLOCK_SKEW_SECONDS < Math.max(claims.iat, claims.nbf ?? claims.iat)) throw new TokenError("token_not_yet_valid");
		if (now - TOKEN_CLOCK_SKEW_SECONDS >= claims.exp) throw new TokenError("token_expired");
		if (this.revoked(claims.nonce, claims.identity, now)) throw new TokenError("token_revoked");
		const maxRole = this.maxRoles.get(claims.kid);
		if (maxRole && !roleIncludes(maxRole, claims.role)) throw new TokenError("token_role_forbidden", "above the key's max_role");
		return claims;
	}

	/** Whether a nonce or identity is denied at now (unix seconds); edges apply it to playback credentials too. */
	revoked(nonce: string, identity: string, now: number): boolean {
		if (this.deniedNonces.has(nonce)) return true;
		const until = this.deniedIdentities.get(identity);
		return until !== undefined && now < until;
	}
}

/** Verifies a token offline against one context (see TokenVerifier). */
export async function verifyToken(token: string, context: TokenVerifyContext): Promise<TokenClaims> {
	return new TokenVerifier(context).verify(token, context.now);
}

/**
 * Whether a JSON object text repeats one of its top-level keys (keys compared after unescaping).
 * The text is already known to parse as an object.
 */
export function hasDuplicateTopLevelKey(text: string): boolean {
	const keys = new Set<string>();
	let depth = 0;
	let index = 0;
	let expectKey = false;
	while (index < text.length) {
		const char = text[index]!;
		if (char === "\"") {
			let end = index + 1;
			while (text[end] !== "\"") end += text[end] === "\\" ? 2 : 1;
			if (depth === 1 && expectKey) {
				// Lone surrogates become U+FFFD, as Go's decoder does, so both see the same duplicates.
				const key = (JSON.parse(text.slice(index, end + 1)) as string)
					.replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, "\uFFFD");
				if (keys.has(key)) return true;
				keys.add(key);
				expectKey = false;
			}
			index = end + 1;
			continue;
		}
		if (char === "{" || char === "[") {
			depth += 1;
			if (depth === 1 && char === "{") expectKey = true;
		} else if (char === "}" || char === "]") depth -= 1;
		else if (char === "," && depth === 1) expectKey = true;
		index += 1;
	}
	return false;
}

const ROLE_RANK: Record<string, number> = { subscribe: 1, publish: 2, admin: 3 };

export function roleIncludes(have: TokenRole, need: TokenRole): boolean {
	return (ROLE_RANK[have] ?? 0) > 0 && (ROLE_RANK[have] ?? 0) >= (ROLE_RANK[need] ?? 0);
}

/** Checks verified claims for an action: the role it needs and, for a publish, the track source. */
export function authorizeToken(claims: TokenClaims, role: TokenRole, trackSource?: string | null): void {
	if (!roleIncludes(claims.role, role)) throw new TokenError("token_role_forbidden");
	if (trackSource) {
		if (!(TRACK_SOURCES as readonly string[]).includes(trackSource)) throw new TokenError("token_track_forbidden", trackSource);
		if (claims.tracks && !claims.tracks.includes(trackSource as TrackSource)) throw new TokenError("token_track_forbidden", trackSource);
	}
}

/** The error code of a token holder refused by an `e2ee` session with MLS keys (sections 7.6, 8.3). */
export const E2EE_MEMBERS_ONLY = "e2ee_members_only";

/**
 * Members-only admission of an `e2ee` session whose key provider is `mls` (sections 7.6, 8.3, D-C1):
 * only room members (`member:*`) and the session's own nodes (`node:*`, relay and HLS children) are
 * admitted. Every other identity, `audit:*` health probes and quality auditors included, is refused
 * with `e2ee_members_only` (403) by the directory and by nodes. Other sessions admit any verified token.
 */
export function membersOnlyRefused(protection: { mode: string; key_provider: string | null }, identity: string): boolean {
	if (protection.mode !== "e2ee" || protection.key_provider !== "mls") return false;
	return !identity.startsWith(MEMBER_IDENTITY_PREFIX) && !identity.startsWith(NODE_IDENTITY_PREFIX);
}

// ---- Ingest grants (section 9.4, S60) ----

/** Query parameter of the WHIP POST that carries an ingest grant (the Location of Core's channel WHIP redirect). */
export const INGEST_GRANT_QUERY_PARAMETER = "grant";
/** Lifetime (`exp - iat`) of the grants Core mints, seconds. */
export const INGEST_GRANT_TTL_SECONDS = 30;
/** Longest lifetime (`exp - iat`) an ingest node accepts for a grant, seconds. */
export const INGEST_GRANT_MAX_LIFETIME_SECONDS = 60;
/** Grant nonces an ingest node remembers at most; a full memory refuses further grants (429 rate_limited). */
export const INGEST_GRANT_NONCES_MAX = 4_096;
/**
 * Codes of a grant refused after it verified as a token: `grant_invalid` and `grant_used` (401), `rate_limited`
 * (429, the node's nonce memory is full).
 */
export const INGEST_GRANT_ERROR_CODES = ["grant_invalid", "grant_used", "rate_limited"] as const;
export type IngestGrantErrorCode = typeof INGEST_GRANT_ERROR_CODES[number];
const STREAM_KEY_ID = /^msk_[0-9a-z]{26}$/;

export class IngestGrantError extends Error {
	constructor(readonly code: IngestGrantErrorCode, readonly detail = "") {
		super(detail ? `${code}: ${detail}` : code);
		this.name = "IngestGrantError";
	}
}

/**
 * The claims of an ingest grant (section 9.4, S60): a one-use `publish` token Core signs with the project's
 * managed key for one stream key of the session's topology, identity `stream_key:<key id>`, bound to the ingest
 * node by `meta` = its node id, valid INGEST_GRANT_TTL_SECONDS. Mint it with `mintToken`.
 */
export function ingestGrantClaims(grant: { audience: string; kid: string; project: string; session: string; streamKeyId: string;
	nodeId: string; iat: number; nonce: string }): TokenClaims {
	return { aud: grant.audience, kid: grant.kid, project: grant.project, session: grant.session, role: "publish",
		identity: STREAM_KEY_IDENTITY_PREFIX + grant.streamKeyId, meta: grant.nodeId, iat: grant.iat, exp: grant.iat + INGEST_GRANT_TTL_SECONDS,
		nonce: grant.nonce };
}

/** What an ingest node checks a grant against: its topology's stream keys, its own node id and its nonce memory. */
export interface IngestGrantNode {
	streamKeyIds: readonly string[];
	nodeId: string;
	nonces: IngestGrantNonces;
}

/**
 * Checks the claims of a token that verified (section 9.4): a managed key (`mk-*`), role exactly `publish` without
 * `tracks`, lifetime at most INGEST_GRANT_MAX_LIFETIME_SECONDS, identity `stream_key:<key id>` naming a key of
 * `ingest.stream_keys`, `meta` equal to this node's id (else `grant_invalid`); then spends the nonce atomically
 * (`grant_used` when spent before, `rate_limited` when the memory is full). Call it before processing the offer: a
 * grant whose offer then fails stays spent. Returns the stream key id the connection belongs to.
 */
export function checkIngestGrant(claims: TokenClaims, node: IngestGrantNode, now: number): string {
	if (!MANAGED_KID.test(claims.kid)) throw new IngestGrantError("grant_invalid", "not signed by a managed key");
	if (claims.role !== "publish" || claims.tracks !== undefined) throw new IngestGrantError("grant_invalid", "role");
	if (claims.exp - claims.iat > INGEST_GRANT_MAX_LIFETIME_SECONDS) throw new IngestGrantError("grant_invalid", "lifetime");
	if (!claims.identity.startsWith(STREAM_KEY_IDENTITY_PREFIX)) throw new IngestGrantError("grant_invalid", "identity");
	const keyId = claims.identity.slice(STREAM_KEY_IDENTITY_PREFIX.length);
	if (!STREAM_KEY_ID.test(keyId) || !node.streamKeyIds.includes(keyId)) throw new IngestGrantError("grant_invalid", "stream key not in the topology");
	if (claims.meta !== node.nodeId) throw new IngestGrantError("grant_invalid", "another ingest node");
	const spent = node.nonces.use(claims.nonce, claims.exp, now);
	if (spent === "used") throw new IngestGrantError("grant_used");
	if (spent === "full") throw new IngestGrantError("rate_limited", "grant memory full");
	return keyId;
}

/**
 * The single-use memory of an ingest node: a grant nonce is kept until its `exp` + the clock skew, at most
 * INGEST_GRANT_NONCES_MAX at once. `use` records a nonce and answers "ok", "used" for a nonce still remembered, or
 * "full" when the memory cannot take another one (never evicting a live nonce). One call per request: the check
 * and the record are one step, so two requests with one grant cannot both pass.
 */
export class IngestGrantNonces {
	private readonly nonces = new Map<string, number>();

	constructor(private readonly max = INGEST_GRANT_NONCES_MAX) {}

	use(nonce: string, exp: number, now: number): "ok" | "used" | "full" {
		for (const [seen, until] of this.nonces) if (now >= until) this.nonces.delete(seen);
		if (this.nonces.has(nonce)) return "used";
		if (this.nonces.size >= this.max) return "full";
		this.nonces.set(nonce, exp + TOKEN_CLOCK_SKEW_SECONDS);
		return "ok";
	}
}
