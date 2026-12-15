/**
 * Media usage (docs/media-delivery.md sections 11.4 to 11.6, S66 and S69): what each measure means (classes, media
 * and overhead bytes, HLS players, hour cuts), the `beam-media-usage/v2` report and the admission proofs it carries.
 * `beam-media-usage/v1` stays in wire.ts, unchanged.
 */
import { z } from "zod";

import { b64url, decodeB64url, decodeUtf8, utf8 } from "./encoding.js";
import { hpkeOpen, hpkeSeal } from "./hpke.js";
import { parseReceiptGrant, verifyReceiptGrant } from "./receipts.js";
import { USAGE_REPORT_V2_SCHEMA, openEnvelope, type SignedEnvelope } from "./signed.js";
import { NODE_IDENTITY_PREFIX, PARTICIPANT_KINDS, STREAM_KEY_IDENTITY_PREFIX, TokenError, TOKEN_CLOCK_SKEW_SECONDS, TOKEN_MAX_LENGTH,
	participantKind, verifyToken, type ParticipantKind, type TokenDenyList, type TokenRole, type TokenVerifyContext } from "./token.js";
import { NODE_ROLES, SEAL_KEY_ID_PATTERN, type TranscodeLadder } from "./topology.js";
import { MEDIA_USAGE_REPORT_TYPE, RECEIPT_GRANT_MAX_LENGTH, RECEIPT_MAX_LENGTH, USAGE_CONNECTION_ID_PATTERN } from "./wire.js";

// ---- Definitions (section 11.5) ----

/** Classes of one second of media, from the least to the most demanding. Connected time without media is `idle`. */
export const MEDIA_CLASSES = ["audio", "sd", "hd", "fhd", "uhd"] as const;
export type MediaClass = typeof MEDIA_CLASSES[number];
export const HOUR_MS = 3_600_000;

/** The class of a video of this size, by its shorter side (orientation does not matter); an unknown size (0) is `sd`. */
export function videoClass(width: number, height: number): MediaClass {
	const side = Math.min(width, height);
	return side >= 1_440 ? "uhd" : side >= 1_080 ? "fhd" : side >= 720 ? "hd" : "sd";
}

export function mostDemandingClass(classes: readonly MediaClass[]): MediaClass | null {
	return classes.reduce<MediaClass | null>((best, item) => (best === null || MEDIA_CLASSES.indexOf(item) > MEDIA_CLASSES.indexOf(best) ? item : best), null);
}

/** The class of one second of an RTC or ingest connection from the tracks that carried media in it; null: idle. */
export function secondClass(second: { audio: boolean; video: readonly { width: number; height: number }[] }): MediaClass | null {
	return mostDemandingClass(second.video.map((track) => videoClass(track.width, track.height))) ?? (second.audio ? "audio" : null);
}

/** The class of a ladder's rendition: `audio`, or by its size (the source's RESOLUTION for a passthrough one, when known). */
export function renditionClass(ladder: TranscodeLadder, renditionId: string, resolution?: { width: number; height: number }): MediaClass | null {
	if (ladder.audio.some((rendition) => rendition.rendition_id === renditionId)) return "audio";
	const video = ladder.video.find((rendition) => rendition.rendition_id === renditionId);
	if (!video) return null;
	return resolution ? videoClass(resolution.width, resolution.height) : videoClass(video.width, video.height);
}

/**
 * Media and overhead bytes of one RTP packet before SRTP (11.5). `stream`: `media`, or `rtx` and `fec` streams
 * (overhead whole), or `rtx_recovered`, an RTX packet received by a node that carries a packet not received before (media
 * without its 2-byte original sequence number); `repeat`: the same sequence number sent or received before (a
 * retransmission without RTX).
 * A media packet counts its header, CSRCs, extensions and payload; its padding is overhead, and a packet that is
 * padding only is overhead whole. null: not an RTP packet.
 */
export function rtpPacketBytes(packet: Uint8Array, stream: "media" | "rtx" | "rtx_recovered" | "fec", repeat: boolean): { media_bytes: number; overhead_bytes: number } | null {
	if (packet.length < 12 || packet[0]! >> 6 !== 2) return null;
	let header = 12 + 4 * (packet[0]! & 0x0f);
	if (packet[0]! & 0x10) {
		if (packet.length < header + 4) return null;
		header += 4 + 4 * ((packet[header + 2]! << 8) | packet[header + 3]!);
	}
	if (packet.length < header) return null;
	const padding = packet[0]! & 0x20 ? packet[packet.length - 1]! : 0;
	if ((packet[0]! & 0x20) !== 0 && (padding === 0 || padding > packet.length - header)) return null;
	const original = stream === "rtx_recovered" ? 2 : 0;
	if ((stream !== "media" && stream !== "rtx_recovered") || repeat || packet.length - header - padding <= original) return { media_bytes: 0, overhead_bytes: packet.length };
	return { media_bytes: packet.length - padding - original, overhead_bytes: padding + original };
}

export type Interval = [start_ms: number, end_ms: number];

/** An interval cut at the UTC hours it crosses. */
export function splitAtHours(interval: Interval): Interval[] {
	const parts: Interval[] = [];
	for (let start = interval[0]; start < interval[1];) {
		const end = Math.min(interval[1], (Math.floor(start / HOUR_MS) + 1) * HOUR_MS);
		parts.push([start, end]);
		start = end;
	}
	return parts;
}

/** Length of the union of intervals. */
export function unionMs(intervals: readonly Interval[]): number {
	let total = 0;
	let reached = -Infinity;
	for (const [start, end] of [...intervals].sort((left, right) => left[0] - right[0])) {
		if (end <= reached) continue;
		total += end - Math.max(start, reached);
		reached = end;
	}
	return total;
}

/**
 * Connected intervals of an RTC connection (11.5): the time ICE is connected, and the time after its first instant in
 * which the node sent media without ICE. Holes below 1 s are connected time. `sent` is empty for a publisher.
 */
export function rtcConnectedIntervals(ice: readonly Interval[], sent: readonly Interval[]): Interval[] {
	const first = Math.min(...ice.map((interval) => interval[0]));
	const merged: Interval[] = [];
	for (const [start, end] of [...ice, ...sent].map(([from, to]): Interval => [Math.max(from, first), to]).filter(([from, to]) => to > from)
		.sort((left, right) => left[0] - right[0])) {
		const last = merged[merged.length - 1];
		if (last && start < last[1] + USAGE_OUTAGE_MIN_MS) last[1] = Math.max(last[1], end);
		else merged.push([start, end]);
	}
	return merged;
}

/**
 * The connections of one HLS player on one node from its requests (arrival and end of the answer; playlists with its
 * credential and objects with its tag), cut at `cuts` (the period ends of the node's reports). One array of
 * intervals per connection, each interval inside one period (11.5). A pause longer than three target durations ends
 * the connection at its last answer plus one target duration; a shorter one is connected, except the part after the
 * last answer plus one target duration when a cut falls in it. A request that `opens` a connection of its own (12.4)
 * replaces the current one, which ends at its last answer plus one target duration or at that request's arrival,
 * whichever is earlier; answers still in flight then count on the new one.
 */
export function hlsPlayerIntervals(requests: readonly { start_ms: number; end_ms: number; opens?: boolean }[], targetMs: number, cuts: readonly number[]): Interval[][] {
	const connections: Interval[][] = [];
	let pieces: Interval[] = [];
	let reached = 0;
	for (const request of [...requests].sort((left, right) => left.start_ms - right.start_ms)) {
		if (pieces.length > 0 && request.start_ms <= reached + 3 * targetMs && request.opens !== true) {
			const known = reached + targetMs;
			const cut = cuts.some((at) => at > known && at <= request.start_ms);
			if (request.start_ms > known && cut) {
				pieces[pieces.length - 1]![1] = known;
				pieces.push([request.start_ms, request.end_ms]);
			}
		} else {
			if (pieces.length > 0) {
				pieces[pieces.length - 1]![1] = Math.min(reached + targetMs, request.start_ms);
				connections.push(pieces);
			}
			pieces = [[request.start_ms, request.end_ms]];
			// An answer in flight at the opening ends on the new connection.
			reached = reached > request.start_ms ? reached : request.end_ms;
		}
		reached = Math.max(reached, request.end_ms);
	}
	if (pieces.length > 0) {
		pieces[pieces.length - 1]![1] = reached + targetMs;
		connections.push(pieces);
	}
	const sorted = [...cuts].sort((left, right) => left - right);
	return connections.map((connection) => connection.flatMap(([start, end]) => {
		const parts: Interval[] = [];
		let from = start;
		for (const cut of sorted) {
			if (cut <= from || cut >= end) continue;
			parts.push([from, cut]);
			from = cut;
		}
		parts.push([from, end]);
		return parts;
	}));
}

export type ClassAmounts = Record<MediaClass, number>;
export const emptyClassAmounts = (): ClassAmounts => ({ audio: 0, sd: 0, hd: 0, fhd: 0, uhd: 0 });

/**
 * Media time of an HLS player, per class (11.5): each UTC second of its connected intervals takes the class of the
 * video objects (segments, parts) whose answer ended in it (the most demanding), else of the last one answered in the
 * target duration before it, else `audio` for an audio object in that window, else it is idle.
 */
export function hlsClassMs(intervals: readonly Interval[], objects: readonly { done_ms: number; class: MediaClass }[], targetMs: number): ClassAmounts {
	const amounts = emptyClassAmounts();
	for (const [start, end] of intervals) {
		for (let second = Math.floor(start / 1_000) * 1_000; second < end; second += 1_000) {
			const connected = Math.min(end, second + 1_000) - Math.max(start, second);
			const window = objects.filter((object) => object.done_ms >= second - targetMs && object.done_ms < second + 1_000);
			const video = window.filter((object) => object.class !== "audio");
			const inside = video.filter((object) => object.done_ms >= second);
			const latest = Math.max(...video.map((object) => object.done_ms));
			const decisive = inside.length > 0 ? inside : video.filter((object) => object.done_ms === latest);
			const found = mostDemandingClass(decisive.map((object) => object.class)) ?? (window.length > 0 ? "audio" : null);
			if (found) amounts[found] += connected;
		}
	}
	return amounts;
}

// ---- beam-media-usage/v2 (section 11.4) ----

/** connection_id of the one row of an HLS node's requests without a known tag. */
export const ANONYMOUS_CONNECTION_ID = "anonymous";
export const USAGE_INTERVALS_MAX = 8;
/** Connected intervals of one row are at least this far apart: a shorter outage is connected time. */
export const USAGE_OUTAGE_MIN_MS = 1_000;
export const USAGE_RENDITIONS_MAX = 12;
/** How long before a connection's first instant its credential may have been checked. */
export const PROOF_MAX_LEAD_MS = 120_000;
/** B64URL length of the largest sealed token: enc (32) + token (4,096) + tag (16). */
export const SEALED_TOKEN_MAX_LENGTH = 5_526;

const int = (min = 0, max = Number.MAX_SAFE_INTEGER) => z.number().int().min(min).max(max);
const classAmounts = z.object({ audio: int(), sd: int(), hd: int(), fhd: int(), uhd: int() }).strict();
const INGRESS = new Set(["whip", "rtmp", "rtmps", "srt", "upstream"]);
const SERVICE = new Set(["child", "upstream"]);
const ENCODERS = new Set(["whip", "rtmp", "rtmps", "srt"]);
const ROLE_TRANSPORTS: Record<typeof NODE_ROLES[number], readonly string[]> = {
	sfu: ["whip", "whep", "child"],
	relay: ["whep", "child", "upstream"],
	ingest: ["whip", "rtmp", "rtmps", "srt", "child"],
	transcode: ["child", "upstream"],
	package: ["hls", "child", "upstream"],
	shield: ["hls", "child", "upstream"],
	edge: ["hls", "child", "upstream"],
	/** S85: a record node's one connection is its relay-mode subscription to the sfu. */
	record: ["upstream"],
};

export const usageProofSchema = z.discriminatedUnion("type", [
	/** The receipt grant the client gave (11.7). */
	z.object({ type: z.literal("grant"), verified_ms: int(), grant: z.string().max(RECEIPT_GRANT_MAX_LENGTH).regex(/^brg1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$/) }).strict(),
	/** The token the node verified, sealed to Core (11.6). */
	z.object({ type: z.literal("sealed_token"), verified_ms: int(), key_id: z.string().regex(SEAL_KEY_ID_PATTERN),
		sealed: z.string().max(SEALED_TOKEN_MAX_LENGTH).regex(/^[A-Za-z0-9_-]{66,}$/) }).strict(),
]);
export type UsageProof = z.infer<typeof usageProofSchema>;

export const usageConnectionV2Schema = z.object({
	connection_id: z.union([z.string().regex(USAGE_CONNECTION_ID_PATTERN), z.literal(ANONYMOUS_CONNECTION_ID)]),
	token_nonce: z.string().regex(/^[A-Za-z0-9_-]{16,64}$/).nullable(),
	identity: z.string().regex(/^[\x21-\x7e]{1,128}$/).nullable(),
	/** The token's `kind` (absent claim, or a node that knows only a playback credential: `human`); null without a token. */
	kind: z.enum(PARTICIPANT_KINDS).nullable(),
	direction: z.enum(["ingress", "egress"]),
	transport: z.enum(["whip", "whep", "hls", "rtmp", "rtmps", "srt", "child", "upstream"]),
	start_ms: int(),
	end_ms: int(),
	/** null: the one interval [start_ms, end_ms); else the connected intervals, in order. */
	intervals: z.array(z.tuple([int(), int()])).min(2).max(USAGE_INTERVALS_MAX).nullable(),
	ended: z.boolean(),
	connected_ms: int(),
	media_ms: int(),
	media_bytes: int(),
	overhead_bytes: int(),
	class_ms: classAmounts.nullable(),
	class_bytes: classAmounts.nullable(),
	receipt: z.object({ value: z.string().max(RECEIPT_MAX_LENGTH).regex(/^bmr1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$/), received_ms: int() }).strict().nullable(),
	proof: usageProofSchema.nullable(),
	loss_ppm: int(0, 1_000_000).nullable(),
	rtt_ms: int().nullable(),
}).strict();
export type UsageConnectionV2 = z.infer<typeof usageConnectionV2Schema>;

const sumClasses = (amounts: ClassAmounts) => MEDIA_CLASSES.reduce((sum, name) => sum + amounts[name], 0);

/** The first broken rule of a row (a field and why), or null. The order is the Go validator's. */
function connectionIssue(row: UsageConnectionV2, role: typeof NODE_ROLES[number], periodStart: number, periodEnd: number): [field: string, message: string] | null {
	if (!ROLE_TRANSPORTS[role].includes(row.transport)) return ["transport", "not a transport of this role"];
	if (row.direction !== (INGRESS.has(row.transport) ? "ingress" : "egress")) return ["direction", "the transport's direction"];
	const service = SERVICE.has(row.transport);
	const anonymous = row.connection_id === ANONYMOUS_CONNECTION_ID;
	if (anonymous && row.transport !== "hls") return ["connection_id", "anonymous is an HLS row"];
	if (service) {
		if (row.token_nonce !== null) return ["token_nonce", "a service row has no token"];
		if (!row.identity?.startsWith(NODE_IDENTITY_PREFIX)) return ["identity", "a service row names the other node"];
	} else if (anonymous) {
		if (row.token_nonce !== null) return ["token_nonce", "the anonymous row has no token"];
		if (row.identity !== null) return ["identity", "the anonymous row has no identity"];
	} else {
		if (row.identity === null) return ["identity", "a client row has an identity"];
		if (row.identity.startsWith(NODE_IDENTITY_PREFIX)) return ["identity", "node identities are service rows"];
		const streamKey = row.identity.startsWith(STREAM_KEY_IDENTITY_PREFIX);
		if (streamKey && !ENCODERS.has(row.transport)) return ["identity", "stream keys only publish"];
		if (!streamKey && row.transport !== "whip" && ENCODERS.has(row.transport)) return ["identity", "RTMP and SRT publish with a stream key"];
		if (streamKey !== (row.token_nonce === null)) return ["token_nonce", "a token row has its nonce, a stream key row none"];
	}
	if ((row.kind === null) !== (row.token_nonce === null)) return ["kind", "kind is set exactly for a token row"];
	if (row.start_ms < periodStart) return ["start_ms", "before the period"];
	if (row.end_ms < row.start_ms || row.end_ms > periodEnd) return ["end_ms", "outside the period"];
	let connected = row.end_ms - row.start_ms;
	if (row.intervals !== null) {
		connected = 0;
		let reached = -Infinity;
		for (const [start, end] of row.intervals) {
			if (end <= start || start < reached + USAGE_OUTAGE_MIN_MS) return ["intervals", "ordered intervals at least 1 s apart"];
			connected += end - start;
			reached = end;
		}
		// The schema's length rule reports an empty list; the rules still run on it.
		if (row.intervals[0]?.[0] !== row.start_ms || reached !== row.end_ms) return ["intervals", "start_ms and end_ms are the first and last instants"];
	}
	if (row.connected_ms > connected) return ["connected_ms", "more than the intervals"];
	if (anonymous && row.connected_ms !== 0) return ["connected_ms", "the anonymous row has no connected time"];
	if (row.media_ms > row.connected_ms) return ["media_ms", "more than connected_ms"];
	if (service && row.media_ms !== 0) return ["media_ms", "a service row has no media time"];
	if (row.overhead_bytes !== 0 && (row.transport === "hls" || row.transport === "rtmp" || row.transport === "rtmps" || row.transport === "srt")) {
		return ["overhead_bytes", "no overhead on this transport"];
	}
	if (service !== (row.class_ms === null)) return ["class_ms", "set exactly for a client row"];
	if (service !== (row.class_bytes === null)) return ["class_bytes", "set exactly for a client row"];
	if (row.class_ms && sumClasses(row.class_ms) !== row.media_ms) return ["class_ms", "adds up to media_ms"];
	if (row.class_bytes && sumClasses(row.class_bytes) !== row.media_bytes) return ["class_bytes", "adds up to media_bytes"];
	if (row.receipt) {
		if (row.token_nonce === null) return ["receipt", "a receipt is a token row's"];
		if (row.receipt.received_ms < periodStart || row.receipt.received_ms > periodEnd) return ["receipt.received_ms", "received in the period"];
	}
	// When the credential was checked never refuses a report: verifyUsageProof judges it.
	if (row.proof && row.token_nonce === null) return ["proof", "a proof is a token row's"];
	return null;
}

export const usageReportV2Schema = z.object({
	schema_version: z.literal(USAGE_REPORT_V2_SCHEMA),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	worker_id: z.string().regex(/^[\x21-\x7e]{1,256}$/),
	role: z.enum(NODE_ROLES),
	topology_epoch: int(1),
	sequence: int(1),
	period_start_ms: int(),
	period_end_ms: int(),
	connections: z.array(usageConnectionV2Schema).max(10_000),
	/** transcode: media encoded per rendition; package: media published per rendition; null for the other roles. */
	renditions: z.array(z.object({ rendition_id: z.string().regex(/^[a-z0-9_-]{1,32}$/), class: z.enum(MEDIA_CLASSES), media_ms: int() }).strict())
		.max(USAGE_RENDITIONS_MAX).nullable(),
	totals: z.object({ ingress_media_bytes: int(), egress_media_bytes: int(), overhead_bytes: int(), connected_ms: int() }).strict(),
}).strict().superRefine((report, context) => {
	// One issue, the first: as the Go validator.
	const fail = (path: (string | number)[], message: string) => context.addIssue({ code: z.ZodIssueCode.custom, path, message });
	if (report.period_end_ms <= report.period_start_ms || Math.floor(report.period_start_ms / HOUR_MS) !== Math.floor((report.period_end_ms - 1) / HOUR_MS)) {
		return fail(["period_end_ms"], "a period lies in one UTC hour");
	}
	const ids = new Set<string>();
	const totals = { ingress_media_bytes: 0, egress_media_bytes: 0, overhead_bytes: 0, connected_ms: 0 };
	for (const [index, row] of report.connections.entries()) {
		if (ids.has(row.connection_id)) return fail(["connections", index, "connection_id"], "duplicate connection_id");
		ids.add(row.connection_id);
		const issue = connectionIssue(row, report.role, report.period_start_ms, report.period_end_ms);
		if (issue) return fail(["connections", index, ...issue[0].split(".")], issue[1]);
		totals[row.direction === "ingress" ? "ingress_media_bytes" : "egress_media_bytes"] += row.media_bytes;
		totals.overhead_bytes += row.overhead_bytes;
		totals.connected_ms += row.connected_ms;
	}
	if ((report.role === "transcode" || report.role === "package") !== (report.renditions !== null)) {
		return fail(["renditions"], "set exactly for transcode and package nodes");
	}
	const renditions = new Set<string>();
	for (const [index, rendition] of (report.renditions ?? []).entries()) {
		if (renditions.has(rendition.rendition_id)) return fail(["renditions", index, "rendition_id"], "duplicate rendition_id");
		renditions.add(rendition.rendition_id);
	}
	for (const name of ["ingress_media_bytes", "egress_media_bytes", "overhead_bytes", "connected_ms"] as const) {
		if (report.totals[name] !== totals[name]) return fail(["totals", name], "the sum of the rows");
	}
});
export type UsageReportV2 = z.infer<typeof usageReportV2Schema>;

export const signedUsageV2EnvelopeSchema = z.object({
	schema: z.literal(USAGE_REPORT_V2_SCHEMA),
	payload: z.string().regex(/^[A-Za-z0-9_-]+$/),
	signature: z.string().regex(/^[A-Za-z0-9_-]{86}$/),
}).strict();
export const mediaUsageReportV2MessageSchema = z.object({
	type: z.literal(MEDIA_USAGE_REPORT_TYPE),
	schema_version: z.literal(USAGE_REPORT_V2_SCHEMA),
	workload_id: z.string().min(1).max(256),
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	report: signedUsageV2EnvelopeSchema,
}).strict();

/** Media tokens (ingest grants included), playback credentials and stream keys: no report carries one in clear. */
const BEARER = /bmt[0-9]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}|bpc[0-9]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{43}|bsk_[A-Za-z0-9_-]{43}/;
/**
 * Row fields the scan leaves out: customers choose identities and nonces, proofs and receipts are base64url, so they can
 * look like a key by choice or by chance; their form is pinned by the schema.
 */
const UNSCANNED = new Set(["identity", "token_nonce", "proof", "receipt"]);

/**
 * Whether a decoded v2 payload holds a usable credential outside the fields a customer or a signature fills. Nothing is
 * read below USAGE_MAX_DEPTH: decodeUsageReportV2 refuses such a payload (`payload_invalid`).
 */
export function carriesCredential(payload: unknown): boolean {
	const scan = (value: unknown, row: boolean, depth: number): boolean => {
		if (typeof value === "string") return BEARER.test(value);
		if (typeof value !== "object" || value === null || depth >= USAGE_MAX_DEPTH) return false;
		if (Array.isArray(value)) return value.some((item) => scan(item, row, depth + 1));
		return Object.entries(value).some(([key, item]) => !(row && UNSCANNED.has(key)) && scan(item, row || key === "connections", depth + 1));
	};
	return scan(payload, false, 0);
}

/** Deepest nesting of a v2 payload: the format needs 5 levels. */
export const USAGE_MAX_DEPTH = 16;

/**
 * Checks of a JSON text before it is parsed, the same in both languages: nesting of at most USAGE_MAX_DEPTH, no object
 * repeating a key (parsers keep different ones), every number a plain integer (`1`, never `1.0`, `1e0` or `-1`).
 */
function strictJsonText(text: string): boolean {
	const open: (Set<string> | null)[] = [];
	let expectKey = false;
	for (const match of text.matchAll(/"(?:[^"\\]|\\.)*"|[{}[\],]|-|[0-9][.eE]/g)) {
		const token = match[0];
		const keys = open[open.length - 1];
		if (token === "{" || token === "[") {
			open.push(token === "{" ? new Set() : null);
			if (open.length > USAGE_MAX_DEPTH) return false;
			expectKey = token === "{";
		} else if (token === "}" || token === "]") {
			open.pop();
			expectKey = false;
		} else if (token === ",") {
			expectKey = keys instanceof Set;
		} else if (token.startsWith('"')) {
			if (expectKey && keys) {
				let key: string;
				try {
					key = JSON.parse(token) as string;
				} catch {
					return false;
				}
				if (keys.has(key)) return false;
				keys.add(key);
			}
			expectKey = false;
		} else {
			return false;
		}
	}
	return true;
}

export type UsageReportErrorCode = "signature_invalid" | "payload_carries_credential" | "payload_invalid";
export class UsageReportError extends Error {
	constructor(readonly code: UsageReportErrorCode, readonly path = "") {
		super(path ? `${code}: ${path}` : code);
		this.name = "UsageReportError";
	}
}

/** Opens a v2 envelope with the node key and checks its payload: signature, no credential, shape and rules. */
export async function decodeUsageReportV2(envelope: SignedEnvelope, nodeKey: Uint8Array): Promise<UsageReportV2> {
	const payload = await openEnvelope(envelope, USAGE_REPORT_V2_SCHEMA, nodeKey);
	if (!payload) throw new UsageReportError("signature_invalid");
	const text = decodeUtf8(payload);
	if (text === null) throw new UsageReportError("payload_invalid");
	if (!strictJsonText(text)) throw new UsageReportError("payload_invalid");
	let value: unknown;
	try {
		value = JSON.parse(text);
	} catch {
		throw new UsageReportError("payload_invalid");
	}
	if (carriesCredential(value)) throw new UsageReportError("payload_carries_credential");
	const parsed = usageReportV2Schema.safeParse(value);
	if (!parsed.success) throw new UsageReportError("payload_invalid", parsed.error.issues[0]?.path.join("."));
	return parsed.data;
}

// ---- Admission proofs (section 11.6) ----

export const SEALED_TOKEN_INFO = "beam-media-sealed-token/v1";

/** What a sealed token is bound to: the report message's workload and the row. */
export interface ProofBinding {
	session_id: string;
	node_id: string;
	workload_id: string;
	connection_id: string;
	token_nonce: string;
}

const PRINTABLE = /^[\x21-\x7e]{1,256}$/;

/** The associated data: the SEALED_TOKEN_INFO line, then session, node, workload, connection and nonce, joined by "\n". */
export function sealedTokenAad(binding: ProofBinding): Uint8Array {
	const parts = [binding.session_id, binding.node_id, binding.workload_id, binding.connection_id, binding.token_nonce];
	if (!parts.every((part) => PRINTABLE.test(part))) throw new Error("media-contracts: a proof binding is printable ASCII");
	return utf8([SEALED_TOKEN_INFO, ...parts].join("\n"));
}

/** Seals a verified token to Core's current sealing key (`usage.seal_keys[0]`). `ephemeral`: vectors only. */
export async function sealToken(token: string, sealKey: { key_id: string; public_key: string }, binding: ProofBinding, verifiedMs: number, ephemeral?: Uint8Array): Promise<UsageProof> {
	const recipient = decodeB64url(sealKey.public_key);
	if (!recipient || token.length > TOKEN_MAX_LENGTH) throw new Error("media-contracts: cannot seal this token");
	const sealed = await hpkeSeal(recipient, utf8(SEALED_TOKEN_INFO), sealedTokenAad(binding), utf8(token), ephemeral);
	return { type: "sealed_token", verified_ms: verifiedMs, key_id: sealKey.key_id, sealed: b64url(sealed) };
}

/** Opens a sealed token with Core's key; null when it does not open for this binding. */
export async function openSealedToken(proof: Extract<UsageProof, { type: "sealed_token" }>, privateKey: Uint8Array, binding: ProofBinding): Promise<string | null> {
	const sealed = decodeB64url(proof.sealed);
	if (!sealed) return null;
	let aad: Uint8Array;
	try {
		aad = sealedTokenAad(binding);
	} catch {
		// A binding no node can have sealed for (a workload id that is not printable).
		return null;
	}
	const token = await hpkeOpen(privateKey, utf8(SEALED_TOKEN_INFO), aad, sealed);
	return token && decodeUtf8(token);
}

/** The claims of a proven admission: what Core keeps, never the token. `receipt_key` null: no receipts. */
export interface ProvenAdmission {
	session: string;
	nonce: string;
	identity: string;
	role: TokenRole;
	kind: ParticipantKind;
	iat: number;
	exp: number;
	receipt_key: string | null;
}

export type ProofErrorCode = "proof_key_unknown" | "proof_not_opened" | "proof_token_refused" | "proof_grant_refused" | "proof_mismatch";
export class ProofError extends Error {
	constructor(readonly code: ProofErrorCode, readonly detail = "") {
		super(detail ? `${code}: ${detail}` : code);
		this.name = "ProofError";
	}
}

export interface ProofContext {
	workload_id: string;
	session_id: string;
	node_id: string;
	/** Core's sealing private keys (32 bytes) by id. */
	seal_keys: ReadonlyMap<string, Uint8Array>;
	/** Grant public keys a live lease may name. */
	grant_keys: readonly { kid: string; public_key: string }[];
	/** Audience, project, keys and deny list as they stood at `proof.verified_ms` (11.6); the deny list applies to grants too. */
	token: Omit<TokenVerifyContext, "now" | "session">;
	/** An earlier report of the workload listed the connection (it was opened under v1): its first instant is not the row's. */
	reported_before?: boolean;
}

/** Whether a deny list names a nonce, or an identity still denied at now (unix seconds). */
function denied(deny: TokenDenyList, nonce: string, identity: string, now: number): boolean {
	return deny.nonces.some((entry) => entry.nonce === nonce) || deny.identities.some((entry) => entry.identity === identity && now < entry.until);
}

/**
 * Checks the proof of a row of a verified report; the row's nonce, identity and kind must be the credential's, its role
 * must allow the transport, and the credential was checked in the 120 s before the connection's first instant (the
 * row's, unless an earlier report listed the connection). A refused proof never refuses the report: the row is simply
 * not admitted by it.
 */
export async function verifyUsageProof(row: Pick<UsageConnectionV2, "connection_id" | "token_nonce" | "identity" | "kind" | "transport" | "start_ms" | "proof">, context: ProofContext): Promise<ProvenAdmission> {
	const { proof, token_nonce: nonce, identity, kind } = row;
	if (!proof || nonce === null || identity === null || kind === null) throw new ProofError("proof_mismatch");
	if (proof.verified_ms > row.start_ms || (!context.reported_before && proof.verified_ms < row.start_ms - PROOF_MAX_LEAD_MS)) throw new ProofError("proof_mismatch");
	const now = Math.floor(proof.verified_ms / 1_000);
	let admission: ProvenAdmission;
	if (proof.type === "grant") {
		try {
			const { role } = parseReceiptGrant(proof.grant);
			const grant = await verifyReceiptGrant(proof.grant, { keys: context.grant_keys, session: context.session_id, nonce, identity, kind, role, now });
			if (denied(context.token.deny, nonce, identity, now)) throw new TokenError("token_revoked");
			admission = { session: grant.session, nonce: grant.nonce, identity: grant.identity, role: grant.role, kind: grant.kind, iat: grant.iat, exp: grant.exp,
				receipt_key: grant.key };
		} catch (error) {
			throw new ProofError("proof_grant_refused", error instanceof Error ? error.message : "");
		}
	} else {
		const key = context.seal_keys.get(proof.key_id);
		if (!key) throw new ProofError("proof_key_unknown");
		const token = await openSealedToken(proof, key, { session_id: context.session_id, node_id: context.node_id, workload_id: context.workload_id,
			connection_id: row.connection_id, token_nonce: nonce });
		if (token === null) throw new ProofError("proof_not_opened");
		try {
			const claims = await verifyToken(token, { ...context.token, session: context.session_id, now });
			admission = { session: claims.session, nonce: claims.nonce, identity: claims.identity, role: claims.role, kind: participantKind(claims), iat: claims.iat,
				exp: claims.exp, receipt_key: null };
		} catch (error) {
			throw new ProofError("proof_token_refused", error instanceof TokenError ? error.code : "");
		}
	}
	if (admission.nonce !== nonce || admission.identity !== identity || admission.kind !== kind || (row.transport === "whip" && admission.role === "subscribe")) {
		throw new ProofError("proof_mismatch");
	}
	return admission;
}

/** How long after a token's `exp` an HLS connection may start: the life of the playback credential it got. */
export const ADMISSION_HLS_GRACE_MS = 86_400_000;
/**
 * Whether an admission covers a connection start (11.6): from 60 s before the token's `iat`; on RTC until its `exp`
 * plus 60 s of skew plus the 120 s a transport may take to connect, on HLS until `exp` plus 60 s plus 24 h; never when
 * `deny` (the deny list as it stood 60 s before the start) names its nonce or identity.
 */
export function admissionCovers(admission: { nonce: string; identity: string; iat: number; exp: number }, transport: string, startMs: number, deny: TokenDenyList): boolean {
	const skew = TOKEN_CLOCK_SKEW_SECONDS * 1_000;
	return !denied(deny, admission.nonce, admission.identity, Math.floor(startMs / 1_000)) && startMs >= admission.iat * 1_000 - skew &&
		startMs < admission.exp * 1_000 + skew + (transport === "hls" ? ADMISSION_HLS_GRACE_MS : PROOF_MAX_LEAD_MS);
}
