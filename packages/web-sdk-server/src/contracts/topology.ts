/**
 * media-topology/v1 (docs/media-delivery.md section 6): the tree of Worker nodes serving one
 * media session, with the token keys and deny list every node verifies against. The Go
 * validator (go/mediacontracts/topology.go) reports the same paths; the vectors pin both.
 */
import { z } from "zod";

import { decodeB64url } from "./encoding.js";
import { validHostname } from "./signed.js";
import { BROAD_REGIONS } from "./token.js";

export const TOPOLOGY_SCHEMA_VERSION = "media-topology/v1";

export const DELIVERY_PROFILES = ["interactive", "stage", "broadcast", "vod"] as const;
/** Topology limits (section 6.1). */
export const TOPOLOGY_MAX_DENY_NONCES = 2_000;
export const TOPOLOGY_MAX_DENY_IDENTITIES = 500;
export const TOPOLOGY_MAX_CHILDREN = 256;
export type DeliveryProfile = typeof DELIVERY_PROFILES[number];

export const NODE_ROLES = ["sfu", "relay", "ingest", "transcode", "package", "shield", "edge", "record"] as const;
export type NodeRole = typeof NODE_ROLES[number];

/** room.media workload profiles of topology nodes (section 4). */
export const MEDIA_NODE_PROFILES = ["interactive-sfu-v2", "relay-v1", "ingest-v1", "transcode-v1", "package-llhls-v1", "edge-http-v1", "record-sframe-v1"] as const;
export type MediaNodeProfile = typeof MEDIA_NODE_PROFILES[number];

export const ROLE_PROFILES: Record<NodeRole, MediaNodeProfile> = {
	sfu: "interactive-sfu-v2",
	relay: "relay-v1",
	ingest: "ingest-v1",
	transcode: "transcode-v1",
	package: "package-llhls-v1",
	shield: "edge-http-v1",
	edge: "edge-http-v1",
	record: "record-sframe-v1",
};

/** Capability an orchestrator advertises, and a node workload requires, per role. */
export const ROLE_CAPABILITIES: Record<NodeRole, string> = {
	sfu: "room.media.sfu.v2",
	relay: "room.media.relay.v1",
	ingest: "room.media.ingest.v1",
	transcode: "room.media.transcode.v1",
	package: "room.media.package.v1",
	shield: "room.media.shield.v1",
	edge: "room.media.edge.v1",
	record: "room.media.record.v1",
};

/**
 * Worker role an operator enables (capacity reports, PRISM), per node role. A `record` node runs on `media.package`
 * Workers that list the feature `media_record` (S85): operators enable no new role.
 */
export const WORKER_ROLES: Record<NodeRole, string> = {
	sfu: "media.sfu",
	relay: "media.relay",
	ingest: "media.ingest",
	transcode: "media.transcode",
	package: "media.package",
	shield: "media.shield",
	edge: "media.edge",
	record: "media.package",
};
export const WORKER_ROLE_NAMES = [...new Set(Object.values(WORKER_ROLES))];

export const ENDPOINT_KINDS = ["whip", "whep", "hls", "pull", "rtmp", "rtmps", "srt"] as const;
export type EndpointKind = typeof ENDPOINT_KINDS[number];

export const ROLE_ENDPOINT_KINDS: Record<NodeRole, readonly EndpointKind[]> = {
	sfu: ["whip", "whep"],
	relay: ["whep"],
	ingest: ["whip", "rtmp", "rtmps", "srt", "pull"],
	transcode: ["pull"],
	package: ["hls"],
	shield: ["hls"],
	edge: ["hls"],
	record: [],
};

/** Allowed parent role -> child roles of a link. */
export const LINK_ROLES: Record<NodeRole, readonly NodeRole[]> = {
	sfu: ["relay", "transcode", "record"],
	relay: ["relay"],
	ingest: ["transcode"],
	transcode: ["package"],
	package: ["shield", "edge"],
	shield: ["edge"],
	edge: [],
	record: [],
};

const ENDPOINT_SCHEMES: Record<EndpointKind, string> = { whip: "https", whep: "https", hls: "https", pull: "https", rtmp: "rtmp", rtmps: "rtmps", srt: "srt" };
const ENDPOINT_URL = /^(https|rtmps?|srt):\/\/(\[[0-9a-f]{0,4}(?::[0-9a-f]{0,4}){2,7}\]|[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)*)(:([1-9][0-9]{0,4}))?(\/[A-Za-z0-9._~%/-]*)?$/;

/** A clean endpoint URL of the kind's scheme: lowercase host, optional port, path, no query. */
export function validEndpointUrl(kind: EndpointKind, url: string): boolean {
	const match = ENDPOINT_URL.exec(url);
	if (!match || !url.startsWith(`${ENDPOINT_SCHEMES[kind]}://`)) return false;
	return match[7] === undefined || Number(match[7]) <= 65_535;
}

const id = z.string().regex(/^[A-Za-z0-9_-]{1,64}$/);
const printable = z.string().regex(/^[\x21-\x7e]{1,256}$/);
const nodeId = z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/);
const sha256Hex = z.string().regex(/^[0-9a-f]{64}$/);
const int = (min: number, max = Number.MAX_SAFE_INTEGER) => z.number().int().min(min).max(max);
/** Unpadded base64url of a 32-byte Ed25519 public key. */
export const ed25519KeySchema = z.string().regex(/^[A-Za-z0-9_-]{43}$/).refine((value) => decodeB64url(value)?.length === 32, "invalid format");
/** Unpadded base64url of a 32-byte X25519 public key (RFC 7748): a recording key (S85, 9.14). */
export const x25519KeySchema = z.string().regex(/^[A-Za-z0-9_-]{43}$/).refine((value) => decodeB64url(value)?.length === 32, "invalid format");

export const tokenKeySchema = z.object({
	kid: z.string().regex(/^[A-Za-z0-9._-]{1,64}$/),
	public_key: ed25519KeySchema,
	/** Caps the role of tokens this key signs (room token audiences, section 9.8). */
	max_role: z.enum(["subscribe", "publish", "admin"]).optional(),
}).strict();
export const tokenDenyListSchema = z.object({
	nonces: z.array(z.object({ nonce: z.string().regex(/^[A-Za-z0-9_-]{16,64}$/), exp: int(0) }).strict()).max(TOPOLOGY_MAX_DENY_NONCES),
	identities: z.array(z.object({ identity: z.string().regex(/^[\x21-\x7e]{1,128}$/), until: int(0) }).strict()).max(TOPOLOGY_MAX_DENY_IDENTITIES),
}).strict();

export const protectionSchema = z.object({
	mode: z.enum(["e2ee", "public", "protected"]),
	frame_scheme: z.literal("beam-sframe-v1").nullable(),
	key_provider: z.enum(["mls", "customer"]).nullable(),
	segment_encryption: z.literal("cbcs").nullable(),
}).strict().superRefine((value, context) => {
	const issue = (key: string, message: string) => context.addIssue({ code: z.ZodIssueCode.custom, path: [key], message });
	if (value.mode === "e2ee") {
		if (value.frame_scheme === null) return issue("frame_scheme", "e2ee needs beam-sframe-v1");
		if (value.key_provider === null) return issue("key_provider", "e2ee needs a key provider");
		if (value.segment_encryption !== null) return issue("segment_encryption", "e2ee has no segment encryption");
	} else {
		if (value.frame_scheme !== null) return issue("frame_scheme", `${value.mode} has no frame scheme`);
		if (value.key_provider !== null) return issue("key_provider", `${value.mode} has no key provider`);
		if (value.mode === "public" && value.segment_encryption !== null) return issue("segment_encryption", "public has no segment encryption");
		if (value.mode === "protected" && value.segment_encryption === null) return issue("segment_encryption", "protected needs cbcs");
	}
});
export type TopologyProtection = z.infer<typeof protectionSchema>;

export const tokensSchema = z.object({
	audience: z.string().regex(/^[\x21-\x7e]{1,128}$/),
	keys: z.array(tokenKeySchema).min(1).max(16).superRefine((keys, context) => {
		const seen = new Set<string>();
		keys.forEach((key, index) => {
			if (seen.has(key.kid)) context.addIssue({ code: z.ZodIssueCode.custom, path: [index, "kid"], message: "duplicate kid" });
			seen.add(key.kid);
		});
	}),
	deny: tokenDenyListSchema,
}).strict();

export const endpointSchema = z.object({ kind: z.enum(ENDPOINT_KINDS), url: z.string() }).strict().superRefine((value, context) => {
	if (!validEndpointUrl(value.kind, value.url)) context.addIssue({ code: z.ZodIssueCode.custom, path: ["url"], message: "invalid endpoint URL" });
});
export type TopologyEndpoint = z.infer<typeof endpointSchema>;

export const nodeSchema = z.object({
	node_id: nodeId,
	role: z.enum(NODE_ROLES),
	profile: z.enum(MEDIA_NODE_PROFILES),
	workload_id: printable.nullable(),
	orchestrator_hotkey: printable.nullable(),
	worker_id: printable.nullable(),
	region: z.enum(BROAD_REGIONS),
	state: z.enum(["planned", "starting", "active", "draining"]),
	endpoints: z.array(endpointSchema).max(8),
	node_key: ed25519KeySchema.nullable(),
	hostname: z.string().refine(validHostname, "invalid format").nullable(),
	tls_certificate_sha256: sha256Hex.nullable(),
}).strict().superRefine((node, context) => {
	const kinds = new Set<string>();
	node.endpoints.forEach((endpoint, index) => {
		if (!ROLE_ENDPOINT_KINDS[node.role]?.includes(endpoint.kind) || kinds.has(endpoint.kind)) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["endpoints", index, "kind"], message: "endpoint kind not allowed for this role" });
		}
		kinds.add(endpoint.kind);
	});
	if (ROLE_PROFILES[node.role] !== node.profile) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["profile"], message: "profile does not match role" });
	}
	if ((node.state === "active" || node.state === "draining") && node.worker_id === null) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["worker_id"], message: "an active or draining node names its worker" });
	}
});
export type TopologyNode = z.infer<typeof nodeSchema>;

export const linkSchema = z.object({ parent: nodeId, child: nodeId }).strict();
export type TopologyLink = z.infer<typeof linkSchema>;

const evenRefine = (path: "width" | "height") => (value: { width: number; height: number }, context: z.RefinementCtx) => {
	if (value[path] % 2 !== 0) context.addIssue({ code: z.ZodIssueCode.custom, path: [path], message: `${path} must be even` });
};
const renditionId = z.string().regex(/^[a-z0-9_-]{1,32}$/);
/** Rendition id of the passthrough video rendition of a source ladder (section 6.1, S52); reserved for it. */
export const SOURCE_RENDITION_ID = "source";
/** Request keyword of the source ladder (Media API `ladder: "source"`, room channel settings; section 9.3, S52). */
export const SOURCE_LADDER_KEYWORD = "source";
export const videoRenditionSchema = z.object({
	rendition_id: renditionId,
	codec: z.enum(["h264", "h265", "av1"]),
	width: int(16, 7_680),
	height: int(16, 4_320),
	fps_max: int(1, 120),
	bitrate_bps: int(50_000, 50_000_000),
	/**
	 * Source ladder (S52): the publisher's video is copied as is (remux, no re-encode). Present only as
	 * `true`; absent for an encoded rendition. width, height and fps_max are then the largest source
	 * accepted and bitrate_bps the advertised peak.
	 */
	passthrough: z.boolean().optional(),
}).strict().superRefine((value, context) => {
	evenRefine("width")(value, context);
	evenRefine("height")(value, context);
	if (value.passthrough === false) context.addIssue({ code: z.ZodIssueCode.custom, path: ["passthrough"], message: "passthrough is true when present" });
});
export const audioRenditionSchema = z.object({
	rendition_id: renditionId,
	codec: z.enum(["aac", "opus"]),
	bitrate_bps: int(16_000, 512_000),
	channels: int(1, 2),
	sample_rate: int(44_100, 48_000).refine((value) => value === 44_100 || value === 48_000, "44100 or 48000"),
}).strict();
export const ladderSchema = z.object({
	video: z.array(videoRenditionSchema).max(8),
	audio: z.array(audioRenditionSchema).max(4),
	gop_ms: int(500, 10_000),
}).strict().superRefine((ladder, context) => {
	const seen = new Set<string>();
	for (const [group, list] of [["video", ladder.video], ["audio", ladder.audio]] as const) {
		list.forEach((rendition, index) => {
			if (seen.has(rendition.rendition_id)) {
				context.addIssue({ code: z.ZodIssueCode.custom, path: [group, index, "rendition_id"], message: "duplicate rendition_id" });
			}
			seen.add(rendition.rendition_id);
		});
	}
	ladder.video.forEach((rendition, index) => {
		if (rendition.rendition_id === SOURCE_RENDITION_ID && rendition.passthrough !== true) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["video", index, "rendition_id"], message: "source is the id of the passthrough rendition only" });
		}
		if (rendition.passthrough === true && rendition.rendition_id !== SOURCE_RENDITION_ID) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["video", index, "rendition_id"], message: "the passthrough rendition's id is source" });
		}
	});
	ladder.audio.forEach((rendition, index) => {
		if (rendition.rendition_id === SOURCE_RENDITION_ID) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["audio", index, "rendition_id"], message: "source is the id of the passthrough rendition only" });
		}
	});
	if (ladder.video.length + ladder.audio.length === 0) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["video"], message: "a ladder has at least one rendition" });
	}
	if (ladder.video.some((rendition) => rendition.passthrough === true)) {
		if (ladder.video.length !== 1) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["video"], message: "a source ladder has exactly one video rendition" });
		} else if (ladder.video[0]!.codec !== "h264") {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["video", 0, "codec"], message: "the passthrough rendition is h264" });
		} else if (ladder.audio.length > 1) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["audio"], message: "a source ladder has at most one audio rendition" });
		} else if (ladder.audio.length === 1 && ladder.audio[0]!.codec !== "aac") {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["audio", 0, "codec"], message: "the audio rendition of a source ladder is aac" });
		}
	}
});
export type TranscodeLadder = z.infer<typeof ladderSchema>;

/**
 * The default source ladder (S52): the publisher's H.264 video copied as rendition `source` (up to
 * 1920x1080, 60 fps, advertised at 8 Mbit/s), its audio converted to AAC on the CPU, keyframes every 2 s.
 * A session that needs other caps sends a source ladder object instead of the keyword.
 */
export function sourceLadder(): TranscodeLadder {
	return {
		video: [{ rendition_id: SOURCE_RENDITION_ID, codec: "h264", width: 1_920, height: 1_080, fps_max: 60, bitrate_bps: 8_000_000, passthrough: true }],
		audio: [{ rendition_id: "audio", codec: "aac", bitrate_bps: 128_000, channels: 2, sample_rate: 48_000 }],
		gop_ms: 2_000,
	};
}

/** Whether a ladder is a source ladder (S52): its video rendition is copied, not encoded. */
export function isSourceLadder(ladder: TranscodeLadder | null | undefined): boolean {
	return ladder?.video.some((rendition) => rendition.passthrough === true) ?? false;
}

/**
 * CPU ladders (S75): the most a transcode node encodes on the CPU. Every encoded video rendition is H.264 at most
 * 1280x720 (either orientation) and 30 fps, and there are at most two.
 */
export const CPU_LADDER_MAX_LONG_SIDE = 1_280;
export const CPU_LADDER_MAX_SHORT_SIDE = 720;
export const CPU_LADDER_MAX_FPS = 30;
export const CPU_LADDER_MAX_VIDEO_RENDITIONS = 2;

/**
 * Whether a ladder is a CPU ladder (S75): it encodes video, and every encoded video rendition fits the CPU
 * limits above. Its transcode node encodes on the CPU (OpenH264), on any transcode Worker with CPU headroom, and
 * never holds an NVENC session, even on a Worker that has some (section 10).
 */
export function isCpuLadder(ladder: TranscodeLadder | null | undefined): boolean {
	const encoded = ladder?.video.filter((rendition) => rendition.passthrough !== true) ?? [];
	return encoded.length > 0 && encoded.length <= CPU_LADDER_MAX_VIDEO_RENDITIONS && encoded.every((rendition) =>
		rendition.codec === "h264" &&
		Math.max(rendition.width, rendition.height) <= CPU_LADDER_MAX_LONG_SIDE &&
		Math.min(rendition.width, rendition.height) <= CPU_LADDER_MAX_SHORT_SIDE &&
		rendition.fps_max <= CPU_LADDER_MAX_FPS);
}

/**
 * Whether a transcode node of this ladder needs a GPU encoder (NVENC): it encodes at least one video
 * rendition and is not a CPU ladder (S75). A source ladder, an audio-only ladder and a CPU ladder do not; Core
 * places their transcode node on any transcode Worker (section 10).
 */
export function ladderNeedsEncoder(ladder: TranscodeLadder | null | undefined): boolean {
	return (ladder?.video.some((rendition) => rendition.passthrough !== true) ?? false) && !isCpuLadder(ladder);
}

/**
 * The NVENC sessions a transcode node of this ladder holds (section 10): one per encoded video rendition when the
 * ladder needs an encoder, else 0. Core and orchestrators count capacity with it.
 */
export function ladderEncoderSessions(ladder: TranscodeLadder | null | undefined): number {
	if (!ladderNeedsEncoder(ladder)) return 0;
	return ladder!.video.filter((rendition) => rendition.passthrough !== true).length;
}

/**
 * EXT-X-TARGETDURATION in seconds, the same for every rendition and constant for the session (section 12):
 * ceil(1.5 x segment_ms) for an encoded ladder (the transcoder places keyframes at segment boundaries); for a
 * source ladder (S52, 12.3) ceil((segment_ms + 2 x gop_ms) / 1000), the longest segment the ingest's keyframe
 * bound allows.
 */
export function hlsTargetDurationS(ladder: TranscodeLadder | null | undefined, packaging: { segment_ms: number }): number {
	if (isSourceLadder(ladder)) return Math.ceil((packaging.segment_ms + 2 * ladder!.gop_ms) / 1_000);
	return Math.ceil((1.5 * packaging.segment_ms) / 1_000);
}

/**
 * The highest part index a segment can have (section 12): ceil(target duration ms / part_ms). HLS nodes
 * refuse a blocking request for a higher `_HLS_part` before holding it.
 */
export function hlsMaxPartIndex(ladder: TranscodeLadder | null | undefined, packaging: { segment_ms: number; part_ms: number }): number {
	return Math.ceil((hlsTargetDurationS(ladder, packaging) * 1_000) / packaging.part_ms);
}

/**
 * Renditions a transcode node encodes, for `beam.media.transcode.v1` rendition minutes (section 14):
 * every audio rendition and every video rendition except a passthrough one.
 */
export function encodedRenditionCount(ladder: TranscodeLadder | null | undefined): number {
	if (!ladder) return 0;
	return ladder.audio.length + ladder.video.filter((rendition) => rendition.passthrough !== true).length;
}

export const packagingSchema = z.object({
	segment_ms: int(1_000, 10_000),
	part_ms: int(100, 2_000),
	dvr_window_s: int(0, 43_200),
	recording: z.boolean(),
}).strict().superRefine((value, context) => {
	if (value.part_ms >= value.segment_ms) context.addIssue({ code: z.ZodIssueCode.custom, path: ["part_ms"], message: "part_ms must be below segment_ms" });
});

/** Media API broadcast channel id (S60, section 9.1): `mch_` and 26 `[0-9a-z]`. */
export const CHANNEL_ID_PATTERN = /^mch_[0-9a-z]{26}$/;

export const ingestSchema = z.object({
	protocols: z.array(z.enum(["whip", "rtmp", "rtmps", "srt"])).min(1).max(4).superRefine((protocols, context) => {
		protocols.forEach((protocol, index) => {
			if (protocols.indexOf(protocol) !== index) context.addIssue({ code: z.ZodIssueCode.custom, path: [index], message: "duplicate protocol" });
		});
	}),
	/**
	 * `channel` (S60, present only as true): a channel key. WHIP ingest nodes accept it only through an ingest grant,
	 * never as a Bearer value (`401 grant_required`); RTMP, RTMPS and SRT accept it as any key.
	 */
	stream_keys: z.array(z.object({ key_id: z.string().regex(/^msk_[0-9a-z]{26}$/), sha256: sha256Hex, channel: z.literal(true).optional() }).strict()).max(16).superRefine((keys, context) => {
		const seen = new Set<string>();
		keys.forEach((key, index) => {
			if (seen.has(key.key_id)) context.addIssue({ code: z.ZodIssueCode.custom, path: [index, "key_id"], message: "duplicate key_id" });
			seen.add(key.key_id);
		});
	}),
	/**
	 * The broadcast channel the session belongs to (S60, section 9.4); absent for a session without a channel.
	 * Ingest nodes accept it where they accept the session id (SRT `r=`) and map it to this session.
	 */
	channel_id: z.string().regex(CHANNEL_ID_PATTERN).optional(),
}).strict();

// ---- Usage evidence settings (section 6.1, S69) ----

/** Id of a Core sealing key (X25519), to which nodes seal token proofs (section 11.6). */
export const SEAL_KEY_ID_PATTERN = /^usk-[a-z0-9-]{1,48}$/;
/** Id of a receipt grant key (Ed25519), which signs the directory's receipt grants (section 11.7). */
export const RECEIPT_GRANT_KEY_ID_PATTERN = /^rgk-[a-z0-9-]{1,48}$/;
export const USAGE_SEAL_KEYS_MAX = 4;
export const USAGE_GRANT_KEYS_MAX = 4;
/** Transports where Core may enforce delivery receipts (section 11.7). */
export const RECEIPT_TRANSPORTS = ["whip", "whep", "hls"] as const;
export type ReceiptTransport = typeof RECEIPT_TRANSPORTS[number];

const uniqueBy = <T>(field: string, read: (item: T) => unknown) => (items: T[], context: z.RefinementCtx) => {
	const seen = new Set<unknown>();
	items.forEach((item, index) => {
		const value = read(item);
		if (seen.has(value)) context.addIssue({ code: z.ZodIssueCode.custom, path: field ? [index, field] : [index], message: "duplicate" });
		seen.add(value);
	});
};
/**
 * `usage` of a node's view (S69): Core's current sealing keys (the first seals new proofs), the keys that sign receipt
 * grants (none: receipts are off) and the transports where the node enforces receipts. Optional, in views only, and
 * only when the viewed node's Worker lists `usage_v2`.
 */
export const usageSettingsSchema = z.object({
	seal_keys: z.array(z.object({ key_id: z.string().regex(SEAL_KEY_ID_PATTERN), public_key: ed25519KeySchema }).strict()).min(1).max(USAGE_SEAL_KEYS_MAX)
		.superRefine(uniqueBy("key_id", (key) => key.key_id)),
	grant_keys: z.array(z.object({ kid: z.string().regex(RECEIPT_GRANT_KEY_ID_PATTERN), public_key: ed25519KeySchema }).strict()).max(USAGE_GRANT_KEYS_MAX)
		.superRefine(uniqueBy("kid", (key) => key.kid)),
	receipts: z.object({ enforce: z.array(z.enum(RECEIPT_TRANSPORTS)).max(RECEIPT_TRANSPORTS.length).superRefine(uniqueBy("", (transport) => transport)) }).strict(),
}).strict();
export type UsageSettings = z.infer<typeof usageSettingsSchema>;

/** The media-topology/v1 document. Cross-field rules report their first issue only, as Go does. */
export const mediaTopologySchema = z.object({
	schema_version: z.literal(TOPOLOGY_SCHEMA_VERSION),
	session_id: id,
	project_id: id.nullable(),
	room: z.object({ room_id: printable, channel_id: printable }).strict().nullable(),
	delivery_profile: z.enum(DELIVERY_PROFILES),
	epoch: int(1),
	revision: int(1),
	issued_at_ms: int(0),
	expires_at_ms: int(0),
	protection: protectionSchema,
	tokens: tokensSchema,
	nodes: z.array(nodeSchema).min(1).max(1_024),
	links: z.array(linkSchema).max(2_048),
	ladder: ladderSchema.nullable(),
	packaging: packagingSchema.nullable(),
	ingest: ingestSchema.nullable(),
	/** A per-node view (section 6.5): the node, its parent and its children only. */
	view: z.object({ node_id: nodeId }).strict().nullable(),
	/** Usage evidence settings of the viewed node (S69); absent from the full document and from views of older Workers. */
	usage: usageSettingsSchema.optional(),
}).strict().superRefine((topology, context) => {
	const fail = (path: (string | number)[], message: string) => {
		context.addIssue({ code: z.ZodIssueCode.custom, path, message });
	};
	if (topology.project_id === null && topology.room === null) return fail(["project_id"], "a topology names a project, a room or both");
	if (topology.expires_at_ms <= topology.issued_at_ms) return fail(["expires_at_ms"], "expires_at_ms must be after issued_at_ms");
	const roles = new Map<string, NodeRole>();
	const counts: Record<NodeRole, number> = { sfu: 0, relay: 0, ingest: 0, transcode: 0, package: 0, shield: 0, edge: 0, record: 0 };
	for (const [index, node] of topology.nodes.entries()) {
		if (roles.has(node.node_id)) return fail(["nodes", index, "node_id"], "duplicate node_id");
		roles.set(node.node_id, node.role);
		counts[node.role] += 1;
	}
	const parents = new Map<string, string>();
	const children = new Map<string, number>();
	for (const [index, link] of topology.links.entries()) {
		const parentRole = roles.get(link.parent);
		if (!parentRole) return fail(["links", index, "parent"], "unknown node");
		const childRole = roles.get(link.child);
		if (!childRole) return fail(["links", index, "child"], "unknown node");
		if (link.parent === link.child || !LINK_ROLES[parentRole].includes(childRole)) return fail(["links", index, "child"], "link not allowed between these roles");
		if (parents.has(link.child)) return fail(["links", index, "child"], "node has two parents");
		parents.set(link.child, link.parent);
		children.set(link.parent, (children.get(link.parent) ?? 0) + 1);
		if ((children.get(link.parent) ?? 0) > TOPOLOGY_MAX_CHILDREN) return fail(["links", index, "parent"], "a node has at most 256 children");
	}
	for (const [index, link] of topology.links.entries()) {
		const seen = new Set([link.child]);
		for (let current: string | undefined = link.parent; current !== undefined; current = parents.get(current)) {
			if (seen.has(current)) return fail(["links", index, "child"], "links form a cycle");
			seen.add(current);
		}
	}
	const view = topology.view?.node_id ?? null;
	if (view !== null) {
		if (!roles.has(view)) return fail(["view", "node_id"], "the viewed node is in the view");
		for (const [index, node] of topology.nodes.entries()) {
			if (node.node_id !== view && parents.get(view) !== node.node_id && parents.get(node.node_id) !== view) {
				return fail(["nodes", index, "node_id"], "a view holds the node, its parent and its children only");
			}
		}
		for (const [index, link] of topology.links.entries()) {
			if (link.parent !== view && link.child !== view) return fail(["links", index], "a view holds the links of the viewed node only");
		}
	}
	const full = view === null;
	if (full && topology.usage !== undefined) return fail(["usage"], "usage settings are for a node's view");
	const delivery = topology.delivery_profile;
	if (delivery === "interactive" && ((full && counts.sfu !== 1) || counts.sfu > 1 || counts.relay !== 0 || counts.ingest !== 0)) {
		return fail(["nodes"], "interactive: one sfu, no relay, no ingest");
	}
	if (delivery === "stage" && ((full && counts.sfu !== 1) || counts.sfu > 1 || counts.ingest !== 0)) return fail(["nodes"], "stage: one sfu, no ingest");
	if (delivery === "broadcast" && ((full && (counts.ingest !== 1 || counts.transcode < 1 || counts.package !== 1)) || counts.sfu !== 0 || counts.relay !== 0)) {
		return fail(["nodes"], "broadcast: one ingest, at least one transcode, one package, no sfu or relay");
	}
	if (delivery === "vod" && (counts.sfu + counts.relay + counts.ingest + counts.transcode > 0 || (full && counts.package !== 1))) {
		return fail(["nodes"], "vod: one package, shields and edges only");
	}
	if (counts.package > 1) return fail(["nodes"], "at most one package node");
	// The vod topology of an SFrame recording (S85) serves ciphertext objects as stored: no ladder, no packaging.
	const sframeVod = delivery === "vod" && topology.protection.mode === "e2ee";
	if (sframeVod && (topology.ladder !== null || topology.packaging !== null)) return fail(["ladder"], "an SFrame recording has no ladder or packaging");
	if (!sframeVod && (counts.transcode > 0 || counts.package > 0) && topology.ladder === null) return fail(["ladder"], "transcode and package nodes need a ladder");
	if (isSourceLadder(topology.ladder) && delivery !== "broadcast" && delivery !== "vod") return fail(["ladder"], "a source ladder is for broadcasts and their recordings");
	if (!sframeVod && counts.package > 0 && topology.packaging === null) return fail(["packaging"], "a package node needs packaging");
	if (counts.ingest > 0 && topology.ingest === null) return fail(["ingest"], "an ingest node needs ingest settings");
	if (topology.ladder && topology.packaging && topology.packaging.segment_ms % topology.ladder.gop_ms !== 0) {
		return fail(["packaging", "segment_ms"], "segment_ms must be a multiple of gop_ms");
	}
	if (topology.protection.mode === "e2ee" && !sframeVod && counts.ingest + counts.transcode + counts.package + counts.shield + counts.edge > 0) {
		return fail(["protection", "mode"], "e2ee sessions have no ingest, transcode, package, shield or edge node");
	}
	if (counts.record > 0 && (topology.protection.mode !== "e2ee" || (delivery !== "interactive" && delivery !== "stage"))) {
		return fail(["nodes"], "a record node is for e2ee interactive and stage sessions");
	}
	if (counts.record > 1) return fail(["nodes"], "at most one record node");
	if (topology.protection.mode === "protected" && full && counts.package === 0) return fail(["protection", "mode"], "protected needs a package node");
});
export type MediaTopology = z.infer<typeof mediaTopologySchema>;

/** Paths of the issues of a candidate topology (empty when valid), joined like the vectors. */
export function topologyIssuePaths(value: unknown): string[] {
	const parsed = mediaTopologySchema.safeParse(value);
	return parsed.success ? [] : parsed.error.issues.map((issue) => issue.path.join("."));
}
