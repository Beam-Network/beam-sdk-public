/**
 * JSON shapes frozen in docs/media-delivery.md beyond the token, topology and SFrame formats:
 * directory join, node runtime, topology updates, capacity and usage reports, segment
 * manifests, QoE beacons, key documents, certificate exchange, the SFU event channel, the
 * Media API resources and webhook events. Go mirrors: go/mediacontracts/wire.go, signed.go.
 */
import { z } from "zod";

import { decodeB64url, utf8 } from "./encoding.js";
import { BROAD_REGIONS, PARTICIPANT_KINDS, TOKEN_ROLES, TRACK_SOURCES, type ParticipantKind } from "./token.js";
import { validHostname } from "./signed.js";
import {
	CHANNEL_ID_PATTERN,
	DELIVERY_PROFILES,
	NODE_ROLES,
	ROLE_CAPABILITIES,
	SOURCE_LADDER_KEYWORD,
	ed25519KeySchema,
	x25519KeySchema,
	endpointSchema,
	ladderSchema,
	mediaTopologySchema,
	protectionSchema,
	sourceLadder,
	type TranscodeLadder,
} from "./topology.js";

const int = (min = 0, max = Number.MAX_SAFE_INTEGER) => z.number().int().min(min).max(max);
const nonEmpty = z.string().min(1).max(256);
const printable = z.string().regex(/^[\x21-\x7e]{1,256}$/);
const iso = z.string().datetime({ offset: true });
const region = z.enum(BROAD_REGIONS);
const hex32 = z.string().regex(/^[0-9a-f]{32}$/);
const httpsUrl = z.string().url().refine((value) => value.startsWith("https://"), "https URL");

export const JOIN_SCHEMA = "media-join/v1";
export const NODE_RUNTIME_SCHEMA = "media-node-runtime/v1";
export const CAPACITY_SCHEMA = "media-capacity/v1";
export const QOE_SCHEMA = "beam-media-qoe/v1";
export const KEYS_SCHEMA = "beam-media-keys/v1";
export const EDGE_CERT_SCHEMA = "media-edge-cert/v1";
export const EVENTS_CHANNEL_LABEL = "beam.events.v1";
/** Largest beam.events.v1 message (section 8.4). */
export const EVENT_MESSAGE_MAX_BYTES = 262_144;
/** Participants and tracks per welcome or snapshot message; larger snapshots continue in snapshot messages. */
export const EVENT_SNAPSHOT_MAX_PARTICIPANTS = 100;
export const EVENT_SNAPSHOT_MAX_TRACKS = 200;
export const TRACK_SOURCES_HEADER = "Beam-Track-Sources";
export const HLS_TOKEN_QUERY_PARAMETER = "token";
/**
 * Receive slots every participant may hold on its WHEP connection, audio and video together (initial offer and
 * renegotiations, section 8.5); a child relay's service-token connection may hold more (8.7). S63 does not change the
 * SFU: a bot that must hear every voice asks for this many audio slots (D-B4); more audio publishers than this need a
 * mixed program, which is not specified here.
 */
export const WHEP_RECEIVE_SLOTS_MAX = 32;

/**
 * Opus format parameters (section 8.5, S64). Publishers send OPUS_FMTP_VOICE for voice sources (`microphone`,
 * `screen_audio`, `custom`); nodes answer a voice section with the publisher's own parameters, as before S64. Nodes
 * answer a `music` section with OPUS_FMTP_MUSIC (stereo, no DTX) whatever the offer says. WHEP audio receive slots are
 * negotiated with OPUS_FMTP_WHEP_SLOT on both sides (the receiver accepts stereo; it sends nothing, so no
 * `sprop-stereo`), so any slot can carry a music track. Vectors: `opus_fmtp` in media-wire-v1.json.
 */
export const OPUS_FMTP_VOICE = "minptime=10;useinbandfec=1;usedtx=1";
export const OPUS_FMTP_MUSIC = "minptime=10;useinbandfec=1;stereo=1;sprop-stereo=1";
export const OPUS_FMTP_WHEP_SLOT = "minptime=10;useinbandfec=1;stereo=1";
/** The Opus fmtp a publisher sends for an audio section carrying `source`; the node answers `music` with it (S64). */
export function opusFmtpFor(source: string): string {
	return source === "music" ? OPUS_FMTP_MUSIC : OPUS_FMTP_VOICE;
}

/**
 * Participant activities (S65), shown by apps as a consent badge: set with the event-channel command `set_activities`
 * (the new set replaces the old one, at most PARTICIPANT_ACTIVITIES_MAX unique values) and carried by the participant
 * object, `participant_updated` and the webhook `participant.updated`.
 */
export const PARTICIPANT_ACTIVITIES = ["recording", "transcribing", "translating", "assisting"] as const;
export type ParticipantActivity = typeof PARTICIPANT_ACTIVITIES[number];
export const PARTICIPANT_ACTIVITIES_MAX = 4;
/** Activities only a `bot` participant may set; a human asking for one gets `error` `forbidden` (S65). */
export const BOT_ONLY_ACTIVITIES: readonly ParticipantActivity[] = ["recording", "transcribing"];
/** A participant's `set_activities` within this delay of its last accepted one is answered `rate_limited` (S65). */
export const SET_ACTIVITIES_MIN_INTERVAL_MS = 1_000;

/**
 * The origin sfu's decision on a `set_activities` command from the list and the sender's kind (S65): `invalid_command`
 * for a list that is not 0 to 4 unique known activities, `forbidden` when a participant whose kind is not `bot`
 * (absent = `human`) asks for `recording` or `transcribing`, otherwise null. The node checks before it (a relay answers
 * every command `forbidden`, naming itself) and after it (`rate_limited` within SET_ACTIVITIES_MIN_INTERVAL_MS of the
 * last accepted command); a refused command leaves the set unchanged, an accepted one replaces it.
 */
export function setActivitiesError(kind: ParticipantKind | undefined, activities: readonly string[]): "invalid_command" | "forbidden" | null {
	if (activities.length > PARTICIPANT_ACTIVITIES_MAX || new Set(activities).size !== activities.length ||
		activities.some((activity) => !(PARTICIPANT_ACTIVITIES as readonly string[]).includes(activity))) return "invalid_command";
	if ((kind ?? "human") !== "bot" && activities.some((activity) => (BOT_ONLY_ACTIVITIES as readonly string[]).includes(activity))) return "forbidden";
	return null;
}

/** `400 unknown_field`: a request named a key its route does not define (section 9.2); `field` names the first one. */
export const UNKNOWN_FIELD_ERROR = "unknown_field";
/** Longest `field` an unknown_field error echoes; longer keys are cut to this many characters. */
export const UNKNOWN_FIELD_MAX_LENGTH = 128;

/**
 * Error body of every media HTTP route. `insufficient_credits` (402, Media API) also carries
 * `credits_required` and `credits_available` (section 9.2); `unknown_field` (400) carries `field`,
 * the first request key the route does not define; no other code carries them. A temporary refusal
 * (`503 price_book_unavailable`, `503 topology_pending`, `429`) carries `retry_after_ms`, and the
 * HTTP response a `Retry-After` header with the same delay in whole seconds (rounded up).
 */
export const mediaApiErrorSchema = z.object({
	error: z.string().regex(/^[a-z][a-z0-9_]{0,63}$/),
	detail: z.string().max(1024).nullable(),
	retry_after_ms: int().optional(),
	credits_required: z.number().nonnegative().optional(),
	credits_available: z.number().nonnegative().optional(),
	field: z.string().min(1).max(UNKNOWN_FIELD_MAX_LENGTH).optional(),
}).strict().superRefine((body, context) => {
	const credits = body.credits_required !== undefined || body.credits_available !== undefined;
	if (credits && (body.error !== "insufficient_credits" || body.credits_required === undefined || body.credits_available === undefined)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["credits_required"], message: "insufficient_credits carries credits_required and credits_available, together" });
	}
	if ((body.error === UNKNOWN_FIELD_ERROR) !== (body.field !== undefined)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["field"], message: "unknown_field carries field, and no other code does" });
	}
});

/**
 * The `field` of an unknown_field error for a request key: the key, cut to UNKNOWN_FIELD_MAX_LENGTH
 * UTF-16 units at a code point boundary; an empty key is reported as `""`.
 */
export function unknownFieldName(key: string): string {
	let out = "";
	for (const point of key) {
		if (out.length + point.length > UNKNOWN_FIELD_MAX_LENGTH) break;
		out += point;
	}
	return out || "\"\"";
}

/** `Retry-After` header value (whole seconds, at least 1) of a refusal carrying `retry_after_ms`. */
export function retryAfterSeconds(retryAfterMs: number): string {
	return String(Math.max(1, Math.ceil(retryAfterMs / 1000)));
}

/** Directory error codes besides the token_* codes (section 8.3). */
export const JOIN_ERROR_CODES = ["invalid_request", "unknown_field", "session_not_found", "session_ended", "topology_pending", "no_capacity", "rate_limited",
	"e2ee_members_only", "protected_unsupported"] as const;
/** Error codes of node HTTP routes (WHIP, WHEP, ICE, HLS, pull), section 8.5. */
export const NODE_HTTP_ERROR_CODES = ["invalid_request", "session_full", "codec_not_allowed", "topology_expired", "not_found",
	"resource_gone", "rate_limited", "draining", "grant_invalid", "grant_used", "grant_required",
	"receipt_invalid", "receipt_connection", "receipt_unbound", "receipt_missing", "receipt_mismatch"] as const;

// ---- Directory: POST /v1/media/join ----

/** Client platforms (section 8.1). */
export const CLIENT_PLATFORMS = ["browser", "ios", "android", "server-go", "server-python", "server-node", "cli", "agent"] as const;
/** `beam-<sdk>/<semver>`: web, ios, android, go, python, node, cli, agent. */
export const CLIENT_SDK_PATTERN = /^beam-(web|ios|android|go|python|node|cli|agent)\/(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]{1,32})?$/;
export const joinClientSchema = z.object({
	sdk: z.string().regex(CLIENT_SDK_PATTERN),
	platform: z.enum(CLIENT_PLATFORMS),
}).strict();

export const joinRequestSchema = z.object({
	schema_version: z.literal(JOIN_SCHEMA),
	/** `record` (S85): the objects of an SFrame recording (9.14); `auto` picks it for one. */
	transport: z.enum(["rtc", "hls", "record", "auto"]),
	rtt_hints: z.array(z.object({ region, rtt_ms: int(0, 60_000) }).strict()).max(16).optional(),
	exclude_node_ids: z.array(z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/)).max(32).optional(),
	/** The `topology_epoch` of the join response the excluded nodes failed in (S56): ignored once the session's epoch is past it. */
	exclude_epoch: int(1).optional(),
	client: joinClientSchema.optional(),
	/**
	 * The client's Ed25519 receipt public key (S68): the directory binds it to the admission and answers `receipts`.
	 * A directory before S68 refuses it `400 unknown_field` (field `receipt_key`): the client joins again without it.
	 */
	receipt_key: ed25519KeySchema.optional(),
}).strict();

/** Query parameter of the WHIP and WHEP POST and of the multivariant playlist carrying the receipt grant (S68). */
export const RECEIPT_GRANT_QUERY_PARAMETER = "receipt_grant";
/** Header of a WHIP or WHEP 201 answer: the connection id to sign receipts for; absent when the node bound no grant (S68). */
export const RECEIPT_CONNECTION_HEADER = "Beam-Receipt-Connection";
export const RECEIPT_GRANT_MAX_LENGTH = 1_024;
export const RECEIPT_MAX_LENGTH = 640;
const receiptGrant = z.string().max(RECEIPT_GRANT_MAX_LENGTH).regex(/^brg1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$/);
const receiptText = z.string().max(RECEIPT_MAX_LENGTH).regex(/^bmr1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$/);
/** Connection id of a receipt-bound connection (section 11.4): `c_` and at least 96 random bits. */
export const USAGE_CONNECTION_ID_PATTERN = /^c_[A-Za-z0-9_-]{16,40}$/;
/** `POST <WHIP or WHEP resource>/receipt` (section 8.5). */
export const receiptPostSchema = z.object({ receipt: receiptText }).strict();
/** `POST /v1/hls/<session_id>/receipt` (section 12.4): `receipt` null asks for the current connection only. */
export const hlsReceiptPostSchema = z.object({ grant: receiptGrant, receipt: receiptText.nullable() }).strict();
export const hlsReceiptAnswerSchema = z.object({
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	connection_id: z.string().regex(USAGE_CONNECTION_ID_PATTERN),
	/** Sequence of the last receipt the node accepted for the connection; 0: none. */
	sequence: int(),
}).strict();

export const joinEndpointSchema = z.object({
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	role: z.enum(NODE_ROLES),
	region,
	url: httpsUrl,
	rank: int(1, 32),
}).strict();

export const iceServerSchema = z.object({
	urls: z.array(z.string().regex(/^(stun|stuns|turn|turns):/)).min(1).max(8),
	username: z.string().max(512).nullable(),
	credential: z.string().max(512).nullable(),
}).strict();

/** Packager generations of one recording (section 9.5): Core starts a new recording after the 64th. */
export const RECORDING_MAX_GENERATIONS = 64;
/** manifest_keys entries of a join response: one per generation of a recording. */
export const MANIFEST_KEYS_MAX = RECORDING_MAX_GENERATIONS;
export const manifestKeySchema = z.object({
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	public_key: ed25519KeySchema,
	/** Recordings only: the packager generation whose pages (under g<generation>/) this key signed. */
	generation: int(1, RECORDING_MAX_GENERATIONS).optional(),
}).strict();

/** `recording_key_id` (S85): the first 16 hex digits of SHA-256 of the recording key's 32 bytes (9.14). */
export const RECORDING_KEY_ID_PATTERN = /^[0-9a-f]{16}$/;
const recordingKeyId = z.string().regex(RECORDING_KEY_ID_PATTERN);
/** Epochs of one SFrame recording whose sealed keys Core keeps (S85, 9.14). */
export const SEALED_KEYS_MAX_EPOCHS = 4_096;
/** Sealed keys Core keeps per epoch of an SFrame recording, the first from distinct identities (S85, 9.14). */
export const SEALED_KEYS_PER_EPOCH = 4;
const b64url32 = z.string().regex(/^[A-Za-z0-9_-]{43}$/).refine((value) => decodeB64url(value)?.length === 32, "32 bytes, B64URL");
/** One sealed key of an SFrame recording (9.14): HPKE `enc` and `ciphertext` (16-byte base key and 16-byte tag), B64URL. */
export const sealedKeySchema = z.object({
	epoch: int(),
	enc: b64url32,
	ciphertext: b64url32,
}).strict();
export type SealedKey = z.infer<typeof sealedKeySchema>;

export const joinResponseSchema = z.object({
	schema_version: z.literal(JOIN_SCHEMA),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	project_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/).nullable(),
	delivery_profile: z.enum(DELIVERY_PROFILES),
	role: z.enum(TOKEN_ROLES),
	identity: z.string().regex(/^[\x21-\x7e]{1,128}$/),
	topology_epoch: int(1),
	expires_at_ms: int(),
	protection: protectionSchema,
	rtc: z.object({
		publish: z.array(joinEndpointSchema).max(8),
		subscribe: z.array(joinEndpointSchema).max(8),
		ice_servers: z.array(iceServerSchema).max(8),
	}).strict().nullable(),
	hls: z.object({
		edges: z.array(joinEndpointSchema).max(8),
		/**
		 * Manifests carry this session_id (a recording: its live session) and node_id (the packager).
		 * A recording lists one entry per packager generation that wrote it, with `generation`, in
		 * generation order (section 9.5); a live session one entry without `generation`.
		 */
		manifest_keys: z.array(manifestKeySchema).max(MANIFEST_KEYS_MAX),
		content_key_url: httpsUrl.nullable(),
	}).strict().nullable(),
	beacon: z.object({ url: httpsUrl, interval_ms: int(1_000, 600_000) }).strict(),
	/** Answer to `receipt_key` (S68): the grant to give to nodes and how often to sign; absent when the directory issues none. */
	receipts: z.object({ grant: receiptGrant, interval_ms: int(5_000, 60_000) }).strict().optional(),
	/**
	 * S85: the recording key of a recorded `e2ee` session, for a `publish` or `admin` token. Its SDK seals every key epoch
	 * it installs to it and posts the result (9.14). Absent otherwise.
	 */
	recording_key: z.object({ public_key: x25519KeySchema, recording_key_id: recordingKeyId, url: httpsUrl }).strict().optional(),
	/**
	 * S85: the join of an SFrame recording (`transport` `record`, 9.14): edges serving `/v1/rec/<recording_id>/`, the
	 * record node key of each generation (`generation` set, increasing), the generation count, and every sealed key.
	 */
	record: z.object({
		edges: z.array(joinEndpointSchema).max(8),
		manifest_keys: z.array(manifestKeySchema).max(MANIFEST_KEYS_MAX),
		generations: int(1, RECORDING_MAX_GENERATIONS),
		recording_key_id: recordingKeyId,
		sealed_keys: z.array(sealedKeySchema).max(SEALED_KEYS_MAX_EPOCHS * SEALED_KEYS_PER_EPOCH),
	}).strict().optional(),
}).strict().superRefine((join, context) => {
	if (join.record !== undefined) {
		if (join.delivery_profile !== "vod" || join.rtc !== null || join.hls !== null) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["record"], message: "record is the only transport of an SFrame recording's join" });
		}
		join.record.manifest_keys.forEach((key, index, keys) => {
			if (key.generation === undefined || key.generation > join.record!.generations) {
				context.addIssue({ code: z.ZodIssueCode.custom, path: ["record", "manifest_keys", index, "generation"], message: "a recording names each key's generation" });
			} else if (index > 0 && keys[index - 1]!.generation !== undefined && key.generation <= keys[index - 1]!.generation!) {
				context.addIssue({ code: z.ZodIssueCode.custom, path: ["record", "manifest_keys", index, "generation"], message: "generations are unique and in increasing order" });
			}
		});
	}
	if (join.recording_key !== undefined && (join.delivery_profile === "vod" || join.role === "subscribe")) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["recording_key"], message: "recording_key is for publishers of a live session" });
	}
	if (!join.hls) return;
	const keys = join.hls.manifest_keys;
	if (join.delivery_profile !== "vod") {
		// A live session has one packager: at most one entry, without generation.
		if (keys.length > 1) context.addIssue({ code: z.ZodIssueCode.custom, path: ["hls", "manifest_keys"], message: "a live join lists one manifest key" });
		keys.forEach((key, index) => {
			if (key.generation !== undefined) context.addIssue({ code: z.ZodIssueCode.custom, path: ["hls", "manifest_keys", index, "generation"], message: "generation is for recordings" });
		});
		return;
	}
	keys.forEach((key, index) => {
		if (key.generation === undefined) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["hls", "manifest_keys", index, "generation"], message: "a recording names each key's generation" });
		} else if (index > 0 && keys[index - 1]!.generation !== undefined && key.generation <= keys[index - 1]!.generation!) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["hls", "manifest_keys", index, "generation"], message: "generations are unique and in increasing order" });
		}
	});
});
export type JoinResponse = z.infer<typeof joinResponseSchema>;

// ---- Node runtime and topology updates (section 6.4, 6.5) ----

export const nodeRuntimeSchema = z.object({
	schema_version: z.literal(NODE_RUNTIME_SCHEMA),
	capability: z.enum(Object.values(ROLE_CAPABILITIES) as [string, ...string[]]),
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	worker_id: printable,
	node_key: ed25519KeySchema,
	endpoints: z.array(endpointSchema).max(8),
	hostname: z.string().refine(validHostname, "invalid format").nullable(),
	tls_certificate_sha256: z.string().regex(/^[0-9a-f]{64}$/).nullable(),
	expires_at: iso,
	/**
	 * The (epoch, revision) of the topology view the node enforces now (section 6.5): Core counts a stream key, a
	 * revoked key or a deny entry as applied by the node once it reports this revision (section 9.4). Absent from
	 * older Workers.
	 */
	topology: z.object({ epoch: int(1), revision: int(1) }).strict().optional(),
}).strict();
export type NodeRuntime = z.infer<typeof nodeRuntimeSchema>;

export const nodeLoadSchema = z.object({
	publishers: int(),
	subscribers: int(),
	ingress_bps: int(),
	egress_bps: int(),
	cpu_ratio: z.number().min(0).max(1),
}).strict();

export const MEDIA_TOPOLOGY_UPDATE_TYPE = "media_topology_update";
export const mediaTopologyUpdateSchema = z.object({
	type: z.literal(MEDIA_TOPOLOGY_UPDATE_TYPE),
	schema_version: z.literal("room-workload/v1"),
	kind: z.literal("room.media"),
	workload_id: nonEmpty,
	unit_id: nonEmpty,
	epoch: int(1),
	attempt: int(1),
	/** Always the receiving node's view (section 6.5). */
	topology: mediaTopologySchema.refine((topology) => topology.view !== null, "a topology update carries the node's view"),
	sent_at: iso,
}).strict();

// ---- Capacity reports (section 10) ----

const bandwidthSchema = z.object({ declared_mbps: int(), measured_mbps: int().nullable(), measured_at_ms: int().nullable() }).strict();
/** Most served certificates one Worker reports (its edge host and the ingest hosts it holds, section 13). */
export const SERVED_CERTIFICATES_MAX = 64;
export const workerCapacitySchema = z.object({
	worker_id: printable,
	roles: z.array(z.enum(["media.sfu", "media.relay", "media.ingest", "media.transcode", "media.package", "media.shield", "media.edge"])).max(7),
	region_claim: region.nullable(),
	public_ipv4: z.string().ip({ version: "v4" }).nullable(),
	public_ipv6: z.string().ip({ version: "v6" }).nullable(),
	udp_port_range: z.object({ min: int(1, 65_535), max: int(1, 65_535) }).strict().nullable(),
	ports: z.object({ https: int(1, 65_535), rtmp: int(1, 65_535).nullable(), rtmps: int(1, 65_535).nullable(), srt: int(1, 65_535).nullable() }).strict(),
	egress: bandwidthSchema,
	ingress: bandwidthSchema,
	gpu: z.object({ vendor: z.string().max(64), model: z.string().max(128), encoder: z.enum(["nvenc"]), max_encoder_sessions: int() }).strict().nullable(),
	cache: z.object({ disk_bytes: int(), memory_bytes: int() }).strict().nullable(),
	load: z.object({
		cpu_ratio: z.number().min(0).max(1),
		egress_mbps: int(),
		ingress_mbps: int(),
		sessions: int(),
		subscribers: int(),
		encoder_sessions: int(),
		cache_used_bytes: int(),
	}).strict(),
	edge_hostname: z.string().nullable(),
	/**
	 * The certificates the Worker serves now, one per host name it holds (section 13): `sha256` is the lowercase hex
	 * SHA-256 of the leaf certificate (DER). Core counts a host ready only when this is a valid certificate it issued
	 * for the host's current assignment. Absent from older Workers (then not checked).
	 */
	certificates: z.array(z.object({ hostname: z.string().refine(validHostname, "invalid format"), sha256: z.string().regex(/^[0-9a-f]{64}$/) })
		.strict()).max(SERVED_CERTIFICATES_MAX).optional(),
	/**
	 * Contract features the Worker supports beyond its roles (section 10), unique, at most 16; readers ignore values
	 * they do not know. `channel_ingest` (S60): ingest grants, channel keys and `ingest.channel_id`; Core places the
	 * ingest of a channel session only on a Worker that lists it. Absent: none.
	 */
	features: z.array(z.string().regex(/^[a-z0-9_.]{1,64}$/)).max(16).superRefine((features, context) => {
		features.forEach((feature, index) => {
			if (features.indexOf(feature) !== index) context.addIssue({ code: z.ZodIssueCode.custom, path: [index], message: "duplicate feature" });
		});
	}).optional(),
}).strict();
/** Worker feature of S60 (section 10): the Worker's ingest serves channel sessions. */
export const WORKER_FEATURE_CHANNEL_INGEST = "channel_ingest";
/**
 * Worker feature of S63-S65 (section 10, 17.4): its nodes accept the token claim `kind` and the source `music`, serve
 * `set_activities` and carry participant `kind` and `activities`. With BEAM_MEDIA_BOTS_ENABLED Core places sfu, relay
 * and transcode nodes only on Workers listing it.
 */
export const WORKER_FEATURE_MEDIA_BOTS = "media_bots";
/**
 * Worker feature of S66-S69 (sections 10, 17.5): its nodes report `beam-media-usage/v2` with proofs and accept `usage`
 * in their views. A Worker lists it only while Core's capacity ack announces it.
 */
export const WORKER_FEATURE_USAGE_V2 = "usage_v2";
/** Worker feature of S68: its nodes bind receipt grants and take delivery receipts; listed as `usage_v2` is, and only with it. */
export const WORKER_FEATURE_MEDIA_RECEIPTS = "media_receipts";
/**
 * Worker feature of S74 (sections 9.9, 10): its nodes announce each process with the session event `node_started`. Core
 * announces it in its capacity ack, the orchestrator forwards it only when it carries the event, and a Worker sends the
 * event and lists the feature only while its last ack announces it, as for `usage_v2`.
 */
export const WORKER_FEATURE_NODE_INCARNATION = "node_incarnation";
/**
 * Worker feature of S85 (sections 9.14, 10): the Worker runs `record-sframe-v1` on its `media.package` role, and its
 * `vod` packages, shields and edges serve SFrame recordings under `/v1/rec/`. Core places `record` nodes only on Workers
 * listing it, and an SFrame recording's `vod` nodes too.
 */
export const WORKER_FEATURE_MEDIA_RECORD = "media_record";
export const MEDIA_CAPACITY_REPORT_TYPE = "media_capacity_report";
export const mediaCapacityReportSchema = z.object({
	type: z.literal(MEDIA_CAPACITY_REPORT_TYPE),
	schema_version: z.literal(CAPACITY_SCHEMA),
	orchestrator_hotkey: printable,
	reported_at_ms: int(),
	workers: z.array(workerCapacitySchema).max(4_096),
}).strict();

// ---- Acknowledgements of orchestrator -> Runtime media messages (section 16) ----

/**
 * Refusal reasons the orchestrator treats as temporary (keep the message, send it again with
 * backoff): Core answers `retry_later` for every temporary failure of its own; `media_*_unavailable` are
 * the Runtime dispatcher's `{type: "error", reason}` replies while a media handler is not wired, and
 * `event_failed` a session event Core could not apply (deduplication makes a resend safe).
 */
export const MEDIA_ACK_RETRYABLE_REASONS = ["retry_later", "media_control_unavailable", "media_metering_unavailable",
	"media_usage_reports_unavailable", "event_failed"] as const;
const ackReason = z.string().regex(/^[a-z][a-z0-9_]{0,63}$/);
const ackShape = <T extends string>(type: T) => ({
	type: z.literal(type),
	/** true: stored (or already stored: `duplicate`); false: refused with `reason`. */
	accepted: z.boolean(),
	duplicate: z.boolean().optional(),
	reason: ackReason.optional(),
});
const refineAck = (ack: { accepted: boolean; duplicate?: boolean | undefined; reason?: string | undefined }, context: z.RefinementCtx) => {
	if (!ack.accepted && ack.reason === undefined) context.addIssue({ code: z.ZodIssueCode.custom, path: ["reason"], message: "a refusal names its reason" });
	if (ack.accepted && ack.reason !== undefined) context.addIssue({ code: z.ZodIssueCode.custom, path: ["reason"], message: "an accepted message has no reason" });
	if (!ack.accepted && ack.duplicate) context.addIssue({ code: z.ZodIssueCode.custom, path: ["duplicate"], message: "a duplicate is accepted" });
};
/** Lowercase domain of two or more labels (BEAM_MEDIA_EDGE_DOMAIN). */
export const edgeDomainSchema = z.string().refine((value) => validHostname(value) && value.includes("."), "a lowercase domain of two or more labels");
export const MEDIA_CAPACITY_REPORT_ACK_TYPE = "media_capacity_report_ack";
/** Most host names one capacity ack asks a fresh certificate for (section 13). */
export const CERTIFICATES_REQUIRED_MAX = 64;
/** Reasons of a refused `media_cert_result` (section 13). */
export const CERT_REFUSAL_REASONS = ["hostname_not_assigned", "csr_invalid", "worker_evicted", "ca_unavailable", "rate_limited", "busy"] as const;
/**
 * `media_capacity_report_ack`: an accepted ack carries Core's edge domain (D-C3), from which each
 * Worker derives its edge host `<label>.edge.<edge_domain>`; absent when Core has none configured.
 */
export const mediaCapacityReportAckSchema = z.object({
	...ackShape(MEDIA_CAPACITY_REPORT_ACK_TYPE),
	/** Workers of the report Core stored. */
	workers: int().optional(),
	edge_domain: edgeDomainSchema.optional(),
	/**
	 * Host names held by Workers of this report for which Core has no valid certificate issued since the host was
	 * assigned (section 13: a returning evicted Worker, a host that changed Worker) and no request in the last
	 * 10 minutes. The Worker holding one sends a new CSR with a new key even when its stored certificate looks
	 * valid. Absent when there is none.
	 */
	certificates_required: z.array(z.string().refine(validHostname, "invalid format")).min(1).max(CERTIFICATES_REQUIRED_MAX).optional(),
	/**
	 * Features Core announces (S69): `usage_v2`, `media_receipts`, `node_incarnation` (S74). Readers ignore values they do
	 * not know; an orchestrator forwards only those it carries itself, so an announcement a Worker gets holds end to end.
	 */
	features: z.array(z.string().regex(/^[a-z0-9_.]{1,64}$/)).min(1).max(16).superRefine((features, context) => {
		features.forEach((feature, index) => {
			if (features.indexOf(feature) !== index) context.addIssue({ code: z.ZodIssueCode.custom, path: [index], message: "duplicate feature" });
		});
	}).optional(),
}).strict().superRefine(refineAck);
export const mediaUsageReportAckSchema = z.object(ackShape("media_usage_report_ack")).strict().superRefine(refineAck);
export const mediaSessionEventAckSchema = z.object(ackShape("media_session_event_ack")).strict().superRefine(refineAck);
export const mediaCertRequestAckSchema = z.object({
	...ackShape("media_cert_request_ack"),
	/** The service answering with media_cert_result later. */
	handled_by: z.string().max(64).optional(),
}).strict().superRefine(refineAck);

// ---- Fresh node offers (sections 6.4, 16) ----

export const MEDIA_NODE_OFFER_REQUEST_TYPE = "media_node_offer_request";
/** Why the orchestrator asks for a fresh offer instead of replaying the one it holds. */
export const MEDIA_NODE_OFFER_REQUEST_REASONS = ["worker_reconnected", "worker_restarted", "orchestrator_restarted", "redelivery"] as const;
/**
 * `media_node_offer_request` (orchestrator -> Runtime, section 6.4): before it delivers a node
 * workload attempt to a Worker again (a Worker that reconnected or restarted, an orchestrator that
 * restarted, any re-delivery of an attempt it already delivered once), the orchestrator asks Core
 * for a fresh offer of that same attempt instead of replaying the offer it holds: a fresh offer
 * carries a new `media_sequence_floor` (above every msn published earlier for the node), a fresh
 * service token, the current topology view and a fresh bucket grant. Answered by
 * `media_node_offer_request_ack`.
 */
export const mediaNodeOfferRequestSchema = z.object({
	type: z.literal(MEDIA_NODE_OFFER_REQUEST_TYPE),
	schema_version: z.literal("room-workload/v1"),
	kind: z.literal("room.media"),
	workload_id: nonEmpty,
	unit_id: nonEmpty,
	epoch: int(1),
	attempt: int(1),
	/** The Worker the attempt is delivered to (null when the orchestrator has not chosen it yet). */
	worker_id: printable.nullable(),
	reason: z.enum(MEDIA_NODE_OFFER_REQUEST_REASONS),
	requested_at: iso,
}).strict();
export type MediaNodeOfferRequest = z.infer<typeof mediaNodeOfferRequestSchema>;
/** Final refusals of a media_node_offer_request (`retry_later` is the temporary one). */
export const MEDIA_NODE_OFFER_REFUSALS = ["invalid_payload", "unknown_workload", "workload_ended", "workload_retired", "stale_attempt",
	"orchestrator_binding_mismatch"] as const;
export const MEDIA_NODE_OFFER_REQUEST_ACK_TYPE = "media_node_offer_request_ack";
/**
 * `media_node_offer_request_ack`: accepted, with `offer` = the complete `room_workload_offer` of the
 * same `workload_id`, `unit_id`, `epoch` and `attempt` (validated as any offer: transfer-runtime
 * `roomWorkloadOfferSchema`, vectors `room-media`), which replaces the one the orchestrator holds; or
 * refused with `reason` (`retry_later`: ask again with backoff; `workload_ended`, `workload_retired`,
 * `stale_attempt`, `unknown_workload`: drop the attempt and do not deliver it).
 */
export const mediaNodeOfferRequestAckSchema = z.object({
	...ackShape(MEDIA_NODE_OFFER_REQUEST_ACK_TYPE),
	offer: z.object({
		type: z.literal("room_workload_offer"),
		kind: z.literal("room.media"),
		workload_id: nonEmpty,
		unit_id: nonEmpty,
		epoch: int(1),
		attempt: int(1),
		details: z.record(z.unknown()),
	}).passthrough().optional(),
}).strict().superRefine((ack, context) => {
	refineAck(ack, context);
	if (ack.accepted !== (ack.offer !== undefined)) context.addIssue({ code: z.ZodIssueCode.custom, path: ["offer"], message: "an accepted request carries the offer, a refusal none" });
	if (ack.duplicate !== undefined) context.addIssue({ code: z.ZodIssueCode.custom, path: ["duplicate"], message: "an offer request is never a duplicate" });
});
/** The `<type>_ack` reply of each orchestrator -> Runtime media message. */
export const mediaControlAckSchemas = {
	media_capacity_report: mediaCapacityReportAckSchema,
	media_usage_report: mediaUsageReportAckSchema,
	media_session_event: mediaSessionEventAckSchema,
	media_cert_request: mediaCertRequestAckSchema,
	media_node_offer_request: mediaNodeOfferRequestAckSchema,
} as const;

// ---- Signed payloads (section 11) ----

export const signedEnvelopeSchema = z.object({
	schema: z.enum(["beam-media-usage/v1", "beam-segment-manifest/v1", "beam-media-record-index/v1"]),
	payload: z.string().regex(/^[A-Za-z0-9_-]+$/),
	signature: z.string().regex(/^[A-Za-z0-9_-]{86}$/),
}).strict();

export const usageConnectionSchema = z.object({
	connection_id: printable,
	token_nonce: z.string().regex(/^[A-Za-z0-9_-]{16,64}$/).nullable(),
	identity: z.string().regex(/^[\x21-\x7e]{1,128}$/).nullable(),
	direction: z.enum(["ingress", "egress"]),
	transport: z.enum(["whip", "whep", "hls", "rtmp", "rtmps", "srt", "child", "upstream"]),
	bytes: int(),
	media_ms: int(),
	layers_ms: z.object({ high: int(), medium: int(), low: int(), audio_only: int() }).strict().nullable(),
	loss_ppm: int(0, 1_000_000).nullable(),
	rtt_ms: int().nullable(),
}).strict();
export const usageReportSchema = z.object({
	schema_version: z.literal("beam-media-usage/v1"),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	worker_id: printable,
	role: z.enum(NODE_ROLES),
	topology_epoch: int(1),
	sequence: int(1),
	period_start_ms: int(),
	period_end_ms: int(),
	connections: z.array(usageConnectionSchema).max(10_000),
	totals: z.object({ ingress_bytes: int(), egress_bytes: int(), connection_ms: int() }).strict(),
}).strict();
export type UsageReport = z.infer<typeof usageReportSchema>;
export const MEDIA_USAGE_REPORT_TYPE = "media_usage_report";
export const mediaUsageReportMessageSchema = z.object({
	type: z.literal(MEDIA_USAGE_REPORT_TYPE),
	schema_version: z.literal("beam-media-usage/v1"),
	workload_id: nonEmpty,
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	report: signedEnvelopeSchema,
}).strict();

const segmentUri = z.string().regex(/^[A-Za-z0-9._-]{1,128}$/);
/** Versioned init segment name (section 12, D-C6): `init_` + the first 16 hex digits of its SHA-256 + `.mp4`. */
export const INIT_URI_PATTERN = /^init_[0-9a-f]{16}\.mp4$/;
/** Manifest limits (section 11.3). */
export const MANIFEST_LIVE_WINDOW_SEGMENTS = 16;
export const MANIFEST_VOD_PAGE_SEGMENTS = 256;
export const MANIFEST_MAX_ENTRIES = 2_048;
export const segmentManifestSchema = z.object({
	schema_version: z.literal("beam-segment-manifest/v1"),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	rendition_id: z.string().regex(/^[a-z0-9_-]{1,32}$/),
	topology_epoch: int(1),
	sequence: int(1),
	issued_at_ms: int(),
	ended: z.boolean(),
	window: z.object({ first_msn: int(), last_msn: int() }).strict(),
	page: z.object({ index: int(), count: int(1) }).strict().nullable(),
	init: z.object({ uri: z.string().regex(INIT_URI_PATTERN), sha256: z.string().regex(/^[0-9a-f]{64}$/) }).strict(),
	entries: z.array(z.object({ uri: segmentUri, msn: int(), part: int().nullable(), sha256: z.string().regex(/^[0-9a-f]{64}$/), bytes: int() }).strict())
		.max(MANIFEST_MAX_ENTRIES),
}).strict().superRefine((manifest, context) => {
	if (manifest.window.last_msn < manifest.window.first_msn) context.addIssue({ code: z.ZodIssueCode.custom, path: ["window"], message: "last_msn >= first_msn" });
	if (manifest.page && manifest.page.index >= manifest.page.count) context.addIssue({ code: z.ZodIssueCode.custom, path: ["page"], message: "index < count" });
	if (manifest.init.uri !== `init_${manifest.init.sha256.slice(0, 16)}.mp4`) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["init", "uri"], message: "the init name carries the first 16 hex digits of its SHA-256" });
	}
	manifest.entries.forEach((entry, index) => {
		if (entry.msn < manifest.window.first_msn || entry.msn > manifest.window.last_msn) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["entries", index, "msn"], message: "entry outside the window" });
		}
	});
});
export type SegmentManifest = z.infer<typeof segmentManifestSchema>;

// ---- QoE beacons (section 9) ----

export const qoeBeaconSchema = z.object({
	schema_version: z.literal(QOE_SCHEMA),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	transport: z.enum(["rtc", "hls"]),
	period_start_ms: int(),
	period_end_ms: int(),
	bytes_received: int(),
	media_ms: int(),
	stalls: int(),
	stall_ms: int(),
	rtt_ms: int().nullable(),
	jitter_ms: int().nullable(),
	packet_loss_ppm: int(0, 1_000_000).nullable(),
	latency_ms: int().nullable(),
	frames_decoded: int().nullable(),
	frames_dropped: int().nullable(),
	bitrate_bps: int().nullable(),
	rendition_id: z.string().max(32).nullable(),
	edge_switches: int(),
	errors: z.array(z.object({ code: z.string().regex(/^[a-z][a-z0-9_]{0,63}$/), count: int(1) }).strict()).max(16),
	client: joinClientSchema,
}).strict();

// ---- Key documents (section 7.6, 12) ----

export const mediaKeysSchema = z.object({
	schema_version: z.literal(KEYS_SCHEMA),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	cipher_suite: z.literal(4),
	sender_index: int(0, 65_535),
	/** Assigned by the issuer: (sender_index, sender_slot) is unique per sender in the session (section 7.3). */
	sender_slot: int(0, 65_535),
	current_epoch: int(0),
	keys: z.array(z.object({ epoch: int(0), base_key: hex32 }).strict()).min(1).max(4),
	refresh_after_ms: int(1_000, 3_600_000),
}).strict().superRefine((value, context) => {
	if (!value.keys.some((key) => key.epoch === value.current_epoch)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["keys"], message: "keys include current_epoch" });
	}
});
export type MediaKeys = z.infer<typeof mediaKeysSchema>;

export const clearKeyRequestSchema = z.object({ kids: z.array(z.string().regex(/^[A-Za-z0-9_-]{22}$/)).min(1).max(16), type: z.literal("temporary") }).strict();
export const clearKeyResponseSchema = z.object({
	keys: z.array(z.object({ kty: z.literal("oct"), kid: z.string().regex(/^[A-Za-z0-9_-]{22}$/), k: z.string().regex(/^[A-Za-z0-9_-]{22}$/) }).strict()).max(16),
	type: z.literal("temporary"),
}).strict();
export const contentKeySchema = z.object({ key_id: hex32, key: hex32, iv: hex32 }).strict();

// ---- Recordings in node details and Core-issued bucket access (sections 6.4, 9.5, D-C4, D-C5) ----

/** `media/<project_id>/<session_id>/<recording_id>/`: a recording's prefix in the recordings bucket. */
export const RECORDING_BUCKET_PREFIX_PATTERN = /^media\/[A-Za-z0-9_-]{1,64}\/[A-Za-z0-9_-]{1,64}\/mrec_[0-9a-z]{26}\/$/;
const recordingBucketPrefix = z.string().regex(RECORDING_BUCKET_PREFIX_PATTERN);
/**
 * `recording` of a package node's details. A recording package node (live) writes generation
 * `generation` (absent: 1) under `<bucket_prefix>g<generation>/`; a `vod` package node serves the
 * recording and stitches its generations 1 to `generations` in order.
 */
export const nodeRecordingSchema = z.object({
	recording_id: z.string().regex(/^mrec_[0-9a-z]{26}$/),
	bucket_prefix: recordingBucketPrefix,
	generation: int(1, RECORDING_MAX_GENERATIONS).optional(),
	generations: int(1, RECORDING_MAX_GENERATIONS).optional(),
}).strict().superRefine((recording, context) => {
	if (!recording.bucket_prefix.endsWith(`/${recording.recording_id}/`)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["bucket_prefix"], message: "the bucket prefix ends with <recording_id>/" });
	}
	if (recording.generation !== undefined && recording.generations !== undefined) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["generations"], message: "a writer names its generation, a vod package the generation count, not both" });
	}
});
export type NodeRecording = z.infer<typeof nodeRecordingSchema>;
/** Where packager generation `generation` of a recording writes: `<bucket_prefix>g<generation>/` (generation 1 included). */
export function recordingGenerationPrefix(bucketPrefix: string, generation: number): string {
	return `${bucketPrefix}g${generation}/`;
}

/**
 * What a grant may cover: a recording's prefix (vod package, reads) or one generation's prefix
 * `<recording prefix>g<generation>/` (recording writer, writes).
 */
export const BUCKET_GRANT_PREFIX_PATTERN = /^media\/[A-Za-z0-9_-]{1,64}\/[A-Za-z0-9_-]{1,64}\/mrec_[0-9a-z]{26}\/(g(?:[1-9]|[1-5][0-9]|6[0-4])\/)?$/;
export const BUCKET_METHODS = ["PUT", "GET"] as const;
/**
 * The least-privilege grant of a node (S33): a recording writer gets PUT on its generation's prefix
 * only, a vod package GET on the recording's prefix only.
 */
export function bucketGrantFor(recording: NodeRecording, vod: boolean): { prefix: string; methods: ("PUT" | "GET")[] } {
	return vod ? { prefix: recording.bucket_prefix, methods: ["GET"] }
		: { prefix: recordingGenerationPrefix(recording.bucket_prefix, recording.generation ?? 1), methods: ["PUT"] };
}
/** `recording.json` of one generation (section 9.5), rewritten at every checkpoint and when the generation ends. */
export const RECORDING_FILE_SCHEMA = "beam-media-recording/v1";
export const recordingFileSchema = z.object({
	schema_version: z.literal(RECORDING_FILE_SCHEMA),
	recording_id: z.string().regex(/^mrec_[0-9a-z]{26}$/),
	/** The live session the generation recorded (its manifest pages carry it). */
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	generation: int(1, RECORDING_MAX_GENERATIONS),
	packager_node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	packager_node_key: ed25519KeySchema,
	/** false at a checkpoint, true once the packager finalised the generation. */
	complete: z.boolean(),
	duration_ms: int(),
	bytes: int(),
	renditions: z.array(z.string().regex(/^[a-z0-9_-]{1,32}$/)).max(12),
	updated_at_ms: int(),
}).strict();
export type RecordingFile = z.infer<typeof recordingFileSchema>;
/** Default checkpoint interval of a recording generation (Worker `--media-recording-checkpoint-s`, 60-3,600). */
export const RECORDING_CHECKPOINT_DEFAULT_S = 300;

/** Core's signer: the Worker POSTs a bucketSignRequest with `Authorization: Bearer <token>` for each object request. */
export const bucketSignerSchema = z.object({ url: httpsUrl, token: z.string().min(1).max(4_096), expires_at_ms: int(1) }).strict();
/** A temporary S3-compatible credential scoped to the prefix (SigV4 with the session token). */
export const bucketCredentialSchema = z.object({
	endpoint: httpsUrl,
	bucket: z.string().regex(/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/),
	region: z.string().regex(/^[a-z0-9-]{1,64}$/),
	access_key_id: z.string().min(1).max(256),
	secret_access_key: z.string().min(1).max(512),
	session_token: z.string().min(1).max(8_192),
	expires_at_ms: int(1),
}).strict();
/**
 * `bucket_access` of a recording or vod package node's details (D-C5, S33): Core's least-privilege grant
 * (`bucketGrantFor`: PUT on the writer's generation prefix, GET on a vod package's recording prefix),
 * through a signer (preferred) or a temporary credential, lasting at least until the node's lease
 * ends; a renewed lease gets a new grant. Core's signer refuses other methods and keys outside the prefix.
 */
export const bucketAccessSchema = z.object({
	prefix: z.string().regex(BUCKET_GRANT_PREFIX_PATTERN),
	/** The only object methods the grant allows; the signer (or the credential's policy) enforces them. */
	methods: z.array(z.enum(BUCKET_METHODS)).min(1).max(2),
	signer: bucketSignerSchema.nullable(),
	credential: bucketCredentialSchema.nullable(),
}).strict().superRefine((access, context) => {
	if ((access.signer === null) === (access.credential === null)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["signer"], message: "exactly one of signer and credential" });
	}
	if (new Set(access.methods).size !== access.methods.length) context.addIssue({ code: z.ZodIssueCode.custom, path: ["methods"], message: "unique methods" });
});
export type BucketAccess = z.infer<typeof bucketAccessSchema>;
/** Body the Worker POSTs to `signer.url`; `key` lies under the granted prefix. */
export const bucketSignRequestSchema = z.object({
	method: z.enum(["PUT", "GET"]),
	key: z.string().regex(/^media\/[A-Za-z0-9_./-]{1,1000}$/).refine((key) => !key.includes("..") && !key.includes("//"), "a clean object key"),
	content_type: z.string().min(1).max(256).nullable(),
	/** PUT: the exact body size, 1 byte to the bound of the object kind (bucketObjectMaxBytes); GET: null. */
	content_length: int().nullable(),
}).strict().superRefine((request, context) => {
	if (request.method === "GET") {
		if (request.content_length !== null) context.addIssue({ code: z.ZodIssueCode.custom, path: ["content_length"], message: "a GET carries no content length" });
		return;
	}
	const max = bucketObjectMaxBytes(request.key);
	if (max === null) context.addIssue({ code: z.ZodIssueCode.custom, path: ["key"], message: "not a recording object a writer may put" });
	else if (request.content_length === null || request.content_length < 1 || request.content_length > max) {
		// No recording object is empty, and a 0-length presign would carry no content-length to enforce.
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["content_length"], message: `a PUT names its size, 1 to ${max} bytes for this object` });
	}
});
export type BucketSignRequest = z.infer<typeof bucketSignRequestSchema>;
/** Largest object of each kind a recording writer may PUT (section 6.4); the signer presigns that exact length. */
export const BUCKET_OBJECT_MAX_BYTES = {
	segment: 67_108_864, // <rendition>/seg_<msn>.m4s
	init: 1_048_576, // <rendition>/init_<v>.mp4
	playlist: 8_388_608, // master.m3u8, <rendition>/playlist.m3u8
	manifest_page: 1_048_576, // <rendition>/manifest-<k>.json
	recording_file: 65_536, // recording.json
	sframe_chunk: 8_388_608, // tracks/<track_id>/c<n>.sfr (S85): closes at 4 MiB, plus the frame that crossed it
	timeline_page: 1_048_576, // timeline/t<n>.json (S85)
	index_page: 1_048_576, // index-<k>.json (S85)
} as const;
/** The size bound of a recording object by its name; null for a key a writer may not put. */
export function bucketObjectMaxBytes(key: string): number | null {
	const name = key.slice(key.lastIndexOf("/") + 1);
	if (/^seg_[0-9]{1,20}\.m4s$/.test(name)) return BUCKET_OBJECT_MAX_BYTES.segment;
	if (/^init_[0-9a-f]{16}\.mp4$/.test(name)) return BUCKET_OBJECT_MAX_BYTES.init;
	if (name === "master.m3u8" || name === "playlist.m3u8") return BUCKET_OBJECT_MAX_BYTES.playlist;
	if (/^manifest-[0-9]{1,6}\.json$/.test(name)) return BUCKET_OBJECT_MAX_BYTES.manifest_page;
	if (name === "recording.json") return BUCKET_OBJECT_MAX_BYTES.recording_file;
	if (/\/tracks\/t_[A-Za-z0-9_-]{1,40}\/c(0|[1-9][0-9]{0,8})\.sfr$/.test(key)) return BUCKET_OBJECT_MAX_BYTES.sframe_chunk;
	if (/\/timeline\/t(0|[1-9][0-9]{0,8})\.json$/.test(key)) return BUCKET_OBJECT_MAX_BYTES.timeline_page;
	if (/^index-(0|[1-9][0-9]{0,8})\.json$/.test(name)) return BUCKET_OBJECT_MAX_BYTES.index_page;
	return null;
}
/**
 * What Core's signer checks (section 6.4): a request the grant allows, that is a method it lists, a
 * clean key under its prefix and, for a PUT, a size within the object's bound. Shape rules of
 * bucketSignRequestSchema included.
 */
export function validBucketSignRequest(request: unknown, access: { prefix: string; methods: readonly string[] }): boolean {
	const parsed = bucketSignRequestSchema.safeParse(request);
	if (!parsed.success) return false;
	return access.methods.includes(parsed.data.method) && parsed.data.key.startsWith(access.prefix) && parsed.data.key.length > access.prefix.length;
}
/** The signer's answer: one presigned object URL, the headers to send with it, and its expiry. */
export const bucketSignResponseSchema = z.object({
	url: httpsUrl,
	headers: z.record(z.string().regex(/^[A-Za-z0-9-]{1,64}$/), z.string().max(4_096).regex(/^[^\r\n]*$/, "no CR or LF")).refine((headers) => Object.keys(headers).length <= 16, "at most 16 headers"),
	expires_at_ms: int(1),
}).strict();

// ---- Edge certificates (section 13) ----

export const MEDIA_CERT_REQUEST_TYPE = "media_cert_request";
export const MEDIA_CERT_RESULT_TYPE = "media_cert_result";
export const mediaCertRequestSchema = z.object({
	type: z.literal(MEDIA_CERT_REQUEST_TYPE),
	schema_version: z.literal(EDGE_CERT_SCHEMA),
	request_id: z.string().regex(/^[A-Za-z0-9_-]{8,64}$/),
	worker_id: printable,
	hostname: z.string(),
	csr_pem: z.string().startsWith("-----BEGIN CERTIFICATE REQUEST-----").max(16_384),
	requested_at_ms: int(),
}).strict();
export const mediaCertResultSchema = z.object({
	type: z.literal(MEDIA_CERT_RESULT_TYPE),
	schema_version: z.literal(EDGE_CERT_SCHEMA),
	request_id: z.string().regex(/^[A-Za-z0-9_-]{8,64}$/),
	worker_id: printable,
	hostname: z.string(),
	status: z.enum(["issued", "refused"]),
	certificate_pem: z.string().max(65_536).nullable(),
	not_before_ms: int().nullable(),
	not_after_ms: int().nullable(),
	renew_after_ms: int().nullable(),
	/** `busy`: media-certs' issuance queue is full; ask again within a minute (section 13). */
	reason: z.enum(CERT_REFUSAL_REASONS).nullable(),
}).strict();

// ---- SFU event channel beam.events.v1 (section 8.4) ----

/** A set of participant activities: unique known values, at most PARTICIPANT_ACTIVITIES_MAX (S65). */
const activitiesSchema = z.array(z.enum(PARTICIPANT_ACTIVITIES)).max(PARTICIPANT_ACTIVITIES_MAX)
	.refine((activities) => new Set(activities).size === activities.length, "unique activities");
/** Activities as a participant object carries them: written only when not empty (absent = none). */
const presentActivitiesSchema = z.array(z.enum(PARTICIPANT_ACTIVITIES)).min(1).max(PARTICIPANT_ACTIVITIES_MAX)
	.refine((activities) => new Set(activities).size === activities.length, "unique activities");
const participantSchema = z.object({
	participant_id: z.string().regex(/^p_[A-Za-z0-9_-]{1,40}$/),
	identity: z.string().regex(/^[\x21-\x7e]{1,128}$/),
	name: z.string().max(256).nullable(),
	role: z.enum(TOKEN_ROLES),
	meta: z.string().max(2_048).nullable(),
	joined_at_ms: int(),
	/** S63: the `kind` claim of the token that created the participant; nodes write it only for a bot (absent = `human`). */
	kind: z.enum(PARTICIPANT_KINDS).optional(),
	/** S65: the participant's activities, written only when not empty (absent = none). */
	activities: presentActivitiesSchema.optional(),
}).strict();
export type EventParticipant = z.infer<typeof participantSchema>;
/** Track states (S54): `detached` while its publisher reconnects within the node's grace (8.6). */
export const TRACK_STATES = ["live", "detached"] as const;
const trackSchema = z.object({
	track_id: z.string().regex(/^t_[A-Za-z0-9_-]{1,40}$/),
	participant_id: z.string(),
	kind: z.enum(["audio", "video"]),
	source: z.enum(TRACK_SOURCES),
	codec: z.enum(["opus", "vp8", "vp9", "h264", "h265", "av1"]),
	muted: z.boolean(),
	layers: z.array(z.object({ rid: z.string().max(16), spatial: int(0, 2), width: int(), height: int(), max_bitrate_bps: int() }).strict()).max(3),
	/**
	 * Optional (S54): `detached` while the track's publisher reconnects within its grace (8.6), with
	 * `grace_until_ms` (the node unpublishes the track then unless the publisher is back); absent or
	 * `live` otherwise, without `grace_until_ms`. A detached track carries no media.
	 */
	state: z.enum(TRACK_STATES).optional(),
	grace_until_ms: int().optional(),
}).strict().superRefine((track, context) => {
	if ((track.state === "detached") !== (track.grace_until_ms !== undefined)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["grace_until_ms"], message: "grace_until_ms is set exactly on a detached track" });
	}
});
const layerSchema = z.object({ spatial: int(0, 2), temporal: int(0, 3) }).strict();
/**
 * Largest listener count one relay may report (section 8.7): counts are display only (never billed,
 * never used for placement or PRISM); a relay clamps its total to it before sending, and a parent
 * refuses a larger report (`invalid_command`) and keeps the child's previous one.
 */
export const LISTENER_REPORT_MAX = 1_000_000;
// The type parameter keeps each literal `type`, so the unions below discriminate on it.
const server = <K extends string, T extends z.ZodRawShape>(type: K, shape: T) =>
	z.object({ type: z.literal(type), seq: int(1), ts_ms: int(), ...shape }).strict();
const client = <K extends string, T extends z.ZodRawShape>(type: K, shape: T) =>
	z.object({ type: z.literal(type), id: z.string().min(1).max(64), ...shape }).strict();

export const PARTICIPANT_LEFT_REASONS = ["left", "kicked", "timeout", "token_revoked", "token_expired", "moved"] as const;
/** Reasons a node closes one connection without the participant leaving (section 8.4); the receipt ones (S68) reach receipt-bound connections only. */
export const CONNECTION_CLOSED_REASONS = ["replaced", "kicked", "token_revoked", "draining", "receipt_missing", "receipt_mismatch"] as const;

/** Messages the SFU or relay sends on beam.events.v1. */
export const serverEventSchema = z.discriminatedUnion("type", [
	server("welcome", { participant_id: z.string(), identity: z.string(), role: z.enum(TOKEN_ROLES), session_id: z.string(), node_id: z.string(),
		topology_epoch: int(1), participants: z.array(participantSchema).max(EVENT_SNAPSHOT_MAX_PARTICIPANTS),
		tracks: z.array(trackSchema).max(EVENT_SNAPSHOT_MAX_TRACKS), listeners: int(), snapshot_complete: z.boolean() }),
	server("snapshot", { participants: z.array(participantSchema).max(EVENT_SNAPSHOT_MAX_PARTICIPANTS), tracks: z.array(trackSchema).max(EVENT_SNAPSHOT_MAX_TRACKS),
		complete: z.boolean() }),
	server("listener_count", { listeners: int() }),
	server("participant_joined", { participant: participantSchema }),
	server("participant_left", { participant_id: z.string(), reason: z.enum(PARTICIPANT_LEFT_REASONS) }),
	server("participant_updated", { participant: participantSchema }),
	server("track_published", { track: trackSchema }),
	server("track_unpublished", { track_id: z.string(), participant_id: z.string() }),
	server("track_muted", { track_id: z.string(), participant_id: z.string(), muted: z.boolean() }),
	/** A track's publisher lost its connection (`detached`, until `grace_until_ms`) or reconnected within the grace (`live`, null), S54. */
	server("track_state", { track_id: z.string(), participant_id: z.string(), state: z.enum(TRACK_STATES), grace_until_ms: int().nullable() }),
	server("active_speakers", { speakers: z.array(z.object({ participant_id: z.string(), track_id: z.string(), level_dbov: int(0, 127) }).strict()).max(16),
		dominant_id: z.string().nullable() }),
	server("slot_assigned", { mid: z.string(), track_id: z.string(), participant_id: z.string() }),
	server("slot_released", { mid: z.string() }),
	server("layer_changed", { track_id: z.string(), participant_id: z.string(), layer: layerSchema, reason: z.enum(["bandwidth", "request", "publisher"]) }),
	server("migrate", { reason: z.enum(["drain", "epoch", "rebalance"]), after_ms: int(0, 60_000) }),
	server("kicked", { reason: z.string().max(256) }),
	/** `connection_id` (S68): the usage connection that ends, sent only to a connection that presented a receipt grant; absent: this channel's. */
	server("connection_closed", { reason: z.enum(CONNECTION_CLOSED_REASONS), connection_id: z.string().regex(USAGE_CONNECTION_ID_PATTERN).optional() }),
	server("answer", { id: z.string(), sdp: z.string().max(65_536) }),
	server("ack", { id: z.string() }),
	server("error", { id: z.string().nullable(), code: z.string().regex(/^[a-z][a-z0-9_]{0,63}$/), detail: z.string().max(1024).nullable() }),
]).superRefine((event, context) => {
	// track_state (S54): grace_until_ms is set exactly when the track is detached.
	if (event.type === "track_state" && (event.state === "detached") !== (event.grace_until_ms !== null)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["grace_until_ms"], message: "grace_until_ms is set exactly when state is detached" });
	}
});
export type ServerEvent = z.infer<typeof serverEventSchema>;

/** Commands a client sends on beam.events.v1; each gets an ack or an error with its id. */
export const clientCommandSchema = z.discriminatedUnion("type", [
	client("subscribe", { track_id: z.string(), mid: z.string().nullable(), max_spatial: int(0, 2).nullable(), max_temporal: int(0, 3).nullable(),
		width: int().nullable(), height: int().nullable(),
		/** Relay mode only (service tokens): bind this slot to one simulcast layer, forwarded unchanged (section 8.7). */
		rid: z.string().regex(/^[A-Za-z0-9]{1,16}$/).nullable() }),
	client("unsubscribe", { track_id: z.string() }),
	client("mute", { track_id: z.string(), muted: z.boolean() }),
	client("mute_participant", { participant_id: z.string(), track_id: z.string().nullable() }),
	client("kick", { participant_id: z.string(), reason: z.string().max(256).nullable() }),
	client("offer", { sdp: z.string().max(65_536) }),
	/**
	 * Relay mode only (service tokens): the relay's listener total (its own listeners plus its relay
	 * children's latest reports), sent to its parent on change at most every 5 s (section 8.7, D-C7).
	 */
	client("listener_report", { listeners: int(0, LISTENER_REPORT_MAX) }),
	/**
	 * S65: replaces the sender's own activities (empty clears them); answered by `ack`, or `error` `forbidden` (on a
	 * relay), `invalid_command` (not 0 to 4 unique known values), `forbidden` (`recording` or `transcribing` asked by a
	 * participant whose kind is not `bot`), `rate_limited` (within 1 s of the last accepted one). Any role may send it,
	 * to the origin sfu. See setActivitiesError.
	 */
	client("set_activities", { activities: activitiesSchema }),
	/**
	 * S68: one delivery receipt of any receipt-bound connection of the participant on this node; answered by `ack`, or
	 * `error` `receipt_invalid`, `receipt_connection`, `receipt_unbound` or `rate_limited`. Any role, on any node.
	 */
	client("receipt", { receipt: receiptText }),
]);
export type ClientCommand = z.infer<typeof clientCommandSchema>;

/** Error codes of the event channel. */
export const EVENT_ERROR_CODES = ["invalid_command", "not_found", "forbidden", "no_slot", "renegotiation_failed", "rate_limited",
	"receipt_invalid", "receipt_connection", "receipt_unbound"] as const;

// ---- Media API resources (section 9) ----

const projectId = z.string().regex(/^mprj_[0-9a-z]{26}$/);
const sessionId = z.string().regex(/^msn_[0-9a-z]{26}$/);
const channelId = z.string().regex(CHANNEL_ID_PATTERN);

export const mediaProjectSchema = z.object({
	id: projectId,
	name: z.string().min(1).max(128),
	token_audience: z.string().regex(/^[\x21-\x7e]{1,128}$/),
	/** Set for the project Core creates for a room (section 9.8); null for Media API projects. */
	room_id: z.string().nullable(),
	created_at: iso,
}).strict();
export const updateProjectRequestSchema = z.object({ name: z.string().min(1).max(128).optional(), token_audience: z.string().regex(/^[\x21-\x7e]{1,128}$/).optional() }).strict();
export const signingKeySchema = z.object({
	kid: z.string().regex(/^[A-Za-z0-9._-]{1,64}$/),
	project_id: projectId,
	public_key: ed25519KeySchema,
	label: z.string().max(128).nullable(),
	managed: z.boolean(),
	status: z.enum(["active", "revoked"]),
	created_at: iso,
	revoked_at: iso.nullable(),
}).strict();
export const sessionProtectionRequestSchema = z.object({ mode: z.enum(["e2ee", "public", "protected"]), key_provider: z.enum(["mls", "customer"]).nullable().optional() }).strict();
/** Broadcast start grace (section 9.3, D-C8): default 24 h, from 10 min to 7 days. */
export const SESSION_START_GRACE_DEFAULT_S = 86_400;
export const SESSION_START_GRACE_MIN_S = 600;
export const SESSION_START_GRACE_MAX_S = 604_800;
/**
 * Broadcast idle end (section 9.3, S55): once a broadcast session has had a connection, how long it may stay
 * without connections before the idle sweep ends it, from 10 min to 7 days; null or absent = the 10-minute rule.
 */
export const SESSION_IDLE_END_MIN_S = 600;
export const SESSION_IDLE_END_MAX_S = 604_800;
/**
 * A ladder in a request (Media API session, room channel settings; section 9.3, S52): a ladder object,
 * or the keyword `"source"` for the default source ladder (`sourceLadder()`). Resources always show the
 * ladder object in force.
 */
export const ladderRequestSchema = z.union([z.literal(SOURCE_LADDER_KEYWORD), ladderSchema]);
export type LadderRequest = z.infer<typeof ladderRequestSchema>;
/** The ladder object a request asks for: the keyword expands to the default source ladder. */
export function resolveLadderRequest(request: LadderRequest): TranscodeLadder {
	return request === SOURCE_LADDER_KEYWORD ? sourceLadder() : request;
}
/**
 * Longest free window a session may ask for (S72): the deployment's own cap
 * (`beam.media.free_window_max_s`) is at most this.
 */
export const SESSION_FREE_WINDOW_MAX_S = 86_400;
/**
 * A session's billing options (S72): `free_window_s`, the first seconds after the session is created during which its usage is
 * measured but never charged. Where the usage ledger does not settle, Core refuses it (`409 free_window_unavailable`).
 */
export const sessionBillingRequestSchema = z.object({
	free_window_s: int(60, SESSION_FREE_WINDOW_MAX_S),
}).strict();
export const createSessionRequestSchema = z.object({
	project_id: projectId,
	delivery_profile: z.enum(DELIVERY_PROFILES),
	name: z.string().min(1).max(128).optional(),
	protection: sessionProtectionRequestSchema.optional(),
	hls_output: z.boolean().optional(),
	/** A ladder object, or `"source"` (broadcast sessions only: the source ladder, no GPU needed). */
	ladder: ladderRequestSchema.optional(),
	/** `public_key` (S85): the X25519 recording key of a recorded `e2ee` session (9.14); refused on any other session. */
	recording: z.object({ enabled: z.boolean(), dvr_window_s: int(0, 43_200).optional(), public_key: x25519KeySchema.optional() }).strict().optional(),
	regions: z.array(region).min(1).max(9).optional(),
	max_participants: int(1, 100_000).optional(),
	metadata: z.string().max(2_048).optional(),
	/** `broadcast` only: how long a session that never connected waits before the idle sweep may end it (section 9.3). */
	start_grace_s: int(SESSION_START_GRACE_MIN_S, SESSION_START_GRACE_MAX_S).optional(),
	/**
	 * `broadcast` only (S55): once the session had a connection, how long it survives without connections
	 * (a paused encoder keeps its stream keys); null or absent = the 10-minute rule (section 9.3).
	 */
	idle_end_s: int(SESSION_IDLE_END_MIN_S, SESSION_IDLE_END_MAX_S).nullable().optional(),
	/** A free window (S72): usage measured, never charged, for `free_window_s` after creation. */
	billing: sessionBillingRequestSchema.optional(),
}).strict().superRefine((request, context) => {
	if (request.start_grace_s !== undefined && request.delivery_profile !== "broadcast") {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["start_grace_s"], message: "start_grace_s is a broadcast session option" });
	}
	if (request.idle_end_s !== undefined && request.delivery_profile !== "broadcast") {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["idle_end_s"], message: "idle_end_s is a broadcast session option" });
	}
});
export const mediaSessionSchema = z.object({
	id: sessionId,
	project_id: projectId.nullable(),
	room: z.object({ room_id: z.string(), channel_id: z.string() }).strict().nullable(),
	delivery_profile: z.enum(DELIVERY_PROFILES),
	name: z.string().nullable(),
	status: z.enum(["idle", "live", "ended"]),
	protection: z.object({ mode: z.enum(["e2ee", "public", "protected"]), key_provider: z.enum(["mls", "customer"]).nullable() }).strict(),
	hls_output: z.boolean(),
	ladder: ladderSchema.nullable(),
	/** `public_key` and `recording_key_id` (S85): set exactly for a recorded `e2ee` session (9.14). */
	recording: z.object({ enabled: z.boolean(), dvr_window_s: int(0, 43_200), public_key: x25519KeySchema.optional(), recording_key_id: recordingKeyId.optional() }).strict(),
	regions: z.array(region).nullable(),
	max_participants: int(1).nullable(),
	metadata: z.string().nullable(),
	topology_epoch: int(1).nullable(),
	/** `broadcast`: the start grace in force (requested or the default); null for other profiles; absent from a Core before wave C. */
	start_grace_s: int(SESSION_START_GRACE_MIN_S, SESSION_START_GRACE_MAX_S).nullable().optional(),
	/** `broadcast`: the idle end in force (S55), null = the 10-minute rule and for other profiles; absent from a Core before S55. */
	idle_end_s: int(SESSION_IDLE_END_MIN_S, SESSION_IDLE_END_MAX_S).nullable().optional(),
	/** The broadcast channel that opened the session (S60); absent for any other session (Core omits it, never null). */
	channel_id: channelId.optional(),
	created_at: iso,
	started_at: iso.nullable(),
	ended_at: iso.nullable(),
}).strict();
/**
 * `GET`/`POST /v1/media/sessions/{session_id}/billing` (S72): the end of the session's free window, null when it has none.
 * Usage before it is never charged; the window only ever ends earlier.
 */
export const mediaSessionBillingSchema = z.object({
	session_id: sessionId,
	free_until: iso.nullable(),
}).strict();
/** `POST /v1/media/sessions/{session_id}/billing` (S72): ends the free window now; usage from now on is charged. */
export const endFreeWindowRequestSchema = z.object({ paid_from: z.literal("now") }).strict();
/** `POST /v1/media/channels/{channel_id}/session` (S60, S72): a session it opens may carry a free window; a reused one keeps its own. */
export const openChannelSessionRequestSchema = z.object({ billing: sessionBillingRequestSchema.optional() }).strict();
/** Longest wait a not-ready ingest answer asks for before the publisher asks again (section 9.4). */
export const INGEST_RETRY_AFTER_MAX_MS = 60_000;
export const ingestUrlsSchema = z.object({
	/**
	 * A session key: the session's ingest node's WHIP URL on its Worker's edge host (S59), null until the ingest
	 * node is placed on a Worker; it changes when the ingest is re-placed. A channel key: Core's stable
	 * `https://ingest.<domain>/v1/channels/<channel_id>/whip` (S60).
	 */
	whip_url: httpsUrl.nullable(),
	rtmp_server_url: z.string().startsWith("rtmp://").nullable(),
	rtmps_server_url: z.string().startsWith("rtmps://").nullable(),
	srt_url: z.string().startsWith("srt://").nullable(),
	/**
	 * The URLs are usable now (section 9.4): the session's ingest node runs, the key is in its topology, and the
	 * ingest host has its DNS record and a valid certificate on that node's Worker. False: do not connect yet.
	 */
	ready: z.boolean(),
	/** When `ready` is false and the key can still become usable: ask again after this many ms. Null otherwise. */
	retry_after_ms: int(1, INGEST_RETRY_AFTER_MAX_MS).nullable(),
}).strict().superRefine((value, context) => {
	if (value.ready && value.retry_after_ms !== null) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["retry_after_ms"], message: "a ready ingest carries no retry_after_ms" });
	}
	if (value.ready && value.whip_url === null) context.addIssue({ code: z.ZodIssueCode.custom, path: ["whip_url"], message: "a ready ingest names its WHIP URL" });
});
/** Active stream keys of one channel (S60); a channel session's topology lists them with its own session keys, at most 16 in all. */
export const CHANNEL_STREAM_KEYS_MAX = 8;
/** Stream keys one session's topology lists at most (`ingest.stream_keys`, section 6.1): session keys plus its channel's keys. */
export const SESSION_STREAM_KEYS_MAX = 16;
export const streamKeySchema = z.object({
	id: z.string().regex(/^msk_[0-9a-z]{26}$/),
	/** The session of a session key; null for a channel key (S60). */
	session_id: sessionId.nullable(),
	/** The channel of a channel key (S60); absent for a session key (Core omits it, never null). */
	channel_id: channelId.optional(),
	label: z.string().max(128).nullable(),
	status: z.enum(["active", "revoked"]),
	created_at: iso,
	revoked_at: iso.nullable(),
	last_used_at: iso.nullable(),
	ingest: ingestUrlsSchema,
	/** Only in the create and rotate responses. */
	key: z.string().regex(/^bsk_[A-Za-z0-9_-]{43}$/).optional(),
}).strict().superRefine((value, context) => {
	if ((value.session_id === null) === (value.channel_id === undefined)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["session_id"], message: "a stream key belongs to exactly one of a session and a channel" });
	}
});

// ---- Broadcast channels (section 9.1, S60) ----

/** Channel metadata: at most 2,048 UTF-8 bytes. */
const channelMetadata = z.string().refine((value) => utf8(value).length <= 2_048, "at most 2,048 UTF-8 bytes");
/** Channel protection: a broadcast is public or protected; no key provider. */
const channelProtectionSchema = z.object({ mode: z.enum(["public", "protected"]), key_provider: z.null() }).strict();
/**
 * The session template of a channel resource: what every session the channel opens is created with (section 9.3
 * create options of a broadcast), values in force. `ladder` null = the configured default ladder.
 */
export const channelTemplateSchema = z.object({
	ladder: ladderSchema.nullable(),
	recording: z.object({ enabled: z.boolean(), dvr_window_s: int(0, 43_200) }).strict(),
	regions: z.array(region).min(1).max(9).nullable(),
	protection: channelProtectionSchema,
	start_grace_s: int(SESSION_START_GRACE_MIN_S, SESSION_START_GRACE_MAX_S),
	idle_end_s: int(SESSION_IDLE_END_MIN_S, SESSION_IDLE_END_MAX_S).nullable(),
	max_participants: int(1, 100_000).nullable(),
	metadata: channelMetadata.nullable(),
}).strict();
/** A session template in a create or update request: every field optional (defaults of a broadcast session, 9.3). */
export const channelTemplateRequestSchema = z.object({
	ladder: ladderRequestSchema.optional(),
	recording: z.object({ enabled: z.boolean(), dvr_window_s: int(0, 43_200).optional() }).strict().optional(),
	regions: z.array(region).min(1).max(9).optional(),
	protection: z.object({ mode: z.enum(["public", "protected"]) }).strict().optional(),
	start_grace_s: int(SESSION_START_GRACE_MIN_S, SESSION_START_GRACE_MAX_S).optional(),
	idle_end_s: int(SESSION_IDLE_END_MIN_S, SESSION_IDLE_END_MAX_S).nullable().optional(),
	max_participants: int(1, 100_000).optional(),
	metadata: channelMetadata.optional(),
}).strict();
/** 1-128 Unicode code points (not UTF-16 units). */
const channelName = z.string().refine((value) => { const count = [...value].length; return count >= 1 && count <= 128; }, "1 to 128 characters");
/** `POST /v1/media/channels`. */
export const createChannelRequestSchema = z.object({
	project_id: projectId,
	name: channelName,
	template: channelTemplateRequestSchema.optional(),
	ingest_standby: z.boolean().optional(),
}).strict();
/** `PATCH /v1/media/channels/{channel_id}`: named fields change; a `template` replaces the whole template. */
export const updateChannelRequestSchema = z.object({
	name: channelName.optional(),
	template: channelTemplateRequestSchema.optional(),
	ingest_standby: z.boolean().optional(),
}).strict();
/** A broadcast channel (`mch_…`, S60): opens a session from its template when needed and reuses it until it ends. */
export const mediaChannelSchema = z.object({
	id: channelId,
	project_id: projectId,
	name: channelName,
	template: channelTemplateSchema,
	/** True: Core keeps a session open (idle) with its ingest placed, so the RTMP and SRT names always resolve. */
	ingest_standby: z.boolean(),
	/** The channel's session that has not ended, null when none. */
	current_session_id: sessionId.nullable(),
	/**
	 * Why standby could not keep a session open (9.11): the refusal Core got when it last tried to open one (`error`, a
	 * Media API code such as `insufficient_credits`), and when it tries again. Null while standby works or is off.
	 */
	standby_error: z.object({ error: z.string().regex(/^[a-z][a-z0-9_]{0,63}$/), detail: z.string().max(1024).nullable(), retry_at: iso }).strict().nullable(),
	created_at: iso,
	updated_at: iso,
}).strict();
export type MediaChannel = z.infer<typeof mediaChannelSchema>;
export const mediaChannelListSchema = z.object({ channels: z.array(mediaChannelSchema), next_cursor: z.string().nullable() }).strict();
/** Media API error codes of the channel routes besides the common ones (section 9.2). */
export const CHANNEL_ERROR_CODES = ["channel_limit", "channel_standby_limit", "channel_name_taken", "stream_key_limit"] as const;
export const recordingSchema = z.object({
	id: z.string().regex(/^mrec_[0-9a-z]{26}$/),
	session_id: sessionId,
	status: z.enum(["recording", "processing", "ready", "failed", "deleted"]),
	/** S85: `hls` for a recording a package node writes (9.5), `sframe` for one a record node writes (9.14). */
	format: z.enum(["hls", "sframe"]),
	/** S85: the recording key of an `sframe` recording; absent for `hls`. */
	public_key: x25519KeySchema.optional(),
	recording_key_id: recordingKeyId.optional(),
	started_at: iso,
	ended_at: iso.nullable(),
	duration_ms: int().nullable(),
	bytes: int().nullable(),
	created_at: iso,
	/** When the recording's files were purged from its store (section 9.5); null until then. */
	purged_at: iso.nullable(),
}).strict();
export const WEBHOOK_EVENT_TYPES = [
	"session.started",
	"session.ended",
	"participant.joined",
	"participant.left",
	"participant.updated",
	"track.published",
	"track.unpublished",
	"ingest.connected",
	"ingest.disconnected",
	"recording.started",
	"recording.ready",
	"recording.failed",
	"recording.deleted",
] as const;
export const webhookEndpointSchema = z.object({
	id: z.string().regex(/^mwh_[0-9a-z]{26}$/),
	project_id: projectId,
	url: httpsUrl,
	events: z.array(z.enum(WEBHOOK_EVENT_TYPES)).min(1),
	status: z.enum(["active", "disabled"]),
	created_at: iso,
	/** Only in the create and rotate-secret responses. */
	secret: z.string().regex(/^whsec_[A-Za-z0-9+/]{43}=$/).optional(),
}).strict();
export const webhookEventSchema = z.object({
	id: z.string().regex(/^evt_[0-9a-z]{26}$/),
	type: z.enum(WEBHOOK_EVENT_TYPES),
	created_at: iso,
	project_id: projectId,
	data: z.record(z.unknown()),
}).strict();
export const MEDIA_PRODUCTS = {
	"beam.media.interactive.v1": ["participant_minute", "gb", "ingest_gb", "peak_participant"],
	"beam.media.stage.v1": ["participant_minute", "listener_minute", "gb", "ingest_gb", "peak_participant"],
	"beam.media.broadcast.v1": ["viewer_minute", "ingest_minute", "gb", "ingest_gb", "peak_viewer"],
	"beam.media.transcode.v1": ["rendition_minute"],
	"beam.media.recording.v1": ["gb_month"],
	"beam.media.vod.v1": ["gb", "viewer_minute"],
} as const;
export const usageRowSchema = z.object({
	project_id: projectId.nullable(),
	session_id: sessionId.nullable(),
	product: z.enum(Object.keys(MEDIA_PRODUCTS) as [keyof typeof MEDIA_PRODUCTS]),
	/** `ingest_gb` and the peaks (S70) come with the units settled from the ledger only (section 14). */
	unit: z.enum(["participant_minute", "listener_minute", "viewer_minute", "ingest_minute", "rendition_minute", "gb_month", "gb", "ingest_gb", "peak_participant",
		"peak_viewer"]),
	quantity: z.number().nonnegative(),
	period_start: iso,
	period_end: iso,
}).strict();

/** Evidence levels of verified usage (docs/media-usage-ledger.md section 7.3), from the strongest. */
export const EVIDENCE_LEVELS = ["receipt", "admission", "legacy", "none"] as const;
export type EvidenceLevel = typeof EVIDENCE_LEVELS[number];
/** `?detail=` of the usage routes (section 9.5): opt-in, since clients parse usage rows strictly. */
export const USAGE_DETAILS = ["ledger"] as const;
export const usageDetailSchema = z.enum(USAGE_DETAILS);
export type UsageDetail = z.infer<typeof usageDetailSchema>;
const evidenceSplit = z.record(z.enum(EVIDENCE_LEVELS), z.number().nonnegative()).nullable();
/**
 * A usage row with `?detail=ledger`: one per attribute set. `quantity` is what is charged, split over evidence levels in
 * `evidence`; `unbilled` is verified beside it and charged by nobody. An hour the cross-check settled has no attributes
 * and no levels.
 */
export const detailedUsageRowSchema = usageRowSchema.extend({
	settled_from: z.enum(["crosscheck", "ledger"]),
	/** `class`, `kind`, `transport` (section 14); readers accept names and values they do not know. */
	attributes: z.record(z.string().regex(/^[a-z][a-z0-9_]{0,31}$/), z.string().min(1).max(64)),
	evidence: evidenceSplit,
	unbilled: evidenceSplit,
}).strict().superRefine((row, context) => {
	const ledger = row.settled_from === "ledger";
	const fail = (path: string, message: string) => context.addIssue({ code: z.ZodIssueCode.custom, path: [path], message });
	if (ledger !== (row.evidence !== null)) fail("evidence", "set exactly for an hour of the ledger");
	if (ledger !== (row.unbilled !== null)) fail("unbilled", "set exactly for an hour of the ledger");
	if (!ledger && Object.keys(row.attributes).length > 0) fail("attributes", "empty for an hour of the cross-check");
});
export type DetailedUsageRow = z.infer<typeof detailedUsageRowSchema>;
/** Most rows of one usage answer (section 9.5). */
export const USAGE_ANSWER_MAX_ROWS = 10_000;
/** A usage answer without the detail. */
export const usageAnswerSchema = z.object({ usage: z.array(usageRowSchema).max(USAGE_ANSWER_MAX_ROWS) }).strict();
/** A usage answer with `?detail=ledger`: `next_cursor` (opaque) continues with `?cursor=`, set exactly when `truncated`. */
export const detailedUsageAnswerSchema = z.object({
	usage: z.array(detailedUsageRowSchema).max(USAGE_ANSWER_MAX_ROWS),
	truncated: z.boolean(),
	next_cursor: z.string().min(1).max(1_024).nullable(),
}).strict().superRefine((answer, context) => {
	if (answer.truncated !== (answer.next_cursor !== null)) {
		context.addIssue({ code: z.ZodIssueCode.custom, path: ["next_cursor"], message: "set exactly when truncated" });
	}
});

// ---- ICE servers of a node: GET /v1/rtc/<session_id>/ice (section 8.5) ----

export const iceResponseSchema = z.object({ ice_servers: z.array(iceServerSchema).max(8), expires_at_ms: int() }).strict();

// ---- Session events: node -> Core (section 9.9) ----

export const MEDIA_SESSION_EVENT_TYPE = "media_session_event";
export const SESSION_EVENT_SCHEMA = "media-session-event/v1";
/**
 * `event_id` of a node event (section 9.9): `ev-e<epoch>a<attempt>-<n>` with the workload attempt's
 * recovery epoch and attempt (Core refuses a recording event of another attempt, `stale_attempt`) and a
 * per-attempt part `<n>` the node persists or randomises per process, at most 64 characters in all.
 */
export const SESSION_EVENT_ID_PATTERN = /^ev-e[1-9][0-9]{0,8}a[1-9][0-9]{0,8}-[A-Za-z0-9_-]{1,40}$/;
/**
 * `recording_ready.manifest_path`: `<bucket_prefix>g<generation>/master.m3u8` of a package node, or
 * `<bucket_prefix>g<generation>/recording.json` of a record node (S85), generation 1-64.
 */
export const RECORDING_MANIFEST_PATH_PATTERN = /^media\/[A-Za-z0-9_/-]{1,512}\/g([1-9]|[1-5][0-9]|6[0-4])\/(master\.m3u8|recording\.json)$/;
const participantId = z.string().regex(/^p_[A-Za-z0-9_-]{1,40}$/);
const trackId = z.string().regex(/^t_[A-Za-z0-9_-]{1,40}$/);
const identity = z.string().regex(/^[\x21-\x7e]{1,128}$/);
const recordingId = z.string().regex(/^mrec_[0-9a-z]{26}$/);
const streamKeyId = z.string().regex(/^msk_[0-9a-z]{26}$/);
const ingestProtocol = z.enum(["whip", "rtmp", "rtmps", "srt"]);
/**
 * Why an ingest connection ended (`ingest_disconnected`, webhook `ingest.disconnected`, section 9.9).
 * `source_incompatible`: a source ladder session (S52) got a source it cannot copy (not H.264, a profile
 * players cannot decode, above the ladder's caps, keyframes too far apart, no video).
 */
export const INGEST_DISCONNECT_REASONS = ["ended", "revoked", "timeout", "replaced", "source_incompatible"] as const;
/**
 * `node_started.incarnation_id` (S74, section 9.9): drawn at random by each node process (at least 128 bits, for example
 * 22 B64URL characters), never persisted, so a process that restarts in place announces a new one.
 */
export const NODE_INCARNATION_ID_PATTERN = /^[A-Za-z0-9_-]{22,64}$/;
export const sessionEventBodySchema = z.discriminatedUnion("kind", [
	/** `participant_kind` (S63; `kind` is this union's tag): written only for a bot, absent = `human`. */
	z.object({ kind: z.literal("participant_joined"), participant_id: participantId, identity, role: z.enum(TOKEN_ROLES),
		token_nonce: z.string().nullable(), name: z.string().max(256).nullable(), meta: z.string().max(2_048).nullable(),
		participant_kind: z.enum(PARTICIPANT_KINDS).optional() }).strict(),
	z.object({ kind: z.literal("participant_left"), participant_id: participantId, identity, reason: z.enum(PARTICIPANT_LEFT_REASONS) }).strict(),
	/** A role or activities change: `participant_kind` as in participant_joined, `activities` (S65) the whole current set, written only when not empty. */
	z.object({ kind: z.literal("participant_updated"), participant_id: participantId, identity, role: z.enum(TOKEN_ROLES),
		participant_kind: z.enum(PARTICIPANT_KINDS).optional(), activities: presentActivitiesSchema.optional() }).strict(),
	z.object({ kind: z.literal("track_published"), participant_id: participantId, identity, track_id: trackId, track_kind: z.enum(["audio", "video"]),
		source: z.enum(TRACK_SOURCES), codec: z.enum(["opus", "vp8", "vp9", "h264", "h265", "av1"]) }).strict(),
	z.object({ kind: z.literal("track_unpublished"), participant_id: participantId, track_id: trackId }).strict(),
	z.object({ kind: z.literal("kick"), participant_id: participantId, identity, by_identity: identity, token_exp: int(), reason: z.string().max(256).nullable() }).strict(),
	z.object({ kind: z.literal("ingest_connected"), protocol: ingestProtocol, stream_key_id: streamKeyId.nullable(), token_nonce: z.string().nullable() }).strict(),
	z.object({ kind: z.literal("ingest_disconnected"), protocol: ingestProtocol, stream_key_id: streamKeyId.nullable(),
		reason: z.enum(INGEST_DISCONNECT_REASONS) }).strict(),
	z.object({ kind: z.literal("recording_started"), recording_id: recordingId }).strict(),
	/**
	 * `manifest_path` = `<bucket_prefix>g<generation>/master.m3u8` of the reporting generation (section 9.5), or its
	 * `recording.json` for a record node (S85, 9.14): Core refuses another one.
	 */
	z.object({ kind: z.literal("recording_ready"), recording_id: recordingId, duration_ms: int(), bytes: int(),
		manifest_path: z.string().regex(RECORDING_MANIFEST_PATH_PATTERN) }).strict(),
	/** `reason`: snake_case; `recording_state_lost` for a generation whose packager lost its local recording index (section 9.5). */
	z.object({ kind: z.literal("recording_failed"), recording_id: recordingId, reason: z.string().max(256) }).strict(),
	/**
	 * S74: the node process's first event. Core drops what earlier processes of the workload reported (connections, tracks)
	 * after the publisher reconnect grace (8.6). Sent only while the Worker's capacity ack announces `node_incarnation`.
	 */
	z.object({ kind: z.literal("node_started"), incarnation_id: z.string().regex(NODE_INCARNATION_ID_PATTERN) }).strict(),
]);
export const mediaSessionEventSchema = z.object({
	type: z.literal(MEDIA_SESSION_EVENT_TYPE),
	schema_version: z.literal(SESSION_EVENT_SCHEMA),
	workload_id: nonEmpty,
	node_id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
	session_id: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
	/** `ev-e<epoch>a<attempt>-<n>`, unique per node workload; Core deduplicates on (workload_id, event_id). */
	event_id: z.string().max(64).regex(SESSION_EVENT_ID_PATTERN),
	occurred_at_ms: int(),
	event: sessionEventBodySchema,
}).strict();

// ---- Webhook event data per type (section 9.6) ----

export const webhookEventDataSchemas = {
	"session.started": z.object({ session_id: sessionId, delivery_profile: z.enum(DELIVERY_PROFILES), started_at: iso }).strict(),
	"session.ended": z.object({ session_id: sessionId, ended_at: iso, reason: z.enum(["deleted", "idle", "project_deleted", "credits_exhausted"]) }).strict(),
	/** `kind` (S63): written only for a bot, absent = `human` (receivers from before S63 keep parsing human joins). */
	"participant.joined": z.object({ session_id: sessionId, participant_id: participantId, identity, role: z.enum(TOKEN_ROLES), node_id: z.string(),
		kind: z.enum(PARTICIPANT_KINDS).optional() }).strict(),
	"participant.left": z.object({ session_id: sessionId, participant_id: participantId, identity, reason: z.enum(PARTICIPANT_LEFT_REASONS) }).strict(),
	/** S65: a participant's role or activities changed; every field present (`kind` included, also for a human), `activities` the whole current set (may be empty). */
	"participant.updated": z.object({ session_id: sessionId, participant_id: participantId, identity, role: z.enum(TOKEN_ROLES),
		kind: z.enum(PARTICIPANT_KINDS), activities: activitiesSchema }).strict(),
	"track.published": z.object({ session_id: sessionId, participant_id: participantId, identity, track_id: trackId, kind: z.enum(["audio", "video"]),
		source: z.enum(TRACK_SOURCES) }).strict(),
	"track.unpublished": z.object({ session_id: sessionId, participant_id: participantId, track_id: trackId }).strict(),
	"ingest.connected": z.object({ session_id: sessionId, stream_key_id: streamKeyId.nullable(), protocol: ingestProtocol, node_id: z.string() }).strict(),
	"ingest.disconnected": z.object({ session_id: sessionId, stream_key_id: streamKeyId.nullable(), reason: z.enum(INGEST_DISCONNECT_REASONS) }).strict(),
	"recording.started": z.object({ session_id: sessionId, recording_id: recordingId }).strict(),
	"recording.ready": z.object({ session_id: sessionId, recording_id: recordingId, duration_ms: int(), bytes: int() }).strict(),
	"recording.failed": z.object({ session_id: sessionId, recording_id: recordingId, reason: z.string().max(256) }).strict(),
	"recording.deleted": z.object({ session_id: sessionId, recording_id: recordingId }).strict(),
} as const;
/** A webhook body with its data checked against its type. */
export const webhookBodySchema = webhookEventSchema.superRefine((event, context) => {
	const parsed = webhookEventDataSchemas[event.type].safeParse(event.data);
	if (!parsed.success) for (const issue of parsed.error.issues) context.addIssue({ ...issue, path: ["data", ...issue.path] });
});

// ---- Rooms (section 9.8) ----

/** Media settings of a room media channel (coordinator room API). */
export const roomChannelMediaSettingsSchema = z.object({
	room_id: z.string().min(1).max(256),
	channel_id: z.string().min(1).max(256),
	/** The room's token project (Core-created, one per room). */
	project_id: projectId,
	delivery_profile: z.enum(["interactive", "stage", "broadcast"]),
	protection: z.object({ mode: z.enum(["e2ee", "public", "protected"]), key_provider: z.enum(["mls", "customer"]).nullable() }).strict(),
	/**
	 * true once a channel manager chose the protection; false (or absent from an older Core) while the
	 * secure default (`e2ee` with MLS keys) is in force. Set by Core, never by the update request.
	 */
	protection_explicit: z.boolean().optional(),
	/** Non-member token holders: signed by the room project's customer keys, `aud` = the project's token_audience. */
	token_audience: z.object({ enabled: z.boolean(), max_role: z.enum(TOKEN_ROLES), key_ids: z.array(z.string().regex(/^[A-Za-z0-9._-]{1,64}$/)).max(16) }).strict(),
	recording: z.object({ enabled: z.boolean(), dvr_window_s: int(0, 43_200) }).strict(),
	hls_output: z.boolean(),
	ladder: ladderSchema.nullable(),
	regions: z.array(region).min(1).max(9).nullable(),
	max_participants: int(1, 100_000).nullable(),
	authorization_epoch: int(1),
	updated_at: iso,
}).strict();
export const updateRoomChannelMediaSettingsSchema = roomChannelMediaSettingsSchema.omit({ room_id: true, channel_id: true, project_id: true,
	protection_explicit: true, updated_at: true }).extend({
	/** A ladder object, `"source"` (broadcast channels only, S52) or null (the default ladder). */
	ladder: ladderRequestSchema.nullable(),
}).partial().required({ authorization_epoch: true }).strict();

/** Live view of a room channel's (or a session's) media (Studio live page, CORE-4/9 data). */
export const mediaLiveViewSchema = z.object({
	session_id: sessionId,
	status: z.enum(["idle", "live", "ended"]),
	topology: mediaTopologySchema.nullable(),
	participants: int(),
	viewers_by_region: z.array(z.object({ region, viewers: int() }).strict()).max(9),
	qoe: z.object({ stall_ratio_ppm: int().nullable(), latency_ms_p50: int().nullable(), latency_ms_p95: int().nullable(),
		packet_loss_ppm_p50: int().nullable() }).strict(),
	bytes: z.object({ ingress: int(), egress: int() }).strict(),
	failures: z.array(z.object({ node_id: z.string(), at_ms: int(), reason: z.string().max(256) }).strict()).max(100),
	updated_at_ms: int(),
}).strict();

/** A member client label: the token identity becomes `member:<member_id>/<client>` (section 9.8). */
export const MEMBER_CLIENT_PATTERN = /^[a-z0-9-]{1,32}$/;
/** Client identities of one member in one session (each its own participant). */
export const MEMBER_MAX_CLIENTS = 8;
/** POST /rooms/{room}/channels/{channel}/media/token (member credentials). */
export const memberTokenRequestSchema = z.object({ role: z.enum(TOKEN_ROLES).optional(), ttl_s: int(60, 86_400).optional(),
	name: z.string().min(1).max(64).optional(), client: z.string().regex(MEMBER_CLIENT_PATTERN).optional() }).strict();
/** POST .../media/recordings/{recording_id}/playback-token body: optional member client label. */
export const playbackTokenRequestSchema = z.object({ client: z.string().regex(MEMBER_CLIENT_PATTERN).optional() }).strict();
export const memberTokenResponseSchema = z.object({
	token: z.string().startsWith("bmt1."),
	role: z.enum(TOKEN_ROLES),
	session_id: sessionId,
	project_id: projectId,
	directory_url: httpsUrl,
	expires_at_ms: int(),
}).strict();

/** POST .../media/recordings/{recording_id}/playback-token: a subscribe token for a recording. */
export const playbackTokenResponseSchema = z.object({ token: z.string().startsWith("bmt1."), recording_id: recordingId, directory_url: httpsUrl,
	expires_at_ms: int() }).strict();

// ---- Admin read APIs for the fleet dashboard (section 9.10) ----

export const adminCapacitySchema = z.object({
	workers: z.array(z.object({
		worker_id: printable,
		orchestrator_hotkey: printable,
		roles: z.array(z.string()),
		region_claim: region.nullable(),
		region_verified: region.nullable(),
		egress_mbps_verified: int().nullable(),
		load: workerCapacitySchema.shape.load,
		edge_hostname: z.string().nullable(),
		/** The features of the Worker's latest capacity report (section 10, e.g. `channel_ingest`, `media_bots`); absent: none. */
		features: workerCapacitySchema.shape.features,
		reported_at_ms: int(),
	}).strict()),
	totals: z.array(z.object({ role: z.string(), region, workers: int(), egress_mbps_verified: int(), egress_mbps_used: int() }).strict()),
}).strict();
export const adminSessionsSchema = z.object({
	sessions: z.array(z.object({
		session_id: z.string(),
		project_id: projectId.nullable(),
		room: z.object({ room_id: z.string(), channel_id: z.string() }).strict().nullable(),
		delivery_profile: z.enum(DELIVERY_PROFILES),
		topology_epoch: int(1),
		nodes_by_role: z.record(z.enum(NODE_ROLES), int()),
		participants: int(),
		viewers: int(),
		egress_bps: int(),
		started_at: iso.nullable(),
	}).strict()),
	next_cursor: z.string().nullable(),
}).strict();
export const AUDIT_CHECKS = ["availability", "latency", "segment_hash", "frame_compare", "relay_continuity"] as const;
export const adminAuditsSchema = z.object({
	audits: z.array(z.object({
		audit_id: z.string(),
		worker_id: printable,
		node_id: z.string().nullable(),
		session_id: z.string().nullable(),
		role: z.enum(NODE_ROLES),
		check: z.enum(AUDIT_CHECKS),
		result: z.enum(["passed", "failed"]),
		detail: z.string().max(1024).nullable(),
		at_ms: int(),
	}).strict()),
	next_cursor: z.string().nullable(),
}).strict();
export const adminPrismSchema = z.object({
	window_s: int(1),
	scores: z.array(z.object({
		worker_id: printable,
		role: z.enum(NODE_ROLES),
		delivered_minutes: z.number().nonnegative(),
		delivered_bytes: int(),
		qos: z.number().min(0).max(1),
		penalties: z.number().nonnegative(),
		score: z.number().nonnegative(),
	}).strict()),
}).strict();
