/**
 * End-to-end encrypted recordings (docs/media-delivery.md section 9.14, S85): the objects a `record` node writes
 * (SFrame chunks, timeline pages, signed index pages, recording.json), the recording key and its sealed epoch keys.
 * The Go mirror is go/mediacontracts/record.go; the vectors pin both.
 */
import { z } from "zod";

import { concat, decodeB64url, equalBytes, fromHex, hex, utf8 } from "./encoding.js";
import { hpkeOpen, hpkeSeal, HPKE_ENC_BYTES } from "./hpke.js";
import { RECORD_INDEX_SCHEMA, openEnvelope, type SignedEnvelope } from "./signed.js";
import { PARTICIPANT_KINDS, TOKEN_ROLES, TRACK_SOURCES } from "./token.js";
import { ed25519KeySchema } from "./topology.js";
import { sha256 } from "./webcrypto.js";
import { RECORDING_KEY_ID_PATTERN, RECORDING_MAX_GENERATIONS } from "./wire.js";

const int = (min = 0, max = Number.MAX_SAFE_INTEGER) => z.number().int().min(min).max(max);
const recordingId = z.string().regex(/^mrec_[0-9a-z]{26}$/);
const sessionId = z.string().regex(/^[A-Za-z0-9_-]{1,64}$/);
const nodeId = z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/);
const participantId = z.string().regex(/^p_[A-Za-z0-9_-]{1,40}$/);
const trackId = z.string().regex(/^t_[A-Za-z0-9_-]{1,40}$/);
const generation = int(1, RECORDING_MAX_GENERATIONS);

// ---- Recording key and sealed epoch keys ----

/** HPKE `info` of a sealed epoch key (9.14). */
export const RECORDING_KEY_INFO = "beam-media-recording-key/v1";
/** Length of an SFrame base key (7.6), the plaintext of a sealed key. */
export const RECORDING_BASE_KEY_BYTES = 16;

/** `recording_key_id`: the first 16 hex digits of SHA-256 of the recording key's 32 bytes. */
export async function recordingKeyId(publicKey: Uint8Array): Promise<string> {
	return hex((await sha256(publicKey)).subarray(0, 8));
}

/** AAD of a sealed key: UTF-8(session id) ‖ 0x00 ‖ uint64be(epoch) ‖ the 8 bytes of `recording_key_id`. */
export function recordingKeyAad(sessionId: string, epoch: bigint | number, keyId: string): Uint8Array {
	if (!RECORDING_KEY_ID_PATTERN.test(keyId)) throw new Error("recording_key_id is 16 lowercase hex digits");
	const value = BigInt(epoch);
	if (value < 0n || value >= 1n << 64n) throw new Error("epoch is a uint64");
	const epochBytes = new Uint8Array(8);
	new DataView(epochBytes.buffer).setBigUint64(0, value);
	return concat(utf8(sessionId), Uint8Array.of(0), epochBytes, fromHex(keyId));
}

/**
 * Seals an epoch's base key to the recording key (HPKE base mode, X25519 / HKDF-SHA256 / AES-128-GCM). `ephemeral`
 * is for vectors only.
 */
export async function sealRecordingKey(recordingKey: Uint8Array, sessionId: string, epoch: bigint | number, baseKey: Uint8Array,
	ephemeral?: Uint8Array): Promise<{ enc: Uint8Array; ciphertext: Uint8Array }> {
	if (baseKey.length !== RECORDING_BASE_KEY_BYTES) throw new Error("a base key is 16 bytes");
	const aad = recordingKeyAad(sessionId, epoch, await recordingKeyId(recordingKey));
	const sealed = await hpkeSeal(recordingKey, utf8(RECORDING_KEY_INFO), aad, baseKey, ephemeral);
	return { enc: sealed.subarray(0, HPKE_ENC_BYTES), ciphertext: sealed.subarray(HPKE_ENC_BYTES) };
}

/** The base key, or null when the entry does not open (another key, session, epoch or a modified entry). */
export async function openRecordingKey(privateKey: Uint8Array, sessionId: string, epoch: bigint | number, keyId: string,
	enc: Uint8Array, ciphertext: Uint8Array): Promise<Uint8Array | null> {
	const opened = await hpkeOpen(privateKey, utf8(RECORDING_KEY_INFO), recordingKeyAad(sessionId, epoch, keyId), concat(enc, ciphertext));
	return opened?.length === RECORDING_BASE_KEY_BYTES ? opened : null;
}

const b64url32 = z.string().regex(/^[A-Za-z0-9_-]{43}$/).refine((value) => decodeB64url(value)?.length === 32, "32 bytes, B64URL");
/**
 * `POST /v1/media/recording-keys` (media token) and `POST /v1/media/sessions/{session_id}/recording-keys` (API key):
 * one sealed base key of epoch `epoch` of the live session.
 */
export const recordingKeyPostSchema = z.object({
	session_id: z.string().regex(/^msn_[0-9a-z]{26}$/),
	epoch: int(),
	recording_key_id: z.string().regex(RECORDING_KEY_ID_PATTERN),
	enc: b64url32,
	ciphertext: b64url32,
}).strict();
export type RecordingKeyPost = z.infer<typeof recordingKeyPostSchema>;

// ---- SFrame chunks (beam-sframe-chunk/v1) ----

export const SFRAME_CHUNK_SCHEMA = "beam-sframe-chunk/v1";
/** The 4 bytes that open every chunk. */
export const SFRAME_CHUNK_MAGIC = utf8("BSF1");
/** u32be length, u64be at_us, u32be rtp_timestamp, u8 layer, u8 flags. */
export const SFRAME_CHUNK_RECORD_HEADER_BYTES = 18;
/** A chunk closes once it holds this many bytes of records, or SFRAME_CHUNK_MAX_MS of frames. */
export const SFRAME_CHUNK_CLOSE_BYTES = 4_194_304;
export const SFRAME_CHUNK_MAX_MS = 10_000;
/** Largest SFrame frame a record node stores. */
export const SFRAME_CHUNK_MAX_FRAME_BYTES = 1_048_576;
/** flags bit 0: a key frame, read from the clear prefix (S7). */
export const SFRAME_CHUNK_FLAG_KEY_FRAME = 0x01;
/** flags bit 1: the first frame after a gap in the track or a layer switch. */
export const SFRAME_CHUNK_FLAG_DISCONTINUITY = 0x02;
const SFRAME_CHUNK_FLAGS_KNOWN = SFRAME_CHUNK_FLAG_KEY_FRAME | SFRAME_CHUNK_FLAG_DISCONTINUITY;

export interface SFrameChunkRecord {
	/** When the record node received the frame's last packet, in unix microseconds. */
	at_us: bigint;
	rtp_timestamp: number;
	/** Simulcast layer index, 0 lowest; 0 for audio. */
	layer: number;
	flags: number;
	/** The SFrame frame as received: header, ciphertext and tag. */
	frame: Uint8Array;
}

/** A chunk's bytes: the magic, then each record. */
export function encodeSFrameChunk(records: readonly SFrameChunkRecord[]): Uint8Array {
	const parts: Uint8Array[] = [SFRAME_CHUNK_MAGIC];
	for (const record of records) {
		const header = new Uint8Array(SFRAME_CHUNK_RECORD_HEADER_BYTES);
		const view = new DataView(header.buffer);
		view.setUint32(0, record.frame.length);
		view.setBigUint64(4, record.at_us);
		view.setUint32(12, record.rtp_timestamp);
		view.setUint8(16, record.layer);
		view.setUint8(17, record.flags);
		parts.push(header, record.frame);
	}
	return concat(...parts);
}

/**
 * A chunk's records, or null when it is not a well-formed chunk: wrong magic, a truncated record, an empty or oversized
 * frame, a layer above 2, unknown flag bits, or `at_us` going backwards.
 */
export function parseSFrameChunk(bytes: Uint8Array): SFrameChunkRecord[] | null {
	if (bytes.length < SFRAME_CHUNK_MAGIC.length || !equalBytes(bytes.subarray(0, SFRAME_CHUNK_MAGIC.length), SFRAME_CHUNK_MAGIC)) return null;
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	const records: SFrameChunkRecord[] = [];
	let offset = SFRAME_CHUNK_MAGIC.length;
	let last = 0n;
	while (offset < bytes.length) {
		if (bytes.length - offset < SFRAME_CHUNK_RECORD_HEADER_BYTES) return null;
		const length = view.getUint32(offset);
		const atUs = view.getBigUint64(offset + 4);
		const layer = view.getUint8(offset + 16);
		const flags = view.getUint8(offset + 17);
		if (length === 0 || length > SFRAME_CHUNK_MAX_FRAME_BYTES || layer > 2 || (flags & ~SFRAME_CHUNK_FLAGS_KNOWN) !== 0 || atUs < last) return null;
		const start = offset + SFRAME_CHUNK_RECORD_HEADER_BYTES;
		if (bytes.length - start < length) return null;
		records.push({ at_us: atUs, rtp_timestamp: view.getUint32(offset + 12), layer, flags, frame: bytes.subarray(start, start + length) });
		last = atUs;
		offset = start + length;
	}
	return records;
}

// ---- Object names under g<generation>/ ----

export const RECORD_CHUNK_URI_PATTERN = /^tracks\/t_[A-Za-z0-9_-]{1,40}\/c(0|[1-9][0-9]{0,8})\.sfr$/;
export const RECORD_TIMELINE_URI_PATTERN = /^timeline\/t(0|[1-9][0-9]{0,8})\.json$/;
export const RECORD_INDEX_URI_PATTERN = /^index-(0|[1-9][0-9]{0,8})\.json$/;
export function recordChunkUri(track: string, chunk: number): string {
	return `tracks/${track}/c${chunk}.sfr`;
}
export function recordTimelineUri(page: number): string {
	return `timeline/t${page}.json`;
}
export function recordIndexUri(page: number): string {
	return `index-${page}.json`;
}

// ---- Timeline pages (beam-media-record-timeline/v1) ----

export const RECORD_TIMELINE_SCHEMA = "beam-media-record-timeline/v1";
export const RECORD_TIMELINE_PAGE_MAX_EVENTS = 1_024;
/** Participants and tracks a `state` event lists at most. */
export const RECORD_STATE_MAX_PARTICIPANTS = 1_000;
export const RECORD_STATE_MAX_TRACKS = 2_000;

/** A participant by identity only: no `name`, no `meta` (9.14). */
const timelineParticipantSchema = z.object({
	participant_id: participantId,
	identity: z.string().regex(/^[\x21-\x7e]{1,128}$/),
	kind: z.enum(PARTICIPANT_KINDS),
	role: z.enum(TOKEN_ROLES),
}).strict();
const timelineTrackSchema = z.object({
	track_id: trackId,
	participant_id: participantId,
	kind: z.enum(["audio", "video"]),
	source: z.enum(TRACK_SOURCES),
	codec: z.enum(["opus", "vp8", "vp9", "h264", "h265", "av1"]),
	muted: z.boolean(),
}).strict();
const at = <K extends string, T extends z.ZodRawShape>(type: K, shape: T) => z.object({ type: z.literal(type), at_ms: int(), ...shape }).strict();
export const recordTimelineEventSchema = z.discriminatedUnion("type", [
	at("state", {
		participants: z.array(timelineParticipantSchema).max(RECORD_STATE_MAX_PARTICIPANTS),
		tracks: z.array(timelineTrackSchema).max(RECORD_STATE_MAX_TRACKS),
	}),
	at("participant_joined", { participant: timelineParticipantSchema }),
	at("participant_left", { participant_id: participantId }),
	at("track_published", { track: timelineTrackSchema }),
	at("track_unpublished", { track_id: trackId, participant_id: participantId }),
	at("track_muted", { track_id: trackId, participant_id: participantId }),
	at("track_unmuted", { track_id: trackId, participant_id: participantId }),
	at("active_speakers", {
		speakers: z.array(z.object({ participant_id: participantId, track_id: trackId }).strict()).max(16),
		dominant_id: participantId.nullable(),
	}),
]);
export type RecordTimelineEvent = z.infer<typeof recordTimelineEventSchema>;

export const recordTimelinePageSchema = z.object({
	schema_version: z.literal(RECORD_TIMELINE_SCHEMA),
	recording_id: recordingId,
	generation,
	page: int(),
	events: z.array(recordTimelineEventSchema).min(1).max(RECORD_TIMELINE_PAGE_MAX_EVENTS),
}).strict().superRefine((page, context) => {
	page.events.forEach((event, index) => {
		const first = page.page === 0 && index === 0;
		if (first !== (event.type === "state")) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["events", index, "type"], message: "a generation's first page opens with its only state event" });
		}
		if (index > 0 && event.at_ms < page.events[index - 1]!.at_ms) {
			context.addIssue({ code: z.ZodIssueCode.custom, path: ["events", index, "at_ms"], message: "events are in order of at_ms" });
		}
	});
});
export type RecordTimelinePage = z.infer<typeof recordTimelinePageSchema>;

// ---- Index pages (beam-media-record-index/v1, signed) ----

export const RECORD_INDEX_PAGE_MAX_ENTRIES = 2_048;
export const recordIndexEntrySchema = z.object({
	uri: z.string().refine((uri) => RECORD_CHUNK_URI_PATTERN.test(uri) || RECORD_TIMELINE_URI_PATTERN.test(uri), "a chunk or timeline page"),
	sha256: z.string().regex(/^[0-9a-f]{64}$/),
	bytes: int(1),
}).strict();
export const recordIndexPageSchema = z.object({
	schema_version: z.literal(RECORD_INDEX_SCHEMA),
	recording_id: recordingId,
	/** The live session the generation recorded. */
	session_id: sessionId,
	/** The record node that wrote and signed the page. */
	node_id: nodeId,
	generation,
	page: int(),
	/** true on the generation's last page once it is finalised. */
	ended: z.boolean(),
	entries: z.array(recordIndexEntrySchema).max(RECORD_INDEX_PAGE_MAX_ENTRIES),
}).strict().superRefine((page, context) => {
	const seen = new Set<string>();
	page.entries.forEach((entry, index) => {
		if (seen.has(entry.uri)) context.addIssue({ code: z.ZodIssueCode.custom, path: ["entries", index, "uri"], message: "duplicate uri" });
		seen.add(entry.uri);
	});
});
export type RecordIndexPage = z.infer<typeof recordIndexPageSchema>;

export type RecordIndexErrorCode = "envelope_invalid" | "index_mismatch";
export class RecordIndexError extends Error {
	constructor(readonly code: RecordIndexErrorCode, message: string) {
		super(message);
	}
}

/**
 * Opens a signed index page with its generation's `manifest_keys` entry and checks that it belongs to that recording,
 * live session, node and generation. Throws RecordIndexError.
 */
export async function openRecordIndexPage(envelope: SignedEnvelope, expected: { recording_id: string; session_id: string; node_id: string;
	public_key: Uint8Array; generation: number }): Promise<RecordIndexPage> {
	const payload = await openEnvelope(envelope, RECORD_INDEX_SCHEMA, expected.public_key);
	if (!payload) throw new RecordIndexError("envelope_invalid", "the index page's envelope does not verify");
	let parsed: unknown;
	try {
		parsed = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(payload));
	} catch {
		throw new RecordIndexError("envelope_invalid", "the index page is not JSON");
	}
	const page = recordIndexPageSchema.safeParse(parsed);
	if (!page.success) throw new RecordIndexError("envelope_invalid", "the index page does not match beam-media-record-index/v1");
	const value = page.data;
	if (value.recording_id !== expected.recording_id || value.session_id !== expected.session_id || value.node_id !== expected.node_id || value.generation !== expected.generation) {
		throw new RecordIndexError("index_mismatch", "the index page belongs to another recording, session, node or generation");
	}
	return value;
}

/** Whether body is the object a verified index page lists under uri. */
export async function checkRecordObject(page: Pick<RecordIndexPage, "entries">, uri: string, body: Uint8Array): Promise<boolean> {
	const entry = page.entries.find((candidate) => candidate.uri === uri);
	if (!entry || entry.bytes !== body.length) return false;
	return equalBytes(await sha256(body), fromHex(entry.sha256));
}

// ---- recording.json of an SFrame recording (beam-media-sframe-recording/v1) ----

export const SFRAME_RECORDING_FILE_SCHEMA = "beam-media-sframe-recording/v1";
export const SFRAME_RECORDING_MAX_TRACKS = 2_000;
export const sframeRecordingFileSchema = z.object({
	schema_version: z.literal(SFRAME_RECORDING_FILE_SCHEMA),
	recording_id: recordingId,
	session_id: sessionId,
	generation,
	record_node_id: nodeId,
	record_node_key: ed25519KeySchema,
	/** false at a checkpoint, true once the node finalised the generation. */
	complete: z.boolean(),
	started_at_ms: int(),
	duration_ms: int(),
	bytes: int(),
	/** Each track the generation wrote, with its chunk count (chunks c0 to c<chunks-1>). */
	tracks: z.array(z.object({ track_id: trackId, chunks: int(1) }).strict()).max(SFRAME_RECORDING_MAX_TRACKS),
	timeline_pages: int(1),
	index_pages: int(1),
	updated_at_ms: int(),
}).strict().superRefine((file, context) => {
	const seen = new Set<string>();
	file.tracks.forEach((track, index) => {
		if (seen.has(track.track_id)) context.addIssue({ code: z.ZodIssueCode.custom, path: ["tracks", index, "track_id"], message: "duplicate track_id" });
		seen.add(track.track_id);
	});
});
export type SFrameRecordingFile = z.infer<typeof sframeRecordingFileSchema>;
