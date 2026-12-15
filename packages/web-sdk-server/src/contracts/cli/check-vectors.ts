/**
 * Checks every vector file of packages/media-contracts/vectors against the TypeScript
 * implementation (the Go side: go run ./packages/media-contracts/go/cmd/media-vectors check).
 *
 *   node dist/cli/check-vectors.js [vector-dir]
 */
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { b64url, decodeB64url, fromHex, hex, utf8 } from "../encoding.js";
import {
	decodeSFrameHeader,
	deriveCustomerBaseKey,
	deriveSFrameKeySalt,
	encodeSFrameHeader,
	mlsExporter,
	SFRAME_RECEIVER_MAX_KIDS,
	SFRAME_RECEIVER_MAX_TOMBSTONES,
	SFrameError,
	SFrameReceiver,
	SFrameSender,
	SFrameSessionReceivers,
	sframeDecrypt,
	sframeEncrypt,
	sframeKid,
	sframeProtectFrame,
	sframeUnprotectFrame,
	splitSFrameKid,
	type SFrameCodec,
} from "../sframe.js";
import {
	channelIngestHostname,
	channelIngestUrls,
	checkSegment,
	edgeHostname,
	edgeLabel,
	ManifestError,
	mintPlaybackCredential,
	PlaybackCredentialError,
	verifyPlaybackCredential,
	openEnvelope,
	signEnvelope,
	signWebhook,
	verifySegmentManifest,
	verifyWebhook,
	WebhookError,
	type EnvelopeSchema,
	type SignedEnvelope,
} from "../signed.js";
import { authorizeToken, E2EE_MEMBERS_ONLY, IngestGrantError, ingestGrantClaims, IngestGrantNonces, membersOnlyRefused, mintToken, TokenError,
	TokenVerifier, verifyToken, type TokenClaims, type TokenRole, type TokenVerifyContext } from "../token.js";
import { hpkeOpen, hpkeSeal } from "../hpke.js";
import { mintReceiptGrant, ReceiptConnection, ReceiptError, ReceiptGrantError, receiptSigningInput, receiptWireError, RtcClientMediaTotal, rtcClientMediaBytes, signReceipt, verifyReceipt,
	verifyReceiptGrant } from "../receipts.js";
import { playbackTag, requestPlaybackTag, tagMediaPlaylist } from "../signed.js";
import { checkRecordObject, encodeSFrameChunk, openRecordIndexPage, openRecordingKey, parseSFrameChunk, RecordIndexError, recordIndexPageSchema,
	recordingKeyAad, recordingKeyId, recordingKeyPostSchema, recordTimelinePageSchema, sealRecordingKey, sframeRecordingFileSchema,
	type RecordIndexPage, type SFrameChunkRecord } from "../record.js";
import { isCpuLadder, ladderEncoderSessions, ladderNeedsEncoder, ladderSchema, topologyIssuePaths } from "../topology.js";
import * as usage from "../usage.js";
import { ed25519PublicKey, importEd25519Seed, x25519PublicKey } from "../webcrypto.js";
import * as wire from "../wire.js";
import { segmentManifestSchema, usageReportSchema } from "../wire.js";

const WIRE_SCHEMAS: Record<string, { safeParse(value: unknown): { success: boolean; error?: { issues: { path: (string | number)[] }[] } } }> = {
	join_request: wire.joinRequestSchema,
	join_response: wire.joinResponseSchema,
	node_runtime: wire.nodeRuntimeSchema,
	ice_response: wire.iceResponseSchema,
	capacity_report: wire.mediaCapacityReportSchema,
	qoe_beacon: wire.qoeBeaconSchema,
	media_keys: wire.mediaKeysSchema,
	clearkey_request: wire.clearKeyRequestSchema,
	clearkey_response: wire.clearKeyResponseSchema,
	cert_result: wire.mediaCertResultSchema,
	server_event: wire.serverEventSchema,
	client_command: wire.clientCommandSchema,
	session_event: wire.mediaSessionEventSchema,
	webhook_body: wire.webhookBodySchema,
	media_project: wire.mediaProjectSchema,
	media_session: wire.mediaSessionSchema,
	media_session_billing: wire.mediaSessionBillingSchema,
	stream_key: wire.streamKeySchema,
	room_channel_media_settings: wire.roomChannelMediaSettingsSchema,
	live_view: wire.mediaLiveViewSchema,
	member_token_response: wire.memberTokenResponseSchema,
	admin_capacity: wire.adminCapacitySchema,
	admin_sessions: wire.adminSessionsSchema,
	admin_audits: wire.adminAuditsSchema,
	admin_prism: wire.adminPrismSchema,
	topology_update: wire.mediaTopologyUpdateSchema,
	api_error: wire.mediaApiErrorSchema,
	capacity_report_ack: wire.mediaCapacityReportAckSchema,
	usage_report_ack: wire.mediaUsageReportAckSchema,
	session_event_ack: wire.mediaSessionEventAckSchema,
	cert_request_ack: wire.mediaCertRequestAckSchema,
	member_token_request: wire.memberTokenRequestSchema,
	playback_token_request: wire.playbackTokenRequestSchema,
	node_recording: wire.nodeRecordingSchema,
	recording_file: wire.recordingFileSchema,
	bucket_access: wire.bucketAccessSchema,
	bucket_sign_request: wire.bucketSignRequestSchema,
	bucket_sign_response: wire.bucketSignResponseSchema,
	node_offer_request: wire.mediaNodeOfferRequestSchema,
	node_offer_request_ack: wire.mediaNodeOfferRequestAckSchema,
	ladder_request: wire.ladderRequestSchema,
	media_channel: wire.mediaChannelSchema,
	media_channel_list: wire.mediaChannelListSchema,
	create_channel_request: wire.createChannelRequestSchema,
	update_channel_request: wire.updateChannelRequestSchema,
	usage_row: wire.usageRowSchema,
	detailed_usage_row: wire.detailedUsageRowSchema,
	usage_answer: wire.usageAnswerSchema,
	detailed_usage_answer: wire.detailedUsageAnswerSchema,
	receipt_post: wire.receiptPostSchema,
	hls_receipt_post: wire.hlsReceiptPostSchema,
	hls_receipt_answer: wire.hlsReceiptAnswerSchema,
	usage_report_v2_message: usage.mediaUsageReportV2MessageSchema,
	recording: wire.recordingSchema,
	create_session_request: wire.createSessionRequestSchema,
	recording_key_post: recordingKeyPostSchema,
};

const dir = process.argv[2] ?? join(dirname(fileURLToPath(import.meta.url)), "../../vectors");
const failures: string[] = [];
const counts: Record<string, number> = {};
const count = (set: string) => { counts[set] = (counts[set] ?? 0) + 1; };
const fail = (message: string) => { failures.push(message); };
type Json = any;
const load = (name: string): Json => JSON.parse(readFileSync(join(dir, name), "utf8"));
const u64 = (value: string): bigint => {
	if (!/^[0-9a-f]{16}$/.test(value)) throw new Error(`bad u64 ${value}`);
	return BigInt(`0x${value}`);
};
const u64hex = (value: bigint) => value.toString(16).padStart(16, "0");

function deepEqual(left: unknown, right: unknown): boolean {
	if (typeof left !== typeof right) return false;
	if (Array.isArray(left) && Array.isArray(right)) return left.length === right.length && left.every((item, index) => deepEqual(item, right[index]));
	if (left && right && typeof left === "object") {
		const leftKeys = Object.keys(left).sort();
		const rightKeys = Object.keys(right as object).sort();
		return deepEqual(leftKeys, rightKeys) && leftKeys.every((key) => deepEqual((left as Json)[key], (right as Json)[key]));
	}
	return left === right;
}

async function checkTokens(): Promise<void> {
	const file = load("beam-media-token-v1.json");
	const signers = new Map<string, CryptoKey>();
	for (const key of file.keys) {
		const signer = await importEd25519Seed(fromHex(key.seed));
		signers.set(key.kid, signer);
		if (b64url(await ed25519PublicKey(signer)) !== key.public_key) fail(`token key ${key.kid}: public key does not match its seed`);
	}
	const fileKeys = new Map<string, Json>(file.keys.map((key: Json) => [key.kid, key]));
	const context = (override: Json): TokenVerifyContext => {
		const merged = { ...file.context, ...(override ?? {}) };
		return { audience: merged.audience, project: merged.project, session: merged.session, now: merged.now, deny: merged.deny,
			keys: merged.keys.map((kid: string) => ({ kid, public_key: fileKeys.get(kid)?.public_key ?? "",
				...(fileKeys.get(kid)?.max_role ? { max_role: fileKeys.get(kid).max_role } : {}) })) };
	};
	for (const vector of file.valid) {
		count("token");
		let claims: TokenClaims;
		try {
			claims = await verifyToken(vector.token, context(vector.context));
		} catch (error) {
			fail(`token valid/${vector.name}: verify: ${String(error)}`);
			continue;
		}
		if (!deepEqual(claims, vector.claims)) fail(`token valid/${vector.name}: claims differ: ${JSON.stringify(claims)}`);
		if (vector.mint) {
			const minted = await mintToken(vector.claims, signers.get(vector.signing_kid)!).catch((error) => String(error));
			if (minted !== vector.token) fail(`token valid/${vector.name}: minted token differs`);
		}
		for (const step of vector.authorize) {
			let got = "ok";
			try {
				authorizeToken(claims, step.role as TokenRole, step.track);
			} catch (error) {
				got = error instanceof TokenError ? error.code : String(error);
			}
			if (got !== step.expect) fail(`token valid/${vector.name}: authorize ${step.role} ${step.track}: got ${got}, want ${step.expect}`);
		}
	}
	for (const vector of file.invalid) {
		count("token");
		let got = "ok";
		try {
			await verifyToken(vector.token, context(vector.context));
		} catch (error) {
			got = error instanceof TokenError ? error.code : String(error);
		}
		if (got !== vector.expect) fail(`token invalid/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	if (!file.admission?.length) fail("token admission: no vectors");
	for (const vector of file.admission ?? []) {
		count("token");
		const got = membersOnlyRefused(vector.protection, vector.identity) ? E2EE_MEMBERS_ONLY : "ok";
		if (got !== vector.expect) fail(`token admission/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	// Ingest grants (section 9.4, S60): TokenVerifier.verifyIngestGrant with the node's keys, id and nonce memory.
	if (!file.ingest_grant?.length) fail("token ingest_grant: no vectors");
	for (const vector of file.ingest_grant ?? []) {
		count("token");
		const verifyContext = context(vector.context);
		if (vector.mint) {
			const claims = ingestGrantClaims({ audience: verifyContext.audience, kid: vector.mint.kid, project: verifyContext.project,
				session: verifyContext.session, streamKeyId: vector.mint.stream_key_id, nodeId: vector.mint.node_id, iat: vector.mint.iat,
				nonce: vector.mint.nonce });
			const minted = await mintToken(claims, signers.get(vector.mint.kid)!).catch((error) => String(error));
			if (minted !== vector.token) fail(`token ingest_grant/${vector.name}: minted grant differs`);
		}
		const nonces = new IngestGrantNonces(vector.nonces_max ?? undefined);
		for (const used of vector.used_nonces) nonces.use(used, verifyContext.now + 3600, verifyContext.now);
		let got = "ok";
		let keyId = "";
		try {
			const verifier = new TokenVerifier(verifyContext);
			keyId = (await verifier.verifyIngestGrant(vector.token, verifyContext.now, { streamKeyIds: vector.stream_key_ids, nodeId: vector.node_id, nonces })).streamKeyId;
		} catch (error) {
			got = error instanceof TokenError || error instanceof IngestGrantError ? error.code : String(error);
		}
		if (got !== vector.expect || (got === "ok" && keyId !== vector.stream_key_id)) {
			fail(`token ingest_grant/${vector.name}: got ${got} ${keyId}, want ${vector.expect}`);
		}
	}
	if (!file.ingest_grant_nonces?.steps?.length) fail("token ingest_grant_nonces: no vectors");
	const nonces = new IngestGrantNonces(file.ingest_grant_nonces?.max);
	(file.ingest_grant_nonces?.steps ?? []).forEach((step: Json, index: number) => {
		count("token");
		const got = nonces.use(step.nonce, step.exp, step.now);
		if (got !== step.expect) fail(`token ingest_grant_nonces step ${index}: got ${got}, want ${step.expect}`);
	});
}

function checkTopology(): void {
	const file = load("media-topology-v1.json");
	for (const vector of file.valid) {
		count("topology");
		const paths = topologyIssuePaths(vector.topology);
		if (paths.length) fail(`topology valid/${vector.name}: issues at ${paths.join(", ")}`);
	}
	for (const vector of file.invalid) {
		count("topology");
		const paths = topologyIssuePaths(vector.topology);
		if (!paths.includes(vector.expect_path)) fail(`topology invalid/${vector.name}: issues at [${paths.join(", ")}], want ${JSON.stringify(vector.expect_path)}`);
	}
	for (const vector of file.ladders) {
		count("topology");
		const parsed = ladderSchema.safeParse(vector.ladder);
		if (!parsed.success) {
			fail(`topology ladder/${vector.name}: ${parsed.error.issues[0]?.message}`);
			continue;
		}
		const got = [ladderNeedsEncoder(parsed.data), isCpuLadder(parsed.data), ladderEncoderSessions(parsed.data)];
		const want = [vector.needs_encoder, vector.cpu_ladder, vector.encoder_sessions];
		if (got.some((value, index) => value !== want[index])) fail(`topology ladder/${vector.name}: needs_encoder, cpu_ladder, encoder_sessions ${got.join(", ")}; want ${want.join(", ")}`);
	}
}

const sframeCode = (error: unknown): string => (error instanceof SFrameError ? error.code : String(error));

async function checkSFrame(): Promise<void> {
	const file = load("beam-sframe-v1.json");
	for (const vector of file.kids) {
		count("sframe");
		const kid = sframeKid(vector.sender_slot, vector.instance, vector.sender_index, BigInt(vector.epoch));
		if (u64hex(kid) !== vector.kid || hex(encodeSFrameHeader(kid, 0n)) !== vector.header_ctr_0) fail(`sframe kid ${vector.kid}: composed ${u64hex(kid)}`);
		const split = splitSFrameKid(kid);
		if (split.senderSlot !== vector.sender_slot || split.instance !== vector.instance || split.senderIndex !== vector.sender_index ||
			split.epochBits !== Number(BigInt(vector.epoch) & 0xffn)) {
			fail(`sframe kid ${vector.kid}: split differs`);
		}
	}
	for (const vector of file.derivations) {
		count("sframe");
		const { key, salt } = await deriveSFrameKeySalt(u64(vector.kid), fromHex(vector.base_key));
		if (hex(key) !== vector.sframe_key || hex(salt) !== vector.sframe_salt) fail(`sframe derivation ${vector.kid} differs`);
	}
	for (const vector of file.frames) {
		count("sframe");
		const baseKey = fromHex(vector.base_key);
		const kid = u64(vector.kid);
		const ctr = u64(vector.ctr);
		const codec = vector.codec as SFrameCodec | null;
		const protectedFrame = codec === null
			? await sframeEncrypt(baseKey, kid, ctr, fromHex(vector.metadata), fromHex(vector.plaintext))
			: await sframeProtectFrame(codec, baseKey, kid, ctr, fromHex(vector.plaintext));
		if (hex(protectedFrame) !== vector.protected) fail(`sframe frame/${vector.name}: protect differs`);
		const keys = (candidate: bigint) => (candidate === kid ? baseKey : null);
		try {
			const plaintext = codec === null
				? (await sframeDecrypt(keys, fromHex(vector.metadata), fromHex(vector.protected))).plaintext
				: (await sframeUnprotectFrame(codec, keys, fromHex(vector.protected))).frame;
			if (hex(plaintext) !== vector.plaintext) fail(`sframe frame/${vector.name}: unprotect differs`);
		} catch (error) {
			fail(`sframe frame/${vector.name}: unprotect failed: ${sframeCode(error)}`);
		}
	}
	for (const vector of file.failures) {
		count("sframe");
		const baseKey = fromHex(vector.base_key);
		const keyKid = u64(vector.key_kid);
		const keys = (candidate: bigint) => (candidate === keyKid ? baseKey : null);
		let got = "ok";
		try {
			if (vector.codec === null) await sframeDecrypt(keys, fromHex(vector.metadata), fromHex(vector.protected));
			else await sframeUnprotectFrame(vector.codec, keys, fromHex(vector.protected));
		} catch (error) {
			got = sframeCode(error);
		}
		if (got !== vector.expect) fail(`sframe failure/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	for (const vector of file.mls_exporter) {
		count("sframe");
		const output = await mlsExporter(fromHex(vector.exporter_secret), fromHex(vector.label), fromHex(vector.context), vector.length);
		if (hex(output) !== vector.output) fail(`sframe mls_exporter/${vector.name} differs`);
	}
	for (const vector of file.customer_keys) {
		count("sframe");
		const key = await deriveCustomerBaseKey(fromHex(vector.master_secret), vector.session_id, BigInt(vector.epoch));
		if (hex(key) !== vector.base_key) fail(`sframe customer key epoch ${vector.epoch} differs`);
	}
	for (const vector of file.sender_sequences) {
		count("sframe");
		const sender = new SFrameSender(vector.codec, vector.sender_index, vector.sender_slot, vector.instance);
		const receiver = new SFrameReceiver(vector.codec);
		for (const [index, frame] of (vector.frames as string[]).entries()) {
			const baseKey = fromHex(vector.base_keys[index]);
			const protectedFrame = await sender.protect(BigInt(vector.epochs[index]), baseKey, fromHex(frame));
			if (hex(protectedFrame) !== vector.protected[index]) fail(`sframe sender/${vector.name} frame ${index}: protect differs`);
			receiver.setEpoch(BigInt(vector.epochs[index]), baseKey);
			try {
				const received = await receiver.unprotect(fromHex(vector.protected[index]));
				if (hex(received.frame) !== frame) fail(`sframe sender/${vector.name} frame ${index}: receive differs`);
			} catch (error) {
				fail(`sframe sender/${vector.name} frame ${index}: receive failed: ${sframeCode(error)}`);
			}
		}
	}
	// Overlapping protect() calls on one sender must get distinct counters (counters are reserved
	// before the first await).
	{
		count("sframe");
		const sender = new SFrameSender("opus", 1, 1, 7);
		const frames = await Promise.all(Array.from({ length: 8 }, () => sender.protect(9n, fromHex("8f3c1a5e9b2d4f6071829304a5b6c7d8"), Uint8Array.of(1, 2, 3))));
		const counters = new Set(frames.map((frame) => decodeSFrameHeader(frame).ctr));
		if (counters.size !== frames.length) fail(`sframe concurrent sender: ${frames.length} frames used ${counters.size} distinct counters`);
	}
	for (const vector of file.replay) {
		count("sframe");
		const receiver = new SFrameReceiver(vector.codec);
		receiver.setEpoch(BigInt(vector.epoch), fromHex(vector.base_key));
		for (const [index, step] of (vector.steps as { install?: { epoch: number; base_key: string }; protected: string; expect: string }[]).entries()) {
			if (step.install) {
				receiver.setEpoch(BigInt(step.install.epoch), fromHex(step.install.base_key));
				continue;
			}
			let got = "ok";
			try {
				await receiver.unprotect(fromHex(step.protected));
			} catch (error) {
				got = sframeCode(error);
			}
			if (got !== step.expect) fail(`sframe replay/${vector.name} step ${index}: got ${got}, want ${step.expect}`);
		}
	}
	type LimitStep = { install?: { epoch: number; base_key: string }; remove?: number; kid_count?: number; tombstone_count?: number;
		protected?: string; expect?: string };
	const limits = (file.receiver_limits ?? []) as { name: string; codec: SFrameCodec; max_kids: number; max_tombstones: number; epoch: number;
		base_key: string; steps: LimitStep[] }[];
	if (limits.length === 0) fail("sframe receiver_limits: no vectors");
	if (!limits.some((vector) => vector.max_kids === SFRAME_RECEIVER_MAX_KIDS && vector.max_tombstones === SFRAME_RECEIVER_MAX_TOMBSTONES)) {
		fail(`sframe receiver_limits: no case at the contract bounds (${SFRAME_RECEIVER_MAX_KIDS} KIDs, ${SFRAME_RECEIVER_MAX_TOMBSTONES} tombstones)`);
	}
	for (const vector of limits) {
		count("sframe");
		const receiver = new SFrameReceiver(vector.codec, { maxKids: vector.max_kids, maxTombstones: vector.max_tombstones });
		receiver.setEpoch(BigInt(vector.epoch), fromHex(vector.base_key));
		for (const [index, step] of vector.steps.entries()) {
			if (step.install) {
				receiver.setEpoch(BigInt(step.install.epoch), fromHex(step.install.base_key));
			} else if (step.remove !== undefined) {
				receiver.removeEpoch(BigInt(step.remove));
			} else if (step.kid_count !== undefined) {
				if (receiver.kidCount !== step.kid_count) fail(`sframe receiver_limits/${vector.name} step ${index}: ${receiver.kidCount} KIDs held, want ${step.kid_count}`);
			} else if (step.tombstone_count !== undefined) {
				if (receiver.tombstoneCount !== step.tombstone_count) {
					fail(`sframe receiver_limits/${vector.name} step ${index}: ${receiver.tombstoneCount} tombstones held, want ${step.tombstone_count}`);
				}
			} else {
				let got = "ok";
				try {
					await receiver.unprotect(fromHex(step.protected!));
				} catch (error) {
					got = sframeCode(error);
				}
				if (got !== step.expect) fail(`sframe receiver_limits/${vector.name} step ${index}: got ${got}, want ${step.expect}`);
			}
		}
	}
	// Receiver lifetime (section 7.5): one receive state per session key context, kept across
	// reconnects, so a frame received before a reconnect is refused when replayed after it.
	type Install = { epoch: number; base_key: string };
	type ReconnectStep = { install?: Install; remove?: number; reconnect?: Install[]; protected?: string; expect?: string };
	const reconnects = (file.reconnect ?? []) as { name: string; session_id: string; codec: SFrameCodec; epoch: number; base_key: string;
		steps: ReconnectStep[] }[];
	if (reconnects.length === 0) fail("sframe reconnect: no vectors");
	for (const vector of reconnects) {
		count("sframe");
		const session = new SFrameSessionReceivers(vector.session_id);
		session.setEpoch(BigInt(vector.epoch), fromHex(vector.base_key));
		let slot = session.receiver(vector.codec);
		for (const [index, step] of vector.steps.entries()) {
			if (step.install) {
				session.setEpoch(BigInt(step.install.epoch), fromHex(step.install.base_key));
			} else if (step.remove !== undefined) {
				session.removeEpoch(BigInt(step.remove));
			} else if (step.reconnect) {
				const next = session.receiver(vector.codec);
				if (next !== slot) fail(`sframe reconnect/${vector.name} step ${index}: the new connection got another receiver`);
				slot = next;
				for (const install of step.reconnect) session.setEpoch(BigInt(install.epoch), fromHex(install.base_key));
			} else {
				let got = "ok";
				try {
					await slot.unprotect(fromHex(step.protected!));
				} catch (error) {
					got = sframeCode(error);
				}
				if (got !== step.expect) fail(`sframe reconnect/${vector.name} step ${index}: got ${got}, want ${step.expect}`);
			}
		}
	}
}

async function checkRfc9605(): Promise<void> {
	const file = load("rfc9605-sframe.json");
	for (const vector of file.headers) {
		count("rfc9605");
		const kid = u64(vector.kid);
		const ctr = u64(vector.ctr);
		if (hex(encodeSFrameHeader(kid, ctr)) !== vector.header) fail(`rfc9605 header ${vector.kid}/${vector.ctr}: encode differs`);
		try {
			const decoded = decodeSFrameHeader(fromHex(vector.header));
			if (decoded.kid !== kid || decoded.ctr !== ctr || decoded.length * 2 !== vector.header.length) fail(`rfc9605 header ${vector.header}: decode differs`);
		} catch {
			fail(`rfc9605 header ${vector.header}: decode failed`);
		}
	}
	for (const vector of file.encryption) {
		count("rfc9605");
		const { key, salt } = await deriveSFrameKeySalt(u64(vector.kid), fromHex(vector.base_key));
		if (hex(key) !== vector.sframe_key || hex(salt) !== vector.sframe_salt) fail("rfc9605 encryption: key or salt differs");
		const sealed = await sframeEncrypt(fromHex(vector.base_key), u64(vector.kid), u64(vector.ctr), fromHex(vector.metadata), fromHex(vector.plaintext));
		if (hex(sealed) !== vector.ciphertext) fail("rfc9605 encryption: ciphertext differs");
	}
}

async function checkEnvelopes(name: string, schema: EnvelopeSchema): Promise<void> {
	const file = load(name);
	const set = name.replace(/\.json$/, "");
	const signer = await importEd25519Seed(fromHex(file.node_key.seed));
	const publicKey = decodeB64url(file.node_key.public_key)!;
	if (hex(await ed25519PublicKey(signer)) !== hex(publicKey)) fail(`${set}: node key does not match its seed`);
	const payloadSchema = schema === "beam-media-usage/v1" ? usageReportSchema : segmentManifestSchema;
	for (const vector of file.valid) {
		count(set);
		const signed: SignedEnvelope = await signEnvelope(schema, utf8(vector.payload_json), signer);
		if (!deepEqual(signed, vector.envelope)) fail(`${set} valid/${vector.name}: signed envelope differs`);
		const payload = await openEnvelope(vector.envelope, schema, publicKey);
		if (!payload || new TextDecoder().decode(payload) !== vector.payload_json) fail(`${set} valid/${vector.name}: open failed`);
		const parsed = payloadSchema.safeParse(JSON.parse(vector.payload_json));
		if (!parsed.success) fail(`${set} valid/${vector.name}: payload breaks the schema: ${parsed.error.issues.map((issue) => issue.path.join(".")).join(", ")}`);
	}
	for (const vector of file.invalid) {
		count(set);
		const payload = await openEnvelope(vector.envelope, schema, publicKey);
		const accepted = payload !== null && payloadSchema.safeParse(JSON.parse(new TextDecoder().decode(payload))).success;
		if (accepted) fail(`${set} invalid/${vector.name}: accepted`);
	}
	const envelopes = new Map<string, SignedEnvelope>(file.valid.map((vector: Json) => [vector.name, vector.envelope]));
	for (const vector of file.verify ?? []) {
		count(set);
		let got = "ok";
		try {
			await verifySegmentManifest(envelopes.get(vector.manifest)!, publicKey, { session_id: vector.session_id, rendition_id: vector.rendition_id,
				node_id: vector.node_id, min_sequence: vector.min_sequence, page: vector.page ?? null }, (value) => segmentManifestSchema.parse(value));
		} catch (error) {
			got = error instanceof ManifestError ? error.code : String(error);
		}
		if (got !== vector.expect) fail(`${set} verify/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	if (file.segments) {
		const manifest = segmentManifestSchema.parse(JSON.parse(file.valid[0].payload_json));
		for (const vector of file.segments) {
			count(set);
			if ((await checkSegment(manifest, vector.uri, fromHex(vector.body))) !== vector.expect) fail(`${set} segment ${vector.uri}: got ${!vector.expect}`);
		}
	}
}

async function checkWebhooks(): Promise<void> {
	const file = load("beam-webhook-v1.json");
	for (const vector of file.valid) {
		count("webhook");
		if ((await signWebhook(vector.secret, vector.id, Number(vector.timestamp), utf8(vector.body))) !== vector.signature) fail(`webhook valid/${vector.name}: signature differs`);
		try {
			await verifyWebhook(vector.secret, vector.id, vector.timestamp, vector.signature_header, utf8(vector.body), vector.now);
		} catch (error) {
			fail(`webhook valid/${vector.name}: ${String(error)}`);
		}
		// The body is a section 9.6 webhook body for this message id (S63/S65 deliveries included).
		let body: Json = null;
		try {
			body = JSON.parse(vector.body);
		} catch {
			// reported below
		}
		if (!body || body.id !== vector.id || !wire.webhookBodySchema.safeParse(body).success) fail(`webhook valid/${vector.name}: body is not a webhook body of its id`);
	}
	for (const vector of file.invalid) {
		count("webhook");
		let got = "ok";
		try {
			await verifyWebhook(vector.secret, vector.id, vector.timestamp, vector.signature_header, utf8(vector.body), vector.now);
		} catch (error) {
			got = error instanceof WebhookError ? error.code : String(error);
		}
		if (got !== vector.expect) fail(`webhook invalid/${vector.name}: got ${got}, want ${vector.expect}`);
	}
}

async function checkCredentials(): Promise<void> {
	const file = load("media-playback-credential-v1.json");
	const secret = fromHex(file.secret);
	for (const vector of file.valid) {
		count("credential");
		if ((await mintPlaybackCredential(secret, vector.credential)) !== vector.value) fail(`credential valid/${vector.name}: minted value differs`);
		try {
			const got = await verifyPlaybackCredential(vector.value, secret, vector.session_id, vector.now_ms);
			if (!deepEqual(got, vector.credential)) fail(`credential valid/${vector.name}: payload differs`);
		} catch (error) {
			fail(`credential valid/${vector.name}: ${String(error)}`);
		}
	}
	for (const vector of file.invalid) {
		count("credential");
		let got = "ok";
		try {
			await verifyPlaybackCredential(vector.value, secret, vector.session_id, vector.now_ms);
		} catch (error) {
			got = error instanceof PlaybackCredentialError ? error.code : String(error);
		}
		if (got !== vector.expect) fail(`credential invalid/${vector.name}: got ${got}, want ${vector.expect}`);
	}
}

function checkWire(): void {
	const file = load("media-wire-v1.json");
	for (const vector of file.valid) {
		count("wire");
		const schema = WIRE_SCHEMAS[vector.schema];
		const parsed = schema?.safeParse(vector.value);
		if (!parsed?.success) fail(`wire valid/${vector.schema}/${vector.name}: ${parsed ? (parsed.error?.issues ?? []).map((issue) => issue.path.join(".")).join(", ") : "no schema"}`);
	}
	for (const vector of file.invalid) {
		count("wire");
		const parsed = WIRE_SCHEMAS[vector.schema]?.safeParse(vector.value);
		const paths = parsed && !parsed.success ? (parsed.error?.issues ?? []).map((issue) => issue.path.join(".")) : [];
		if (!paths.includes(vector.expect_path)) fail(`wire invalid/${vector.schema}/${vector.name}: issues at [${paths.join(", ")}], want ${vector.expect_path}`);
	}
	if (!file.bucket_sign_checks?.length) fail("wire bucket_sign_checks: no vectors");
	for (const vector of file.bucket_sign_checks ?? []) {
		count("wire");
		const got = wire.validBucketSignRequest(vector.request, vector.grant);
		if (got !== vector.expect) fail(`wire bucket_sign_checks/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	// set_activities decisions (S65): a node's answer to the command for a participant of that kind (null = absent, human).
	// Opus parameters (S64): what a publisher sends per source, and the WHEP audio slot.
	if (!file.opus_fmtp?.length) fail("wire opus_fmtp: no vectors");
	for (const vector of file.opus_fmtp ?? []) {
		count("wire");
		const got = vector.use === "publish" ? wire.opusFmtpFor(vector.source) : vector.use === "whep_slot" ? wire.OPUS_FMTP_WHEP_SLOT : `unknown use ${vector.use}`;
		if (got !== vector.fmtp) fail(`wire opus_fmtp/${vector.name}: got ${got}, want ${vector.fmtp}`);
	}
	if (!file.set_activities_checks?.length) fail("wire set_activities_checks: no vectors");
	for (const vector of file.set_activities_checks ?? []) {
		count("wire");
		const got = wire.setActivitiesError(vector.kind ?? undefined, vector.activities) ?? "ok";
		if (got !== vector.expect) fail(`wire set_activities_checks/${vector.name}: got ${got}, want ${vector.expect}`);
	}
}

async function checkEdgeNames(): Promise<void> {
	const file = load("media-edge-name-v1.json");
	for (const vector of file.valid) {
		count("edge-name");
		const label = await edgeLabel(vector.worker_id);
		const host = await edgeHostname(vector.worker_id, vector.domain).catch(() => "");
		if (label !== vector.label || host !== vector.hostname) fail(`edge-name ${vector.worker_id}: got ${label} / ${host}`);
	}
	for (const vector of file.invalid) {
		count("edge-name");
		if (await edgeHostname(vector.worker_id, vector.domain).then(() => true, () => false)) fail(`edge-name invalid domain ${vector.domain} accepted`);
	}
	// Channel ingest names and stable URLs (S60): hostname null = refused (bad channel id or domain).
	if (!file.channel_ingest?.length) fail("edge-name channel_ingest: no vectors");
	for (const vector of file.channel_ingest ?? []) {
		count("edge-name");
		let host: string | null = null;
		let urls: unknown = null;
		try {
			host = channelIngestHostname(vector.channel_id, vector.domain);
			urls = channelIngestUrls(vector.channel_id, vector.domain, vector.key);
		} catch {
			host = null;
		}
		if (vector.hostname === null ? host !== null : host !== vector.hostname || !deepEqual(urls, vector.urls)) {
			fail(`edge-name channel_ingest ${vector.channel_id}/${vector.domain}: got ${host} ${JSON.stringify(urls)}`);
		}
	}
}

/** A set of vectors must not be empty: an emptied file never passes. */
function cases(name: string, list: Json): Json[] {
	if (!list?.length) fail(`${name}: no vectors`);
	return list ?? [];
}

async function checkUsageV2(): Promise<void> {
	const file = load("beam-media-usage-v2.json");
	const signer = await importEd25519Seed(fromHex(file.node_key.seed));
	const publicKey = decodeB64url(file.node_key.public_key)!;
	if (b64url(await ed25519PublicKey(signer)) !== file.node_key.public_key) fail("usage-v2 node key: public key does not match its seed");
	for (const vector of cases("usage-v2 valid", file.valid)) {
		count("usage-v2");
		const envelope = await signEnvelope("beam-media-usage/v2", utf8(vector.payload_json), signer);
		if (!deepEqual(envelope, vector.envelope)) fail(`usage-v2 valid/${vector.name}: envelope differs`);
		try {
			const report = await usage.decodeUsageReportV2(vector.envelope, publicKey);
			if (!deepEqual(report, JSON.parse(vector.payload_json))) fail(`usage-v2 valid/${vector.name}: report differs`);
		} catch (error) {
			fail(`usage-v2 valid/${vector.name}: ${String(error)}`);
		}
	}
	for (const vector of cases("usage-v2 invalid_payloads", file.invalid_payloads)) {
		count("usage-v2");
		let got = "ok";
		let path = "";
		try {
			await usage.decodeUsageReportV2(await signEnvelope("beam-media-usage/v2", utf8(vector.payload_json), signer), publicKey);
		} catch (error) {
			got = error instanceof usage.UsageReportError ? error.code : String(error);
			path = error instanceof usage.UsageReportError ? error.path : "";
		}
		if (got !== vector.expect || (vector.expect_path && path !== vector.expect_path)) {
			fail(`usage-v2 invalid/${vector.name}: got ${got} at "${path}", want ${vector.expect} at "${vector.expect_path ?? ""}"`);
		}
	}
	for (const vector of cases("usage-v2 invalid_envelopes", file.invalid_envelopes)) {
		count("usage-v2");
		const got = await usage.decodeUsageReportV2(vector.envelope, publicKey).then(() => "ok", (error: unknown) => (error instanceof usage.UsageReportError ? error.code : String(error)));
		if (got !== "signature_invalid") fail(`usage-v2 invalid_envelopes/${vector.name}: got ${got}`);
	}
}

function checkUsageDefinitions(): void {
	const file = load("media-usage-definitions-v1.json");
	const check = (set: string, name: string, got: unknown, want: unknown) => {
		count("usage-definitions");
		if (!deepEqual(got, want)) fail(`usage-definitions ${set}/${name}: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`);
	};
	for (const vector of cases("usage-definitions video_classes", file.video_classes)) check("video_classes", `${vector.width}x${vector.height}`, usage.videoClass(vector.width, vector.height), vector.class);
	for (const vector of cases("usage-definitions second_classes", file.second_classes)) check("second_classes", vector.name, usage.secondClass(vector), vector.class);
	for (const vector of cases("usage-definitions rendition_classes", file.rendition_classes)) {
		check("rendition_classes", vector.rendition_id, usage.renditionClass(file.ladder, vector.rendition_id, vector.resolution ?? undefined), vector.class);
	}
	for (const vector of cases("usage-definitions rtp_packets", file.rtp_packets)) check("rtp_packets", vector.name, usage.rtpPacketBytes(fromHex(vector.packet), vector.stream, vector.repeat), vector.expect);
	for (const vector of cases("usage-definitions hour_cuts", file.hour_cuts)) check("hour_cuts", vector.name, usage.splitAtHours(vector.interval), vector.parts);
	for (const vector of cases("usage-definitions unions", file.unions)) check("unions", vector.name, usage.unionMs(vector.intervals), vector.union_ms);
	for (const vector of cases("usage-definitions rtc_intervals", file.rtc_intervals)) check("rtc_intervals", vector.name, usage.rtcConnectedIntervals(vector.ice, vector.sent), vector.connected);
	for (const vector of cases("usage-definitions hls_players", file.hls_players)) {
		check("hls_players", vector.name, usage.hlsPlayerIntervals(vector.requests, vector.target_ms, vector.cuts), vector.connections);
	}
	for (const vector of cases("usage-definitions hls_classes", file.hls_classes)) check("hls_classes", vector.name, usage.hlsClassMs(vector.intervals, vector.objects, vector.target_ms), vector.class_ms);
}

async function checkReceipts(): Promise<void> {
	const file = load("beam-media-receipt-v1.json");
	const signer = async (pair: Json): Promise<CryptoKey> => {
		const key = await importEd25519Seed(fromHex(pair.seed));
		if (b64url(await ed25519PublicKey(key)) !== pair.public_key) fail(`receipt key ${pair.kid ?? ""}: public key does not match its seed`);
		return key;
	};
	const grantKeys = new Map<string, CryptoKey>();
	for (const pair of cases("receipt grant keys", file.keys.grant)) grantKeys.set(pair.kid, await signer(pair));
	const client = await signer(file.keys.client);
	await signer(file.keys.other);
	const code = (error: unknown) => (error instanceof ReceiptError || error instanceof ReceiptGrantError ? error.code : String(error));
	for (const vector of cases("receipt mint", file.mint)) {
		count("receipt");
		if ((await mintReceiptGrant(vector.claims, grantKeys.get(vector.claims.kid)!)) !== vector.grant) fail(`receipt mint/${vector.name}: differs`);
	}
	for (const vector of cases("receipt grants", file.grants)) {
		count("receipt");
		const context = { ...file.context, ...(vector.context ?? {}), keys: file.keys.grant };
		const got = await verifyReceiptGrant(vector.grant, context).then(() => "ok", code);
		if (got !== vector.expect) fail(`receipt grants/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	for (const vector of cases("receipt sign", file.sign)) {
		count("receipt");
		if (receiptSigningInput(vector.receipt) !== vector.signing_input || (await signReceipt(vector.receipt, client)) !== vector.value) fail(`receipt sign/${vector.name}: differs`);
		const got = await verifyReceipt(vector.value, file.keys.client.public_key, file.binding).catch(code);
		if (!deepEqual(got, vector.receipt)) fail(`receipt sign/${vector.name}: does not verify (${JSON.stringify(got)})`);
	}
	for (const vector of cases("receipt receipts", file.receipts)) {
		count("receipt");
		const got = await verifyReceipt(vector.value, file.keys.client.public_key, file.binding).then(() => "ok", code);
		if (got !== vector.expect) fail(`receipt receipts/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	for (const vector of cases("receipt connections", file.connections)) {
		count("receipt");
		const state = new ReceiptConnection(file.binding, file.keys.client.public_key, vector.start_ms);
		for (const [index, step] of vector.steps.entries()) {
			if (step.value !== undefined) {
				const got = await state.accept(step.value, step.now_ms, step.node).catch(code);
				if (got !== step.expect) fail(`receipt connections/${vector.name} step ${index}: got ${got}, want ${step.expect}`);
			}
			const refusal = state.refusal(step.now_ms);
			if (refusal !== step.refusal) fail(`receipt connections/${vector.name} step ${index}: refusal ${refusal}, want ${step.refusal}`);
		}
	}
	for (const vector of cases("receipt client_bytes", file.client_bytes)) {
		count("receipt");
		const got = rtcClientMediaBytes(vector.streams);
		if (got !== vector.media_bytes) fail(`receipt client_bytes/${vector.name}: got ${got}, want ${vector.media_bytes}`);
	}
	for (const vector of cases("receipt wire_errors", file.wire_errors)) {
		count("receipt");
		const got = receiptWireError(vector.code);
		if (got !== vector.wire) fail(`receipt wire_errors/${vector.code}: got ${got}, want ${vector.wire}`);
	}
	for (const vector of cases("receipt client_totals", file.client_totals)) {
		count("receipt");
		const total = new RtcClientMediaTotal();
		for (const [index, reading] of vector.readings.entries()) {
			const got = total.update(reading.streams);
			if (got !== reading.media_bytes) fail(`receipt client_totals/${vector.name} reading ${index}: got ${got}, want ${reading.media_bytes}`);
		}
	}
	// Two receipts taken at once (no await between them) are judged one after the other.
	count("receipt");
	const concurrent = new ReceiptConnection(file.binding, file.keys.client.public_key, 0);
	const at = async (sequence: number) => concurrent.accept(await signReceipt({ ...file.sign[0].receipt, sequence }, client), 20_000, { connected_ms: 20_000, media_bytes: 0 }).catch(code);
	const outcomes = (await Promise.all([at(8), at(9)])).sort().join(",");
	if (outcomes !== "accepted,rate_limited" && outcomes !== "accepted,receipt_stale") fail(`receipt concurrent: got ${outcomes}`);
}

async function checkProofs(): Promise<void> {
	const file = load("beam-media-proof-v1.json");
	const rfc = file.rfc9180;
	count("proof");
	const sealedRfc = await hpkeSeal(fromHex(rfc.public_key), fromHex(rfc.info), fromHex(rfc.aad), fromHex(rfc.plaintext), fromHex(rfc.ephemeral));
	if (hex(sealedRfc) !== rfc.sealed) fail("proof rfc9180: sealed value differs");
	const openedRfc = await hpkeOpen(fromHex(rfc.private_key), fromHex(rfc.info), fromHex(rfc.aad), fromHex(rfc.sealed));
	if (!openedRfc || hex(openedRfc) !== rfc.plaintext) fail("proof rfc9180: does not open");
	const sealKeys = new Map<string, Uint8Array>();
	const publicKeys = new Map<string, string>();
	for (const pair of cases("proof seal_keys", file.seal_keys)) {
		const key = fromHex(pair.private_key);
		if (b64url(await x25519PublicKey(key)) !== pair.public_key) fail(`proof seal key ${pair.key_id}: public key does not match`);
		sealKeys.set(pair.key_id, key);
		publicKeys.set(pair.key_id, pair.public_key);
	}
	for (const vector of cases("proof sealed", file.sealed)) {
		count("proof");
		const keyId = vector.proof.key_id as string;
		if (hex(usage.sealedTokenAad(vector.binding)) !== vector.aad) fail(`proof sealed/${vector.name}: associated data differs`);
		const proof = await usage.sealToken(vector.token, { key_id: keyId, public_key: publicKeys.get(keyId)! }, vector.binding, vector.proof.verified_ms, fromHex(vector.ephemeral));
		if (!deepEqual(proof, vector.proof) || !usage.usageProofSchema.safeParse(vector.proof).success) fail(`proof sealed/${vector.name}: proof differs`);
		if ((await usage.openSealedToken(vector.proof, sealKeys.get(keyId)!, vector.binding)) !== vector.token) fail(`proof sealed/${vector.name}: does not open`);
	}
	for (const vector of cases("proof not_opened", file.not_opened)) {
		count("proof");
		if ((await usage.openSealedToken(vector.proof, sealKeys.get("usk-1")!, vector.binding)) !== null) fail(`proof not_opened/${vector.name}: opened`);
	}
	for (const vector of cases("proof proofs", file.proofs)) {
		count("proof");
		let got = "ok";
		let admission: unknown;
		try {
			admission = await usage.verifyUsageProof(vector.row, { ...file.context, seal_keys: sealKeys, workload_id: vector.workload_id ?? file.context.workload_id,
				reported_before: vector.reported_before ?? false });
		} catch (error) {
			got = error instanceof usage.ProofError ? error.code : String(error);
		}
		if (got !== vector.expect || (got === "ok" && !deepEqual(admission, vector.admission))) fail(`proof proofs/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	for (const vector of cases("proof covers", file.covers)) {
		count("proof");
		if (usage.admissionCovers(vector, vector.transport, vector.start_ms, vector.deny) !== vector.covers) fail(`proof covers/${vector.name}: want ${vector.covers}`);
	}
}

async function checkPlaybackTags(): Promise<void> {
	const file = load("media-playback-tag-v1.json");
	for (const vector of cases("playback-tag tags", file.tags)) {
		count("playback-tag");
		const got = await playbackTag(fromHex(file.secret), vector.nonce);
		if (got !== vector.tag) fail(`playback-tag ${vector.nonce}: got ${got}`);
	}
	for (const vector of cases("playback-tag requests", file.requests)) {
		count("playback-tag");
		const got = requestPlaybackTag(vector.values);
		if (got !== vector.tag) fail(`playback-tag requests/${vector.name}: got ${got}`);
	}
	for (const vector of cases("playback-tag playlists", file.playlists)) {
		count("playback-tag");
		if (tagMediaPlaylist(vector.body, vector.tag) !== vector.tagged) fail(`playback-tag playlists/${vector.name}: differs`);
	}
}

function checkSums(): void {
	const listed = new Set<string>();
	let sums: string;
	try {
		sums = readFileSync(join(dir, "SHA256SUMS"), "utf8");
	} catch {
		fail("SHA256SUMS: missing");
		return;
	}
	for (const line of sums.trimEnd().split("\n")) {
		const [digest, name] = line.split("  ");
		if (!digest || !name) {
			fail(`SHA256SUMS: malformed line ${line}`);
			continue;
		}
		listed.add(name);
		let content: Buffer;
		try {
			content = readFileSync(join(dir, name));
		} catch {
			fail(`SHA256SUMS: missing ${name}`);
			continue;
		}
		if (createHash("sha256").update(content).digest("hex") !== digest) fail(`SHA256SUMS: ${name} does not match its digest`);
	}
	for (const name of readdirSync(dir).filter((file) => file.endsWith(".json"))) if (!listed.has(name)) fail(`SHA256SUMS: unlisted ${name}`);
}

checkSums();
// A truncated or edited copy is reported (after its checksum line above), never a stack trace.
async function checkRecord(): Promise<void> {
	const file = load("beam-media-record-v1.json");
	const equal = (left: Uint8Array, right: Uint8Array) => hex(left) === hex(right);
	const b64 = (value: string) => decodeB64url(value) ?? new Uint8Array();

	// Recording key, AAD and sealed keys.
	count("record");
	const privateKey = fromHex(file.recording_key.private_key);
	const publicKey = b64(file.recording_key.public_key);
	const keyId: string = file.recording_key.recording_key_id;
	if (!equal(await x25519PublicKey(privateKey), publicKey)) fail("record recording_key: public key does not match the private key");
	if ((await recordingKeyId(publicKey)) !== keyId) fail(`record recording_key: id ${await recordingKeyId(publicKey)}, want ${keyId}`);
	for (const vector of file.aad) {
		count("record");
		const aad = hex(recordingKeyAad(vector.session_id, u64(vector.epoch), vector.recording_key_id));
		if (aad !== vector.aad) fail(`record aad/${vector.name}: ${aad}`);
	}
	for (const vector of file.sealed) {
		count("record");
		const epoch = u64(vector.epoch);
		const baseKey = fromHex(vector.base_key);
		const sealed = await sealRecordingKey(publicKey, vector.session_id, epoch, baseKey, fromHex(vector.ephemeral));
		if (b64url(sealed.enc) !== vector.enc || b64url(sealed.ciphertext) !== vector.ciphertext) fail(`record sealed/${vector.name}: sealing differs`);
		const opened = await openRecordingKey(privateKey, vector.session_id, epoch, keyId, b64(vector.enc), b64(vector.ciphertext));
		if (!opened || !equal(opened, baseKey)) fail(`record sealed/${vector.name}: does not open to base_key`);
		const post = recordingKeyPostSchema.safeParse({ session_id: vector.session_id, epoch: Number(epoch), recording_key_id: keyId, enc: vector.enc,
			ciphertext: vector.ciphertext });
		if (!post.success) fail(`record sealed/${vector.name}: the post body is refused`);
	}
	if (!file.open_failures?.length) fail("record open_failures: no vectors");
	for (const vector of file.open_failures ?? []) {
		count("record");
		const opened = await openRecordingKey(privateKey, vector.session_id, u64(vector.epoch), keyId, b64(vector.enc), b64(vector.ciphertext));
		if (opened) fail(`record open_failures/${vector.name}: opens`);
	}

	// Chunks.
	for (const vector of file.chunks.valid) {
		count("record");
		const bytes = fromHex(vector.chunk);
		const records = parseSFrameChunk(bytes);
		const expected: SFrameChunkRecord[] = vector.records.map((record: Json) => ({ at_us: u64(record.at_us), rtp_timestamp: record.rtp_timestamp,
			layer: record.layer, flags: record.flags, frame: fromHex(record.frame) }));
		if (!records || records.length !== expected.length) {
			fail(`record chunks valid/${vector.name}: ${records?.length ?? "no"} records, want ${expected.length}`);
			continue;
		}
		records.forEach((got, index) => {
			const want = expected[index]!;
			if (got.at_us !== want.at_us || got.rtp_timestamp !== want.rtp_timestamp || got.layer !== want.layer || got.flags !== want.flags ||
				!equal(got.frame, want.frame)) fail(`record chunks valid/${vector.name}: record ${index} differs`);
		});
		if (hex(encodeSFrameChunk(expected)) !== vector.chunk) fail(`record chunks valid/${vector.name}: encoding differs`);
	}
	for (const vector of file.chunks.invalid) {
		count("record");
		if (parseSFrameChunk(fromHex(vector.chunk))) fail(`record chunks invalid/${vector.name}: parses`);
	}

	// Timeline pages, index pages and recording.json.
	for (const [name, schema] of [["timeline", recordTimelinePageSchema], ["index", recordIndexPageSchema], ["recording_file", sframeRecordingFileSchema]] as const) {
		for (const vector of file[name].valid) {
			count("record");
			const parsed = schema.safeParse(vector.document);
			if (!parsed.success) fail(`record ${name} valid/${vector.name}: ${parsed.error.issues.map((issue) => issue.path.join(".")).join(", ")}`);
		}
		for (const vector of file[name].invalid) {
			count("record");
			const parsed = schema.safeParse(vector.document);
			const paths = parsed.success ? [] : parsed.error.issues.map((issue) => issue.path.join("."));
			if (!paths.includes(vector.expect_path)) fail(`record ${name} invalid/${vector.name}: issues at [${paths.join(", ")}], want ${vector.expect_path}`);
		}
	}

	// Signed index pages and the objects they list.
	let verified: RecordIndexPage | undefined;
	for (const vector of file.index_envelopes) {
		count("record");
		let got = "ok";
		try {
			const page = await openRecordIndexPage(vector.envelope, { recording_id: vector.recording_id, session_id: vector.session_id,
				node_id: vector.node_id, public_key: b64(vector.public_key), generation: vector.generation });
			verified ??= page;
		} catch (error) {
			got = error instanceof RecordIndexError ? error.code : String(error);
		}
		if (got !== vector.expect) fail(`record index_envelopes/${vector.name}: got ${got}, want ${vector.expect}`);
	}
	if (!verified) {
		fail("record object_checks: no index envelope opens");
		return;
	}
	for (const vector of file.object_checks) {
		count("record");
		const got = await checkRecordObject(verified, vector.uri, fromHex(vector.body));
		if (got !== vector.expect) fail(`record object_checks/${vector.name}: got ${got}, want ${vector.expect}`);
	}
}

async function run(name: string, check: () => void | Promise<void>): Promise<void> {
	try {
		await check();
	} catch (error) {
		fail(`${name}: cannot be checked: ${error instanceof Error ? error.message : String(error)}`);
	}
}
await run("beam-media-token-v1.json", checkTokens);
await run("media-topology-v1.json", checkTopology);
await run("beam-sframe-v1.json", checkSFrame);
await run("rfc9605-sframe.json", checkRfc9605);
await run("beam-media-usage-v1.json", () => checkEnvelopes("beam-media-usage-v1.json", "beam-media-usage/v1"));
await run("beam-segment-manifest-v1.json", () => checkEnvelopes("beam-segment-manifest-v1.json", "beam-segment-manifest/v1"));
await run("beam-webhook-v1.json", checkWebhooks);
await run("media-edge-name-v1.json", checkEdgeNames);
await run("media-wire-v1.json", checkWire);
await run("media-playback-credential-v1.json", checkCredentials);
await run("beam-media-usage-v2.json", checkUsageV2);
await run("media-usage-definitions-v1.json", checkUsageDefinitions);
await run("beam-media-receipt-v1.json", checkReceipts);
await run("beam-media-proof-v1.json", checkProofs);
await run("media-playback-tag-v1.json", checkPlaybackTags);
await run("beam-media-record-v1.json", checkRecord);

const summary = Object.keys(counts).sort().map((name) => `${counts[name]} ${name}`).join(", ");
for (const failure of failures) console.error(`FAIL ${failure}`);
if (failures.length) {
	console.error(`${failures.length} failure(s); ${summary}`);
	process.exit(1);
}
console.log(`ok (ts): ${summary}`);
