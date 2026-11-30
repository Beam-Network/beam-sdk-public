import { assertBoxFileName } from "./box-names.js";

export type SignedUrlFlow = "signed_url";

export interface SdkPerformanceSummary {
  gauges?: Record<string, number>;
  milestones?: Record<string, number>;
  unmeasured?: string[];
  detail_dropped?: number;
  schema_version: "sdk-performance/v1" | "sdk-performance/v2";
  measurements: Array<{ name: string; count: number; work_ms: number; max_ms: number; histogram?: number[] }>;
  counters: { source_signatures: number; source_reuses: number; route_batches: number; source_renewals?: number };
}

export interface BeamWarning {
  code: string;
  message: string;
  detail?: Record<string, unknown>;
}

export interface BeamClientOptions {
  /** Best effort, at most one bounded summary per route stream. Never awaited. */
  onDiagnostics?: (summary: SdkPerformanceSummary) => void | Promise<void>;
  onWarning?: (warning: BeamWarning) => void | Promise<void>;
  apiKey?: string;
  natsUrl?: string;
  natsWsUrl?: string;
  environment?: string;
  transferClientSubjectPrefix?: string;
  transferRuntimeShardCount?: number;
  requestTimeoutMs?: number;
  maxPayloadBytes?: number;
  routeSigningConcurrency?: number;
  multipartControlConcurrency?: number;
  fetch?: typeof fetch;
}

export interface SourceConfig {
  type: string;
  bucket?: string;
  key?: string;
  region?: string;
  project_id?: string;
  account_id?: string;
  endpoint_url?: string;
  access_key_id?: string;
  secret_access_key?: string;
  url?: string;
  headers?: Record<string, string>;
}

export interface DestConfig {
  type: string;
  bucket?: string;
  key?: string;
  region?: string;
  project_id?: string;
  account_id?: string;
  endpoint_url?: string;
  access_key_id?: string;
  secret_access_key?: string;
  url?: string;
  headers?: Record<string, string>;
}

export interface CallbackConfig {
  url: string;
  headers?: Record<string, string>;
}

export interface TransferCreateRequest {
  sources: SourceConfig[];
  destinations: DestConfig[];
  total_size: number;
  name?: string;
  merkle_root?: string;
  chunk_hashes?: string[];
  callbacks?: CallbackConfig[];
  progressive_mode?: boolean;
  signed_url_flow: SignedUrlFlow;
  billing_parent?: string;
}

export interface RawTransferCreateInput {
  sources: SourceConfig[];
  destinations: DestConfig[];
  totalSize: number;
  name?: string;
  merkleRoot?: string;
  chunkHashes?: string[];
  callbacks?: CallbackConfig[];
  progressiveMode?: boolean;
  signedUrlFlow?: SignedUrlFlow;
  idempotencyKey?: string;
  /** Internal recovery generation; callers normally leave this unset. */
  routeGenerationId?: string;
  /** The billing operation the transfer belongs to; see {@link ProviderTransferCreateInput.billingParent}. */
  billingParent?: string;
}

export interface TransferCreateResponse {
  success: boolean;
  transfer_id: string;
  transfer_key?: string;
  total_chunks: number;
  total_sources: number;
  total_destinations: number;
  source_urls?: Array<Record<string, string>>;
  dest_urls?: Array<Record<string, string>>;
  upload_ids?: Array<string | null>;
  error?: string;
  message?: string;
}

export interface TransferCancelResponse {
  success: boolean;
  message?: string;
}

export interface DistributeResponse {
  success: boolean;
  transfer_id: string;
  orchestrators_assigned?: number;
  message?: string;
  error?: string;
}

export interface SourceStatusInfo {
  source_index: number;
  source_type: string;
  bucket?: string;
  key?: string;
  region?: string;
}

export interface DestinationStatusInfo {
  dest_index: number;
  dest_type: string;
  status: string;
  chunks_delivered?: number;
  chunks_pending?: number;
  chunks_in_progress?: number;
  chunks_completed?: number;
  chunks_failed?: number;
  bytes_delivered?: number;
  location?: string;
}

export interface IntegrityAuditChallengeChunk {
  challenge_id: string;
  task_id: string;
  attempt_id: string | null;
  orchestrator_id: string;
  orchestrator_hotkey: string;
  worker_id: string | null;
  source_id: string;
  destination_id: string;
  route_chunk_index: number;
  delivery_index: number;
  source_offset: number;
  destination_offset: number;
  range_length: number;
  final_object_key: string;
  final_object_etag: string | null;
}

export interface IntegrityAuditChallenge {
  audit_id: string;
  transfer_id: string;
  requested_at: string;
  range_bytes: number;
  chunks: IntegrityAuditChallengeChunk[];
}

export interface TransferPerformance {
  recovery_bandwidth?: { excluded_tasks: number; accepted_bytes: number };
  deadline?: { version: "assignment-deadline/v1"; decisions: number; selected_min_ms: number; selected_max_ms: number; estimated_max_ms: number; sample_count_max: number; data_age_max_ms: number | null; reasons: Record<string, number> };
  sdk_detail?: SdkPerformanceSummary;
  schema_version: "transfer-performance/v1";
  runtime_epoch: string;
  coverage: "complete" | "restarted";
  elapsed_ms: number;
  /** Work can overlap; these durations must not be summed into elapsed time. */
  measurements: Record<string, { count: number; work_ms: number; max_ms: number }>;
  events: Record<string, { count: number; first_ms: number; last_ms: number }>;
  sdk_counters: { source_signatures: number; source_reuses: number; route_batches: number; source_renewals?: number };
  detail_dropped: number;
  unmeasured?: string[];
  measurement_clocks?: Record<string, "runtime" | "sdk" | "fraud-service">;
  sdk_report_received?: boolean;
}

export interface TransferStatusInfo {
  performance?: TransferPerformance | null;
  transfer_id: string;
  name?: string;
  status: string;
  error_message: string | null;
  started_at: string | null;
  completed_at: string | null;
  runtime?: boolean;
  source_bytes_total: number;
  delivery_bytes_total: number;
  delivery_bytes_completed: number;
  delivery_tasks_total: number;
  delivery_tasks_completed: number;
  destinations_total: number;
  destinations_completed: number;
  destination_progress: Array<{
    destination_id: string;
    delivery_bytes_total: number;
    delivery_bytes_completed: number;
    completion_verified: boolean;
  }>;
  destination_groups?: {
    totalGroups: number;
    completedGroups: number;
    pendingGroups: number;
    totalDestinations: number;
    completedDestinations: number;
    completedDestinationIds: string[];
  };
  integrity_audit_challenge?: IntegrityAuditChallenge;
  integrity_audit_submission_error?: string;
}

export interface ProviderTransferResumeInput extends Omit<ProviderTransferCreateInput, "idempotencyKey" | "routeGenerationId"> {
  transferId: string;
  /** Complete durable multipart identities from onMultipartGroupReady; resume never creates replacement uploads. */
  multipartGroups: ProviderMultipartGroupIdentity[];
}

export interface TransferTerminalEvent {
  schema_version: "transfer-client-control/v7";
  producer: "transfer-runtime";
  transfer_id: string;
  status: "completed" | "failed" | "cancelled";
  occurred_at: string;
}

export interface TransferTerminalSignalWaiter {
  wait(timeoutMs: number): Promise<TransferTerminalEvent | null>;
  close(): Promise<void>;
}

export interface S3ProviderConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: "s3";
  id?: string;
  bucket: string;
  key: string;
  region?: string;
  access_key_id: string;
  secret_access_key: string;
  session_token?: string;
  endpoint_url?: string;
}

export interface R2ProviderConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: "r2";
  id?: string;
  bucket: string;
  key: string;
  access_key_id: string;
  secret_access_key: string;
  account_id?: string;
  endpoint_url?: string;
}

export interface S3CompatibleProviderConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: string;
  driver?: "s3-compatible";
  id?: string;
  bucket: string;
  key: string;
  region?: string;
  endpoint_url?: string;
  access_key_id: string;
  secret_access_key: string;
  session_token?: string;
  force_path_style?: boolean;
  account_id?: string;
}

export interface HippiusProviderConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: "hippius";
  id?: string;
  bucket: string;
  key: string;
  api_token: string;
  base_url?: string;
}

export type HuggingFaceRepoType = "model" | "dataset" | "space" | "kernel" | "bucket";

export interface HuggingFaceProviderConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: "huggingface";
  id?: string;
  /** Namespace and repo or bucket name separated by a slash, for example `org/dataset`. */
  repo_id: string;
  /** Path of the file inside the repo. */
  path: string;
  /** Defaults to `model`. */
  repo_type?: HuggingFaceRepoType;
  /** Branch, tag or commit. Defaults to `main`. Buckets are unversioned and ignore it. */
  revision?: string;
  token: string;
  /** Hub endpoint. Defaults to `https://huggingface.co`. */
  endpoint?: string;
  /** Destination only. Commit summary for the upload. */
  commit_message?: string;
  /** Destination only. Commit description for the upload. */
  commit_description?: string;
  /** Destination only. Open the upload as a pull request instead of committing to `revision`. */
  create_pr?: boolean;
  /**
   * Destination only. The Hub issues LFS upload URLs only for a known sha256, so the SDK
   * must read every source byte once to hash it. Opt in explicitly.
   */
  allow_source_rehash?: boolean;
}

/**
 * One Box file, read at the version that is current when the transfer is prepared. Use
 * `boxFolderSources` to expand a folder into one config per file. A Box destination is a
 * `BoxDestinationConfig`.
 */
export interface BoxProviderConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: "box";
  id?: string;
  /** Box file ID. */
  file_id: string;
  /**
   * Box access token. It resolves every download URL, re-signs included, and never reaches
   * BeamCore or a worker. The SDK never refreshes it.
   */
  token: string;
  /**
   * Object name at the destination, relative to the destination key. Defaults to the Box file
   * name; `boxFolderSources` sets it to the file's path inside the folder.
   */
  path?: string;
  /** Box API base URL. Defaults to `https://api.box.com/2.0`. */
  api_base_url?: string;
}

/**
 * A Box folder written through Box upload sessions. The SDK places the file, opens the
 * session and mints file-scoped upload tokens for the workers plus a control token for
 * BeamCore; the user's own token never leaves this process. A Box destination is its
 * transfer's only destination.
 */
export interface BoxDestinationConfig {
  /** Physical storage location; independent of the signing region. */
  storage_location?: string;
  provider: "box";
  id?: string;
  /** Box folder the files are written to. The root folder is `"0"`. */
  folder_id: string;
  /**
   * Name of the file in the folder. Defaults to the source's file name (its last path
   * segment); set it only for a single source. An existing file of that name receives a new
   * version.
   */
  file_name?: string;
  /**
   * Returns the user's current Box access token. The SDK calls it for every Box call that
   * needs the user's authority, so refreshing the token is the caller's job.
   */
  token_provider: () => string | Promise<string>;
  /** Revokes a token the SDK minted. Set this, or `client_id` and `client_secret`. */
  revoke_token?: (token: string) => void | Promise<void>;
  /** The Box app's client ID, used with `client_secret` for `/oauth2/revoke`. */
  client_id?: string;
  client_secret?: string;
  /** Upload tokens minted per upload session for the workers, 1 to 16. Defaults to 1. */
  worker_credentials?: number;
  /** Defaults to `https://api.box.com/2.0`. */
  api_base_url?: string;
  /** Defaults to `https://upload.box.com/api/2.0`. */
  upload_base_url?: string;
  /** Defaults to `https://api.box.com/oauth2`. */
  oauth_base_url?: string;
}

export type ProviderConfig =
  | S3ProviderConfig
  | R2ProviderConfig
  | S3CompatibleProviderConfig
  | HippiusProviderConfig
  | HuggingFaceProviderConfig;

export type ProviderSourceConfig = ProviderConfig | BoxProviderConfig;

export type ProviderDestinationConfig = ProviderConfig | BoxDestinationConfig;

export type S3ProviderConfigInput = Omit<S3ProviderConfig, "provider">;
export type R2ProviderConfigInput = Omit<R2ProviderConfig, "provider">;
export type S3CompatibleProviderConfigInput = Omit<
  S3CompatibleProviderConfig,
  "driver"
>;
export type HippiusProviderConfigInput = Omit<HippiusProviderConfig, "provider">;
export type HuggingFaceProviderConfigInput = Omit<HuggingFaceProviderConfig, "provider">;
export type BoxProviderConfigInput = Omit<BoxProviderConfig, "provider">;
export type BoxDestinationConfigInput = Omit<BoxDestinationConfig, "provider">;

export const S3ProviderConfig = Object.freeze({
  create(input: S3ProviderConfigInput): S3ProviderConfig {
    requireFields("s3", input, ["bucket", "key", "access_key_id", "secret_access_key"]);
    return { provider: "s3", ...input };
  }
});

export const R2ProviderConfig = Object.freeze({
  create(input: R2ProviderConfigInput): R2ProviderConfig {
    requireFields("r2", input, ["bucket", "key", "access_key_id", "secret_access_key"]);
    if (!hasText(input.account_id) && !hasText(input.endpoint_url)) {
      throw new Error("r2 config requires account_id or endpoint_url.");
    }
    return { provider: "r2", ...input };
  }
});

export const S3CompatibleProviderConfig = Object.freeze({
  create(input: S3CompatibleProviderConfigInput): S3CompatibleProviderConfig {
    requireFields(input.provider || "s3-compatible", input, [
      "provider",
      "bucket",
      "key",
      "access_key_id",
      "secret_access_key"
    ]);

    const provider = input.provider.trim().toLowerCase();

    if (provider === "r2" && !hasText(input.endpoint_url) && !hasText(input.account_id)) {
      throw new Error("r2 config requires account_id or endpoint_url.");
    }

    if (provider !== "s3" && provider !== "r2" && !hasText(input.endpoint_url)) {
      throw new Error(`${provider} config requires endpoint_url.`);
    }

    return { ...input, provider, driver: "s3-compatible" };
  }
});

export const HippiusProviderConfig = Object.freeze({
  create(input: HippiusProviderConfigInput): HippiusProviderConfig {
    requireFields("hippius", input, ["bucket", "key", "api_token"]);
    return { provider: "hippius", ...input };
  }
});

const HUGGINGFACE_REPO_TYPES: readonly HuggingFaceRepoType[] = [
  "model",
  "dataset",
  "space",
  "kernel",
  "bucket"
];

export const HuggingFaceProviderConfig = Object.freeze({
  create(input: HuggingFaceProviderConfigInput): HuggingFaceProviderConfig {
    requireFields("huggingface", input, ["repo_id", "path", "token"]);
    if (input.repo_type !== undefined && !HUGGINGFACE_REPO_TYPES.includes(input.repo_type)) {
      throw new Error(
        `huggingface config repo_type must be one of ${HUGGINGFACE_REPO_TYPES.join(", ")}.`
      );
    }
    if (!input.repo_id.includes("/")) {
      throw new Error("huggingface config repo_id must be `namespace/name`.");
    }
    return { provider: "huggingface", ...input };
  }
});

export const BoxProviderConfig = Object.freeze({
  create(input: BoxProviderConfigInput): BoxProviderConfig {
    requireFields("box", input, ["file_id", "token"]);
    if (!/^\d+$/.test(input.file_id)) {
      throw new Error("box config file_id must be a numeric Box file ID.");
    }
    return { provider: "box", ...input };
  }
});

export const BoxDestinationConfig = Object.freeze({
  create(input: BoxDestinationConfigInput): BoxDestinationConfig {
    requireFields("box", input as unknown as Record<string, unknown>, ["folder_id"]);
    if (!/^\d+$/.test(input.folder_id)) {
      throw new Error("box destination folder_id must be a numeric Box folder ID.");
    }
    if (input.file_name !== undefined) assertBoxFileName(input.file_name);
    if (typeof input.token_provider !== "function") {
      throw new Error("box destination requires token_provider.");
    }
    const appCredentials = hasText(input.client_id) && hasText(input.client_secret);
    if ((typeof input.revoke_token === "function") === appCredentials) {
      throw new Error("box destination requires either revoke_token or client_id and client_secret.");
    }
    const workers = input.worker_credentials ?? 1;
    if (!Number.isInteger(workers) || workers < 1 || workers > 16) {
      throw new Error("box destination worker_credentials must be an integer from 1 to 16.");
    }
    return { provider: "box", ...input };
  }
});

export interface ProviderTransferCreateInput {
  /** Ownership fence. Aborting stops signing/replay without cancelling a replacement owner. */
  signal?: AbortSignal;
  sources: ProviderSourceConfig[];
  destinations: ProviderDestinationConfig[];
  name?: string;
  /**
   * Lifetime of the transfer's signed URLs, in seconds. Defaults to
   * `signedUrlLifetimeSeconds(source bytes × destinations)`.
   */
  expiresIn?: number;
  /**
   * Defaults to true. Set to false to only prepare and stream signed routes without distribution.
   */
  distribute?: boolean;
  onBeforeTransferPrepare?: () => void | Promise<void>;
  onPrepared?: (prepared: TransferPrepareResponse) => void | Promise<void>;
  /**
   * Called after the SDK creates a multipart upload and before its signed
   * routes are streamed. The payload contains durable identity only;
   * credentials, headers, and signed URLs are never exposed.
   */
  onMultipartGroupReady?: (group: ProviderMultipartGroupIdentity) => void | Promise<void>;
  throwIfCancelled?: (transferId?: string) => void | Promise<void>;
  signedUrlFlow?: SignedUrlFlow;
  /** Stable caller identity used, together with the API key's client identity, to derive the transfer and lifecycle request ids. */
  idempotencyKey?: string;
  /** Internal recovery generation; callers normally omit this. */
  routeGenerationId?: string;
  /**
   * The billing operation the transfer belongs to, such as the workflow run that starts it.
   * Beam records the transfer's charge under it. 1 to 256 letters, digits and `. _ : @ / + = -`.
   */
  billingParent?: string;
}

export interface ProviderMultipartGroupIdentity {
  transferId: string;
  multipartGroupId: string;
  sourceId: string;
  destinationId: string;
  objectKey: string;
  uploadId: string;
  expectedObjectSize: number;
  expectedPartCount: number;
  expiresAt: string;
}

export interface PlanningHttpSource {
  source_id: string;
  type: "http";
  provider?: string;
  url?: string;
  size: number;
  filename?: string;
  headers?: Record<string, string>;
  expires_at?: string;
  metadata?: Record<string, unknown>;
}

export interface PreparedHttpSource extends PlanningHttpSource {
  url: string;
}

export interface PreparedDestination {
  destination_id: string;
  provider: string;
  mode?: "object_chunks" | "http_chunks";
  logical_prefix?: string;
  metadata?: Record<string, unknown>;
}

export interface ChunkDestinationSigningTarget {
  destination_id: string;
  provider?: string;
  object_key?: string;
  metadata?: Record<string, unknown>;
}

export interface ChunkSigningPlanItem {
  chunk_index: number;
  source_id: string;
  source_chunk_index: number;
  source_offset: number;
  chunk_size: number;
  source_url: string;
  destinations: ChunkDestinationSigningTarget[];
}

export interface CompactTransferPlanSource extends PreparedHttpSource {
  global_chunk_start: number;
  chunk_count: number;
}

export interface CompactTransferPlanDestination extends PreparedDestination {
  destination_index: number;
  final_object_keys: Record<string, string>;
}

export interface CompactTransferPlanDescriptor {
  version: "compact-transfer-plan/v1";
  plan_nonce: string;
  chunk_size: number;
  sources: CompactTransferPlanSource[];
  destinations: CompactTransferPlanDestination[];
  logical_chunk_count: number;
  delivery_route_count: number;
  multipart_attempt_slots: 1;
  formulas: {
    source_offset: "source_chunk_index * chunk_size";
    delivery_index: "chunk_index * destination_count + destination_index";
    part_number: "source_chunk_index + 1";
    route_generation_id: "initial-{chunk_index}-{destination_id}";
  };
}

export interface SignedChunkRoute {
  source_id: string;
  destination_id: string;
  chunk_index: number;
  delivery_index?: number;
  source_url: string;
  dest_url: string;
  source_offset: number;
  chunk_size: number;
  expires_at?: string;
  headers?: Record<string, string>;
  dest_headers?: Record<string, string>;
  metadata?: Record<string, unknown>;
}

export interface MultipartGroupManifest {
  multipart_group_id: string;
  source_id: string;
  destination_id: string;
  final_object_key: string;
  upload_id: string;
  expected_object_size: number;
  expected_part_count: number;
  max_part_number: number;
  complete_url: string;
  abort_url: string;
  list_page_urls: string[];
  final_head_url: string;
  final_object_metadata: Record<string, string> & {
    "beam-transfer-id": string;
  };
  urls_expires_at: string;
}

/** One revocable, file-scoped Box upload token a worker may hold. */
export interface BoxWorkerCredential {
  credential_id: string;
  headers: Record<string, string>;
  expires_at: string;
}

/**
 * The route-stream manifest group of one source written to a Box destination. Session fields
 * are all null for a form upload (a source below 20 MiB), whose `upload_part_url` is the file
 * content URL. `control_headers` and `worker_credentials` are secrets: BeamCore keeps them in
 * memory and never hands the control token to a worker.
 */
export interface BoxSessionGroupManifest {
  kind: "box_session";
  multipart_group_id: string;
  source_id: string;
  destination_id: string;
  file_id: string;
  placeholder_created: boolean;
  session_id: string | null;
  upload_part_url: string;
  list_parts_url: string | null;
  commit_url: string | null;
  abort_url: string | null;
  status_url: string | null;
  part_size: number;
  expected_object_size: number;
  trusted_sha1: string | null;
  control_headers: Record<string, string>;
  worker_credentials: BoxWorkerCredential[];
  box_user_id: string;
}

/** A `transfer.route_stream.manifest` group: an S3 multipart upload or a Box session. */
export type RouteStreamManifestGroup = MultipartGroupManifest | BoxSessionGroupManifest;

export interface TransferPlanResponse {
  success: boolean;
  chunk_size?: number;
  total_size?: number;
  total_sources?: number;
  total_destinations?: number;
  logical_chunks?: number;
  total_chunks?: number;
  plan_descriptor: CompactTransferPlanDescriptor;
  signed_url_flow: SignedUrlFlow;
  plan_fingerprint: string;
  coordinate_checksum: string;
  error?: string;
  message?: string;
}
export interface TransferPrepareResponse {
  success: boolean;
  transfer_id: string;
  transfer_key?: string;
  chunk_size?: number;
  total_size?: number;
  total_sources?: number;
  total_destinations?: number;
  logical_chunks?: number;
  total_chunks?: number;
  plan_descriptor: CompactTransferPlanDescriptor;
  signed_url_flow: SignedUrlFlow;
  plan_fingerprint: string;
  coordinate_checksum: string;
  route_generation_id: string;
  error?: string;
  message?: string;
}

export interface AttachSignedUrlsResponse {
  success: boolean;
  transfer_id: string;
  total_routes?: number;
  urls_expires_at?: string;
  error?: string;
  message?: string;
}

function requireFields(
  provider: string,
  input: Record<string, unknown>,
  fields: string[]
): void {
  for (const field of fields) {
    if (!hasText(input[field])) {
      throw new Error(`${provider} config requires ${field}.`);
    }
  }
}

function hasText(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}
