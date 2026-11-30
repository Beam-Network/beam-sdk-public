import { currentSdkPerformance, measureSdkPhase } from "./performance.js";
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListPartsCommand,
  PutObjectCommand,
  S3Client,
  UploadPartCommand
} from "@aws-sdk/client-s3";
import { UploadPartCopyCommand, DeleteObjectCommand, ListObjectsV2Command } from "@aws-sdk/client-s3";
import type { RouteRecoverySignChunk } from "./nats-control.js";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { fastPresign, type FastPresignRequest } from "./s3-fast-presign.js";
import {
  huggingFaceEndpoint,
  huggingFaceFileMetadata,
  huggingFaceRepoType,
  huggingFaceRevision
} from "./huggingface.js";
import { boxDownloadUrl, boxFileInfo, isBoxDestinationConfig, type BoxFileInfo } from "./box.js";
import type {
  BoxDestinationConfig,
  BoxProviderConfig,
  ChunkDestinationSigningTarget,
  ChunkSigningPlanItem,
  HippiusProviderConfig,
  HuggingFaceProviderConfig,
  PlanningHttpSource,
  PreparedDestination,
  PreparedHttpSource,
  ProviderDestinationConfig,
  ProviderSourceConfig,
  R2ProviderConfig,
  S3CompatibleProviderConfig,
  S3ProviderConfig,
  SignedChunkRoute
} from "./models.js";

export type AnyS3CompatibleProviderConfig =
  | S3ProviderConfig
  | R2ProviderConfig
  | S3CompatibleProviderConfig;

/** Core-only grants: the worker receives just the ordinary upload URL. */
export async function signMultipartRecovery(input: {
  destination: ProviderDestinationConfig; transferId: string;
  requested: RouteRecoverySignChunk; route: SignedChunkRoute; expiresIn: number;
}): Promise<SignedChunkRoute> {
  const { requested: r, destination, expiresIn } = input;
  const request = r.recovery;
  if (request?.operation === "renew") {
    const count = Number(input.route.metadata?.expected_part_count);
    if (!Number.isInteger(count) || count < 1 || count > 10_000) throw new Error("invalid multipart count");
    const [complete, abort, head, pages] = await Promise.all([
      signCompleteMultipartUpload(destination, r.final_object_key, r.upload_id, expiresIn),
      signAbortMultipartUpload(destination, r.final_object_key, r.upload_id, expiresIn),
      signFinalObjectHead(destination, r.final_object_key, expiresIn),
      Promise.all(Array.from({length: Math.ceil(count / 1000)}, (_, i) => signListMultipartUpload(destination, r.final_object_key, r.upload_id, expiresIn, {maxParts: 1000, partNumberMarker: i * 1000})))
    ]);
    return {...input.route, metadata: {...input.route.metadata, complete_url: complete, abort_url: abort, final_head_url: head,
      list_page_urls: pages, list_page_url: pages[Math.floor((r.part_number - 1) / 1000)], control_urls_expires_at: expiresAtIso(expiresIn)}};
  }
  if (!request || request.mode === "direct") {
    const metadata = { ...input.route.metadata };
    delete metadata.recovery_staging;
    return { ...input.route, metadata };
  }
  if (!isS3CompatibleProvider(destination)) throw new Error("multipart recovery requires an S3-compatible destination");
  const prefix = `${r.final_object_key}.beam-recovery/${input.transferId}/${encodeURIComponent(r.multipart_group_id).replace(/[!'()*]/g, c => `%${c.charCodeAt(0).toString(16).toUpperCase()}`)}/`;
  const objectKey = `${prefix}${r.part_number}/${request.attempt_id}`;
  if (request.object_key && request.object_key !== objectKey) throw new Error("recovery staging identity mismatch");
  const client = createS3CompatibleClient(destination);
  const sign = (command: PutObjectCommand | HeadObjectCommand | UploadPartCopyCommand | DeleteObjectCommand | ListObjectsV2Command): Promise<string> => {
    if (command instanceof PutObjectCommand) return getSignedUrl(client, command, { expiresIn });
    if (command instanceof HeadObjectCommand) return getSignedUrl(client, command, { expiresIn });
    if (command instanceof UploadPartCopyCommand) return getSignedUrl(client, command, { expiresIn, unhoistableHeaders: new Set(["x-amz-copy-source", "x-amz-copy-source-if-match"]) });
    if (command instanceof DeleteObjectCommand) return getSignedUrl(client, command, { expiresIn });
    return getSignedUrl(client, command, { expiresIn });
  };
  const metadata = { ...input.route.metadata };
  delete metadata.recovery_staging;
  if (request.operation === "list") {
    metadata.recovery_listing = { prefix, url: await sign(new ListObjectsV2Command({ Bucket: destination.bucket, Prefix: prefix, ContinuationToken: request.continuation_token, MaxKeys: 1000 })) };
    return { ...input.route, metadata };
  }
  const params = { Bucket: destination.bucket, Key: objectKey };
  if (request.operation === "delete") {
    metadata.recovery_delete = { object_key: objectKey, url: await sign(new DeleteObjectCommand(params)) };
    return { ...input.route, metadata };
  }
  const copySource = `${encodeURIComponent(destination.bucket)}/${objectKey.split("/").map(encodeURIComponent).join("/")}`;
  // R2 does not promise to enforce copy source conditions. Each attempt has its own object.
  const condition = destination.provider === "s3" && request.etag ? `"${request.etag.replace(/^"|"$/g, "")}"` : undefined;
  const [head, copy, remove] = await Promise.all([
    sign(new HeadObjectCommand(params)),
    sign(new UploadPartCopyCommand({ Bucket: destination.bucket, Key: r.final_object_key, UploadId: r.upload_id, PartNumber: r.part_number, CopySource: copySource, CopySourceIfMatch: condition })),
    sign(new DeleteObjectCommand(params))
  ]);
  metadata.recovery_staging = { object_key: objectKey, attempt_id: request.attempt_id, head_url: head, copy_url: copy, delete_url: remove,
    copy_headers: { "x-amz-copy-source": copySource, ...(condition ? { "x-amz-copy-source-if-match": condition } : {}) }, expires_at: expiresAtIso(expiresIn) };
  return { ...input.route, metadata, ...(request.operation === "upload" ? { dest_url: await sign(new PutObjectCommand(params)) } : {}) };
}

export function nowIso(): string {
  return new Date().toISOString();
}

/**
 * Default lifetime, in seconds, of a transfer's signed URLs: one hour plus the delivered bytes
 * (source bytes × destinations) at 100 MB/s, at most seven days.
 */
export function signedUrlLifetimeSeconds(deliveredBytes: number): number {
  return Math.min(604_800, 3_600 + Math.ceil(deliveredBytes / 100_000_000));
}

export function expiresAtIso(expiresIn: number): string {
  return new Date((Math.floor(Date.now() / 1000) + expiresIn) * 1000).toISOString();
}

/** The earlier of a requested expiry and the one a provider imposes on its own URL, if any. */
export function earliestExpiry(expiresAt: string, providerExpiresAt?: string): string {
  return providerExpiresAt && Date.parse(providerExpiresAt) < Date.parse(expiresAt) ? providerExpiresAt : expiresAt;
}

export async function prepareProviderSource(
  source: ProviderSourceConfig,
  options: { index?: number; expiresIn?: number; fetchImpl?: typeof fetch; signal?: AbortSignal } = {}
): Promise<PreparedHttpSource> {
  const index = options.index ?? 0;
  const expiresIn = options.expiresIn ?? 3600;
  options.signal?.throwIfAborted();
  const baseFetch = options.fetchImpl ?? globalThis.fetch;
  const fetchImpl: typeof fetch = options.signal
    ? (input, init) => baseFetch(input, { ...init, signal: AbortSignal.any([options.signal!, ...(init?.signal ? [init.signal] : [])]) })
    : baseFetch;

  if (isS3CompatibleProvider(source)) {
    const endpoint = s3CompatibleEndpoint(source);
    const client = createS3CompatibleClient(source, endpoint);
    const head = await measureSdkPhase("sdk.metadata_request", () => client.send(new HeadObjectCommand({ Bucket: source.bucket, Key: source.key }), { abortSignal: options.signal }));
    const getUrl = await getSignedUrl(
      client,
      new GetObjectCommand({ Bucket: source.bucket, Key: source.key }),
      { expiresIn }
    );
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: source.provider,
      url: getUrl,
      size: Number(head.ContentLength ?? 0),
      filename: filename(source.key),
      expires_at: expiresAtIso(expiresIn),
      metadata: {
        ...s3CompatibleMetadata(source, endpoint),
        content_length: Number(head.ContentLength ?? 0),
        ...(head.ETag ? { etag: head.ETag } : {}),
        ...(head.LastModified ? { last_modified: head.LastModified.toISOString() } : {}),
        ...(head.VersionId ? { version_id: head.VersionId } : {})
      }
    };
  }

  if (isHippiusProvider(source)) {
    const baseUrl = source.base_url ?? "https://api.hippius.com";
    const size = await hippiusObjectSize(fetchImpl, baseUrl, source.api_token, source.bucket, source.key);
    const url = await hippiusPresign(fetchImpl, baseUrl, source.api_token, source.bucket, source.key, "get", expiresIn);
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: "hippius",
      url,
      size,
      filename: filename(source.key),
      expires_at: expiresAtIso(expiresIn),
      metadata: compactMetadata({ bucket: source.bucket, key: source.key, base_url: baseUrl, storage_location: source.storage_location })
    };
  }

  if (isHuggingFaceProvider(source)) {
    const metadata = await huggingFaceFileMetadata(fetchImpl, source);
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: "huggingface",
      url: metadata.url,
      size: metadata.size,
      filename: filename(source.path),
      metadata: huggingFaceMetadata(source, metadata.etag, metadata.commitHash)
    };
  }

  if (isBoxProvider(source)) {
    const info = await boxFileInfo(fetchImpl, source, options.signal);
    // The link may be shared with other signers, so it is resolved without this caller's signal.
    const grant = await boxDownloadUrl(baseFetch, source, info.versionId, options.signal);
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: "box",
      url: grant.url,
      size: info.size,
      filename: source.path ?? info.name,
      expires_at: earliestExpiry(expiresAtIso(expiresIn), grant.expiresAt),
      metadata: boxMetadata(source, info)
    };
  }

  return unsupportedProviderConfig(source);
}

export async function prepareProviderSourceForPlan(
  source: ProviderSourceConfig,
  options: { index?: number; fetchImpl?: typeof fetch } = {}
): Promise<PlanningHttpSource> {
  const index = options.index ?? 0;

  if (isS3CompatibleProvider(source)) {
    const endpoint = s3CompatibleEndpoint(source);
    const client = createS3CompatibleClient(source, endpoint);
    const head = await client.send(new HeadObjectCommand({ Bucket: source.bucket, Key: source.key }));
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: source.provider,
      size: Number(head.ContentLength ?? 0),
      filename: filename(source.key),
      metadata: {
        ...s3CompatibleMetadata(source, endpoint),
        content_length: Number(head.ContentLength ?? 0),
        ...(head.ETag ? { etag: head.ETag } : {}),
        ...(head.LastModified ? { last_modified: head.LastModified.toISOString() } : {}),
        ...(head.VersionId ? { version_id: head.VersionId } : {})
      }
    };
  }

  if (isHippiusProvider(source)) {
    const fetchImpl = options.fetchImpl ?? globalThis.fetch;
    const baseUrl = source.base_url ?? "https://api.hippius.com";
    const size = await hippiusObjectSize(fetchImpl, baseUrl, source.api_token, source.bucket, source.key);
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: "hippius",
      size,
      filename: filename(source.key),
      metadata: compactMetadata({ bucket: source.bucket, key: source.key, base_url: baseUrl, storage_location: source.storage_location })
    };
  }

  if (isHuggingFaceProvider(source)) {
    const metadata = await huggingFaceFileMetadata(options.fetchImpl ?? globalThis.fetch, source);
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: "huggingface",
      size: metadata.size,
      filename: filename(source.path),
      metadata: huggingFaceMetadata(source, metadata.etag, metadata.commitHash)
    };
  }

  if (isBoxProvider(source)) {
    const info = await boxFileInfo(options.fetchImpl ?? globalThis.fetch, source);
    return {
      source_id: source.id ?? `src_${index}`,
      type: "http",
      provider: "box",
      size: info.size,
      filename: source.path ?? info.name,
      metadata: boxMetadata(source, info)
    };
  }

  return unsupportedProviderConfig(source);
}

export function prepareProviderDestination(
  destination: ProviderDestinationConfig,
  options: { index?: number } = {}
): PreparedDestination {
  const index = options.index ?? 0;
  const destinationId = destination.id ?? `dst_${index}`;

  if (isBoxProvider(destination)) {
    throw new Error("a BoxProviderConfig is a Box source; a Box destination is a BoxDestinationConfig");
  }

  if (isBoxDestinationConfig(destination)) {
    return {
      destination_id: destinationId,
      provider: "box",
      // BeamCore names each file after its final object key; without a file name the key is the source's.
      ...(destination.file_name ? { logical_prefix: destination.file_name } : {}),
      metadata: boxDestinationMetadata(destination)
    };
  }

  if (isS3CompatibleProvider(destination)) {
    const endpoint = s3CompatibleEndpoint(destination);
    return {
      destination_id: destinationId,
      provider: destination.provider,
      logical_prefix: destination.key,
      metadata: {
        ...s3CompatibleMetadata(destination, endpoint)
      }
    };
  }

  if (isHippiusProvider(destination)) {
    return {
      destination_id: destinationId,
      provider: "hippius",
      logical_prefix: destination.key.replace(/\/+$/, ""),
      metadata: {
        bucket: destination.bucket,
        key: destination.key,
        storage_location: destination.storage_location,
        base_url: destination.base_url ?? "https://api.hippius.com"
      }
    };
  }

  if (isHuggingFaceProvider(destination)) {
    return {
      destination_id: destinationId,
      provider: "huggingface",
      logical_prefix: destination.path,
      metadata: huggingFaceMetadata(destination)
    };
  }

  return unsupportedProviderConfig(destination);
}

/**
 * The whole-file SHA-1 of a source from a record the source's own store keeps, or null when
 * there is none: a Box source's pinned version SHA-1, or an S3-compatible object's full-object
 * `x-amz-checksum-sha1` (read with `x-amz-checksum-mode: ENABLED`, pinned to the prepared ETag
 * and version). A composite checksum of a multipart upload is not a whole-file SHA-1.
 */
export async function sourceTrustedSha1(
  source: ProviderSourceConfig,
  prepared: PreparedHttpSource,
  options: { signal?: AbortSignal } = {}
): Promise<string | null> {
  if (isBoxProvider(source)) {
    const sha1 = prepared.metadata?.sha1;
    return typeof sha1 === "string" && /^[0-9a-f]{40}$/i.test(sha1) ? sha1.toLowerCase() : null;
  }
  if (isS3CompatibleProvider(source)) {
    const etag = prepared.metadata?.etag;
    const versionId = prepared.metadata?.version_id;
    const head = await createS3CompatibleClient(source).send(new HeadObjectCommand({
      Bucket: source.bucket,
      Key: source.key,
      ChecksumMode: "ENABLED",
      ...(typeof etag === "string" ? { IfMatch: etag } : {}),
      ...(typeof versionId === "string" ? { VersionId: versionId } : {})
    }), { abortSignal: options.signal });
    return fullObjectSha1Hex(head.ChecksumSHA1, head.ChecksumType);
  }
  return null;
}

/** A base64 S3 SHA-1 checksum as hex, when it covers the whole object. */
export function fullObjectSha1Hex(checksum: string | undefined, checksumType: string | undefined): string | null {
  if (!checksum || (checksumType !== undefined && checksumType !== "FULL_OBJECT") || checksum.includes("-")) return null;
  const digest = Buffer.from(checksum, "base64");
  return digest.length === 20 && digest.toString("base64") === checksum ? digest.toString("hex") : null;
}

export async function createMultipartUpload(input: {
  destination: ProviderDestinationConfig;
  objectKey: string;
  metadata: Record<string, string>;
  signal?: AbortSignal;
}): Promise<string> {
  if (isS3CompatibleProvider(input.destination)) {
    const client = createS3CompatibleClient(input.destination);
    const response = await client.send(new CreateMultipartUploadCommand({
      Bucket: input.destination.bucket,
      Key: input.objectKey,
      Metadata: input.metadata
    }), { abortSignal: input.signal });
    if (!response.UploadId) {
      throw new Error(`provider did not return UploadId for ${input.objectKey}`);
    }
    return response.UploadId;
  }
  throw new Error(`multipart upload is not supported for ${input.destination.provider}`);
}

export async function signFinalObjectHead(
  destination: ProviderDestinationConfig,
  objectKey: string,
  expiresIn: number
): Promise<string> {
  if (isS3CompatibleProvider(destination)) {
    const client = createS3CompatibleClient(destination);
    return getSignedUrl(
      client,
      new HeadObjectCommand({ Bucket: destination.bucket, Key: objectKey }),
      { expiresIn }
    );
  }
  throw new Error(`final object HEAD signing is not supported for ${destination.provider}`);
}

export async function signCompleteMultipartUpload(
  destination: ProviderDestinationConfig,
  objectKey: string,
  uploadId: string,
  expiresIn: number
): Promise<string> {
  if (isS3CompatibleProvider(destination)) {
    const client = createS3CompatibleClient(destination);
    return getSignedUrl(
      client,
      new CompleteMultipartUploadCommand({ Bucket: destination.bucket, Key: objectKey, UploadId: uploadId }),
      { expiresIn }
    );
  }
  throw new Error(`multipart completion is not supported for ${destination.provider}`);
}

export async function signAbortMultipartUpload(
  destination: ProviderDestinationConfig,
  objectKey: string,
  uploadId: string,
  expiresIn: number
): Promise<string> {
  if (isS3CompatibleProvider(destination)) {
    const client = createS3CompatibleClient(destination);
    return getSignedUrl(
      client,
      new AbortMultipartUploadCommand({ Bucket: destination.bucket, Key: objectKey, UploadId: uploadId }),
      { expiresIn }
    );
  }
  throw new Error(`multipart abort is not supported for ${destination.provider}`);
}

export async function signListMultipartUpload(
  destination: ProviderDestinationConfig,
  objectKey: string,
  uploadId: string,
  expiresIn: number,
  options: { maxParts?: number; partNumberMarker?: number } = {}
): Promise<string> {
  if (isS3CompatibleProvider(destination)) {
    const client = createS3CompatibleClient(destination);
    return getSignedUrl(
      client,
      new ListPartsCommand({
        Bucket: destination.bucket,
        Key: objectKey,
        UploadId: uploadId,
        MaxParts: options.maxParts,
        PartNumberMarker: options.partNumberMarker === undefined ? undefined : String(options.partNumberMarker)
      }),
      { expiresIn }
    );
  }
  throw new Error(`multipart list-parts is not supported for ${destination.provider}`);
}

export async function abortMultipartUpload(
  destination: ProviderDestinationConfig,
  objectKey: string,
  uploadId: string,
  signal?: AbortSignal
): Promise<void> {
  if (isS3CompatibleProvider(destination)) {
    await createS3CompatibleClient(destination).send(
      new AbortMultipartUploadCommand({ Bucket: destination.bucket, Key: objectKey, UploadId: uploadId }),
      { abortSignal: signal }
    );
    return;
  }
  throw new Error(`multipart abort is not supported for ${destination.provider}`);
}

/** Provider metadata only. These operations never read or proxy object bytes. */
export async function listMultipartParts(destination: ProviderDestinationConfig, objectKey: string, uploadId: string, signal?: AbortSignal) {
  if (!isS3CompatibleProvider(destination)) return unsupportedProviderConfig(destination);
  const parts: { partNumber: number; etag: string; size: number }[] = [];
  let marker: string | undefined;
  do {
    const page = await createS3CompatibleClient(destination).send(new ListPartsCommand({
      Bucket: destination.bucket, Key: objectKey, UploadId: uploadId, MaxParts: 1000, PartNumberMarker: marker
    }), { abortSignal: signal });
    for (const part of page.Parts ?? []) {
      if (!part.PartNumber || !part.ETag || !Number.isSafeInteger(part.Size)) throw new Error("invalid multipart part metadata");
      parts.push({ partNumber: part.PartNumber, etag: part.ETag, size: part.Size! });
    }
    const next = page.IsTruncated ? page.NextPartNumberMarker : undefined;
    if (page.IsTruncated && (!next || next === marker)) throw new Error("invalid multipart pagination");
    marker = next;
  } while (marker);
  return parts;
}

export async function completeMultipartUpload(input: {
  destination: ProviderDestinationConfig; objectKey: string; uploadId: string;
  parts: { partNumber: number; etag: string }[];
  signal?: AbortSignal;
}) {
  if (!isS3CompatibleProvider(input.destination)) return unsupportedProviderConfig(input.destination);
  const result = await createS3CompatibleClient(input.destination).send(new CompleteMultipartUploadCommand({
    Bucket: input.destination.bucket, Key: input.objectKey, UploadId: input.uploadId,
    MultipartUpload: { Parts: [...input.parts].sort((a, b) => a.partNumber - b.partNumber)
      .map((part) => ({ PartNumber: part.partNumber, ETag: part.etag })) }
  }), { abortSignal: input.signal });
  return { etag: result.ETag, versionId: result.VersionId };
}

export async function inspectDestinationObject(destination: ProviderDestinationConfig, objectKey: string, signal?: AbortSignal) {
  if (!isS3CompatibleProvider(destination)) return unsupportedProviderConfig(destination);
  const result = await createS3CompatibleClient(destination).send(new HeadObjectCommand({ Bucket: destination.bucket, Key: objectKey }), { abortSignal: signal });
  return { size: result.ContentLength, etag: result.ETag, versionId: result.VersionId, metadata: result.Metadata ?? {} };
}

// Never advertise a renewed lifetime for a previously issued provider URL.
export function boundedGrantExpiry(url: string, upperBound: string): string {
  let expiry = Date.parse(upperBound);
  const query = new URL(url).searchParams;
  for (const prefix of ["X-Amz", "X-Goog"]) {
    const date = query.get(`${prefix}-Date`), duration = Number(query.get(`${prefix}-Expires`));
    if (date && /^\d{8}T\d{6}Z$/.test(date) && Number.isFinite(duration) && duration > 0) {
      const start = Date.parse(`${date.slice(0,4)}-${date.slice(4,6)}-${date.slice(6,8)}T${date.slice(9,11)}:${date.slice(11,13)}:${date.slice(13,15)}Z`);
      if (Number.isFinite(start)) expiry = Math.min(expiry, start + duration * 1000);
    }
  }
  const epoch = Number(query.get("Expires"));
  if (Number.isFinite(epoch) && epoch > 0) expiry = Math.min(expiry, epoch * 1000);
  return new Date(expiry).toISOString();
}

export type SourceRouteGrant = { url: string; headers: Record<string, string>; expiresAt: string };

export async function signSourceChunk(input: Parameters<typeof signSourceRoute>[0]): Promise<SourceRouteGrant> {
  const expiresAt = expiresAtIso(input.expiresIn);
  const grant = await signSourceRoute(input);
  return { url: grant.url, headers: grant.headers, expiresAt: boundedGrantExpiry(grant.url, earliestExpiry(expiresAt, grant.expiresAt)) };
}

export async function signDestinationRoute(input: {
  sourceGrant?: Promise<SourceRouteGrant>;
  chunk: ChunkSigningPlanItem;
  target: ChunkDestinationSigningTarget;
  source?: ProviderSourceConfig;
  destination: ProviderDestinationConfig;
  expiresIn: number;
  partNumber?: number;
  uploadId?: string;
  completeUrl?: string;
  abortUrl?: string;
  listPageUrl?: string;
  finalHeadUrl?: string;
  finalObjectKey?: string;
  expectedObjectSize?: number;
  expectedPartCount?: number;
  maxPartNumber?: number;
  finalObjectMetadata?: Record<string, string>;
  multipartGroupId?: string;
  /** Pre-issued destination URL, used by providers that sign their own upload targets. */
  destUrl?: string;
  fetchImpl?: typeof fetch;
}): Promise<SignedChunkRoute> {
  const targetObjectKey = input.target.object_key;
  if (!targetObjectKey) {
    throw new Error("destination signing target is missing object_key");
  }
  const destinationExpiresAt = expiresAtIso(input.expiresIn);
  const [destUrl, sourceRoute] = await Promise.all([
    input.destUrl ?? measureSdkPhase("sdk.destination_signing", () => signDestinationUrl({
      destination: input.destination,
      objectKey: targetObjectKey,
      uploadId: input.uploadId,
      partNumber: input.partNumber,
      expiresIn: input.expiresIn,
      fetchImpl: input.fetchImpl,
    })),
    input.sourceGrant ?? signSourceChunk({
      source: input.source,
      fallbackUrl: input.chunk.source_url,
      chunk: input.chunk,
      expiresIn: input.expiresIn,
      fetchImpl: input.fetchImpl
    })
  ]);

  return {
    source_id: input.chunk.source_id,
    destination_id: input.target.destination_id,
    chunk_index: input.chunk.chunk_index,
    source_url: sourceRoute.url,
    dest_url: destUrl,
    source_offset: input.chunk.source_offset,
    chunk_size: input.chunk.chunk_size,
    expires_at: boundedGrantExpiry(destUrl, new Date(Math.min(Date.parse(destinationExpiresAt), Date.parse(sourceRoute.expiresAt))).toISOString()),
    headers: { ...sourceRoute.headers },
    metadata: {
      ...(input.target.metadata ?? {}),
      ...(input.multipartGroupId ? { multipart_group_id: input.multipartGroupId } : {}),
      ...(input.uploadId ? { upload_id: input.uploadId } : {}),
      ...(input.completeUrl ? { complete_url: input.completeUrl } : {}),
      ...(input.abortUrl ? { abort_url: input.abortUrl } : {}),
      ...(input.listPageUrl ? { list_page_url: input.listPageUrl } : {}),
      ...(input.finalHeadUrl ? { final_head_url: input.finalHeadUrl } : {}),
      ...(input.finalObjectKey ? { final_object_key: input.finalObjectKey } : {}),
      ...(input.expectedObjectSize !== undefined ? { expected_object_size: input.expectedObjectSize } : {}),
      ...(input.expectedPartCount !== undefined ? { expected_part_count: input.expectedPartCount } : {}),
      ...(input.maxPartNumber !== undefined ? { max_part_number: input.maxPartNumber } : {}),
      ...(input.finalObjectMetadata ? { final_object_metadata: input.finalObjectMetadata } : {}),
      ...(input.partNumber ? { part_number: input.partNumber } : {})
    }
  };
}

function rangeHeaderForChunk(chunk: Pick<ChunkSigningPlanItem, "source_offset" | "chunk_size">): string {
  return rangeHeaderForRange(chunk.source_offset, chunk.chunk_size);
}

function rangeHeaderForRange(sourceOffset: number, chunkSize: number): string {
  const start = Math.max(0, Math.floor(sourceOffset));
  const size = Math.max(1, Math.floor(chunkSize));
  return `bytes=${start}-${start + size - 1}`;
}

export async function signSourceReadRange(input: {
  source: ProviderSourceConfig;
  ifMatch?: string;
  versionId?: string;
  offset: number;
  length: number;
  expiresIn: number;
  fetchImpl?: typeof fetch;
}): Promise<{ url: string; headers: Record<string, string>; expiresAt?: string }> {
  return signSourceRead(input, rangeHeaderForRange(input.offset, input.length));
}

/**
 * Signs one GET of a whole source: no `Range`, pinned as its range reads are (`If-Match` with
 * `ifMatch`, the `versionId` version), valid for `expiresIn` seconds or until the provider's own
 * URL expires, whichever comes first.
 */
export async function signSourceObject(input: {
  source: ProviderSourceConfig;
  ifMatch?: string;
  versionId?: string;
  expiresIn: number;
  fetchImpl?: typeof fetch;
}): Promise<SourceRouteGrant> {
  const expiresAt = expiresAtIso(input.expiresIn);
  const grant = await signSourceRead(input, null);
  return { url: grant.url, headers: grant.headers, expiresAt: boundedGrantExpiry(grant.url, earliestExpiry(expiresAt, grant.expiresAt)) };
}

/** Signs one read of a source: of `range`, or of the whole object when it is null. */
async function signSourceRead(input: {
  source: ProviderSourceConfig;
  ifMatch?: string;
  versionId?: string;
  expiresIn: number;
  fetchImpl?: typeof fetch;
}, range: string | null): Promise<{ url: string; headers: Record<string, string>; expiresAt?: string }> {
  const rangeHeaders: Record<string, string> = range ? { Range: range } : {};
  if (isBoxProvider(input.source)) {
    const grant = await boxSourceGrant(input.source, input, input.fetchImpl ?? globalThis.fetch);
    return { url: grant.url, headers: rangeHeaders, expiresAt: grant.expiresAt };
  }

  if (isS3CompatibleProvider(input.source)) {
    return {
      url: await presignGetObject(input.source, {
        bucket: input.source.bucket,
        key: input.source.key,
        range,
        ifMatch: input.ifMatch,
        versionId: input.versionId,
        expiresIn: input.expiresIn
      }),
      headers: { ...rangeHeaders, ...(input.ifMatch ? { "If-Match": input.ifMatch } : {}) }
    };
  }

  if (input.ifMatch || input.versionId) throw new Error("conditional source reads require S3-compatible storage");

  if (isHippiusProvider(input.source)) {
    return {
      url: await hippiusPresign(
        input.fetchImpl ?? globalThis.fetch,
        input.source.base_url ?? "https://api.hippius.com",
        input.source.api_token,
        input.source.bucket,
        input.source.key,
        "get",
        input.expiresIn
      ),
      headers: rangeHeaders
    };
  }

  if (isHuggingFaceProvider(input.source)) {
    const metadata = await huggingFaceFileMetadata(input.fetchImpl ?? globalThis.fetch, input.source);
    return { url: metadata.url, headers: rangeHeaders };
  }

  return unsupportedProviderConfig(input.source);
}

export async function signDestinationReadRange(input: {
  destination: ProviderDestinationConfig;
  objectKey: string;
  ifMatch?: string;
  offset: number;
  length: number;
  expiresIn: number;
  fetchImpl?: typeof fetch;
}): Promise<{ url: string; headers: Record<string, string> }> {
  const range = rangeHeaderForRange(input.offset, input.length);
  if (isS3CompatibleProvider(input.destination)) {
    return {
      url: await presignGetObject(input.destination, {
        bucket: input.destination.bucket,
        key: input.objectKey,
        range,
        ifMatch: input.ifMatch,
        expiresIn: input.expiresIn
      }),
      headers: { Range: range, ...(input.ifMatch ? { "If-Match": input.ifMatch } : {}) }
    };
  }

  if (input.ifMatch) throw new Error("conditional destination ranges require S3-compatible storage");

  if (isHippiusProvider(input.destination)) {
    return {
      url: await hippiusPresign(
        input.fetchImpl ?? globalThis.fetch,
        input.destination.base_url ?? "https://api.hippius.com",
        input.destination.api_token,
        input.destination.bucket,
        input.objectKey,
        "get",
        input.expiresIn
      ),
      headers: { Range: range }
    };
  }

  if (isHuggingFaceProvider(input.destination)) {
    // Read-back resolves the committed file. Before the commit lands the bytes exist only as
    // uncommitted LFS parts, which the Hub does not expose.
    const metadata = await huggingFaceFileMetadata(input.fetchImpl ?? globalThis.fetch, {
      ...input.destination,
      path: input.objectKey
    });
    return { url: metadata.url, headers: { Range: range } };
  }

  return unsupportedProviderConfig(input.destination);
}

async function signSourceRoute(input: {
  source?: ProviderSourceConfig;
  fallbackUrl: string;
  chunk: ChunkSigningPlanItem;
  ifMatch?: string;
  versionId?: string;
  expiresIn: number;
  fetchImpl?: typeof fetch;
}): Promise<{ url: string; headers: Record<string, string>; expiresAt?: string }> {
  const range = rangeHeaderForChunk(input.chunk);
  if (!input.source) {
    return { url: input.fallbackUrl, headers: { Range: range } };
  }

  if (isBoxProvider(input.source)) {
    // Re-resolving mints a fresh download URL for the pinned version; the token stays here.
    const grant = await boxSourceGrant(input.source, input, input.fetchImpl ?? globalThis.fetch);
    return { url: grant.url, headers: { Range: range }, expiresAt: grant.expiresAt };
  }

  if (isS3CompatibleProvider(input.source)) {
    return {
      url: await presignGetObject(input.source, {
        bucket: input.source.bucket,
        key: input.source.key,
        range,
        ifMatch: input.ifMatch,
        versionId: input.versionId,
        expiresIn: input.expiresIn
      }),
      headers: { Range: range, ...(input.ifMatch ? { "If-Match": input.ifMatch } : {}) }
    };
  }

  if (isHippiusProvider(input.source)) {
    return {
      url: await hippiusPresign(
        input.fetchImpl ?? globalThis.fetch,
        input.source.base_url ?? "https://api.hippius.com",
        input.source.api_token,
        input.source.bucket,
        input.source.key,
        "get",
        input.expiresIn
      ),
      headers: { Range: range }
    };
  }

  if (isHuggingFaceProvider(input.source)) {
    const metadata = await huggingFaceFileMetadata(input.fetchImpl ?? globalThis.fetch, input.source);
    return { url: metadata.url, headers: { Range: range } };
  }

  return unsupportedProviderConfig(input.source);
}

export async function signDestinationUrl(input: {
  contentMd5?: string;
  destination: ProviderDestinationConfig;
  objectKey: string;
  uploadId?: string;
  partNumber?: number;
  expiresIn: number;
  fetchImpl?: typeof fetch;
}): Promise<string> {
  if (isS3CompatibleProvider(input.destination)) {
    if (input.uploadId && input.partNumber) {
      const { destination, uploadId, partNumber } = input;
      const scope = fastPresignScope(destination);
      return fastPresign({
        ...scope,
        shape: JSON.stringify(["UploadPart", destination.bucket, input.objectKey, uploadId, Boolean(input.contentMd5)]),
        method: "PUT",
        headers: input.contentMd5 ? { "content-md5": input.contentMd5 } : {},
        partNumber,
        expiresIn: input.expiresIn,
        aws: (signingDate) => getSignedUrl(
          scope.client,
          new UploadPartCommand({
            Bucket: destination.bucket,
            Key: input.objectKey,
            UploadId: uploadId,
            PartNumber: partNumber,
            ContentMD5: input.contentMd5
          }),
          { expiresIn: input.expiresIn, signingDate }
        )
      });
    }
    return getSignedUrl(
      createS3CompatibleClient(input.destination),
      new PutObjectCommand({ Bucket: input.destination.bucket, Key: input.objectKey, ContentMD5: input.contentMd5 }),
      { expiresIn: input.expiresIn }
    );
  }

  if (input.contentMd5) throw new Error("checksum-bound uploads require S3-compatible storage");

  if (isHippiusProvider(input.destination)) {
    return hippiusPresign(
      input.fetchImpl ?? globalThis.fetch,
      input.destination.base_url ?? "https://api.hippius.com",
      input.destination.api_token,
      input.destination.bucket,
      input.objectKey,
      "put",
      input.expiresIn
    );
  }

  return unsupportedProviderConfig(input.destination);
}

const s3ClientCache = new WeakMap<AnyS3CompatibleProviderConfig, { identity: string; client: S3Client }>();

export function releaseProviderClients(configs: Array<ProviderSourceConfig | ProviderDestinationConfig>): void {
  for (const config of configs) {
    if (!isS3CompatibleProvider(config)) continue;
    const cached = s3ClientCache.get(config);
    s3ClientCache.delete(config);
    cached?.client.destroy();
  }
}

function fastPresignScope(source: AnyS3CompatibleProviderConfig): Pick<FastPresignRequest, "clientIdentity" | "secretAccessKey" | "nowMs"> & { client: S3Client } {
  const endpoint = s3CompatibleEndpoint(source);
  const client = createS3CompatibleClient(source, endpoint);
  const clockOffset = (client.config as { systemClockOffset?: number }).systemClockOffset;
  return {
    clientIdentity: s3ClientCacheKey(source, endpoint),
    secretAccessKey: source.secret_access_key,
    nowMs: Date.now() + (typeof clockOffset === "number" ? clockOffset : 0),
    client
  };
}

function presignGetObject(config: AnyS3CompatibleProviderConfig, input: {
  bucket: string;
  key: string;
  range: string | null;
  ifMatch?: string;
  versionId?: string;
  expiresIn: number;
}): Promise<string> {
  const scope = fastPresignScope(config);
  return fastPresign({
    ...scope,
    shape: JSON.stringify(["GetObject", input.bucket, input.key, input.versionId ?? null, Boolean(input.range), Boolean(input.ifMatch)]),
    method: "GET",
    headers: { ...(input.range ? { range: input.range } : {}), ...(input.ifMatch ? { "if-match": input.ifMatch } : {}) },
    expiresIn: input.expiresIn,
    aws: (signingDate) => getSignedUrl(
      scope.client,
      new GetObjectCommand({
        Bucket: input.bucket,
        Key: input.key,
        Range: input.range ?? undefined,
        IfMatch: input.ifMatch,
        VersionId: input.versionId
      }),
      { expiresIn: input.expiresIn, signingDate }
    )
  });
}

function s3ClientCacheKey(source: AnyS3CompatibleProviderConfig, endpoint: string | undefined): string {
  return JSON.stringify({
    provider: source.provider,
    endpoint,
    region: s3CompatibleRegion(source),
    forcePathStyle: s3CompatibleForcePathStyle(source, endpoint),
    accessKeyId: source.access_key_id,
    secretAccessKey: source.secret_access_key,
    sessionToken: "session_token" in source ? source.session_token : undefined
  });
}
function createS3CompatibleClient(
  source: AnyS3CompatibleProviderConfig,
  endpoint = s3CompatibleEndpoint(source)
): S3Client {
  const cacheKey = s3ClientCacheKey(source, endpoint);
  const cached = s3ClientCache.get(source);
  if (cached?.identity === cacheKey) { currentSdkPerformance()?.increment("provider_clients_reused"); return cached.client; }
  const setupStarted = performance.now();
  const client = new S3Client({
    region: s3CompatibleRegion(source),
    endpoint,
    forcePathStyle: s3CompatibleForcePathStyle(source, endpoint),
    maxAttempts: 5,
    credentials: {
      accessKeyId: source.access_key_id,
      secretAccessKey: source.secret_access_key,
      sessionToken: "session_token" in source ? source.session_token : undefined
    }
  });
  s3ClientCache.set(source, { identity: cacheKey, client });
  currentSdkPerformance()?.increment("provider_clients_created");
  currentSdkPerformance()?.observe("sdk.provider_client_setup", performance.now() - setupStarted);
  return client;
}

export function isS3CompatibleProvider(
  config: ProviderSourceConfig | ProviderDestinationConfig
): config is AnyS3CompatibleProviderConfig {
  if (config.provider === "s3" || config.provider === "r2") {
    return true;
  }
  if ("driver" in config && config.driver === "s3-compatible") {
    return true;
  }
  return "access_key_id" in config && "secret_access_key" in config;
}

export function s3CompatibleEndpoint(source: AnyS3CompatibleProviderConfig): string | undefined {
  if (hasText(source.endpoint_url)) {
    return source.endpoint_url;
  }

  if (source.provider === "r2") {
    if ("account_id" in source && hasText(source.account_id)) {
      return `https://${source.account_id}.r2.cloudflarestorage.com`;
    }
    throw new Error("r2 config requires account_id or endpoint_url.");
  }

  if (source.provider !== "s3") {
    throw new Error(`${source.provider} config requires endpoint_url.`);
  }

  return undefined;
}

export function s3CompatibleRegion(source: AnyS3CompatibleProviderConfig): string {
  if ("region" in source && hasText(source.region)) {
    return source.region;
  }

  if (source.provider === "r2") {
    return "auto";
  }

  return "us-east-1";
}

export function s3CompatibleForcePathStyle(
  source: AnyS3CompatibleProviderConfig,
  endpoint = s3CompatibleEndpoint(source)
): boolean | undefined {
  if ("force_path_style" in source && typeof source.force_path_style === "boolean") {
    return source.force_path_style;
  }

  if (source.provider === "s3") {
    return undefined;
  }

  return Boolean(endpoint);
}

function s3CompatibleMetadata(
  source: AnyS3CompatibleProviderConfig,
  endpoint = s3CompatibleEndpoint(source)
): Record<string, unknown> {
  return compactMetadata({
    driver: "s3-compatible",
    bucket: source.bucket,
    key: source.key,
    region: s3CompatibleRegion(source),
    storage_location: source.storage_location,
    endpoint_url: endpoint,
    account_id: "account_id" in source ? source.account_id : undefined
  });
}

export const BUCKET_LOCATION_TIMEOUT_MS = 3_000;

export class BucketLocations {
  private readonly lookups = new Map<string, Promise<string | undefined>>();

  constructor(private readonly fetchImpl: typeof fetch = globalThis.fetch) {}

  lookup(config: ProviderSourceConfig | ProviderDestinationConfig): Promise<string | undefined> {
    const endpoint = bucketLocationEndpoint(config);
    if (!endpoint || !isS3CompatibleProvider(config)) return Promise.resolve(undefined);
    const key = JSON.stringify([endpoint, config.bucket]);
    let lookup = this.lookups.get(key);
    if (!lookup) {
      lookup = readBucketLocation(config, endpoint, this.fetchImpl);
      this.lookups.set(key, lookup);
    }
    return lookup;
  }
}

function bucketLocationEndpoint(config: ProviderSourceConfig | ProviderDestinationConfig): string | undefined {
  if (!isS3CompatibleProvider(config) || hasText(config.storage_location)) return undefined;
  try {
    const endpoint = s3CompatibleEndpoint(config);
    if (!endpoint) return undefined;
    const host = new URL(endpoint).hostname.toLowerCase().replace(/\.$/, "");
    return host.endsWith(".r2.cloudflarestorage.com") || host === "storage.googleapis.com" || host.endsWith(".storage.googleapis.com")
      ? endpoint
      : undefined;
  } catch {
    return undefined;
  }
}

async function readBucketLocation(
  config: AnyS3CompatibleProviderConfig,
  endpoint: string,
  fetchImpl: typeof fetch
): Promise<string | undefined> {
  try {
    const signal = AbortSignal.timeout(BUCKET_LOCATION_TIMEOUT_MS);
    const { url, headers } = await signBucketLocationRequest(config, endpoint, new Date());
    const response = await fetchImpl(url, { headers, signal });
    const body = await response.text();
    return response.ok ? bucketLocationValue(body) : undefined;
  } catch {
    return undefined;
  }
}

async function signBucketLocationRequest(
  config: AnyS3CompatibleProviderConfig,
  endpoint: string,
  now: Date
): Promise<{ url: string; headers: Record<string, string> }> {
  const { createHash, createHmac } = await import("node:crypto");
  const base = new URL(endpoint);
  const basePath = base.pathname.replace(/\/+$/, "");
  const bucket = encodeURIComponent(config.bucket);
  const target = s3CompatibleForcePathStyle(config, endpoint) === false
    ? new URL(`${base.protocol}//${config.bucket}.${base.host}${basePath}/?location`)
    : new URL(`${base.protocol}//${base.host}${basePath}/${bucket}?location`);
  const date = now.toISOString().replace(/[-:]|\.\d{3}/g, "");
  const day = date.slice(0, 8);
  const region = s3CompatibleRegion(config);
  const payloadHash = createHash("sha256").update("").digest("hex");
  const sessionToken = "session_token" in config ? config.session_token : undefined;
  const signed: Record<string, string> = {
    host: target.host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": date,
    ...(sessionToken ? { "x-amz-security-token": sessionToken } : {})
  };
  const names = Object.keys(signed).sort();
  const canonicalRequest = [
    "GET",
    target.pathname,
    "location=",
    names.map((name) => `${name}:${signed[name]}\n`).join(""),
    names.join(";"),
    payloadHash
  ].join("\n");
  const scope = `${day}/${region}/s3/aws4_request`;
  const stringToSign = `AWS4-HMAC-SHA256\n${date}\n${scope}\n${createHash("sha256").update(canonicalRequest).digest("hex")}`;
  const hmac = (key: string | Buffer, value: string) => createHmac("sha256", key).update(value).digest();
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${config.secret_access_key}`, day), region), "s3"), "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  const { host: _host, ...headers } = signed;
  return {
    url: target.toString(),
    headers: {
      ...headers,
      authorization: `AWS4-HMAC-SHA256 Credential=${config.access_key_id}/${scope}, SignedHeaders=${names.join(";")}, Signature=${signature}`
    }
  };
}

function bucketLocationValue(body: string): string | undefined {
  const value = /<LocationConstraint(?:\s[^>]*)?>([^<]*)<\/LocationConstraint>/.exec(body)?.[1]?.trim();
  return value && /^[A-Za-z0-9_-]{1,64}$/.test(value) ? value : undefined;
}

function isHippiusProvider(
  config: ProviderSourceConfig | ProviderDestinationConfig
): config is HippiusProviderConfig {
  return config.provider === "hippius" && "api_token" in config;
}

export function isHuggingFaceProvider(
  config: ProviderSourceConfig | ProviderDestinationConfig
): config is HuggingFaceProviderConfig {
  return config.provider === "huggingface" && "repo_id" in config;
}

export function isBoxProvider(
  config: ProviderSourceConfig | ProviderDestinationConfig
): config is BoxProviderConfig {
  return config.provider === "box" && "file_id" in config;
}

/**
 * Box pins a read by file version, never by ETag. `version_id` comes from the prepared source
 * metadata, so every URL a transfer resolves points at the version it was prepared with.
 */
function boxSourceGrant(
  source: BoxProviderConfig,
  pin: { ifMatch?: string; versionId?: string },
  fetchImpl: typeof fetch
): ReturnType<typeof boxDownloadUrl> {
  if (pin.ifMatch) throw new Error("Box source reads pin a file version, not an ETag");
  if (!pin.versionId) throw new Error("Box source reads require the prepared file version_id");
  return boxDownloadUrl(fetchImpl, source, pin.versionId);
}

function boxDestinationMetadata(config: BoxDestinationConfig): Record<string, unknown> {
  return compactMetadata({ driver: "box", storage_location: config.storage_location, folder_id: config.folder_id });
}

function boxMetadata(config: BoxProviderConfig, info: BoxFileInfo): Record<string, unknown> {
  return compactMetadata({
    driver: "box",
    storage_location: config.storage_location,
    file_id: info.fileId,
    // Read back as the source pin: every resolved download URL targets this file version.
    version_id: info.versionId,
    sha1: info.sha1,
    // Box's item etag is a revision counter, not an HTTP ETag, so it is not offered as If-Match.
    box_etag: info.etag,
    name: info.name
  });
}

function huggingFaceMetadata(
  config: HuggingFaceProviderConfig,
  etag?: string,
  commitHash?: string
): Record<string, unknown> {
  return compactMetadata({
    driver: "huggingface",
    storage_location: config.storage_location,
    repo_id: config.repo_id,
    repo_type: huggingFaceRepoType(config),
    revision: huggingFaceRevision(config),
    path: config.path,
    endpoint: huggingFaceEndpoint(config),
    // For an LFS blob the Hub's linked ETag is the object's sha256.
    sha256: etag,
    commit_hash: commitHash
  });
}

async function hippiusPresign(
  fetchImpl: typeof fetch,
  baseUrl: string,
  token: string,
  bucket: string,
  key: string,
  action: "get" | "put",
  expiresIn: number
): Promise<string> {
  const url = new URL(`/api/objectstore/buckets/${bucket}/presigned-url/`, baseUrl);
  url.searchParams.set("key", key);
  url.searchParams.set("action", action);
  url.searchParams.set("expires_in", String(expiresIn));
  const response = await fetchImpl(url, { headers: { Authorization: `Token ${token}` } });
  if (!response.ok) {
    throw new Error(`Hippius presigned URL failed status=${response.status}`);
  }
  return String((await response.json()).url);
}

async function hippiusObjectSize(
  fetchImpl: typeof fetch,
  baseUrl: string,
  token: string,
  bucket: string,
  key: string
): Promise<number> {
  const url = new URL(`/api/objectstore/buckets/${bucket}/objects/`, baseUrl);
  url.searchParams.set("prefix", key);
  url.searchParams.set("max_keys", "1");
  const response = await fetchImpl(url, { headers: { Authorization: `Token ${token}` } });
  if (!response.ok) {
    throw new Error(`Hippius object lookup failed status=${response.status}`);
  }
  const payload = await response.json();
  const contents = payload.Contents ?? payload.contents ?? [];
  if (!contents.length) {
    throw new Error("Hippius object not found");
  }
  return Number(contents[0].Size ?? contents[0].size);
}

function filename(key: string): string {
  return key.split("/").filter(Boolean).at(-1) ?? key;
}

function compactMetadata(input: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(input).filter(([, value]) => value !== undefined));
}

function hasText(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

/** Names the provider only: a config carries credentials. */
function unsupportedProviderConfig(value: unknown): never {
  const provider = value && typeof value === "object" ? (value as { provider?: unknown }).provider : undefined;
  throw new Error(`Unsupported provider config: ${typeof provider === "string" ? provider : typeof value}`);
}

function copySourceHeader(destination: AnyS3CompatibleProviderConfig, objectKey: string): string {
  return `/${destination.bucket}/${objectKey.split("/").map(encodeURIComponent).join("/")}`;
}
