import { createHash, randomBytes } from "node:crypto";

import {
  DestinationSessionError,
  type DestinationSessionAbandonment,
  type DestinationSessionCommitted,
  type DestinationSessionFinalization,
  type DestinationSessionPlan,
  type DestinationSessionPlanSource,
  type DestinationSessionProvider,
  type DestinationSessionRenewal,
  type DestinationSessionRestartReason,
  type DestinationSessionRevocation,
  type DestinationSessionSourceGrant,
  type DestinationSessionSourceSigner
} from "./destination-session.js";
import { assertBoxFileName } from "./box-names.js";
import type {
  BoxDestinationConfig,
  BoxProviderConfig,
  BoxSessionGroupManifest,
  BoxWorkerCredential,
  CompactTransferPlanDescriptor,
  TransferPrepareResponse
} from "./models.js";

export const BOX_API_BASE_URL = "https://api.box.com/2.0";

/**
 * Box documents its download URLs as valid for about 15 minutes. Routes claim one minute less,
 * so a URL is never advertised past its real expiry.
 */
export const BOX_DOWNLOAD_URL_TTL_SECONDS = 14 * 60;

/**
 * BeamCore rejects a route with less than 600 s of life left. A resolved download link is shared
 * across chunks only while it keeps that plus a minute's margin, so a 14-minute link serves for
 * about 3 minutes before the next chunk resolves a fresh one.
 */
export const BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS = 600 + 60;

/** Attempts per Box call while Box answers 429 (rate limited) or, for a download, 202 (not ready). */
export const BOX_MAX_ATTEMPTS = 5;

/** Every Box call is abandoned after this long. */
export const BOX_REQUEST_TIMEOUT_MS = 30_000;

const BOX_DOWNLOAD_CACHE_MAX_ENTRIES = 1024;

const BOX_MAX_RETRY_WAIT_MS = 30_000;
const BOX_DEFAULT_RETRY_WAIT_MS = 1_000;
const BOX_FILE_FIELDS = "name,size,sha1,etag,file_version";
const BOX_FOLDER_ITEM_FIELDS = "id,type,name,size,sha1,etag,file_version";
const BOX_FOLDER_PAGE_LIMIT = 1000;

/** A Box API call failed. `status` is the HTTP status; `code` is Box's error code when it sent one. */
export class BoxApiError extends Error {
  readonly status: number;
  readonly code?: string;

  constructor(message: string, status: number, code?: string) {
    super(message);
    this.name = "BoxApiError";
    this.status = status;
    this.code = code;
  }
}

export interface BoxFileInfo {
  fileId: string;
  /** The file version current when the file was read. Every worker read is pinned to it. */
  versionId: string;
  name: string;
  size: number;
  sha1?: string;
  etag?: string;
}

export interface BoxDownloadGrant {
  /** Pre-authorised download URL. It carries no token. */
  url: string;
  expiresAt: string;
}

export interface BoxFolderSourcesInput {
  /** Box folder ID. The root folder is `"0"`. */
  folder_id: string;
  token: string;
  api_base_url?: string;
  storage_location?: string;
}

type BoxAuth = Pick<BoxProviderConfig, "token" | "api_base_url">;

export function boxApiBaseUrl(config: { api_base_url?: string }): string {
  return (config.api_base_url ?? BOX_API_BASE_URL).replace(/\/+$/, "");
}

/** `GET /files/{id}`: the name, size, SHA-1, etag and current version of one file. */
export async function boxFileInfo(
  fetchImpl: typeof fetch,
  config: BoxProviderConfig,
  signal?: AbortSignal
): Promise<BoxFileInfo> {
  const fileId = boxId(config.file_id, "file_id");
  const step = `file ${fileId} lookup`;
  const { response } = await boxRequest(
    fetchImpl,
    config,
    `${boxApiBaseUrl(config)}/files/${fileId}?fields=${BOX_FILE_FIELDS}`,
    step,
    false,
    signal
  );
  if (response.status !== 200) throw await boxError(response, step);
  const file = await readJson(response, step);
  const version = file.file_version as Record<string, unknown> | undefined;
  if (
    file.id !== fileId
    || typeof file.name !== "string"
    || typeof file.size !== "number"
    || typeof version?.id !== "string"
  ) {
    throw new Error(`Box ${step} returned a malformed file`);
  }
  return {
    fileId,
    versionId: version.id,
    name: file.name,
    size: file.size,
    sha1: typeof file.sha1 === "string" ? file.sha1 : undefined,
    etag: typeof file.etag === "string" ? file.etag : undefined
  };
}

interface BoxDownloadCacheEntry {
  grant: Promise<BoxDownloadGrant>;
  /** Set once the link resolves; until then the entry is a resolution other signers share. */
  expiresAtMs?: number;
}

/**
 * Resolved links by API, file, version and token digest. The digest keeps one caller's link
 * from serving another; the token itself is never stored. Failures are never cached.
 */
const boxDownloadCache = new Map<string, BoxDownloadCacheEntry>();

/**
 * The pre-authorised download URL for one file version. Every chunk of a file reads the same
 * link with its own `Range`, so a link is shared until it nears
 * `BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS` of remaining life, and concurrent signers share one
 * in-flight resolution. `signal` stops this caller waiting, not the shared resolution.
 */
export async function boxDownloadUrl(
  fetchImpl: typeof fetch,
  config: BoxProviderConfig,
  versionId: string,
  signal?: AbortSignal
): Promise<BoxDownloadGrant> {
  const fileId = boxId(config.file_id, "file_id");
  const version = boxId(versionId, "file version id");
  const tokenDigest = createHash("sha256").update(config.token).digest("hex");
  const key = JSON.stringify([boxApiBaseUrl(config), fileId, version, tokenDigest]);
  const nowMs = Date.now();
  let entry = boxDownloadCache.get(key);
  if (!entry || !reusableBoxDownload(entry, nowMs)) {
    const created: BoxDownloadCacheEntry = { grant: resolveBoxDownloadUrl(fetchImpl, config, fileId, version) };
    created.grant.then(
      (grant) => {
        created.expiresAtMs = Date.parse(grant.expiresAt);
      },
      () => {
        if (boxDownloadCache.get(key) === created) boxDownloadCache.delete(key);
      }
    );
    boxDownloadCache.delete(key);
    makeRoomForBoxDownload(nowMs);
    boxDownloadCache.set(key, created);
    entry = created;
  }
  return abortable(entry.grant, signal);
}

function reusableBoxDownload(entry: BoxDownloadCacheEntry, nowMs: number): boolean {
  return entry.expiresAtMs === undefined
    || entry.expiresAtMs - nowMs >= BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS * 1000;
}

/** Drop links too close to expiry to be served, then the oldest entries, to stay bounded. */
function makeRoomForBoxDownload(nowMs: number): void {
  if (boxDownloadCache.size < BOX_DOWNLOAD_CACHE_MAX_ENTRIES) return;
  for (const [key, entry] of boxDownloadCache) {
    if (!reusableBoxDownload(entry, nowMs)) boxDownloadCache.delete(key);
  }
  for (const key of boxDownloadCache.keys()) {
    if (boxDownloadCache.size < BOX_DOWNLOAD_CACHE_MAX_ENTRIES) break;
    boxDownloadCache.delete(key);
  }
}

/**
 * `GET /files/{id}/content?version=` with redirects off. Box answers `302` with a pre-authorised
 * download URL, which is the only form of the file that may reach BeamCore and the workers.
 */
async function resolveBoxDownloadUrl(
  fetchImpl: typeof fetch,
  config: BoxProviderConfig,
  fileId: string,
  version: string
): Promise<BoxDownloadGrant> {
  const step = `file ${fileId} version ${version} download`;
  const { response, sentAt } = await boxRequest(
    fetchImpl,
    config,
    `${boxApiBaseUrl(config)}/files/${fileId}/content?version=${version}`,
    step,
    true
  );
  if (response.status !== 302) throw await boxError(response, step);
  const location = response.headers.get("location");
  let url: URL;
  try {
    url = new URL(location ?? "");
  } catch {
    throw new Error(`Box ${step} redirected without an absolute download URL`);
  }
  if (url.protocol !== "https:") {
    throw new Error(`Box ${step} redirected to a non-HTTPS download URL`);
  }
  await response.arrayBuffer().catch(() => undefined);
  return {
    url: url.toString(),
    expiresAt: new Date(sentAt + BOX_DOWNLOAD_URL_TTL_SECONDS * 1000).toISOString()
  };
}

/**
 * Expand one Box folder into one source per file, recursing into subfolders. Each source's
 * `path` is the file's path relative to the chosen folder, so a destination prefix ending in `/`
 * receives the folder's layout. Zero-byte files are skipped because Beam cannot transfer them.
 */
export async function boxFolderSources(
  input: BoxFolderSourcesInput,
  options: { fetchImpl?: typeof fetch; signal?: AbortSignal } = {}
): Promise<BoxProviderConfig[]> {
  options.signal?.throwIfAborted();
  const baseFetch = options.fetchImpl ?? globalThis.fetch;
  const fetchImpl: typeof fetch = options.signal
    ? (target, init) => baseFetch(target, { ...init, signal: options.signal })
    : baseFetch;
  const sources: BoxProviderConfig[] = [];

  const walk = async (folderId: string, prefix: string): Promise<void> => {
    for (const entry of await listBoxFolder(fetchImpl, input, folderId, options.signal)) {
      if (entry.type === "folder") {
        await walk(entry.id, `${prefix}${entry.name}/`);
      } else if (entry.type === "file" && entry.size !== 0) {
        sources.push({
          provider: "box",
          file_id: entry.id,
          token: input.token,
          path: `${prefix}${entry.name}`,
          ...(input.api_base_url ? { api_base_url: input.api_base_url } : {}),
          ...(input.storage_location ? { storage_location: input.storage_location } : {})
        });
      }
    }
  };

  await walk(boxId(input.folder_id, "folder_id"), "");
  return sources;
}

interface BoxFolderEntry {
  type: string;
  id: string;
  name: string;
  size?: number;
}

/** Every item of one folder, following `next_marker` until Box reports no further page. */
async function listBoxFolder(
  fetchImpl: typeof fetch,
  auth: BoxAuth,
  folderId: string,
  signal?: AbortSignal
): Promise<BoxFolderEntry[]> {
  const step = `folder ${folderId} listing`;
  const entries: BoxFolderEntry[] = [];
  const seenMarkers = new Set<string>();
  let marker: string | undefined;
  do {
    const query = `usemarker=true&limit=${BOX_FOLDER_PAGE_LIMIT}&fields=${BOX_FOLDER_ITEM_FIELDS}`
      + (marker ? `&marker=${encodeURIComponent(marker)}` : "");
    const { response } = await boxRequest(
      fetchImpl,
      auth,
      `${boxApiBaseUrl(auth)}/folders/${folderId}/items?${query}`,
      step,
      false,
      signal
    );
    if (response.status !== 200) throw await boxError(response, step);
    const page = await readJson(response, step);
    if (!Array.isArray(page.entries)) throw new Error(`Box ${step} returned a malformed page`);
    for (const raw of page.entries as Array<Record<string, unknown>>) {
      if (typeof raw?.type !== "string" || typeof raw.id !== "string" || typeof raw.name !== "string") {
        throw new Error(`Box ${step} returned a malformed item`);
      }
      entries.push({
        type: raw.type,
        id: boxId(raw.id, "item id"),
        name: raw.name,
        ...(typeof raw.size === "number" ? { size: raw.size } : {})
      });
    }
    const next = typeof page.next_marker === "string" && page.next_marker ? page.next_marker : undefined;
    if (next !== undefined) {
      if (seenMarkers.has(next)) throw new Error(`Box ${step} repeated a page marker`);
      seenMarkers.add(next);
    }
    marker = next;
  } while (marker);
  return entries;
}

/** One Box API call. `token` is sent as a bearer token; OAuth calls authenticate in the body. */
interface BoxCall {
  url: string;
  step: string;
  method?: "GET" | "POST" | "OPTIONS" | "DELETE";
  token?: string;
  headers?: Record<string, string>;
  body?: string | FormData;
  /** Retry a 202 (Box still processing the file) as well as a 429. */
  retryNotReady?: boolean;
  signal?: AbortSignal;
}

/**
 * One Box call. Redirects are never followed, so a token is only ever sent to the host it was
 * meant for. Every attempt gives up after `BOX_REQUEST_TIMEOUT_MS`. A 429, and a 202 where
 * `retryNotReady` is set, is retried after `Retry-After`; `signal` cuts the call and that wait
 * short.
 */
async function boxCall(fetchImpl: typeof fetch, call: BoxCall): Promise<{ response: Response; sentAt: number }> {
  for (let attempt = 1; ; attempt += 1) {
    call.signal?.throwIfAborted();
    const sentAt = Date.now();
    const timeout = AbortSignal.timeout(BOX_REQUEST_TIMEOUT_MS);
    const response = await fetchImpl(call.url, {
      method: call.method ?? "GET",
      redirect: "manual",
      headers: { ...(call.token ? { Authorization: `Bearer ${call.token}` } : {}), ...call.headers },
      ...(call.body !== undefined ? { body: call.body } : {}),
      signal: call.signal ? AbortSignal.any([call.signal, timeout]) : timeout
    });
    const retryable = response.status === 429 || (call.retryNotReady === true && response.status === 202);
    if (!retryable) return { response, sentAt };
    if (attempt >= BOX_MAX_ATTEMPTS) {
      const state = response.status === 429 ? "rate limited" : "not ready";
      throw await boxError(response, `${call.step} (still ${state} after ${BOX_MAX_ATTEMPTS} attempts)`);
    }
    await response.arrayBuffer().catch(() => undefined);
    await delay(retryAfterMs(response.headers.get("retry-after")), call.signal);
  }
}

/** An authenticated `GET` on the Box API with the source's token. */
function boxRequest(
  fetchImpl: typeof fetch,
  auth: BoxAuth,
  url: string,
  step: string,
  retryNotReady: boolean,
  signal?: AbortSignal
): Promise<{ response: Response; sentAt: number }> {
  return boxCall(fetchImpl, { url, step, token: auth.token, retryNotReady, ...(signal ? { signal } : {}) });
}

function delay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function abortable<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      }
    );
  });
}

function retryAfterMs(header: string | null): number {
  const seconds = header === null || header.trim() === "" ? Number.NaN : Number(header);
  if (!Number.isFinite(seconds) || seconds < 0) return BOX_DEFAULT_RETRY_WAIT_MS;
  return Math.min(seconds * 1000, BOX_MAX_RETRY_WAIT_MS);
}

/** Names the status and Box's error code, never the token or the response body. */
async function boxError(response: Response, step: string): Promise<BoxApiError> {
  const code = await boxErrorCode(response);
  const detail = `status=${response.status}${code ? ` code=${code}` : ""}`;
  if (response.status === 401) {
    return new BoxApiError(`Box access token expired or invalid (${step}: ${detail})`, 401, code);
  }
  return new BoxApiError(`Box ${step} failed ${detail}`, response.status, code);
}

async function boxErrorCode(response: Response): Promise<string | undefined> {
  const text = await response.text().catch(() => "");
  let code: unknown;
  try {
    const body = JSON.parse(text) as Record<string, unknown>;
    // API errors carry `code`; OAuth endpoints answer `{ "error": ... }`.
    code = body?.code ?? body?.error;
  } catch {
    code = undefined;
  }
  if (typeof code !== "string") {
    code = /error="([^"]*)"/.exec(response.headers.get("www-authenticate") ?? "")?.[1];
  }
  return typeof code === "string" && /^[A-Za-z0-9_.-]{1,64}$/.test(code) ? code : undefined;
}

async function readJson(response: Response, step: string): Promise<Record<string, unknown>> {
  try {
    return (await response.json()) as Record<string, unknown>;
  } catch {
    throw new Error(`Box ${step} returned a malformed response`);
  }
}

/** Box IDs are decimal strings; anything else would change the API path it is placed in. */
function boxId(value: unknown, label: string): string {
  if (typeof value !== "string" || !/^\d+$/.test(value)) {
    throw new Error(`Box ${label} must be a numeric ID string`);
  }
  return value;
}

// Box as a destination.

export const BOX_UPLOAD_BASE_URL = "https://upload.box.com/api/2.0";
export const BOX_OAUTH_BASE_URL = "https://api.box.com/oauth2";

/**
 * Box opens chunked upload sessions only for files of 20 MB and more, so a source below this
 * size is one chunk written with a single form upload.
 */
export const BOX_FORM_UPLOAD_MAX_BYTES = 20 * 1024 * 1024;
export const BOX_WORKER_CREDENTIAL_MAX_COUNT = 16;

/** Credentials handed to BeamCore keep at least this much life; an older set is replaced. */
export const BOX_CREDENTIAL_MIN_REMAINING_SECONDS = 20 * 60;

/** Route metadata naming a route's `box_session` group; the compact route carries it as its group. */
export const BOX_SESSION_GROUP_ID_METADATA_KEY = "box_session_group_id";

const TOKEN_EXCHANGE_GRANT = "urn:ietf:params:oauth:grant-type:token-exchange";
const ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token";
const BOX_DESTINATION_CONCURRENCY = 4;
const BOX_VERSION_PAGE_LIMIT = 1000;

/** A Box destination failure; `code` is also what the destination-session channel reports. */
export class BoxDestinationError extends DestinationSessionError {
  constructor(code: string, message: string) {
    super(code, message);
    this.name = "BoxDestinationError";
  }
}

export function isBoxDestinationConfig(config: { provider: string }): config is BoxDestinationConfig {
  return config.provider === "box" && "folder_id" in config;
}

/**
 * Whether BeamCore's source digest pass can read a prepared source, by BeamCore's own rule.
 * Without a trusted SHA-1, BeamCore commits an upload session with the SHA-1 its digest workers
 * read from the source. They send one GET and never follow a redirect, so only a directly
 * readable HTTPS source qualifies (an S3/R2-style presigned URL or plain HTTPS). Hugging Face and
 * Box downloads redirect to a CDN, so they never do, by provider label or by URL host.
 */
export function sourceDigestReadable(source: { url?: unknown; provider?: unknown }): boolean {
  const provider = typeof source.provider === "string" ? source.provider.trim().toLowerCase() : "";
  if (provider === "huggingface" || provider === "box") return false;
  if (typeof source.url !== "string") return false;
  let url: URL;
  try {
    url = new URL(source.url);
  } catch {
    return false;
  }
  return url.protocol === "https:" && !redirectingDownloadHost(url.hostname);
}

/** Hugging Face and Box domains, whose downloads redirect to a CDN. */
const REDIRECTING_DOWNLOAD_DOMAINS = ["hf.co", "huggingface.co", "box.com", "boxcloud.com"];

function redirectingDownloadHost(hostname: string): boolean {
  const host = hostname.toLowerCase().replace(/\.$/, "");
  return REDIRECTING_DOWNLOAD_DOMAINS.some((domain) => host === domain || host.endsWith(`.${domain}`));
}

export interface BoxDestinationSessionOptions {
  config: BoxDestinationConfig;
  destinationId: string;
  fetchImpl: typeof fetch;
  /**
   * The whole-file SHA-1 of a source from a trusted record (the Box version, or a full-object
   * S3 checksum), or null when there is none.
   */
  trustedSha1: (source: DestinationSessionPlanSource, signal?: AbortSignal) => Promise<string | null>;
  /** Signs one GET of a source's whole content for `sign_source`, pinned as every read of it is. */
  signSource: DestinationSessionSourceSigner;
}

interface BoxUploadSession {
  id: string;
  partSize: number;
  uploadPartUrl: string;
  listPartsUrl: string;
  commitUrl: string;
  abortUrl: string;
  statusUrl: string;
}

/**
 * A token the SDK minted. It is known by its fingerprint everywhere; the token itself is held
 * in memory only until it is revoked or expires, because revoking it needs the value.
 */
interface BoxMintedToken {
  credentialId: string;
  kind: "worker" | "control";
  fingerprint: string;
  expiresAtMs: number;
  token: string | null;
}

interface BoxGroupState {
  sourceId: string;
  /** The planned source, which `sign_source` signs a whole read of. */
  source: DestinationSessionPlanSource;
  groupId: string;
  name: string;
  size: number;
  trustedSha1: string | null;
  fileId: string;
  placeholderCreated: boolean;
  placeholderDeleted: boolean;
  /** Every version of the file when it was planned: the post-check allows only these and the commit. */
  plannedVersionIds: Set<string>;
  /** Null for a form upload. */
  session: BoxUploadSession | null;
  /** Every token minted for the group, revoked or not. */
  tokens: BoxMintedToken[];
  /** The worker credentials handed out last. */
  workerIds: string[];
  controlId: string | null;
  state: "open" | "finalized" | "abandoned";
  verified: boolean;
  /** Serializes the group's operations. */
  tail: Promise<unknown>;
}

interface BoxEmptyFile {
  fileId: string;
  created: boolean;
}

/**
 * The Box implementation of {@link DestinationSessionProvider}. Each source becomes one file in
 * the configured folder: a source of 20 MiB or more is uploaded through a new-version upload
 * session in parts of Box's size, a smaller one through one form upload, and an empty one is
 * written here directly. The user's token never leaves this process: workers get file-scoped
 * `item_upload` tokens, BeamCore a separate control token with the same scope.
 *
 * A Box token cannot be restricted to a byte range, so any worker token can write any range of
 * the session. BeamCore therefore verifies every part before it commits, pins the part ids it
 * listed, and aborts the session right after the commit to seal it.
 */
export class BoxDestinationSessionProvider implements DestinationSessionProvider<BoxSessionGroupManifest> {
  readonly destinationId: string;
  private readonly config: BoxDestinationConfig;
  private readonly fetchImpl: typeof fetch;
  private readonly resolveTrustedSha1: BoxDestinationSessionOptions["trustedSha1"];
  private readonly signSourceRead: DestinationSessionSourceSigner;
  private readonly api: string;
  private readonly upload: string;
  private readonly oauth: string;
  private readonly workerCount: number;
  private readonly limit = concurrencyLimit(BOX_DESTINATION_CONCURRENCY);
  private readonly groups = new Map<string, BoxGroupState>();
  private readonly emptyFiles: BoxEmptyFile[] = [];
  private partSize = 0;
  /** BeamCore's plan, once checked: the pin of every source read. */
  private planDescriptor: CompactTransferPlanDescriptor | null = null;
  private boxUserId = "";
  private closed = false;

  constructor(options: BoxDestinationSessionOptions) {
    this.config = { ...options.config };
    this.destinationId = options.destinationId;
    this.fetchImpl = options.fetchImpl;
    this.resolveTrustedSha1 = options.trustedSha1;
    this.signSourceRead = options.signSource;
    this.api = boxApiBaseUrl(this.config);
    this.upload = (this.config.upload_base_url ?? BOX_UPLOAD_BASE_URL).replace(/\/+$/, "");
    this.oauth = (this.config.oauth_base_url ?? BOX_OAUTH_BASE_URL).replace(/\/+$/, "");
    this.workerCount = this.config.worker_credentials ?? 1;
    boxId(this.config.folder_id, "folder_id");
  }

  async plan(sources: DestinationSessionPlanSource[], signal?: AbortSignal): Promise<DestinationSessionPlan> {
    if (this.groups.size || this.emptyFiles.length) throw new Error("a Box destination is planned once");
    const named = sources.map((source) => ({ source, name: this.fileName(source, sources.length) }));
    const duplicate = named.find((entry, index) => named.findIndex((other) => other.name === entry.name) !== index);
    if (duplicate) {
      throw new BoxDestinationError(
        "box_duplicate_file_name",
        `two sources would both be written as "${duplicate.name}" in Box folder ${this.config.folder_id}`
      );
    }
    const empty = named.filter((entry) => entry.source.prepared.size === 0);
    const transferred = named.filter((entry) => entry.source.prepared.size > 0);
    if (!transferred.length) {
      throw new BoxDestinationError(
        "box_nothing_to_transfer",
        "every source is empty, so there is no transfer to run; Beam writes an empty source to Box only alongside a transfer"
      );
    }
    const form = transferred.filter((entry) => entry.source.prepared.size < BOX_FORM_UPLOAD_MAX_BYTES);
    if (form.length && form.length !== transferred.length) {
      throw new BoxDestinationError(
        "box_mixed_upload_kinds",
        `a Box transfer cannot mix sources below ${BOX_FORM_UPLOAD_MAX_BYTES} bytes, written with one form upload `
          + `each, with larger sources, written through upload sessions: split them into separate transfers `
          + `(below: ${form.map((entry) => entry.source.prepared.source_id).join(", ")})`
      );
    }
    // A form upload runs without a trusted digest, so failing to read one only lowers its assurance.
    const digests = await settleAll(transferred.map((entry) => this.limit(() => form.length
      ? this.resolveTrustedSha1(entry.source, signal).catch(() => null)
      : this.resolveTrustedSha1(entry.source, signal))));
    transferred.forEach((entry, index) => {
      const digest = digests[index];
      if (digest !== null && digest !== undefined && !/^[0-9a-f]{40}$/.test(digest)) {
        throw new Error(`the trusted SHA-1 of source ${entry.source.prepared.source_id} is not a hex SHA-1`);
      }
      // Without a trusted SHA-1, a session commits with the SHA-1 of BeamCore's source digest pass.
      if (!form.length && !digest && !sourceDigestReadable(entry.source.prepared)) {
        throw new BoxDestinationError(
          "box_trusted_digest_required",
          `source ${entry.source.prepared.source_id} has no trusted whole-file SHA-1, which Box requires to commit an `
            + "upload session, and BeamCore cannot digest it: its digest pass reads only a directly readable HTTPS "
            + "source, and Hugging Face and Box downloads redirect"
        );
      }
    });

    try {
      this.boxUserId = await this.currentUserId(signal);
      await settleAll(transferred.map((entry, index) => this.limit(async () => {
        const { prepared } = entry.source;
        const placed = await this.placeFile(entry.name, prepared.size, signal);
        const group: BoxGroupState = {
          sourceId: prepared.source_id,
          source: entry.source,
          groupId: "",
          name: entry.name,
          size: prepared.size,
          trustedSha1: digests[index] ?? null,
          fileId: placed.fileId,
          placeholderCreated: placed.created,
          placeholderDeleted: false,
          plannedVersionIds: new Set(),
          session: null,
          tokens: [],
          workerIds: [],
          controlId: null,
          state: "open",
          verified: false,
          tail: Promise.resolve()
        };
        this.groups.set(prepared.source_id, group);
        group.plannedVersionIds = new Set((await this.fileVersions(group.fileId, signal)).all.keys());
        if (!form.length) group.session = await this.openSession(group, signal);
      })));
      const partSizes = new Set([...this.groups.values()].map((group) => group.session?.partSize ?? BOX_FORM_UPLOAD_MAX_BYTES));
      if (partSizes.size !== 1) {
        throw new BoxDestinationError(
          "box_part_size_mismatch",
          `Box chose different part sizes (${[...partSizes].join(", ")}) for these sources, and a transfer has one `
            + "chunk size: split the sources by size into separate transfers"
        );
      }
      this.partSize = [...partSizes][0]!;
      for (const entry of empty) this.emptyFiles.push(await this.writeEmptyFile(entry.name, signal));
    } catch (error) {
      await this.abandonAll("plan_failed").catch(() => undefined);
      throw error;
    }
    return { providerPartSize: this.partSize, writtenSourceIds: empty.map((entry) => entry.source.prepared.source_id) };
  }

  assertPlan(prepared: TransferPrepareResponse): void {
    const descriptor = prepared.plan_descriptor;
    const destination = descriptor.destinations[0];
    const mismatch = (detail: string) => new BoxDestinationError("box_plan_mismatch", `BeamCore ${detail}`);
    if (descriptor.destinations.length !== 1 || destination?.destination_id !== this.destinationId) {
      throw mismatch(`planned ${descriptor.destinations.length} destinations; a Box destination travels alone`);
    }
    if (descriptor.chunk_size !== this.partSize) {
      throw mismatch(`planned ${descriptor.chunk_size}-byte chunks; the Box upload needs ${this.partSize}-byte parts`);
    }
    if (descriptor.sources.length !== this.groups.size) {
      throw mismatch(`planned ${descriptor.sources.length} sources for ${this.groups.size} Box files`);
    }
    for (const group of this.groups.values()) {
      const source = descriptor.sources.find((candidate) => candidate.source_id === group.sourceId);
      const chunks = group.session ? Math.ceil(group.size / this.partSize) : 1;
      if (!source || source.size !== group.size || source.chunk_count !== chunks) {
        throw mismatch(`planned source ${group.sourceId} differently from its Box upload (${chunks} parts of ${group.size} bytes)`);
      }
      const finalName = destination.final_object_keys[group.sourceId]?.split("/").filter(Boolean).pop();
      if (finalName !== group.name) {
        throw mismatch(`named source ${group.sourceId} "${finalName}", but its Box file is "${group.name}"`);
      }
      group.groupId = `${prepared.transfer_id}:${this.destinationId}:${group.sourceId}:box_session`;
    }
    this.planDescriptor = descriptor;
  }

  async manifestGroups(signal?: AbortSignal): Promise<BoxSessionGroupManifest[]> {
    return settleAll([...this.groups.values()].map((group) => this.serialized(group, async () => {
      if (!group.groupId) throw new Error("the Box plan was not checked against BeamCore's plan");
      this.assertOpen(group);
      await this.ensureCredentials(group, signal);
      return this.groupEntry(group);
    })));
  }

  routeTarget(sourceId: string): { destUrl: string; groupId: string } {
    const group = this.groups.get(sourceId);
    if (!group?.groupId) throw new Error(`source ${sourceId} has no Box session group`);
    return { destUrl: this.uploadUrl(group), groupId: group.groupId };
  }

  hasGroup(groupId: string): boolean {
    return this.groupById(groupId) !== undefined;
  }

  renewCredentials(groupId: string, credentialIds?: string[]): Promise<DestinationSessionRenewal> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, async () => {
      this.assertOpen(group);
      let minted: BoxMintedToken[];
      if (credentialIds) {
        if (credentialIds.length > BOX_WORKER_CREDENTIAL_MAX_COUNT) {
          throw new BoxDestinationError("box_too_many_credentials", `at most ${BOX_WORKER_CREDENTIAL_MAX_COUNT} credentials are renewed at once`);
        }
        const unknown = credentialIds.filter((id) => !group.tokens.some((token) => token.kind === "worker" && token.credentialId === id));
        if (unknown.length) {
          throw new BoxDestinationError("box_unknown_credential", `group ${groupId} has no worker credentials ${unknown.join(", ")}`);
        }
        minted = await this.mintMany(group, "worker", credentialIds.length);
        group.workerIds = [...group.workerIds.filter((id) => !credentialIds.includes(id)), ...minted.map((token) => token.credentialId)]
          .slice(-BOX_WORKER_CREDENTIAL_MAX_COUNT);
      } else {
        minted = await this.mintMany(group, "worker", this.workerCount);
        group.workerIds = minted.map((token) => token.credentialId);
      }
      const control = await this.mint(group, "control");
      group.controlId = control.credentialId;
      return {
        worker_credentials: minted.map(workerCredential),
        control_headers: bearer(control),
        control_expires_at: new Date(control.expiresAtMs).toISOString()
      };
    });
  }

  revokeCredentials(groupId: string, credentialIds: string[]): Promise<DestinationSessionRevocation> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, async () => {
      const outcomes = await settleAll(credentialIds.map((id) => this.limit(async () => {
        const token = group.tokens.find((candidate) => candidate.kind === "worker" && candidate.credentialId === id);
        return { id, revoked: token ? await this.revoke(token) : false };
      })));
      return {
        revoked: outcomes.filter((outcome) => outcome.revoked).map((outcome) => outcome.id),
        failed: outcomes.filter((outcome) => !outcome.revoked).map((outcome) => outcome.id)
      };
    });
  }

  restartSession(groupId: string, _reason: DestinationSessionRestartReason): Promise<BoxSessionGroupManifest> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, async () => {
      this.assertOpen(group);
      if (!group.session) {
        throw new BoxDestinationError("box_session_required", `group ${groupId} is a form upload, which has no upload session`);
      }
      await this.abortSession(group.session);
      await this.revokeAll(group);
      group.workerIds = [];
      group.controlId = null;
      group.session = await this.openSession(group);
      await this.ensureCredentials(group);
      return this.groupEntry(group);
    });
  }

  /**
   * The group's current entry for a BeamCore that lost it from memory (a restart or an ownership
   * move): the same session, so the parts already uploaded stay, with freshly minted tokens. Every
   * token minted for the group before, the control token included, is revoked first, so no earlier
   * holder keeps one; a token that cannot be revoked fails the request before anything is minted.
   * The session is never aborted.
   */
  describeGroup(groupId: string): Promise<BoxSessionGroupManifest> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, async () => {
      if (group.state === "abandoned") {
        throw new BoxDestinationError("destination_session_abandoned", `group ${groupId} was abandoned`);
      }
      this.assertOpen(group);
      const live = group.tokens.filter((token) => token.token !== null).length;
      const revoked = await this.revokeAll(group);
      if (revoked.length !== live) {
        throw new BoxDestinationError(
          "box_revocation_failed",
          `${live - revoked.length} earlier tokens of group ${groupId} could not be revoked, so no new ones are minted`
        );
      }
      group.workerIds = [];
      group.controlId = null;
      await this.ensureCredentials(group);
      return this.groupEntry(group);
    });
  }

  /**
   * A fresh grant for one GET of the group's whole source, the only grant BeamCore's source digest
   * pass reads with: no `Range`, and the pin of every read of the source (`If-Match` with the
   * planned ETag, the planned version). A finalized or abandoned group signs nothing.
   */
  signSource(groupId: string, sourceId: string): Promise<DestinationSessionSourceGrant> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, async () => {
      if (group.state === "abandoned") {
        throw new BoxDestinationError("destination_session_abandoned", `group ${groupId} was abandoned`);
      }
      this.assertOpen(group);
      if (sourceId !== group.sourceId) {
        throw new BoxDestinationError("destination_session_invalid_request", `group ${groupId} reads source ${group.sourceId}, not ${sourceId}`);
      }
      if (!this.planDescriptor) throw new Error("the Box plan was not checked against BeamCore's plan");
      const read = await this.signSourceRead(group.source, this.planDescriptor).catch(() => {
        throw new BoxDestinationError("source_sign_failed", `source ${sourceId} could not be signed for a whole read`);
      });
      return { source_id: group.sourceId, url: read.url, headers: { ...read.headers }, expires_at: read.expiresAt };
    });
  }

  finalize(groupId: string, committed: DestinationSessionCommitted): Promise<DestinationSessionFinalization> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, async () => {
      if (group.state === "abandoned") {
        throw new BoxDestinationError("destination_session_abandoned", `group ${groupId} was abandoned`);
      }
      try {
        const result = await this.postCheck(group, committed);
        group.verified = result.verified;
        return result;
      } finally {
        group.state = "finalized";
        await this.revokeAll(group);
      }
    });
  }

  abandon(groupId: string, _reason: string): Promise<DestinationSessionAbandonment> {
    const group = this.requireGroup(groupId);
    return this.serialized(group, () => this.abandonGroup(group));
  }

  async abandonAll(_reason: string): Promise<void> {
    await settleAll([...this.groups.values()].map((group) => this.serialized(group, async () => {
      if (group.state === "abandoned") return;
      if (group.state === "finalized" && group.verified) {
        await this.revokeAll(group);
        return;
      }
      await this.abandonGroup(group);
    })));
    const created = this.emptyFiles.splice(0).filter((file) => file.created);
    await settleAll(created.map((file) => this.limit(() => this.deleteFile(file.fileId))));
  }

  async close(): Promise<void> {
    this.closed = true;
    await settleAll([...this.groups.values()].map((group) => this.serialized(group, () => this.revokeAll(group))));
  }

  private fileName(source: DestinationSessionPlanSource, sourceCount: number): string {
    if (this.config.file_name !== undefined) {
      if (sourceCount !== 1) {
        throw new BoxDestinationError(
          "box_file_name_requires_single_source",
          `file_name names one file, but the transfer has ${sourceCount} sources`
        );
      }
      return this.config.file_name;
    }
    const name = source.prepared.filename?.split("/").filter(Boolean).pop();
    if (!name) {
      throw new BoxDestinationError("box_file_name_required", `source ${source.prepared.source_id} has no file name; set file_name`);
    }
    assertBoxFileName(name);
    return name;
  }

  private groupById(groupId: string): BoxGroupState | undefined {
    for (const group of this.groups.values()) if (group.groupId === groupId) return group;
    return undefined;
  }

  private requireGroup(groupId: string): BoxGroupState {
    const group = this.groupById(groupId);
    if (!group) throw new BoxDestinationError("destination_session_unknown_group", `no Box session group ${groupId}`);
    return group;
  }

  private assertOpen(group: BoxGroupState): void {
    if (this.closed || group.state !== "open") {
      throw new BoxDestinationError("destination_session_closed", `Box session group ${group.groupId || group.sourceId} is ${this.closed ? "closed" : group.state}`);
    }
  }

  private serialized<T>(group: BoxGroupState, operation: () => Promise<T>): Promise<T> {
    const result = group.tail.then(operation, operation);
    group.tail = result.catch(() => undefined);
    return result;
  }

  private uploadUrl(group: BoxGroupState): string {
    return group.session?.uploadPartUrl ?? `${this.upload}/files/${group.fileId}/content`;
  }

  private groupEntry(group: BoxGroupState): BoxSessionGroupManifest {
    const control = group.tokens.find((token) => token.credentialId === group.controlId);
    if (!control?.token) throw new Error(`Box session group ${group.groupId} has no live control token`);
    const workers = group.workerIds.map((id) => group.tokens.find((token) => token.credentialId === id)!);
    const entry: BoxSessionGroupManifest = {
      kind: "box_session",
      multipart_group_id: group.groupId,
      source_id: group.sourceId,
      destination_id: this.destinationId,
      file_id: group.fileId,
      placeholder_created: group.placeholderCreated,
      session_id: group.session?.id ?? null,
      upload_part_url: this.uploadUrl(group),
      list_parts_url: group.session?.listPartsUrl ?? null,
      commit_url: group.session?.commitUrl ?? null,
      abort_url: group.session?.abortUrl ?? null,
      status_url: group.session?.statusUrl ?? null,
      part_size: this.partSize,
      expected_object_size: group.size,
      trusted_sha1: group.trustedSha1,
      control_headers: bearer(control),
      worker_credentials: workers.map(workerCredential),
      box_user_id: this.boxUserId
    };
    assertBoxSessionGroup(entry);
    return entry;
  }

  /** Keeps a worker set and a control token with at least the minimum remaining life. */
  private async ensureCredentials(group: BoxGroupState, signal?: AbortSignal): Promise<void> {
    const freshAfter = Date.now() + BOX_CREDENTIAL_MIN_REMAINING_SECONDS * 1000;
    const fresh = (id: string | null) => {
      const token = group.tokens.find((candidate) => candidate.credentialId === id);
      return Boolean(token?.token) && token!.expiresAtMs > freshAfter;
    };
    if (!group.workerIds.length || !group.workerIds.every(fresh)) {
      group.workerIds = (await this.mintMany(group, "worker", this.workerCount, signal)).map((token) => token.credentialId);
    }
    if (!fresh(group.controlId)) group.controlId = (await this.mint(group, "control", signal)).credentialId;
  }

  private mintMany(group: BoxGroupState, kind: BoxMintedToken["kind"], count: number, signal?: AbortSignal): Promise<BoxMintedToken[]> {
    return settleAll(Array.from({ length: count }, () => this.mint(group, kind, signal)));
  }

  /** Token exchange: downscopes the user's token to `item_upload` on the group's file. */
  private mint(group: BoxGroupState, kind: BoxMintedToken["kind"], signal?: AbortSignal): Promise<BoxMintedToken> {
    return this.limit(async () => {
      const step = `token exchange for file ${group.fileId}`;
      const body = new URLSearchParams({
        grant_type: TOKEN_EXCHANGE_GRANT,
        subject_token: await this.userToken(),
        subject_token_type: ACCESS_TOKEN_TYPE,
        scope: "item_upload",
        resource: `${this.api}/files/${group.fileId}`
      });
      const { response, sentAt } = await boxCall(this.fetchImpl, {
        method: "POST",
        url: `${this.oauth}/token`,
        step,
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body: body.toString(),
        ...(signal ? { signal } : {})
      });
      if (response.status !== 200) throw await boxError(response, step);
      const issued = await readJson(response, step);
      const token = issued.access_token;
      const lifetime = issued.expires_in;
      if (typeof token !== "string" || !token || typeof lifetime !== "number" || !(lifetime > 0)) {
        throw new Error(`Box ${step} returned a malformed token`);
      }
      const minted: BoxMintedToken = {
        credentialId: `${kind === "worker" ? "w" : "c"}-${randomBytes(8).toString("hex")}`,
        kind,
        fingerprint: createHash("sha256").update(token).digest("hex"),
        expiresAtMs: sentAt + lifetime * 1000,
        token
      };
      group.tokens.push(minted);
      return minted;
    });
  }

  /** True once the token can no longer be used: revoked here, or expired. */
  private async revoke(minted: BoxMintedToken): Promise<boolean> {
    const token = minted.token;
    if (token === null) return true;
    if (minted.expiresAtMs <= Date.now()) {
      minted.token = null;
      return true;
    }
    try {
      if (this.config.revoke_token) {
        await this.config.revoke_token(token);
      } else {
        const step = `token revocation (${minted.fingerprint.slice(0, 12)})`;
        const { response } = await boxCall(this.fetchImpl, {
          method: "POST",
          url: `${this.oauth}/revoke`,
          step,
          headers: { "Content-Type": "application/x-www-form-urlencoded" },
          body: new URLSearchParams({
            client_id: this.config.client_id ?? "",
            client_secret: this.config.client_secret ?? "",
            token
          }).toString()
        });
        if (response.status !== 200) throw await boxError(response, step);
        await response.arrayBuffer().catch(() => undefined);
      }
      minted.token = null;
      return true;
    } catch {
      return false;
    }
  }

  /** Revokes every live token of the group, control included. */
  private async revokeAll(group: BoxGroupState): Promise<string[]> {
    const live = group.tokens.filter((token) => token.token !== null);
    const outcomes = await settleAll(live.map((token) => this.limit(async () => ({ token, revoked: await this.revoke(token) }))));
    return outcomes.filter((outcome) => outcome.revoked).map((outcome) => outcome.token.credentialId);
  }

  private async abandonGroup(group: BoxGroupState): Promise<DestinationSessionAbandonment> {
    if (group.session) await this.abortSession(group.session).catch(() => undefined);
    // A verified file is the transfer's result, never a placeholder to clean up.
    if (group.placeholderCreated && !group.placeholderDeleted && !(group.state === "finalized" && group.verified)) {
      group.placeholderDeleted = await this.deleteFile(group.fileId).catch(() => false);
    }
    const revoked = await this.revokeAll(group);
    group.state = "abandoned";
    return { placeholder_deleted: group.placeholderDeleted, revoked };
  }

  private async postCheck(group: BoxGroupState, committed: DestinationSessionCommitted): Promise<DestinationSessionFinalization> {
    if (committed.file_id !== group.fileId) {
      return unverified(null, null, [], `BeamCore committed file ${committed.file_id}, but the session wrote file ${group.fileId}`);
    }
    let versions: Awaited<ReturnType<BoxDestinationSessionProvider["fileVersions"]>>;
    try {
      versions = await this.fileVersions(group.fileId);
    } catch (error) {
      if (error instanceof BoxApiError && error.status === 404) {
        return unverified(null, null, [], `file ${group.fileId} no longer exists`);
      }
      throw error;
    }
    const { current, all } = versions;
    // A later version with the committed content repeats the same bytes (a late form-upload retry or a
    // repeated commit); only a version with other content is tampering.
    const unexpected = [...all]
      .filter(([id, version]) => !group.plannedVersionIds.has(id) && id !== committed.version_id
        && !(version.sha1 === committed.sha1 && version.size === committed.size))
      .map(([id]) => id)
      .sort();
    const problems: string[] = [];
    if (current.versionId !== committed.version_id) {
      problems.push(`the current version ${current.versionId} is not the committed version ${committed.version_id}`);
    }
    if (current.sha1 !== committed.sha1) problems.push(`the current SHA-1 ${current.sha1} is not the committed SHA-1 ${committed.sha1}`);
    if (committed.size !== group.size) problems.push(`the committed size ${committed.size} is not the source size ${group.size}`);
    if (group.trustedSha1 && committed.sha1 !== group.trustedSha1) {
      problems.push(`the committed SHA-1 ${committed.sha1} is not the source's trusted SHA-1 ${group.trustedSha1}`);
    }
    if (unexpected.length) problems.push(`versions ${unexpected.join(", ")} appeared after the upload was planned`);
    return problems.length
      ? unverified(current.versionId, current.sha1, unexpected, problems.join("; "))
      : { verified: true, current_version_id: current.versionId, current_sha1: current.sha1, unexpected_versions: [] };
  }

  private async userToken(): Promise<string> {
    const token = await this.config.token_provider();
    if (typeof token !== "string" || !token) {
      throw new BoxDestinationError("box_token_unavailable", "token_provider returned no Box access token");
    }
    return token;
  }

  private async userCall(call: Omit<BoxCall, "token">): Promise<{ response: Response; sentAt: number }> {
    return boxCall(this.fetchImpl, { ...call, token: await this.userToken() });
  }

  private async currentUserId(signal?: AbortSignal): Promise<string> {
    const step = "current user lookup";
    const { response } = await this.userCall({ url: `${this.api}/users/me?fields=id`, step, ...(signal ? { signal } : {}) });
    if (response.status !== 200) throw await boxError(response, step);
    return boxId((await readJson(response, step)).id, "user id");
  }

  /**
   * The file a source is written to: an existing file of that name in the folder, which then
   * receives a new version, or a new empty placeholder the SDK created.
   */
  private async placeFile(name: string, size: number, signal?: AbortSignal): Promise<BoxEmptyFile> {
    const existing = await this.preflight(name, size, signal);
    if (existing) return { fileId: existing, created: false };
    const created = await this.createEmptyFile(name, signal);
    return "conflict" in created ? { fileId: created.conflict, created: false } : { fileId: created.fileId, created: true };
  }

  private async writeEmptyFile(name: string, signal?: AbortSignal): Promise<BoxEmptyFile> {
    const existing = await this.preflight(name, 0, signal);
    if (!existing) {
      const created = await this.createEmptyFile(name, signal);
      if (!("conflict" in created)) return { fileId: created.fileId, created: true };
      await this.uploadEmptyVersion(created.conflict, name, signal);
      return { fileId: created.conflict, created: false };
    }
    await this.uploadEmptyVersion(existing, name, signal);
    return { fileId: existing, created: false };
  }

  /** `OPTIONS /files/content`: the ID of the file already using the name, or null when it is free. */
  private async preflight(name: string, size: number, signal?: AbortSignal): Promise<string | null> {
    const step = `upload preflight for "${name}" in folder ${this.config.folder_id}`;
    const { response } = await this.userCall({
      method: "OPTIONS",
      url: `${this.api}/files/content`,
      step,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name, parent: { id: this.config.folder_id }, size }),
      ...(signal ? { signal } : {})
    });
    if (response.status === 200) {
      await response.arrayBuffer().catch(() => undefined);
      return null;
    }
    if (response.status === 409) return this.conflictingFile(await readJson(response, step), name);
    throw await boxError(response, step);
  }

  private async createEmptyFile(name: string, signal?: AbortSignal): Promise<{ fileId: string } | { conflict: string }> {
    const step = `placeholder upload for "${name}" in folder ${this.config.folder_id}`;
    const form = new FormData();
    form.append("attributes", JSON.stringify({ name, parent: { id: this.config.folder_id } }));
    form.append("file", new Blob([]), name);
    const { response } = await this.userCall({
      method: "POST",
      url: `${this.upload}/files/content`,
      step,
      body: form,
      ...(signal ? { signal } : {})
    });
    if (response.status === 409) return { conflict: this.conflictingFile(await readJson(response, step), name) };
    if (response.status !== 201) throw await boxError(response, step);
    const entries = (await readJson(response, step)).entries;
    const file = Array.isArray(entries) ? entries[0] as Record<string, unknown> | undefined : undefined;
    return { fileId: boxId(file?.id, "uploaded file id") };
  }

  private async uploadEmptyVersion(fileId: string, name: string, signal?: AbortSignal): Promise<void> {
    const step = `empty version upload for file ${fileId}`;
    const form = new FormData();
    form.append("attributes", JSON.stringify({ name }));
    form.append("file", new Blob([]), name);
    const { response } = await this.userCall({
      method: "POST",
      url: `${this.upload}/files/${fileId}/content`,
      step,
      body: form,
      ...(signal ? { signal } : {})
    });
    if (response.status !== 201) throw await boxError(response, step);
    await response.arrayBuffer().catch(() => undefined);
  }

  private conflictingFile(body: Record<string, unknown>, name: string): string {
    const context = body.context_info as Record<string, unknown> | undefined;
    const conflicts = Array.isArray(context?.conflicts) ? context.conflicts[0] : context?.conflicts;
    const item = conflicts && typeof conflicts === "object" ? conflicts as Record<string, unknown> : undefined;
    if (body.code !== "item_name_in_use" || !item) {
      throw new BoxDestinationError("box_name_conflict", `Box refused the name "${name}" in folder ${this.config.folder_id}`);
    }
    if (item.type !== "file") {
      throw new BoxDestinationError("box_name_conflict", `a ${String(item.type)} named "${name}" already exists in Box folder ${this.config.folder_id}`);
    }
    return boxId(item.id, "conflicting file id");
  }

  /** The current version and every version ID of a file. */
  private async fileVersions(fileId: string, signal?: AbortSignal): Promise<{
    current: { versionId: string; sha1: string };
    all: Map<string, BoxVersionContent>;
  }> {
    const step = `file ${fileId} versions`;
    const { response } = await this.userCall({
      url: `${this.api}/files/${fileId}?fields=file_version,sha1,size`,
      step,
      ...(signal ? { signal } : {})
    });
    if (response.status !== 200) throw await boxError(response, step);
    const file = await readJson(response, step);
    const version = file.file_version as Record<string, unknown> | undefined;
    if (typeof version?.id !== "string" || typeof file.sha1 !== "string") throw new Error(`Box ${step} returned a malformed file`);
    const all = new Map<string, BoxVersionContent>([[version.id, versionContent(file)]]);
    for (let offset = 0; ; offset += BOX_VERSION_PAGE_LIMIT) {
      const { response: page } = await this.userCall({
        url: `${this.api}/files/${fileId}/versions?fields=sha1,size&limit=${BOX_VERSION_PAGE_LIMIT}&offset=${offset}`,
        step,
        ...(signal ? { signal } : {})
      });
      if (page.status !== 200) throw await boxError(page, step);
      const listing = await readJson(page, step);
      if (!Array.isArray(listing.entries)) throw new Error(`Box ${step} returned a malformed listing`);
      for (const entry of listing.entries as Array<Record<string, unknown>>) {
        if (typeof entry?.id !== "string") throw new Error(`Box ${step} returned a malformed version`);
        all.set(entry.id, versionContent(entry));
      }
      const total = typeof listing.total_count === "number" ? listing.total_count : 0;
      if (!listing.entries.length || offset + listing.entries.length >= total) break;
    }
    return { current: { versionId: version.id, sha1: file.sha1.toLowerCase() }, all };
  }

  /** A new-version upload session on the group's file. */
  private async openSession(group: BoxGroupState, signal?: AbortSignal): Promise<BoxUploadSession> {
    const step = `upload session for file ${group.fileId}`;
    const { response } = await this.userCall({
      method: "POST",
      url: `${this.upload}/files/${group.fileId}/upload_sessions`,
      step,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ file_size: group.size }),
      ...(signal ? { signal } : {})
    });
    if (response.status !== 201) throw await boxError(response, step);
    const body = await readJson(response, step);
    const endpoints = body.session_endpoints as Record<string, unknown> | undefined;
    const endpoint = (name: string): string => {
      const value = endpoints?.[name];
      if (typeof value !== "string" || !isHttpsUrl(value)) throw new Error(`Box ${step} returned no HTTPS ${name} endpoint`);
      return value;
    };
    const partSize = body.part_size;
    if (typeof body.id !== "string" || !body.id || !Number.isSafeInteger(partSize) || (partSize as number) <= 0) {
      throw new Error(`Box ${step} returned a malformed session`);
    }
    if (this.partSize && partSize !== this.partSize) {
      throw new BoxDestinationError("box_part_size_mismatch", `Box chose ${partSize}-byte parts for the new session; the transfer is planned at ${this.partSize}`);
    }
    return {
      id: body.id,
      partSize: partSize as number,
      uploadPartUrl: endpoint("upload_part"),
      listPartsUrl: endpoint("list_parts"),
      commitUrl: endpoint("commit"),
      abortUrl: endpoint("abort"),
      statusUrl: endpoint("status")
    };
  }

  private async abortSession(session: BoxUploadSession): Promise<void> {
    const step = `upload session ${session.id} abort`;
    const { response } = await this.userCall({ method: "DELETE", url: session.abortUrl, step });
    if (response.status !== 204 && response.status !== 404) throw await boxError(response, step);
    await response.arrayBuffer().catch(() => undefined);
  }

  /** True once the file is gone. Box moves a deleted file to the trash. */
  private async deleteFile(fileId: string): Promise<boolean> {
    const step = `file ${fileId} delete`;
    const { response } = await this.userCall({ method: "DELETE", url: `${this.api}/files/${fileId}`, step });
    if (response.status !== 204 && response.status !== 404) throw await boxError(response, step);
    await response.arrayBuffer().catch(() => undefined);
    return true;
  }
}

const BOX_SESSION_GROUP_KEYS = [
  "kind", "multipart_group_id", "source_id", "destination_id", "file_id", "placeholder_created", "session_id",
  "upload_part_url", "list_parts_url", "commit_url", "abort_url", "status_url", "part_size", "expected_object_size",
  "trusted_sha1", "control_headers", "worker_credentials", "box_user_id"
] as const;
const BOX_SESSION_FIELDS = ["session_id", "list_parts_url", "commit_url", "abort_url", "status_url"] as const;
const PROTOCOL_OWNED_HEADER_NAMES = new Set(["content-range", "content-md5", "content-type", "digest"]);

/** Fails unless a group is exactly what BeamCore's `box_session` manifest schema accepts. */
export function assertBoxSessionGroup(group: BoxSessionGroupManifest): void {
  const problems: string[] = [];
  const keys = Object.keys(group);
  if (keys.length !== BOX_SESSION_GROUP_KEYS.length || !BOX_SESSION_GROUP_KEYS.every((key) => keys.includes(key))) {
    problems.push("fields");
  }
  if (group.kind !== "box_session") problems.push("kind");
  for (const key of ["multipart_group_id", "source_id", "destination_id", "file_id", "box_user_id"] as const) {
    if (typeof group[key] !== "string" || !group[key]) problems.push(key);
  }
  if (typeof group.placeholder_created !== "boolean") problems.push("placeholder_created");
  if (!isHttpsUrl(group.upload_part_url)) problems.push("upload_part_url");
  const present = BOX_SESSION_FIELDS.filter((field) => group[field] !== null);
  if (present.length !== 0 && present.length !== BOX_SESSION_FIELDS.length) problems.push("session fields");
  if (group.session_id !== null && (typeof group.session_id !== "string" || !group.session_id)) problems.push("session_id");
  for (const field of ["list_parts_url", "commit_url", "abort_url", "status_url"] as const) {
    if (group[field] !== null && !isHttpsUrl(group[field])) problems.push(field);
  }
  if (!Number.isSafeInteger(group.part_size) || group.part_size <= 0) problems.push("part_size");
  if (!Number.isSafeInteger(group.expected_object_size) || group.expected_object_size < 1) problems.push("expected_object_size");
  if (group.trusted_sha1 !== null && !/^[0-9a-f]{40}$/i.test(String(group.trusted_sha1))) problems.push("trusted_sha1");
  if (!hasAuthorization(group.control_headers)) problems.push("control_headers");
  const credentials = group.worker_credentials;
  if (!Array.isArray(credentials) || credentials.length < 1 || credentials.length > BOX_WORKER_CREDENTIAL_MAX_COUNT) {
    problems.push("worker_credentials");
  } else {
    credentials.forEach((credential, index) => {
      if (
        Object.keys(credential).length !== 3
        || typeof credential.credential_id !== "string" || !credential.credential_id || credential.credential_id.length > 256
        || !hasAuthorization(credential.headers)
        || Object.keys(credential.headers).some((name) => PROTOCOL_OWNED_HEADER_NAMES.has(name.toLowerCase()))
        || !isIsoTimestamp(credential.expires_at)
      ) {
        problems.push(`worker_credentials[${index}]`);
      }
    });
    if (new Set(credentials.map((credential) => credential.credential_id)).size !== credentials.length) {
      problems.push("worker_credentials ids");
    }
  }
  if (problems.length) {
    throw new Error(`box_session group ${group.multipart_group_id} is invalid: ${problems.join(", ")}`);
  }
}

function hasAuthorization(headers: unknown): boolean {
  if (!headers || typeof headers !== "object" || Array.isArray(headers)) return false;
  const entries = Object.entries(headers as Record<string, unknown>);
  return entries.every(([, value]) => typeof value === "string" && value.length <= 8192 && !/[\r\n]/.test(value))
    && entries.some(([name]) => name.toLowerCase() === "authorization");
}

function isHttpsUrl(value: unknown): boolean {
  if (typeof value !== "string") return false;
  try {
    return new URL(value).protocol === "https:";
  } catch {
    return false;
  }
}

function isIsoTimestamp(value: unknown): boolean {
  return typeof value === "string"
    && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/.test(value)
    && Number.isFinite(Date.parse(value));
}

function bearer(token: BoxMintedToken): Record<string, string> {
  if (!token.token) throw new Error(`Box token ${token.fingerprint.slice(0, 12)} is no longer live`);
  return { Authorization: `Bearer ${token.token}` };
}

function workerCredential(token: BoxMintedToken): BoxWorkerCredential {
  return { credential_id: token.credentialId, headers: bearer(token), expires_at: new Date(token.expiresAtMs).toISOString() };
}

/** The content identity of one file version; null where Box omits it. */
interface BoxVersionContent {
  sha1: string | null;
  size: number | null;
}

function versionContent(entry: Record<string, unknown>): BoxVersionContent {
  return {
    sha1: typeof entry.sha1 === "string" ? entry.sha1.toLowerCase() : null,
    size: typeof entry.size === "number" ? entry.size : null
  };
}

function unverified(
  versionId: string | null,
  sha1: string | null,
  unexpected: string[],
  reason: string
): DestinationSessionFinalization {
  return { verified: false, current_version_id: versionId, current_sha1: sha1, unexpected_versions: unexpected, reason };
}

/** Runs every task to completion, then fails with the first failure, so nothing is left half-done. */
async function settleAll<T>(tasks: Array<Promise<T>>): Promise<T[]> {
  const settled = await Promise.allSettled(tasks);
  const failure = settled.find((outcome): outcome is PromiseRejectedResult => outcome.status === "rejected");
  if (failure) throw failure.reason;
  return settled.map((outcome) => (outcome as PromiseFulfilledResult<T>).value);
}

/** At most `concurrency` tasks at a time; a finishing task hands its slot to the next in line. */
function concurrencyLimit(concurrency: number): <T>(task: () => Promise<T>) => Promise<T> {
  let active = 0;
  const waiting: Array<() => void> = [];
  return async <T>(task: () => Promise<T>): Promise<T> => {
    if (active < concurrency) active += 1;
    else await new Promise<void>((resolve) => waiting.push(resolve));
    try {
      return await task();
    } finally {
      const next = waiting.shift();
      if (next) next();
      else active -= 1;
    }
  };
}
