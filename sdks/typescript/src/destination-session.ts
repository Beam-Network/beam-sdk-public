import type {
  CompactTransferPlanDescriptor,
  PreparedHttpSource,
  ProviderSourceConfig,
  TransferPrepareResponse
} from "./models.js";
import type { SourceRouteGrant } from "./provider-signing.js";

/**
 * Capability the SDK lists in `runtime.hello`. BeamCore sends destination-session requests,
 * and accepts a session manifest group, only from an SDK that negotiated it.
 */
export const DESTINATION_SESSION_CAPABILITY = "destination-session/v1";

export const DESTINATION_SESSION_OPERATIONS = [
  "renew_credentials",
  "revoke_credentials",
  "restart_session",
  "describe_group",
  "sign_source",
  "finalize",
  "abandon"
] as const;
export type DestinationSessionOperation = (typeof DESTINATION_SESSION_OPERATIONS)[number];

export const DESTINATION_SESSION_RESTART_REASONS = ["part_preempted", "box_session_lost", "content_digest_mismatch"] as const;
export type DestinationSessionRestartReason = (typeof DESTINATION_SESSION_RESTART_REASONS)[number];

export interface DestinationSessionCredential {
  credential_id: string;
  headers: Record<string, string>;
  expires_at: string;
}

export interface DestinationSessionRenewal {
  worker_credentials: DestinationSessionCredential[];
  control_headers: Record<string, string>;
  control_expires_at: string;
}

export interface DestinationSessionRevocation {
  revoked: string[];
  failed: string[];
}

/** What BeamCore committed, as Box reported it. */
export interface DestinationSessionCommitted {
  file_id: string;
  version_id: string;
  sha1: string;
  size: number;
}

export interface DestinationSessionFinalization {
  verified: boolean;
  current_version_id: string | null;
  current_sha1: string | null;
  unexpected_versions: string[];
  /** Set when `verified` is false. */
  reason?: string;
}

export interface DestinationSessionAbandonment {
  placeholder_deleted: boolean;
  revoked: string[];
}

/** A read of a whole source: one GET with `headers` (never `Range`), valid until `expires_at`. */
export interface DestinationSessionSourceGrant {
  source_id: string;
  url: string;
  headers: Record<string, string>;
  expires_at: string;
}

/**
 * Signs one GET of a planned source's whole content, pinned as the SDK pins every read of it
 * (`If-Match` with the planned ETag, the planned version), with a fresh expiry.
 */
export type DestinationSessionSourceSigner = (
  source: DestinationSessionPlanSource,
  plan: CompactTransferPlanDescriptor
) => Promise<SourceRouteGrant>;

export interface DestinationSessionPlanSource {
  prepared: PreparedHttpSource;
  config: ProviderSourceConfig;
}

export interface DestinationSessionPlan {
  /** The exact part size BeamCore must plan, sent as `provider_part_size`. */
  providerPartSize: number;
  /** Sources the provider wrote itself (empty files); they are left out of the transfer. */
  writtenSourceIds: string[];
}

/**
 * A destination BeamCore writes through provider upload sessions that the SDK opens and
 * controls. The SDK holds the user's credential and the app credentials; BeamCore holds only
 * the tokens the SDK mints for it, and asks the SDK over the destination-session control
 * channel for every operation that needs more.
 *
 * Hugging Face LFS destinations do not implement this: the Hub presigns their part URLs,
 * there is nothing to renew, revoke or restart, and the SDK, not BeamCore, commits them once
 * the transfer completes.
 */
export interface DestinationSessionProvider<Group> {
  readonly destinationId: string;
  /**
   * Before `transfer.prepare`: places every file and opens its upload session. Refuses a plan
   * the provider cannot run before writing anything.
   */
  plan(sources: DestinationSessionPlanSource[], signal?: AbortSignal): Promise<DestinationSessionPlan>;
  /** After `transfer.prepare`: fails unless BeamCore planned exactly what was negotiated. */
  assertPlan(prepared: TransferPrepareResponse): void;
  /** The route-stream manifest groups, each with credentials fresh enough to hand out. */
  manifestGroups(signal?: AbortSignal): Promise<Group[]>;
  /** Where one source's chunks go. A route carries no credential: offers take it from the group. */
  routeTarget(sourceId: string): { destUrl: string; groupId: string };
  hasGroup(groupId: string): boolean;
  /** Mints a fresh worker set, or one replacement per listed worker credential, and a control token. */
  renewCredentials(groupId: string, credentialIds?: string[]): Promise<DestinationSessionRenewal>;
  /** Revokes worker credentials, never the control token. */
  revokeCredentials(groupId: string, credentialIds: string[]): Promise<DestinationSessionRevocation>;
  /** Aborts the session, revokes its tokens and returns a replacement group. */
  restartSession(groupId: string, reason: DestinationSessionRestartReason): Promise<Group>;
  /**
   * The group's current entry for a BeamCore that lost it from memory: the same session, so the
   * parts already uploaded stay, with freshly minted credentials. Every credential minted for the
   * group before is revoked first. Never aborts the session.
   */
  describeGroup(groupId: string): Promise<Group>;
  /**
   * A fresh grant for one GET of the group's whole source, the only grant BeamCore's source digest
   * pass reads with: it asks when the pass starts and again when that grant is about to expire. It
   * never carries `Range`, and keeps the pin the SDK puts on every read of the source.
   */
  signSource(groupId: string, sourceId: string): Promise<DestinationSessionSourceGrant>;
  /** Checks the committed version with the user's authority, then revokes every token of the group. */
  finalize(groupId: string, committed: DestinationSessionCommitted): Promise<DestinationSessionFinalization>;
  /** Deletes the placeholder the SDK created and revokes every token of the group. */
  abandon(groupId: string, reason: string): Promise<DestinationSessionAbandonment>;
  /** Abandons every group not yet finalized: the SDK's own cleanup when a transfer fails. */
  abandonAll(reason: string): Promise<void>;
  /** Revokes every minted token still live. Safe to call more than once. */
  close(): Promise<void>;
}

/** A destination-session failure. `code` is what the control channel reports to BeamCore. */
export class DestinationSessionError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(`${code}: ${message}`);
    this.name = "DestinationSessionError";
    this.code = code;
  }
}

export interface DestinationSessionRequest {
  multipart_group_id: string;
  operation: DestinationSessionOperation;
  args: Record<string, unknown>;
}

/** Validates one control-channel request's arguments and runs it against the provider. */
export async function runDestinationSessionOperation<Group>(
  provider: DestinationSessionProvider<Group>,
  request: DestinationSessionRequest
): Promise<unknown> {
  const { multipart_group_id: groupId, operation, args } = request;
  if (!provider.hasGroup(groupId)) {
    throw new DestinationSessionError("destination_session_unknown_group", `no session group ${groupId}`);
  }
  switch (operation) {
    case "renew_credentials":
      return provider.renewCredentials(
        groupId,
        args.credential_ids === undefined ? undefined : credentialIds(args.credential_ids, true)
      );
    case "revoke_credentials":
      return provider.revokeCredentials(groupId, credentialIds(args.credential_ids, false));
    case "restart_session": {
      const reason = args.reason;
      if (!DESTINATION_SESSION_RESTART_REASONS.includes(reason as DestinationSessionRestartReason)) {
        throw invalidArgs(`restart_session reason must be one of ${DESTINATION_SESSION_RESTART_REASONS.join(", ")}`);
      }
      return provider.restartSession(groupId, reason as DestinationSessionRestartReason);
    }
    case "describe_group":
      return provider.describeGroup(groupId);
    case "sign_source": {
      const sourceId = args.source_id;
      if (typeof sourceId !== "string" || !sourceId || sourceId.length > 256) throw invalidArgs("sign_source requires a source_id");
      return provider.signSource(groupId, sourceId);
    }
    case "finalize":
      return provider.finalize(groupId, committed(args.committed));
    case "abandon": {
      if (typeof args.reason !== "string" || !args.reason) throw invalidArgs("abandon requires a reason");
      return provider.abandon(groupId, args.reason);
    }
  }
}

function credentialIds(value: unknown, nonEmpty: boolean): string[] {
  if (
    !Array.isArray(value)
    || (nonEmpty && value.length === 0)
    || value.length > 256
    || value.some((id) => typeof id !== "string" || !id || id.length > 256)
  ) {
    throw invalidArgs("credential_ids must be a list of credential IDs");
  }
  return [...new Set(value as string[])];
}

function committed(value: unknown): DestinationSessionCommitted {
  const record = value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  if (
    !record
    || typeof record.file_id !== "string" || !record.file_id
    || typeof record.version_id !== "string" || !record.version_id
    || typeof record.sha1 !== "string" || !/^[0-9a-f]{40}$/i.test(record.sha1)
    || !Number.isSafeInteger(record.size) || (record.size as number) < 0
  ) {
    throw invalidArgs("finalize requires committed {file_id, version_id, sha1, size}");
  }
  return {
    file_id: record.file_id,
    version_id: record.version_id,
    sha1: record.sha1.toLowerCase(),
    size: record.size as number
  };
}

function invalidArgs(message: string): DestinationSessionError {
  return new DestinationSessionError("destination_session_invalid_request", message);
}
