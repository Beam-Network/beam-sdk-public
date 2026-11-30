/**
 * The customer key provider of beam-sframe-v1 (docs/media-delivery.md 7.3, 7.6): the backend
 * issues `beam-media-keys/v1` documents to the SDKs of an `e2ee` session with
 * `key_provider: "customer"`.
 *
 * - Base keys derive from one 32-byte master secret per session (or per project):
 *   `HKDF-SHA256(salt = "beam-sframe-v1 customer key", ikm = master, info = session_id || 0x00 ||
 *   uint64be(epoch), L = 16)`.
 * - Every document gets the next value `c` of a per-session counter, `sender_index = c >> 16`,
 *   `sender_slot = c & 0xffff`, so no two encryptors of a session share a KID (RFC 9605 9.1).
 *   The counter must be atomic and durable across backend instances: pass a store backed by
 *   your database (`UPDATE … SET counter = counter + 1 RETURNING counter`, Redis `INCR`, …).
 * - The epoch is the backend's: bump it when membership must change (kick, leave) so removed
 *   users lose the new keys; SDKs re-fetch after every `participant_left` and at
 *   `refresh_after_ms`.
 * - Restarts: a counter that loses its state hands out pairs already used. Whenever the counter
 *   store is lost or reset (a restart with the in-memory stores, a restored backup), move every
 *   session to a new epoch before issuing documents again: a new epoch gives new KIDs.
 */

import { hex } from "../contracts/encoding.js";
import { SFRAME_CIPHER_SUITE, deriveCustomerBaseKey } from "../contracts/sframe.js";
import {
  DEFAULT_TOKEN_AUDIENCE,
  TokenError,
  TokenVerifier,
  type TokenClaims,
  type TokenDenyList,
  type TokenKey,
} from "../contracts/token.js";
import { KEYS_SCHEMA, mediaKeysSchema, type MediaKeys } from "../contracts/wire.js";
import { MediaKeyError } from "./errors.js";
import { ed25519SeedFrom } from "./signer.js";

export type { MediaKeys };

/** Highest counter value: 16 bits of sender index and 16 bits of sender slot. */
export const MEDIA_KEY_COUNTER_MAX = 0xffff_ffff;

/** An atomic per-session counter: each call returns the next value, starting at 0. */
export interface SenderCounterStore {
  next(sessionId: string): Promise<number>;
}

/** The current key epoch of a session, as the backend decides it. */
export interface EpochStore {
  current(sessionId: string): Promise<number>;
}

/**
 * In-process counters: one backend process only (tests, demos), lost on restart. The issuer
 * takes them only with `unsafeInMemory: true`.
 */
export function memorySenderCounterStore(): SenderCounterStore {
  const counters = new Map<string, number>();
  return {
    async next(sessionId) {
      const value = counters.get(sessionId) ?? 0;
      counters.set(sessionId, value + 1);
      return value;
    },
  };
}

/** In-process epochs with a `bump` for membership changes (single backend process). */
export function memoryEpochStore(initial = 1): EpochStore & { bump(sessionId: string): Promise<number> } {
  const epochs = new Map<string, number>();
  return {
    async current(sessionId) {
      return epochs.get(sessionId) ?? initial;
    },
    async bump(sessionId) {
      const next = (epochs.get(sessionId) ?? initial) + 1;
      epochs.set(sessionId, next);
      return next;
    },
  };
}

export type MasterSecretSource = Uint8Array | string | ((sessionId: string) => Uint8Array | Promise<Uint8Array>);

export interface MediaKeyIssuerOptions {
  /** 32 bytes (or 64 hex / base64url characters), or a lookup per session. Keep it secret. */
  masterSecret: MasterSecretSource;
  epochs: EpochStore | ((sessionId: string) => number | Promise<number>);
  /**
   * Required: an atomic counter shared by every backend instance and kept across restarts.
   * Omit it only with `unsafeInMemory: true` (one process, demos and tests).
   */
  counters?: SenderCounterStore;
  /** Allows an in-process counter; after a restart every session must move to a new epoch. */
  unsafeInMemory?: boolean;
  /** Earlier epochs kept in each document so receivers can still decrypt in-flight frames (0–3, default 1). */
  previousEpochs?: number;
  /** When SDKs fetch again (1,000–3,600,000 ms, default 30,000). */
  refreshAfterMs?: number;
}

function secretBytes(value: Uint8Array | string): Uint8Array {
  try {
    return ed25519SeedFrom(value);
  } catch {
    throw new MediaKeyError("master_secret", "the master secret is 32 bytes (bytes, 64 hex or base64url characters)");
  }
}

/** Issues `beam-media-keys/v1` documents for the customer key provider. */
export class MediaKeyIssuer {
  readonly #master: (sessionId: string) => Promise<Uint8Array>;
  readonly #epoch: (sessionId: string) => Promise<number>;
  readonly #counters: SenderCounterStore;
  readonly #previous: number;
  readonly #refresh: number;

  constructor(options: MediaKeyIssuerOptions) {
    const master = options.masterSecret;
    if (typeof master === "function") {
      this.#master = async (sessionId) => secretBytes(await master(sessionId));
    } else {
      const bytes = secretBytes(master);
      this.#master = async () => bytes;
    }
    const epochs = options.epochs;
    this.#epoch = typeof epochs === "function" ? async (id) => epochs(id) : (id) => epochs.current(id);
    if (!options.counters && !options.unsafeInMemory) {
      throw new MediaKeyError(
        "invalid_document",
        "a shared, durable counters store is required (or unsafeInMemory: true for one process)",
      );
    }
    this.#counters = options.counters ?? memorySenderCounterStore();
    this.#previous = options.previousEpochs ?? 1;
    this.#refresh = options.refreshAfterMs ?? 30_000;
    if (!Number.isInteger(this.#previous) || this.#previous < 0 || this.#previous > 3) {
      throw new MediaKeyError("epoch", "previousEpochs is 0–3");
    }
    if (!Number.isInteger(this.#refresh) || this.#refresh < 1_000 || this.#refresh > 3_600_000) {
      throw new MediaKeyError("invalid_document", "refreshAfterMs is 1,000–3,600,000");
    }
  }

  /** The base key of one epoch (16 bytes). */
  async baseKey(sessionId: string, epoch: number): Promise<Uint8Array> {
    return deriveCustomerBaseKey(await this.#master(sessionId), sessionId, epoch);
  }

  /** A new document with a fresh, unique `(sender_index, sender_slot)` pair. */
  async issue(sessionId: string): Promise<MediaKeys> {
    const epoch = await this.#epoch(sessionId);
    if (!Number.isSafeInteger(epoch) || epoch < 0) throw new MediaKeyError("epoch", `invalid epoch ${epoch}`);
    const counter = await this.#counters.next(sessionId);
    if (!Number.isSafeInteger(counter) || counter < 0 || counter > MEDIA_KEY_COUNTER_MAX) {
      throw new MediaKeyError("counter_exhausted", `the sender counter of ${sessionId} is outside 0–2^32-1`);
    }
    const master = await this.#master(sessionId);
    const keys = [];
    for (let value = epoch; value >= 0 && value >= epoch - this.#previous; value--) {
      keys.push({ epoch: value, base_key: hex(await deriveCustomerBaseKey(master, sessionId, value)) });
    }
    const document = {
      schema_version: KEYS_SCHEMA,
      session_id: sessionId,
      cipher_suite: SFRAME_CIPHER_SUITE,
      sender_index: Math.floor(counter / 0x10000),
      sender_slot: counter % 0x10000,
      current_epoch: epoch,
      keys,
      refresh_after_ms: this.#refresh,
    };
    const parsed = mediaKeysSchema.safeParse(document);
    if (!parsed.success) throw new MediaKeyError("invalid_document", parsed.error.message);
    return parsed.data;
  }
}

export interface MediaKeyEndpointOptions {
  issuer: MediaKeyIssuer;
  /** The project id the tokens carry. */
  projectId: string;
  /** The project's public keys (`{kid, public_key}`), as registered with the Media API. */
  keys: TokenKey[];
  /** The project's token audience (default `beam-media`). */
  audience?: string;
  /** Tokens your backend revoked (optional). */
  deny?: () => TokenDenyList | Promise<TokenDenyList>;
  /** A last check of the caller (for example: not kicked from your app). Return false to refuse. */
  authorize?: (claims: TokenClaims) => boolean | Promise<boolean>;
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

/**
 * The key URL of the customer provider as a `Request → Response` handler: `POST` with
 * `Authorization: Bearer <media token>` and `{"session_id": "…", "known_epoch": n | null}`;
 * the token must be valid for that session. Answers the key document (200) or a media error body.
 */
export function createMediaKeyEndpoint(options: MediaKeyEndpointOptions): (request: Request) => Promise<Response> {
  const audience = options.audience ?? DEFAULT_TOKEN_AUDIENCE;
  return async (request) => {
    if (request.method !== "POST") return json(405, { error: "invalid_request", detail: "POST only" });
    const auth = request.headers.get("authorization") ?? "";
    const match = /^Bearer\s+(\S+)$/i.exec(auth);
    if (!match?.[1]) return json(401, { error: "token_malformed", detail: "a Bearer media token is required" });
    let body: unknown;
    try {
      body = await request.json();
    } catch {
      return json(400, { error: "invalid_request", detail: "the body is not JSON" });
    }
    const record = body && typeof body === "object" ? (body as Record<string, unknown>) : {};
    const sessionId = record.session_id;
    const known = record.known_epoch;
    if (typeof sessionId !== "string" || (known !== null && known !== undefined && !Number.isInteger(known))) {
      return json(400, { error: "invalid_request", detail: "{session_id, known_epoch} expected" });
    }
    const deny = options.deny ? await options.deny() : { nonces: [], identities: [] };
    const verifier = new TokenVerifier({
      audience,
      project: options.projectId,
      session: sessionId,
      keys: options.keys,
      deny,
    });
    let claims: TokenClaims;
    try {
      claims = await verifier.verify(match[1], Math.floor(Date.now() / 1000));
    } catch (error) {
      if (error instanceof TokenError)
        return json(error.code === "token_role_forbidden" ? 403 : 401, { error: error.code, detail: null });
      throw error;
    }
    if (options.authorize && !(await options.authorize(claims))) return json(403, { error: "forbidden", detail: null });
    return json(200, await options.issuer.issue(sessionId));
  };
}
