/**
 * beam-media-token/v1 minting for customer backends (docs/media-delivery.md section 5).
 *
 * The backend registers the public key of an Ed25519 key pair with its Media API project
 * (`POST /v1/media/projects/{id}/keys`) and signs a short-lived token for each user. Workers
 * verify tokens offline against the keys Core pushes with every topology revision.
 */

import { createPrivateKey, randomBytes, type KeyObject } from "node:crypto";

import { b64url, decodeB64url, fromHex } from "../contracts/encoding.js";
import {
  DEFAULT_TOKEN_AUDIENCE,
  TOKEN_MAX_LIFETIME_SECONDS,
  mintToken,
  type BroadRegion,
  type TokenClaims,
  type TokenRole,
  type TrackSource,
} from "../contracts/token.js";
import { ed25519PublicKey, importEd25519Seed } from "../contracts/webcrypto.js";

/** Default token lifetime: tokens are checked when a connection starts, so minutes suffice. */
export const DEFAULT_MEDIA_TOKEN_TTL_SECONDS = 600;

/**
 * An Ed25519 signing key: the 32-byte seed (bytes, 64 hex characters or unpadded base64url),
 * a PKCS #8 PEM text, or a Node `KeyObject`.
 */
export type MediaSigningKeyInput = Uint8Array | string | KeyObject;

export interface MediaTokenSignerOptions {
  /** The Media API project id (`mprj_…`), the token's `project` claim. */
  projectId: string;
  /** The `kid` the public key was registered under. */
  keyId: string;
  privateKey: MediaSigningKeyInput;
  /** The project's `token_audience` (default `beam-media`). */
  audience?: string;
  /** Lifetime of tokens minted without `ttlSeconds` (default 600 s, at most 86,400 s). */
  defaultTtlSeconds?: number;
  /** Clock in unix milliseconds (tests, simulated time). */
  now?: () => number;
}

export interface MintMediaTokenOptions {
  /** The media session id (`msn_…`), or a recording id (`mrec_…`) for VOD playback. */
  session: string;
  role: TokenRole;
  /** The customer's user id (printable ASCII, 1–128). `node:`, `audit:` and `member:` are reserved. */
  identity: string;
  name?: string;
  /** Sources the token may publish (absent: all); never with `subscribe`. */
  tracks?: TrackSource[];
  region?: BroadRegion;
  /** Application data echoed in participant events (≤ 512 UTF-8 bytes). */
  meta?: string;
  ttlSeconds?: number;
  /** Not before, unix seconds (default: issued at). */
  notBefore?: number;
  /** The revocation handle; default 16 random bytes in base64url. */
  nonce?: string;
}

export interface MintedMediaToken {
  token: string;
  claims: TokenClaims;
  expiresAt: Date;
}

export interface GeneratedMediaSigningKey {
  /** The 32-byte seed in unpadded base64url: keep it in your secret store. */
  seed: string;
  /** The public key in unpadded base64url, for `POST /v1/media/projects/{id}/keys`. */
  publicKey: string;
}

/** Reads a 32-byte Ed25519 seed from any accepted key form. */
export function ed25519SeedFrom(input: MediaSigningKeyInput): Uint8Array {
  if (input instanceof Uint8Array) {
    if (input.length !== 32) throw new Error("media signer: an Ed25519 seed is 32 bytes");
    return input;
  }
  if (typeof input === "string") {
    const text = input.trim();
    if (text.startsWith("-----BEGIN")) return ed25519SeedFrom(createPrivateKey(text));
    if (/^[0-9a-fA-F]{64}$/.test(text)) return fromHex(text.toLowerCase());
    const decoded = decodeB64url(text);
    if (decoded && decoded.length === 32) return decoded;
    throw new Error("media signer: the key is neither a PEM, 64 hex characters nor a base64url seed");
  }
  if (input.type !== "private" || input.asymmetricKeyType !== "ed25519") {
    throw new Error("media signer: the KeyObject must be an Ed25519 private key");
  }
  const jwk = input.export({ format: "jwk" });
  const seed = typeof jwk.d === "string" ? decodeB64url(jwk.d) : null;
  if (!seed || seed.length !== 32) throw new Error("media signer: cannot read the Ed25519 private key");
  return seed;
}

/** Draws a token nonce: 16 random bytes, unpadded base64url (22 characters). */
export function randomTokenNonce(): string {
  return b64url(randomBytes(16));
}

/** Generates a project signing key pair. */
export async function generateMediaSigningKey(): Promise<GeneratedMediaSigningKey> {
  const seed = new Uint8Array(randomBytes(32));
  const key = await importEd25519Seed(seed);
  return { seed: b64url(seed), publicKey: b64url(await ed25519PublicKey(key)) };
}

/** The base64url public key of a signing key, as registered with the Media API. */
export async function mediaPublicKeyOf(privateKey: MediaSigningKeyInput): Promise<string> {
  return b64url(await ed25519PublicKey(await importEd25519Seed(ed25519SeedFrom(privateKey))));
}

/**
 * Mints `beam-media-token/v1` tokens with one project key. The same claims and key give the
 * same token bytes in every Beam SDK (canonical claim order, spec 5.3).
 */
export class MediaTokenSigner {
  readonly projectId: string;
  readonly keyId: string;
  readonly audience: string;
  /** The public key in unpadded base64url. */
  readonly publicKey: string;
  readonly #key: CryptoKey;
  readonly #defaultTtl: number;
  readonly #now: () => number;

  private constructor(options: MediaTokenSignerOptions, key: CryptoKey, publicKey: string) {
    this.projectId = options.projectId;
    this.keyId = options.keyId;
    this.audience = options.audience ?? DEFAULT_TOKEN_AUDIENCE;
    this.publicKey = publicKey;
    this.#key = key;
    this.#defaultTtl = options.defaultTtlSeconds ?? DEFAULT_MEDIA_TOKEN_TTL_SECONDS;
    this.#now = options.now ?? Date.now;
    if (!Number.isInteger(this.#defaultTtl) || this.#defaultTtl < 1 || this.#defaultTtl > TOKEN_MAX_LIFETIME_SECONDS) {
      throw new Error(`media signer: defaultTtlSeconds must be 1–${TOKEN_MAX_LIFETIME_SECONDS}`);
    }
  }

  static async create(options: MediaTokenSignerOptions): Promise<MediaTokenSigner> {
    const key = await importEd25519Seed(ed25519SeedFrom(options.privateKey));
    return new MediaTokenSigner(options, key, b64url(await ed25519PublicKey(key)));
  }

  /** The claims a mint of `options` would sign now (validated when minted). */
  claims(options: MintMediaTokenOptions): TokenClaims {
    const iat = Math.floor(this.#now() / 1000);
    const ttl = options.ttlSeconds ?? this.#defaultTtl;
    const claims: TokenClaims = {
      aud: this.audience,
      kid: this.keyId,
      project: this.projectId,
      session: options.session,
      role: options.role,
      identity: options.identity,
      iat,
      exp: iat + ttl,
      nonce: options.nonce ?? randomTokenNonce(),
    };
    if (options.name !== undefined) claims.name = options.name;
    if (options.tracks !== undefined) claims.tracks = options.tracks;
    if (options.region !== undefined) claims.region = options.region;
    if (options.meta !== undefined) claims.meta = options.meta;
    if (options.notBefore !== undefined) claims.nbf = options.notBefore;
    return claims;
  }

  /** Mints a token; throws `TokenError` (`token_claims_invalid`) when a claim breaks spec 5.2. */
  async mint(options: MintMediaTokenOptions): Promise<MintedMediaToken> {
    const claims = this.claims(options);
    const token = await mintToken(claims, this.#key);
    return { token, claims, expiresAt: new Date(claims.exp * 1000) };
  }

  /** Mints a token from complete claims (`kid` must be this signer's). */
  async mintClaims(claims: TokenClaims): Promise<string> {
    if (claims.kid !== this.keyId) throw new Error("media signer: claims name another kid");
    return mintToken(claims, this.#key);
  }
}
