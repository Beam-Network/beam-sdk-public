/**
 * The customer-backend side the browser examples need, in plain Node (20+), no
 * dependencies:
 *
 * - minting `beam-media-token/v1` tokens with the project's Ed25519 key
 *   (docs/media-delivery.md section 5.3: canonical claim order, compact JSON);
 * - serving `beam-media-keys/v1` documents for E2EE sessions whose
 *   `key_provider` is `customer` (section 7.6): base keys derived from one
 *   master secret, a per-session counter for the sender pair, an epoch bumped
 *   when membership must change.
 *
 * A real backend does the same behind its own login. The server SDKs
 * (`@beam-network/web-sdk-server`, Go, Python) ship these helpers.
 */

import {
  createHmac,
  createPrivateKey,
  createPublicKey,
  hkdfSync,
  randomBytes,
  sign,
  timingSafeEqual,
  verify,
} from "node:crypto";

const PKCS8_ED25519_PREFIX = Buffer.from("302e020100300506032b657004220420", "hex");
const SPKI_ED25519_PREFIX = Buffer.from("302a300506032b6570032100", "hex");
const CLAIM_ORDER = [
  "aud",
  "kid",
  "project",
  "session",
  "role",
  "identity",
  "name",
  "tracks",
  "region",
  "meta",
  "iat",
  "nbf",
  "exp",
  "nonce",
];

export function b64url(bytes) {
  return Buffer.from(bytes).toString("base64url");
}

export function fromB64url(text) {
  return Buffer.from(text, "base64url");
}

/** An Ed25519 signer from a 32-byte seed. */
export function signingKey(seed) {
  if (seed.length !== 32) throw new Error("An Ed25519 seed is 32 bytes.");
  const privateKey = createPrivateKey({
    key: Buffer.concat([PKCS8_ED25519_PREFIX, seed]),
    format: "der",
    type: "pkcs8",
  });
  const publicKey = createPublicKey(privateKey);
  const raw = publicKey.export({ format: "der", type: "spki" }).subarray(SPKI_ED25519_PREFIX.length);
  return { privateKey, publicKey, publicKeyB64url: b64url(raw) };
}

/** Mints a token: claims in canonical order, compact JSON, `bmt1.<payload>.<signature>`. */
export function mintToken(claims, privateKey) {
  const ordered = {};
  for (const name of CLAIM_ORDER) if (claims[name] !== undefined) ordered[name] = claims[name];
  const payload = b64url(Buffer.from(JSON.stringify(ordered), "utf8"));
  const signingInput = `bmt1.${payload}`;
  return `${signingInput}.${b64url(sign(null, Buffer.from(signingInput, "ascii"), privateKey))}`;
}

/** Checks a token this backend minted (signature and expiry); returns its claims or null. */
export function readOwnToken(token, publicKey, nowSeconds = Math.floor(Date.now() / 1000)) {
  const parts = typeof token === "string" ? token.split(".") : [];
  if (parts.length !== 3 || parts[0] !== "bmt1") return null;
  const signature = fromB64url(parts[2]);
  if (signature.length !== 64 || !verify(null, Buffer.from(`bmt1.${parts[1]}`, "ascii"), publicKey, signature))
    return null;
  const claims = JSON.parse(fromB64url(parts[1]).toString("utf8"));
  if (typeof claims.exp !== "number" || nowSeconds - 60 >= claims.exp) return null;
  return claims;
}

/** base_key(epoch) = HKDF-SHA256(salt "beam-sframe-v1 customer key", master, session || 0x00 || uint64be(epoch), 16). */
export function customerBaseKey(masterSecret, sessionId, epoch) {
  const info = Buffer.alloc(Buffer.byteLength(sessionId) + 9);
  info.write(sessionId, 0, "utf8");
  info.writeUInt8(0, Buffer.byteLength(sessionId));
  info.writeBigUInt64BE(BigInt(epoch), Buffer.byteLength(sessionId) + 1);
  return Buffer.from(hkdfSync("sha256", masterSecret, Buffer.from("beam-sframe-v1 customer key"), info, 16));
}

/**
 * Key documents per session. One counter value per document fetch that starts
 * an encryptor gives the sender pair (`sender_index = c >> 16`,
 * `sender_slot = c & 0xffff`), unique in the session (section 7.3). This
 * example keeps the counters in memory; keep them in your database.
 */
export class CustomerKeys {
  #master;
  #sessions = new Map();

  constructor(masterSecret = randomBytes(32)) {
    this.#master = masterSecret;
  }

  #session(sessionId) {
    let state = this.#sessions.get(sessionId);
    if (!state) {
      // pairs: token nonce -> counter value, so a refresh returns the requester's own pair.
      state = { epoch: 1, counter: 0, pairs: new Map(), removed: new Set() };
      this.#sessions.set(sessionId, state);
    }
    return state;
  }

  /** Whether an identity was removed from the session (it gets no keys and no new token). */
  removed(sessionId, identity) {
    return this.#session(sessionId).removed.has(identity);
  }

  /**
   * The document for the holder of a token (`nonce`, `identity`), or null when
   * the identity was removed since the last rotation. A token seen before gets
   * its own sender pair back; a new token gets the next counter value.
   */
  document(sessionId, requester) {
    const state = this.#session(sessionId);
    if (state.removed.has(requester.identity)) return null;
    let counter = state.pairs.get(requester.nonce);
    if (counter === undefined) {
      counter = state.counter++;
      state.pairs.set(requester.nonce, counter);
    }
    const epochs = [state.epoch, state.epoch - 1].filter((epoch) => epoch >= 0);
    return {
      schema_version: "beam-media-keys/v1",
      session_id: sessionId,
      cipher_suite: 4,
      sender_index: counter >> 16,
      sender_slot: counter & 0xffff,
      current_epoch: state.epoch,
      keys: epochs.map((epoch) => ({
        epoch,
        base_key: customerBaseKey(this.#master, sessionId, epoch).toString("hex"),
      })),
      refresh_after_ms: 30_000,
    };
  }

  /** Moves the session to a new epoch (after a leave, the others must not decrypt with an old key). */
  rotate(sessionId) {
    const state = this.#session(sessionId);
    state.epoch += 1;
    return state.epoch;
  }

  /** Removes an identity (a kick): no more keys or tokens for it, and a new epoch for everyone else. */
  remove(sessionId, identity) {
    this.#session(sessionId).removed.add(identity);
    return this.rotate(sessionId);
  }
}

/**
 * Standard Webhooks (symmetric v1) verification of a Beam webhook
 * (docs/media-delivery.md section 9.6). Returns the parsed body or null.
 */
export function verifyWebhook(secret, headers, rawBody, nowSeconds = Math.floor(Date.now() / 1000)) {
  if (!secret?.startsWith("whsec_")) return null;
  const id = headers["webhook-id"];
  const timestamp = Number(headers["webhook-timestamp"]);
  const signatures = String(headers["webhook-signature"] ?? "").split(" ");
  if (typeof id !== "string" || !Number.isInteger(timestamp) || Math.abs(nowSeconds - timestamp) > 300) return null;
  const key = Buffer.from(secret.slice("whsec_".length), "base64");
  const expected = createHmac("sha256", key).update(`${id}.${timestamp}.`).update(rawBody).digest();
  const ok = signatures.some((entry) => {
    const [version, value] = entry.split(",");
    if (version !== "v1" || !value) return false;
    const given = Buffer.from(value, "base64");
    return given.length === expected.length && timingSafeEqual(given, expected);
  });
  return ok ? JSON.parse(rawBody.toString("utf8")) : null;
}
