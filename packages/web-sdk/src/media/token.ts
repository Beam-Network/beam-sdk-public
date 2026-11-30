/**
 * Media tokens on the client side.
 *
 * The SDK never mints or verifies `beam-media-token/v1` tokens: the customer
 * backend signs them and Workers verify them. The SDK only reads the claims it
 * needs (identity, role, session, expiry) to decide when to ask for a fresh one
 * and to refuse an obviously wrong token before a network round trip.
 */

import { TokenError, parseTokenUnverified, roleIncludes } from "./contracts/token.js";
import type { TokenClaims, TokenRole } from "./contracts/token.js";
import { BeamMediaError } from "./errors.js";

/** Why the SDK asks for a token. Lets a backend log or rate-limit by cause. */
export type TokenRequestReason = "join" | "refresh" | "reconnect" | "promote";

/**
 * A media token (`bmt1.…`), or a function returning one.
 *
 * Pass a function whenever the session may outlive a token: the SDK calls it
 * again before re-joining the directory (reconnect, migration) once the current
 * token is close to its expiry.
 */
export type TokenSource =
  string | ((request: { reason: TokenRequestReason; signal?: AbortSignal }) => string | Promise<string>);

export interface CurrentToken {
  readonly token: string;
  readonly claims: TokenClaims;
}

/** Seconds a token must still be valid for the SDK to reuse it on a new request. */
const MIN_VALIDITY_S = 20;
/** Verifiers accept tokens up to 60 s after `exp` (clock skew, section 5.4). */
const CLOCK_SKEW_S = 60;

export function readToken(token: string): CurrentToken {
  if (typeof token !== "string" || !token.startsWith("bmt")) {
    throw new BeamMediaError("token_malformed", "A media token starts with `bmt1.`; this value is not one.");
  }
  try {
    return { token, claims: parseTokenUnverified(token) };
  } catch (error) {
    const code = error instanceof TokenError ? error.code : "token_malformed";
    throw new BeamMediaError(code, `The media token is not usable: ${code}.`, { cause: error });
  }
}

export class MediaTokenSource {
  #source: TokenSource;
  #current: CurrentToken | undefined;
  #pending: Promise<CurrentToken> | undefined;
  readonly #now: () => number;

  constructor(source: TokenSource, now: () => number = () => Date.now()) {
    this.#source = source;
    this.#now = now;
    if (typeof source === "string") this.#current = readToken(source);
  }

  /** The token last handed out, without fetching. */
  get current(): CurrentToken | undefined {
    return this.#current;
  }

  /** The token or function this source reads from. */
  get source(): TokenSource {
    return this.#source;
  }

  /** Whether the source can produce fresh tokens. */
  get refreshable(): boolean {
    return typeof this.#source === "function";
  }

  /**
   * Replaces the source (stage promotion). `initial` is a token already read
   * from it, so a function source is not called twice.
   */
  replace(source: TokenSource, initial?: CurrentToken): void {
    this.#source = source;
    this.#pending = undefined;
    this.#current = initial ?? (typeof source === "string" ? readToken(source) : undefined);
  }

  /** Whether the current token is still accepted by verifiers. */
  usable(): boolean {
    const current = this.#current;
    return current !== undefined && this.#now() / 1000 - CLOCK_SKEW_S < current.claims.exp;
  }

  /**
   * A token valid for at least a few more seconds. Calls the source function
   * when the current token is missing or about to expire; with a fixed string,
   * returns it until verifiers would refuse it and then throws `token_expired`.
   */
  async get(reason: TokenRequestReason = "refresh", signal?: AbortSignal, force = false): Promise<CurrentToken> {
    const nowS = this.#now() / 1000;
    const current = this.#current;
    if (!force && current && current.claims.exp - nowS > MIN_VALIDITY_S) return current;

    const source = this.#source;
    if (typeof source === "string") {
      if (current && nowS - CLOCK_SKEW_S < current.claims.exp) return current;
      throw new BeamMediaError(
        "token_expired",
        "The media token expired. Pass a function as the token so the SDK can ask your backend for a new one.",
      );
    }
    if (!this.#pending) {
      this.#pending = (async () => {
        try {
          const value = await source({ reason, ...(signal ? { signal } : {}) });
          const next = readToken(value);
          this.#current = next;
          return next;
        } finally {
          this.#pending = undefined;
        }
      })();
    }
    return this.#pending;
  }

  /** Throws `token_role_forbidden` unless the current token's role includes `role`. */
  requireRole(role: TokenRole): void {
    const current = this.#current;
    if (!current || !roleIncludes(current.claims.role, role)) {
      throw new BeamMediaError(
        "token_role_forbidden",
        `This action needs a \`${role}\` token; the session holds a \`${current?.claims.role ?? "missing"}\` one.`,
      );
    }
  }
}
