import { randomUUID } from "node:crypto";

import { RoomsError, jsonObject, record, retryAfterSeconds, roomsError } from "./errors.js";

/*
 * The coordinator side of the Rooms module: the routes of the developer Rooms API and how a call
 * is authenticated. Everything that depends on the coordinator's contract lives here.
 */

/** Environment variable holding the Rooms API base URL (such as `https://api.b1m.ai`, or the coordinator's host; a proxy may add a path prefix). */
export const ROOMS_BASE_URL_ENV = "BEAM_ROOMS_BASE_URL";
/** Environment variable holding the organization ID the API key belongs to. */
export const ORGANIZATION_ID_ENV = "BEAM_ORGANIZATION_ID";
/** The developer Rooms API's path prefix on the coordinator (`/v1/rooms…`). */
export const ROOMS_API_PATH = "/v1";
/** The coordinator route that turns a room invitation into a machine identity. */
export const DEFAULT_AGENT_ENROLL_PATH = "/v1/agents/enroll-room";
/** Milliseconds a coordinator call may wait for its answer by default. */
export const DEFAULT_ROOMS_TIMEOUT_MS = 30_000;

const HEADER_ORGANIZATION = "X-Beam-Organization-ID";
const HEADER_IDEMPOTENCY = "Idempotency-Key";

export interface CoordinatorOptions {
  apiKey: string;
  organizationId: string;
  baseUrl: string;
  timeoutMs: number;
  fetch: typeof fetch;
}

export interface CoordinatorCall {
  method: "GET" | "POST" | "PUT" | "DELETE";
  /** Path below `{baseUrl}/v1`, starting with `/`. */
  path: string;
  body?: unknown;
  /** Mutations always carry one; a random one is made when the caller gives none. */
  idempotencyKey?: string;
  headers?: Record<string, string>;
  signal?: AbortSignal;
}

/**
 * The authenticated HTTP transport to the developer Rooms API: every call carries the
 * organization API key (`Authorization: Bearer`) and `X-Beam-Organization-ID`. The key is kept in
 * a private field: it never appears in errors, `JSON.stringify` or `util.inspect`.
 */
export class CoordinatorTransport {
  readonly baseUrl: string;
  readonly organizationId: string;
  readonly #apiKey: string;
  readonly #timeoutMs: number;
  readonly #fetch: typeof fetch;

  constructor(options: CoordinatorOptions) {
    this.#apiKey = options.apiKey;
    this.organizationId = options.organizationId;
    this.baseUrl = checkedBaseUrl(options.baseUrl);
    this.#timeoutMs = checkedTimeoutMs(options.timeoutMs, "timeoutMs");
    this.#fetch = options.fetch;
  }

  /** Sends one room API call and returns its JSON answer, or throws the mapped {@link RoomsError}. */
  async call(call: CoordinatorCall): Promise<Record<string, unknown>> {
    const headers: Record<string, string> = {
      ...call.headers,
      authorization: `Bearer ${this.#apiKey}`,
      [HEADER_ORGANIZATION]: this.organizationId
    };
    // The developer Rooms API requires an Idempotency-Key on every POST, PUT and DELETE.
    if (call.method !== "GET") headers[HEADER_IDEMPOTENCY] = call.idempotencyKey ?? randomUUID();
    return this.request(call.method, `${this.baseUrl}${ROOMS_API_PATH}${call.path}`, headers, call.body, call.signal);
  }

  /** Sends an unauthenticated call to an absolute path of the coordinator (the agent enrollment). */
  async callPublic(path: string, body: unknown, idempotencyKey: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    return this.request("POST", `${this.baseUrl}${path}`, { [HEADER_IDEMPOTENCY]: idempotencyKey }, body, signal);
  }

  private async request(
    method: string,
    url: string,
    headers: Record<string, string>,
    body: unknown,
    signal?: AbortSignal
  ): Promise<Record<string, unknown>> {
    const controller = new AbortController();
    const onAbort = () => controller.abort(signal?.reason);
    if (signal?.aborted) onAbort();
    signal?.addEventListener("abort", onAbort, { once: true });
    const timer = setTimeout(
      () => controller.abort(new DOMException("The Rooms API did not answer in time.", "TimeoutError")),
      this.#timeoutMs
    );
    try {
      const init: RequestInit = { method, headers: { accept: "application/json", ...headers }, signal: controller.signal, redirect: "manual" };
      if (body !== undefined) {
        init.body = JSON.stringify(body);
        (init.headers as Record<string, string>)["content-type"] = "application/json";
      }
      const response = await this.#fetch(url, init);
      const raw = await response.text();
      if (!response.ok) throw roomsError(response.status, raw, "coordinator", retryAfterSeconds(response.headers.get("retry-after")));
      const answer = jsonObject(raw);
      if (!answer) throw new RoomsError({ status: response.status, source: "coordinator", message: "The Rooms API answer is not a JSON object." });
      return answer;
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    }
  }
}

/** Reads `field` of an answer as an object, or throws when the answer lacks it. */
export function field<T>(answer: Record<string, unknown>, name: string): T {
  const value = answer[name];
  if (value === undefined || value === null) {
    throw new RoomsError({ status: 200, source: "coordinator", message: `The Rooms API answer holds no ${name}.` });
  }
  return value as T;
}

/** Reads `field` of an answer as an array; a missing one is empty. */
export function list<T>(answer: Record<string, unknown>, name: string): T[] {
  const value = answer[name];
  return Array.isArray(value) ? (value.filter((item) => record(item) !== null) as T[]) : [];
}

/** One path segment of a room ID, channel ID, member ID, … */
export function segment(value: string, what: string): string {
  const id = typeof value === "string" ? value.trim() : "";
  // `.` and `..` would be resolved away by the URL parser and reach another route.
  if (!id || id.includes("/") || id === "." || id === "..") throw new TypeError(`${what} must be one ID.`);
  return encodeURIComponent(id);
}

/**
 * A key as sent in a header. A value fetch would refuse is refused here first, without echoing
 * it: fetch's own error would carry the key in its message.
 */
export function checkedKey(value: string, what: string): string {
  const key = value.trim();
  if (!/^[\x21-\x7e]+$/.test(key)) throw new TypeError(`${what} must be one printable ASCII token.`);
  return key;
}

/** Milliseconds for a timer: a whole number from 1 to the timer's limit (about 24.8 days). */
export function checkedTimeoutMs(value: number, what: string): number {
  if (!Number.isInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new TypeError(`${what} must be a whole number of milliseconds from 1 to 2147483647.`);
  }
  return value;
}

function checkedBaseUrl(value: string): string {
  let url: URL;
  try {
    url = new URL(value.trim());
  } catch {
    throw new TypeError("The Rooms base URL is not a URL.");
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") throw new TypeError("The Rooms base URL must be an http(s) URL.");
  if (url.protocol === "http:" && !isLoopback(url.hostname)) {
    throw new TypeError("The Rooms base URL must use https outside a loopback host.");
  }
  if (url.search || url.hash || url.username || url.password) throw new TypeError("The Rooms base URL takes no query, fragment or credentials.");
  return url.toString().replace(/\/+$/, "");
}

function isLoopback(hostname: string): boolean {
  return hostname === "localhost" || hostname === "[::1]" || /^127(?:\.\d{1,3}){3}$/.test(hostname);
}
