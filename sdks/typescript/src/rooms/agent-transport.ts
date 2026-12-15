import { lookup as dnsLookup, type LookupAddress } from "node:dns";
import { Agent, request as httpRequest, type IncomingMessage, type RequestOptions } from "node:http";
import { isIP } from "node:net";
import type { Duplex } from "node:stream";
import { homedir } from "node:os";
import { join } from "node:path";

import { AGENT_API_VERSION } from "./agent-api/operations.js";
import { LocalAgentUnavailableError, RoomsError, RoomsUnavailableError } from "./errors.js";

/*
 * The transports to the local Beam agent: HTTP/1.1 over its owner-only local socket
 * (`~/.beam/agent.sock` on macOS and Linux, `\\.\pipe\beam-agent` on Windows), or, with an app
 * token, over its optional loopback TCP listener. Everything that depends on how the agent is
 * reached lives here; the client only sees requests and answers.
 */

/** Environment variable the Beam CLI uses to point at another agent socket. */
export const AGENT_SOCKET_ENV = "BEAM_AGENT_SOCKET";
/**
 * Lowest local API version this SDK speaks: v14, the version of the Agent API contract. An agent
 * that cannot serve it refuses every call (`RoomsUnsupportedError`, `protocol_incompatible`)
 * instead of serving other semantics.
 */
export const LOCAL_AGENT_API_MIN = AGENT_API_VERSION;
/** Highest local API version this SDK speaks. */
export const LOCAL_AGENT_API_MAX = AGENT_API_VERSION;

export interface LocalAgentRequest {
  method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  /** Path and query, such as `/v1/rooms`. */
  path: string;
  headers: Record<string, string>;
  body?: string;
  signal?: AbortSignal;
}

export interface LocalAgentResponse {
  status: number;
  /** Header values by lower-case name. */
  headers: Record<string, string | undefined>;
  /** The answer's body, read once. */
  body: AsyncIterable<Uint8Array>;
  /** Stops reading the body and releases the connection. */
  close(): void;
  /**
   * After a `101 Switching Protocols` answer: the connection itself, now the operation's byte
   * stream (a room stream, a port connection). Absent otherwise.
   */
  socket?: Duplex;
}

/** Sends one request to the local agent; rejects with {@link LocalAgentUnavailableError} when nothing answers. */
export type LocalAgentTransport = (request: LocalAgentRequest) => Promise<LocalAgentResponse>;

/** The agent socket the Beam CLI uses: `BEAM_AGENT_SOCKET`, or the platform default. */
export function defaultAgentSocketPath(): string {
  const configured = typeof process === "undefined" ? undefined : process.env[AGENT_SOCKET_ENV];
  if (configured?.trim()) return configured.trim();
  if (typeof process !== "undefined" && process.platform === "win32") return "\\\\.\\pipe\\beam-agent";
  return join(homedir(), ".beam", "agent.sock");
}

/** A transport over the agent's local socket (a Unix socket, or a named pipe on Windows). */
export function socketTransport(socketPath: string): LocalAgentTransport {
  return nodeTransport(socketPath, { socketPath }, { host: "beam-agent" });
}

export interface AppTokenTransportOptions {
  /**
   * The agent's app listener, such as `http://127.0.0.1:8640`: `http` (the listener has no TLS) on
   * a loopback host (`127.0.0.0/8`, `[::1]` or `localhost`). Any other host is refused, so the
   * token never crosses a network.
   */
  url: string;
  /** The app token (`beam_app_…`), sent as `Authorization: Bearer`. A secret: never log it. */
  token: string;
}

/**
 * A transport over the agent's loopback app listener, authenticated with an app token. The token
 * grants only its scopes (and rooms); the owner-only routes, the event stream and the inbox
 * consumers among them, are refused (`403 app_token_route_not_allowed`).
 */
export function appTokenTransport(options: AppTokenTransportOptions): LocalAgentTransport {
  const url = loopbackUrl(options.url);
  const token = checkedToken(options.token);
  const host = url.hostname.startsWith("[") ? url.hostname.slice(1, -1) : url.hostname;
  const connect: RequestOptions = { host, port: url.port ? Number(url.port) : 80, lookup: loopbackLookup };
  return nodeTransport(url.origin, connect, { host: url.host, authorization: `Bearer ${token}` });
}

/**
 * The listener URL, refused unless it is plain `http` on a loopback host with nothing but an
 * origin: an app token must never leave the machine.
 */
export function loopbackUrl(value: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new TypeError("The agent's app listener URL is not a URL; give one such as http://127.0.0.1:8640.");
  }
  if (url.protocol !== "http:") throw new TypeError("The agent's app listener speaks plain http on a loopback address; give an http:// URL.");
  if (url.username || url.password) throw new TypeError("The agent's app listener URL must not carry credentials; pass the app token as `appToken`.");
  if ((url.pathname !== "/" && url.pathname !== "") || url.search || url.hash) {
    throw new TypeError("The agent's app listener URL is an origin only, such as http://127.0.0.1:8640.");
  }
  if (!isLoopbackHost(url.hostname)) {
    throw new TypeError(
      "The agent's app listener must be on a loopback address (127.0.0.0/8, [::1] or localhost): the listener has no TLS, so an app token sent elsewhere would cross the network in clear text."
    );
  }
  return url;
}

/** Whether `hostname` (as `URL` normalizes it) names this machine's loopback interface. */
export function isLoopbackHost(hostname: string): boolean {
  const host = hostname.startsWith("[") && hostname.endsWith("]") ? hostname.slice(1, -1) : hostname;
  if (host.toLowerCase() === "localhost") return true;
  return isLoopbackAddress(host);
}

function isLoopbackAddress(address: string): boolean {
  const family = isIP(address);
  if (family === 4) return Number(address.split(".")[0]) === 127;
  if (family === 6) return /^(?:0{0,4}:){7}0{0,3}1$|^::1$/.test(address.toLowerCase()) || /^::ffff:127\.\d+\.\d+\.\d+$/i.test(address);
  return false;
}

/** Resolves `localhost` to its loopback addresses only; a resolver that answers anything else is refused. */
function loopbackLookup(
  hostname: string,
  options: { all?: boolean; family?: number | string },
  callback: (error: NodeJS.ErrnoException | null, address: string | LookupAddress[], family?: number) => void
): void {
  dnsLookup(hostname, { all: true, family: typeof options.family === "number" ? options.family : 0 }, (error, addresses) => {
    if (error) return callback(error, options.all ? [] : "", 0);
    const loopback = addresses.filter((entry) => isLoopbackAddress(entry.address));
    if (!loopback.length) {
      const refused: NodeJS.ErrnoException = new Error(`${hostname} does not resolve to a loopback address; the app token is not sent.`);
      refused.code = "ENOTLOOPBACK";
      return callback(refused, options.all ? [] : "", 0);
    }
    if (options.all) return callback(null, loopback);
    callback(null, loopback[0].address, loopback[0].family);
  });
}

function checkedToken(token: string): string {
  if (typeof token !== "string" || !token.trim()) throw new TypeError("An app token is required with the agent's app listener.");
  if (!/^[\x21-\x7e]+$/.test(token)) throw new TypeError("The app token holds characters a token never has (spaces or control characters).");
  return token;
}

/** One HTTP/1.1 exchange with the agent, wherever `connect` reaches it. */
function nodeTransport(address: string, connect: RequestOptions, fixedHeaders: Record<string, string>): LocalAgentTransport {
  return (request) =>
    new Promise<LocalAgentResponse>((resolve, reject) => {
      const headers: Record<string, string> = { ...request.headers, ...fixedHeaders };
      if (request.body !== undefined) headers["content-length"] = String(Buffer.byteLength(request.body));
      // A plain agent of this request only. The global agent may be a proxy (`NODE_USE_ENV_PROXY`,
      // a replaced `http.globalAgent`, whose class `agent: false` would instantiate again), which
      // would carry an app token off the machine; and a pooled connection the agent closed while
      // idle would fail a change before the agent saw it.
      const agent = new Agent({ keepAlive: false });
      const outgoing = httpRequest({ ...connect, agent, path: request.path, method: request.method, headers, signal: request.signal });
      outgoing.once("upgrade", (incoming: IncomingMessage, socket: Duplex, head: Buffer) => {
        // The bytes the agent sent right after its answer belong to the stream.
        if (head.length) socket.unshift(head);
        resolve({
          status: incoming.statusCode ?? 101,
          headers: headersOf(incoming),
          body: (async function* () {})(),
          close: () => socket.destroy(),
          socket
        });
      });
      outgoing.once("response", (incoming: IncomingMessage) => {
        const answerHeaders = headersOf(incoming);
        resolve({
          status: incoming.statusCode ?? 0,
          headers: answerHeaders,
          body: incoming,
          close: () => {
            incoming.destroy();
            outgoing.destroy();
          }
        });
      });
      outgoing.once("error", (error: NodeJS.ErrnoException) => {
        if (request.signal?.aborted) {
          reject(request.signal.reason ?? error);
        } else if (
          error.code === "ENOENT" ||
          error.code === "ECONNREFUSED" ||
          error.code === "EACCES" ||
          error.code === "ENOTSOCK" ||
          error.code === "ENOTLOOPBACK"
        ) {
          reject(new LocalAgentUnavailableError(address, error));
        } else {
          reject(brokenAgentConnection(error));
        }
      });
      if (request.body !== undefined) outgoing.write(request.body);
      outgoing.end();
    });
}

/** An answer's header values by lower-case name. */
function headersOf(incoming: IncomingMessage): Record<string, string | undefined> {
  const headers: Record<string, string | undefined> = {};
  for (const [name, value] of Object.entries(incoming.headers)) {
    headers[name.toLowerCase()] = Array.isArray(value) ? value.join(", ") : value;
  }
  return headers;
}

/**
 * The error for a connection to the agent that broke (the agent crashed or restarted): a
 * retryable {@link RoomsUnavailableError} with the socket error as its cause. A change sent on
 * it may or may not have applied: retry it under the same idempotency key.
 */
export function brokenAgentConnection(
  error: unknown,
  text = "The connection to the local Beam agent broke before its answer arrived: the call may or may not have applied."
): unknown {
  if (error instanceof RoomsError) return error;
  const code = (error as NodeJS.ErrnoException | null)?.code;
  const broken = code === "ECONNRESET" || code === "EPIPE" || (error instanceof Error && error.message === "aborted");
  if (!broken) return error;
  const wrapped = new RoomsUnavailableError({ status: 0, source: "agent", retryable: true, message: text });
  wrapped.cause = error;
  return wrapped;
}
