/**
 * SFrame key providers (docs/media-delivery.md section 7.6).
 *
 * Every non-local key source returns one `beam-media-keys/v1` document. A
 * session's `protection.key_provider` names which kind it uses:
 *
 * - `customer`: the customer backend, through `customerKeyProvider` (a key URL
 *   the SDK `POST`s with the media token, or an app callback);
 * - `mls`: room members. A member browser behind a Web Agent gets the same
 *   document from its gateway (`gatewayKeyProvider`); a browser holding its own
 *   MLS group derives it locally (`mlsKeyProvider`).
 */

import { fromHex } from "../contracts/encoding.js";
import { KEYS_SCHEMA, mediaKeysSchema } from "../contracts/wire.js";
import type { MediaKeys } from "../contracts/wire.js";
import { SFRAME_CIPHER_SUITE, sframeBaseKeyFromMls } from "../contracts/sframe.js";
import { BeamMediaError } from "../errors.js";
import { bearer, expectOk, mediaFetch } from "../http.js";

export type { MediaKeys };

/** What the SDK passes when it needs a key document. */
export interface KeyRequest {
  sessionId: string;
  /** The media token of the session (the customer backend authorises with it). */
  token: string;
  /** The current epoch the SDK holds, or null on the first request. */
  knownEpoch: number | null;
  /** Why the SDK asks: first start, the document's `refresh_after_ms`, or a participant left. */
  reason: "start" | "refresh" | "participant_left" | "provider";
  signal?: AbortSignal;
}

export interface KeyProvider {
  /** The `protection.key_provider` value this provider serves. */
  readonly keyProvider: "customer" | "mls";
  /** Returns the current `beam-media-keys/v1` document. */
  fetchKeys(request: KeyRequest): Promise<MediaKeys>;
  /**
   * Optional push: the provider calls `listener` when it has new keys (an MLS
   * epoch change). The SDK then calls `fetchKeys` again.
   */
  subscribe?(listener: () => void): () => void;
}

/** Validates a key document against `beam-media-keys/v1` and the session it is for. */
export function parseKeyDocument(value: unknown, sessionId: string): MediaKeys {
  const parsed = mediaKeysSchema.safeParse(value);
  if (!parsed.success) {
    throw new BeamMediaError("e2ee_keys_unavailable", "The key document does not match beam-media-keys/v1.");
  }
  if (parsed.data.session_id !== sessionId) {
    throw new BeamMediaError("e2ee_keys_unavailable", "The key document is for another session.");
  }
  return parsed.data;
}

export interface CustomerKeyUrlOptions {
  /** The app's key endpoint. The SDK POSTs `{"session_id", "known_epoch"}` with `Authorization: Bearer <media token>`. */
  url: string;
  /** Extra headers (for example a CSRF token). */
  headers?: Record<string, string>;
  /** Defaults to `same-origin`, so a session cookie reaches a same-origin backend. */
  credentials?: RequestCredentials;
  fetch?: typeof fetch;
}

export interface CustomerKeyCallbackOptions {
  /** Returns the document (or its JSON). The SDK validates it. */
  fetchKeys: (request: KeyRequest) => Promise<unknown>;
}

/** Keys from the customer backend (`key_provider: "customer"`, the default of interactive sessions). */
export function customerKeyProvider(options: CustomerKeyUrlOptions | CustomerKeyCallbackOptions): KeyProvider {
  if ("fetchKeys" in options) {
    const callback = options.fetchKeys;
    return {
      keyProvider: "customer",
      fetchKeys: async (request) => parseKeyDocument(await callback(request), request.sessionId),
    };
  }
  if (typeof options.url !== "string" || options.url.length === 0) {
    throw new BeamMediaError("invalid_request", "customerKeyProvider needs `url` or `fetchKeys`.");
  }
  const fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
  return {
    keyProvider: "customer",
    fetchKeys: async (request) => {
      const response = await expectOk(
        await mediaFetch(fetchImpl, options.url, {
          method: "POST",
          headers: bearer(request.token, { "Content-Type": "application/json", ...(options.headers ?? {}) }),
          credentials: options.credentials ?? "same-origin",
          body: JSON.stringify({ session_id: request.sessionId, known_epoch: request.knownEpoch }),
          ...(request.signal ? { signal: request.signal } : {}),
        }),
        "Key request",
      );
      return parseKeyDocument(await response.json(), request.sessionId);
    },
  };
}

/**
 * Keys for a member browser from its Web Agent (`key_provider: "mls"`): the Web
 * Agent hands over its MLS-derived document (`media.access`, then `media.keys`)
 * with this browser session's own `sender_slot`. Any source of a
 * `beam-media-keys/v1` document works (the Web Agent client, the Studio link):
 * pass the call. `memberMediaAccess` wires it for the SDK's Web Agent client.
 */
export function gatewayKeyProvider(options: {
  fetchKeys: (request: KeyRequest) => Promise<unknown>;
  subscribe?: (listener: () => void) => () => void;
}): KeyProvider {
  const callback = options.fetchKeys;
  return {
    keyProvider: "mls",
    fetchKeys: async (request) => parseKeyDocument(await callback(request), request.sessionId),
    ...(options.subscribe ? { subscribe: options.subscribe } : {}),
  };
}

/**
 * A local MLS group, as an MLS-in-WASM library exposes it. Implement it over an
 * RFC 9420 library (OpenMLS, mls-rs, …) whose group is a member of the room's
 * MLS group: agents derive their base keys with the plain RFC 9420 exporter, so
 * any conformant library holding the same epoch derives the same keys.
 */
export interface MlsGroupKeySource {
  /** The group's raw MLS epoch. */
  readonly mlsEpoch: number;
  /** This browser's leaf index in the group (`sender_index`). */
  readonly leafIndex: number;
  /**
   * RFC 9420 `MLS-Exporter(label, context, length)`. Called with
   * `("SFrame 1.0 Base Key", "", 16)`. Provide this or `exporterSecret`.
   */
  export?(label: string, context: Uint8Array, length: number): Promise<Uint8Array>;
  /** The epoch's `exporter_secret`; the SDK applies the RFC 9420 exporter itself. */
  exporterSecret?(): Promise<Uint8Array>;
  /** Calls `listener` after every epoch change (member joined, left, removed). */
  onEpochChange(listener: () => void): () => void;
}

export interface MlsKeyProviderOptions {
  group: MlsGroupKeySource;
  /**
   * The room group's key-epoch offset. The SFrame epoch members use is Beam's
   * public key epoch (the channel authorization epoch), not the raw MLS epoch:
   * `key epoch = mlsEpoch + 1 + epochOffset`. Use the same value the room's
   * agents use, or browsers and agents derive keys under different KIDs.
   */
  epochOffset: number;
}

/**
 * Keys from a local MLS group (MLS in the browser, `key_provider: "mls"`).
 *
 * The SDK ships no MLS library: a browser that holds its own leaf in the room's
 * group needs a membership flow (credential, Welcome, commits over the Web
 * Agent) that the media contracts do not define. Member browsers use the Web
 * Agent's documents instead (`memberMediaAccess`, `gatewayKeyProvider`). This
 * provider is the plug-in point for a browser MLS member. The browser sends
 * with its own leaf index and slot 0, like an agent.
 */
export function mlsKeyProvider(options: MlsKeyProviderOptions): KeyProvider {
  const { group, epochOffset } = options;
  if (!Number.isInteger(epochOffset) || epochOffset < 0) {
    throw new BeamMediaError("invalid_request", "mlsKeyProvider needs the group's integer `epochOffset`.");
  }
  const history = new Map<number, string>();
  return {
    keyProvider: "mls",
    subscribe: (listener) => group.onEpochChange(listener),
    fetchKeys: async (request) => {
      const epoch = group.mlsEpoch + 1 + epochOffset;
      let baseKey: Uint8Array;
      if (group.export) baseKey = await group.export("SFrame 1.0 Base Key", new Uint8Array(0), 16);
      else if (group.exporterSecret) baseKey = await sframeBaseKeyFromMls(await group.exporterSecret());
      else
        throw new BeamMediaError("e2ee_keys_unavailable", "The MLS group exposes neither export nor exporterSecret.");
      if (baseKey.length !== 16)
        throw new BeamMediaError("e2ee_keys_unavailable", "The MLS exporter must return 16 bytes.");
      history.set(epoch, hexOf(baseKey));
      for (const known of [...history.keys()]) if (known < epoch - 1) history.delete(known);
      const keys = [...history]
        .sort(([left], [right]) => right - left)
        .slice(0, 2)
        .map(([value, key]) => ({ epoch: value, base_key: key }));
      return parseKeyDocument(
        {
          schema_version: KEYS_SCHEMA,
          session_id: request.sessionId,
          cipher_suite: SFRAME_CIPHER_SUITE,
          sender_index: group.leafIndex,
          sender_slot: 0,
          current_epoch: epoch,
          keys,
          refresh_after_ms: 3_600_000,
        },
        request.sessionId,
      );
    },
  };
}

function hexOf(bytes: Uint8Array): string {
  return [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}

/** The document's base keys as bytes, for the worker. */
export function documentKeys(document: MediaKeys): { epoch: number; baseKey: Uint8Array }[] {
  return document.keys.map((key) => ({ epoch: key.epoch, baseKey: fromHex(key.base_key) }));
}
