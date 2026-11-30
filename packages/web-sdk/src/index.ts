/**
 * Beam Web SDK.
 *
 * @example A call with a media token from your backend.
 * ```ts
 * import { Call, customerKeyProvider } from "@beam-network/web-sdk";
 *
 * const call = await Call.join(() => api.mediaToken(roomId), {
 *   directoryUrl: "https://directory.example.com",
 *   e2ee: { keyProvider: customerKeyProvider({ url: "/api/media-keys" }) },
 * });
 * call.on("track.subscribed", (track) => grid.append(track.attach()));
 * await call.publishCamera();
 * ```
 *
 * @example Transfers, with tokens from your own broker.
 * ```ts
 * const beam = new Beam({ tokenEndpoint: "/api/beam/token" });
 * ```
 */

export { Beam, createBeam } from "./client.js";

export { DEFAULT_CONTROL_URL, DEFAULT_TOKEN_URL } from "./config.js";
export type { BeamOptions, BeamAuthConfig, CallbackAuth, ClientKeyAuth, TokenEndpointAuth } from "./config.js";

export {
  BeamAbortError,
  BeamApiError,
  BeamAuthError,
  BeamConfigError,
  BeamError,
  BeamNetworkError,
  BeamTimeoutError,
  BeamUnsupportedError,
} from "./core/errors/index.js";
export type { BeamErrorCode, BeamLocalErrorCode, BeamRemoteErrorCode } from "./core/errors/index.js";

export type { BeamScope, BeamToken, BeamTokenClaims, BeamTokenResponse } from "./core/auth/types.js";
export type { Emitter, Listener, Unsubscribe } from "./core/events/index.js";
export type { LogLevel, LogSink, Logger } from "./core/logger/index.js";
export type { ReconnectState } from "./core/retry/index.js";

// Calls, stages and broadcasts (media tokens from your backend): docs/web-sdk/media.md.
export * from "./media/index.js";

export { Transfers, TERMINAL_STATUSES } from "./transfers/index.js";
export type {
  CreateTransferOptions,
  Transfer,
  TransferEvents,
  TransferHandle,
  TransferId,
  TransferProgress,
  TransferStatus,
} from "./transfers/index.js";

export * from "./web-agent/index.js";
