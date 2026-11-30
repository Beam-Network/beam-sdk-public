/**
 * `Call`: an interactive session (calls, DMs, screen share, voice agents).
 *
 * @example
 * ```ts
 * const call = await Call.join(() => api.mediaToken(roomId), {
 *   directoryUrl,
 *   e2ee: { keyProvider: customerKeyProvider({ url: "/api/media-keys" }) },
 * });
 * call.on("track.subscribed", (track) => grid.append(track.attach()));
 * await call.publishCamera();
 * await call.publishMicrophone();
 * ```
 */

import type { JoinResponse } from "./contracts/wire.js";
import { createMediaContext } from "./context.js";
import type { MediaContext } from "./context.js";
import { BeamMediaError } from "./errors.js";
import { RealtimeSession } from "./rtc/session.js";
import type { TokenSource } from "./token.js";
import type { RealtimeOptions } from "./types.js";

export type CallOptions = RealtimeOptions & { joinTimeoutMs?: number };

export class Call extends RealtimeSession {
  readonly kind = "call" as const;

  /** @internal Use `Call.join` or `connect`. */
  constructor(context: MediaContext, join: JoinResponse, options: CallOptions) {
    super({ ...context, join, options });
  }

  /** Joins an `interactive` session with a token from your backend. */
  static async join(token: TokenSource, options: CallOptions): Promise<Call> {
    const context = createMediaContext(token, options, "call");
    const join = await context.directory.join(context.tokens, {
      transport: "rtc",
      reason: "join",
      ...(options.signal ? { signal: options.signal } : {}),
    });
    return Call.fromJoin(context, join, options);
  }

  /** @internal */
  static async fromJoin(context: MediaContext, join: JoinResponse, options: CallOptions): Promise<Call> {
    if (join.delivery_profile !== "interactive") {
      throw new BeamMediaError(
        "invalid_request",
        `This token is for a \`${join.delivery_profile}\` session; use ${join.delivery_profile === "stage" ? "Stage" : "Player"} instead.`,
      );
    }
    const call = new Call(context, join, options);
    await call.start();
    return call;
  }
}
