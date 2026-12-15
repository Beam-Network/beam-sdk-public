/**
 * `connect(token, options)`: one entry point for every media token.
 *
 * Joins the directory with `transport: "auto"` and returns what the session's
 * delivery profile calls for: a `Call` (interactive), a `Stage` (stage), a
 * `Player` (broadcast, or a recording with an `mrec_…` token) or an
 * `E2eeRecordingPlayer` (an end-to-end encrypted recording). Use `Call.join`,
 * `Stage.join`, `Player.load` or `E2eeRecordingPlayer.load` when you already
 * know which.
 */

import { Player } from "../player/player.js";
import type { PlayerOptions } from "../player/player.js";
import { E2eeRecordingPlayer } from "../player/record/player.js";
import type { E2eeRecordingPlayerOptions } from "../player/record/player.js";
import { Call } from "./call.js";
import { createMediaContext } from "./context.js";
import { BeamMediaError } from "./errors.js";
import { Stage } from "./stage.js";
import type { TokenSource } from "./token.js";
import type { RealtimeOptions } from "./types.js";

export type ConnectOptions = RealtimeOptions &
  Partial<Pick<PlayerOptions, "video" | "hls" | "hlsConfig" | "contentKeyUrl" | "autoplay">> &
  Partial<Pick<E2eeRecordingPlayerOptions, "canvas" | "privateKey" | "unseal" | "nameOf" | "width" | "height">> & {
    joinTimeoutMs?: number;
  };

export type MediaSession = Call | Stage | Player | E2eeRecordingPlayer;

export async function connect(token: TokenSource, options: ConnectOptions): Promise<MediaSession> {
  const context = createMediaContext(token, options, "media");
  const join = await context.directory.join(context.tokens, {
    transport: "auto",
    reason: "join",
    ...(options.signal ? { signal: options.signal } : {}),
  });
  switch (join.delivery_profile) {
    case "interactive":
      return Call.fromJoin(context, join, options);
    case "stage":
      return Stage.fromJoin(context, join, options);
    case "broadcast":
    case "vod": {
      if (join.record) {
        if (!options.canvas) {
          throw new BeamMediaError(
            "invalid_request",
            "This token is for an end-to-end encrypted recording: pass `canvas` and `privateKey` (or `unseal`) to play it.",
          );
        }
        return E2eeRecordingPlayer.fromJoin(context, join, { ...options, canvas: options.canvas });
      }
      if (!options.video) {
        throw new BeamMediaError(
          "invalid_request",
          "This token is for a broadcast: pass `video` (and `hls`) to play it.",
        );
      }
      return Player.fromJoin(context, join, { ...options, video: options.video });
    }
  }
}
