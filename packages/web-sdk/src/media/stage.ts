/**
 * `Stage`: few speakers, many listeners (docs/media-delivery.md section 2).
 *
 * Listeners join with a `subscribe` token and receive only; they are counted
 * (`listenerCount`), not announced. Promotion is a new `publish` token for the
 * same identity from your backend: `promote(token)` keeps the WHEP connection
 * and the participant, and opens WHIP resources on the origin when you publish.
 *
 * @example
 * ```ts
 * const stage = await Stage.join(listenToken, { directoryUrl });
 * stage.on("track.subscribed", (track) => track.attach(document.querySelector("video")));
 * // Later, when the host brings this user on stage:
 * await stage.promote(await api.publishToken(stageId));
 * await stage.publishMicrophone();
 * ```
 */

import { roleIncludes } from "./contracts/token.js";
import type { JoinResponse } from "./contracts/wire.js";
import { createMediaContext } from "./context.js";
import type { MediaContext } from "./context.js";
import { BeamMediaError } from "./errors.js";
import { RealtimeSession } from "./rtc/session.js";
import { MediaTokenSource } from "./token.js";
import type { TokenSource } from "./token.js";
import type { RealtimeOptions } from "./types.js";

export type StageOptions = RealtimeOptions & { joinTimeoutMs?: number };

export class Stage extends RealtimeSession {
  readonly kind = "stage" as const;

  /** @internal Use `Stage.join` or `connect`. */
  constructor(context: MediaContext, join: JoinResponse, options: StageOptions) {
    super({ ...context, join, options });
  }

  /** Joins a `stage` session; a `subscribe` token listens, a `publish` token can speak at once. */
  static async join(token: TokenSource, options: StageOptions): Promise<Stage> {
    const context = createMediaContext(token, options, "stage");
    const join = await context.directory.join(context.tokens, {
      transport: "rtc",
      reason: "join",
      ...(options.signal ? { signal: options.signal } : {}),
    });
    return Stage.fromJoin(context, join, options);
  }

  /** @internal */
  static async fromJoin(context: MediaContext, join: JoinResponse, options: StageOptions): Promise<Stage> {
    if (join.delivery_profile !== "stage") {
      throw new BeamMediaError(
        "invalid_request",
        `This token is for a \`${join.delivery_profile}\` session; use ${join.delivery_profile === "interactive" ? "Call" : "Player"} instead.`,
      );
    }
    const stage = new Stage(context, join, options);
    await stage.start();
    return stage;
  }

  /** True while the token is subscribe-only. */
  get isListener(): boolean {
    return !this.canPublish;
  }

  /**
   * Takes this listener on stage with a `publish` (or `admin`) token minted for
   * the same identity. The participant stays the same; publish afterwards with
   * `publishMicrophone`, `publishCamera` or `publishScreen`.
   */
  async promote(token: TokenSource): Promise<void> {
    const current = this.tokens.current?.claims;
    if (!current) throw new BeamMediaError("closed", "The stage has no current token.");
    const probe = new MediaTokenSource(token);
    const next = await probe.get("promote");
    if (next.claims.identity !== current.identity || next.claims.session !== current.session) {
      throw new BeamMediaError(
        "invalid_request",
        "A promotion token must name the same identity and session as the listener's token.",
      );
    }
    if (!roleIncludes(next.claims.role, "publish")) {
      throw new BeamMediaError("token_role_forbidden", "A promotion token needs the `publish` or `admin` role.");
    }
    const previous = { source: this.tokens.source, current: this.tokens.current };
    this.tokens.replace(token, next);
    try {
      const join = await this.directory.join(this.tokens, { transport: "rtc", reason: "promote" });
      if ((join.rtc?.publish.length ?? 0) === 0) {
        throw new BeamMediaError("token_role_forbidden", "The directory gave the promotion token no publish endpoint.");
      }
      this.useJoin(join);
      this.logger.info("promoted to speaker", { role: next.claims.role });
    } catch (error) {
      this.tokens.replace(previous.source, previous.current);
      throw error;
    }
  }
}
