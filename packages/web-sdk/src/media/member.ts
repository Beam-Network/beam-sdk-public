/**
 * Room members in the browser: token, directory and E2EE keys from the
 * member's Web Agent (`media.access` / `media.keys`, docs/media-delivery.md
 * sections 7.6 and 9.8). Media itself goes browser to Worker. The member token's
 * identity is `member:<member_id>/b-<clientId>` (`b-<subscription>` without a
 * `clientId`).
 *
 * @example
 * ```ts
 * const access = await memberMediaAccess(agent, subscription, { role: "publish" });
 * const call = await connect(access.token, { directoryUrl: access.directoryUrl, ...access.options });
 * ```
 */

import type { WebAgent } from "../web-agent/client.js";
import type { AgentMediaAccess, AgentSubscription } from "../web-agent/types.js";
import type { E2eeOptions } from "./e2ee/controller.js";
import { gatewayKeyProvider } from "./e2ee/keys.js";
import type { E2eeRecordingOptions } from "./e2ee/recording-keys.js";
import type { TokenSource } from "./token.js";

export interface MemberMediaAccess {
  /** Calls `media.access` again whenever the SDK needs a fresh member token (the sender slot is kept). */
  token: TokenSource;
  directoryUrl: string;
  /** `{ e2ee }` for an E2EE (MLS) channel, else empty: spread it into the connect options. */
  options: { e2ee?: E2eeOptions };
  /** The first `media.access` answer. */
  access: AgentMediaAccess;
}

export async function memberMediaAccess(
  agent: WebAgent,
  subscription: AgentSubscription,
  options: {
    role?: "subscribe" | "publish" | "admin";
    /**
     * A stable per-device id (`[a-z0-9-]{1,32}`, kept across page loads): the
     * identity becomes `member:<member_id>/b-<clientId>` and a reload replaces
     * its previous connection instead of leaving a ghost participant. Requires a
     * Web Agent advertising `room-media-direct/v1`.
     */
    clientId?: string;
    /**
     * A recorded E2EE channel (S85): the recording key this member may seal its key epochs to, as
     * `e2ee.recording` (`expectedKey` or `approve`). Without it, no key epoch is sealed.
     */
    recording?: E2eeRecordingOptions;
    signal?: AbortSignal;
  } = {},
): Promise<MemberMediaAccess> {
  const request = {
    ...(options.role ? { role: options.role } : {}),
    ...(options.clientId ? { clientId: options.clientId } : {}),
    ...(options.signal ? { signal: options.signal } : {}),
  };
  const first = await agent.mediaAccess(subscription, request);
  let pending: string | undefined = first.token;
  const token: TokenSource = async () => {
    if (pending) {
      const value = pending;
      pending = undefined;
      return value;
    }
    return (await agent.mediaAccess(subscription, request)).token;
  };
  let firstKeys: unknown = first.keys;
  const e2ee =
    first.protection.mode === "e2ee" && first.protection.keyProvider === "mls"
      ? {
          keyProvider: gatewayKeyProvider({
            fetchKeys: async () => {
              if (firstKeys) {
                const value = firstKeys;
                firstKeys = undefined;
                return value;
              }
              return agent.mediaKeys(subscription);
            },
          }),
          ...(options.recording ? { recording: options.recording } : {}),
        }
      : undefined;
  return { token, directoryUrl: first.directoryUrl, options: e2ee ? { e2ee } : {}, access: first };
}
