/**
 * Media bots (docs/media-delivery.md S63–S65): the names and checks the session uses for participant
 * `kind` and `activities`, from the vendored contracts.
 */

import { PARTICIPANT_KINDS, type ParticipantKind } from "../contracts/token.js";
import {
  OPUS_FMTP_MUSIC,
  OPUS_FMTP_WHEP_SLOT,
  PARTICIPANT_ACTIVITIES,
  PARTICIPANT_ACTIVITIES_MAX,
  type ParticipantActivity,
} from "../contracts/wire.js";

export { OPUS_FMTP_MUSIC, OPUS_FMTP_WHEP_SLOT, PARTICIPANT_ACTIVITIES, PARTICIPANT_ACTIVITIES_MAX, PARTICIPANT_KINDS };
export type { ParticipantActivity, ParticipantKind };

/**
 * The activities of a set_activities call, deduplicated and in canonical order; null when they are not at most
 * PARTICIPANT_ACTIVITIES_MAX known values.
 */
export function checkActivities(activities: readonly string[]): ParticipantActivity[] | null {
  const unique = new Set(activities);
  if (unique.size > PARTICIPANT_ACTIVITIES_MAX) return null;
  if ([...unique].some((item) => !(PARTICIPANT_ACTIVITIES as readonly string[]).includes(item))) return null;
  return PARTICIPANT_ACTIVITIES.filter((item) => unique.has(item));
}

/** Same activity sets, in any order. */
export function sameActivities(left: readonly string[], right: readonly string[]): boolean {
  return left.length === right.length && left.every((item) => right.includes(item));
}
