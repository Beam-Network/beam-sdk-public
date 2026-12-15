import type * as AgentApi from "./agent-api/schemas.js";

/** The provenance fields a delivered message carries (a live message, a kept one, a whisper). */
export interface ProvenanceFields {
  content_verified?: boolean;
  source?: AgentApi.MessageSource;
  envelope_version?: number;
  mentions_source?: string;
}

/** Where a delivered message's content comes from, and whether this agent authenticated it. */
export interface MessageProvenance {
  /**
   * `true`: the agent opened the content from an authenticated MLS delivery or log record.
   * `false`: a keeper served it and the agent could not authenticate it: the bytes are the
   * keeper's word. `undefined`: the agent did not say (an agent before the Room platform's
   * keeper); its messages come from authenticated deliveries only.
   */
  verified: boolean | undefined;
  /** The keeper that served the content, when one did (`source.kind` `keeper`). */
  keeperMemberId: string | undefined;
  /** 2 for a message envelope v2 (its `content_type` and payload are the envelope's inner ones), else 1. */
  envelopeVersion: number;
  /** Where the `mentions` come from: `sender` (the envelope v2 list) or `text` (read from the text). */
  mentionsSource: string | undefined;
}

/** The provenance of a delivered message, from its `content_verified`, `source` and envelope fields. */
export function messageProvenance(message: ProvenanceFields): MessageProvenance {
  const keeper = message.source?.kind === "keeper" ? message.source.member_id : undefined;
  return {
    verified: typeof message.content_verified === "boolean" ? message.content_verified : undefined,
    keeperMemberId: keeper,
    envelopeVersion: typeof message.envelope_version === "number" ? message.envelope_version : 1,
    mentionsSource: message.mentions_source
  };
}

/**
 * Whether the message's content is the word of a keeper this agent could not authenticate
 * (`content_verified: false`). An absent field is not unverified: an older agent leaves it out.
 */
export function isUnverifiedContent(message: ProvenanceFields): boolean {
  return message.content_verified === false;
}
