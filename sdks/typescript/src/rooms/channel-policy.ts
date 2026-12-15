import type {
  RoomAcknowledgementPolicy,
  RoomBackpressurePolicy,
  RoomChannelAction,
  RoomChannelKind,
  RoomChannelVisibility,
  RoomDeliveryReliability,
  RoomOrderingPolicy,
  RoomPersistenceMode,
  RoomQoSClass
} from "./types.js";

/** A channel's resource limits. Omitted ones take the kind's defaults (see {@link CreateRoomChannelInput}). */
export interface RoomChannelLimitsInput {
  /** At most 1 MiB for message and request-reply, 64 KiB for stream and media, 1 KiB for datagram. */
  maxPayloadBytes?: number;
  maxRateBps?: number;
  maxInflight?: number;
  maxQueueMessages?: number;
  maxQueueBytes?: number;
  maxSubscribers?: number;
  maxFanoutDegree?: number;
  maxTreeDepth?: number;
  deduplicationWindowSeconds?: number;
  publicationTtlSeconds?: number;
}

/**
 * A channel to create. Only `name` is required: the other fields default by `kind` exactly as
 * `beam room channel create` does (a `message` channel is reliable, ordered per publisher, live
 * only, with 1 MiB messages).
 */
export interface CreateRoomChannelInput {
  name: string;
  /** Default `message`. */
  kind?: RoomChannelKind;
  /** The application's content type, opaque to Beam. Default `application/json`. */
  contentType?: string;
  schemaRef?: string;
  /** Default `restricted`: only members granted the channel see it. */
  visibility?: RoomChannelVisibility;
  delivery?: {
    reliability?: RoomDeliveryReliability;
    acknowledgement?: RoomAcknowledgementPolicy;
    backpressure?: RoomBackpressurePolicy;
  };
  ordering?: RoomOrderingPolicy;
  /**
   * Retention members may select. Default live only (`none`). `sender_local` or
   * `receiver_local` keep messages on a member's own disk and need `maxBytes` and
   * `maxAgeSeconds`. A webhook member listens live only, so a channel granted to one must allow
   * `none`.
   */
  persistence?: {
    mode?: RoomPersistenceMode;
    allowedModes?: RoomPersistenceMode[];
    maxBytes?: number;
    maxAgeSeconds?: number;
  };
  qos?: { class?: RoomQoSClass; maxLatencyMillis?: number; preferredRateBps?: number };
  limits?: RoomChannelLimitsInput;
  /**
   * Grants given in the same change as the channel, replacing the default role grants, so no
   * other member ever sees a private channel.
   */
  initialGrants?: Array<{ memberId: string; actions: RoomChannelAction[] }>;
}

const MIB = 1 << 20;

interface KindDefaults {
  ordering: RoomOrderingPolicy;
  qos: RoomQoSClass;
  latencyMillis: number;
  preferredRateBps: number;
  reliability: RoomDeliveryReliability;
  acknowledgement: RoomAcknowledgementPolicy;
  backpressure: RoomBackpressurePolicy;
  maxPayloadBytes: number;
}

const BASE: KindDefaults = {
  ordering: "per_publisher",
  qos: "standard",
  latencyMillis: 1_000,
  preferredRateBps: MIB,
  reliability: "reliable",
  acknowledgement: "accepted",
  backpressure: "disconnect",
  maxPayloadBytes: MIB
};

const KIND_DEFAULTS: Record<RoomChannelKind, KindDefaults> = {
  message: BASE,
  stream: { ...BASE, ordering: "per_flow", qos: "interactive", maxPayloadBytes: 64 << 10, acknowledgement: "none" },
  datagram: {
    ...BASE,
    ordering: "none",
    qos: "interactive",
    maxPayloadBytes: 1024,
    reliability: "best_effort",
    acknowledgement: "none",
    backpressure: "drop_oldest"
  },
  "request-reply": { ...BASE, acknowledgement: "delivered" },
  object: { ...BASE, ordering: "per_flow", qos: "bulk", latencyMillis: 5_000, preferredRateBps: 8 * MIB, acknowledgement: "delivered" },
  media: {
    ...BASE,
    ordering: "per_flow",
    qos: "interactive",
    maxPayloadBytes: 64 << 10,
    reliability: "best_effort",
    acknowledgement: "none",
    backpressure: "drop_oldest"
  }
};

/** The coordinator's channel policy body for `input` (`btrChannelPolicyRequest`), with the CLI's defaults. */
export function channelPolicyBody(input: CreateRoomChannelInput): Record<string, unknown> {
  const name = input.name?.trim();
  if (!name) throw new TypeError("A channel needs a name.");
  const kind = input.kind ?? "message";
  const defaults = KIND_DEFAULTS[kind];
  if (!defaults) throw new TypeError(`Unsupported channel kind ${String(kind)}.`);
  const mode = input.persistence?.mode ?? "none";
  const allowedModes = input.persistence?.allowedModes ?? [mode];
  if (!allowedModes.includes(mode)) throw new TypeError("persistence.mode must be one of persistence.allowedModes.");
  const local = allowedModes.some((value) => value !== "none");
  const maxBytes = input.persistence?.maxBytes;
  const maxAgeSeconds = input.persistence?.maxAgeSeconds;
  if (local && !(positive(maxBytes) && positive(maxAgeSeconds))) {
    throw new TypeError("Local retention modes need positive persistence.maxBytes and persistence.maxAgeSeconds.");
  }
  const limits = input.limits ?? {};
  return {
    name,
    kind,
    content_type: input.contentType ?? "application/json",
    ...(input.schemaRef ? { schema_ref: input.schemaRef } : {}),
    visibility: input.visibility ?? "restricted",
    delivery: {
      reliability: input.delivery?.reliability ?? defaults.reliability,
      acknowledgement: input.delivery?.acknowledgement ?? defaults.acknowledgement,
      backpressure: input.delivery?.backpressure ?? defaults.backpressure
    },
    persistence: {
      mode,
      allowed_modes: allowedModes,
      ...(local ? { max_bytes: maxBytes, max_age_seconds: maxAgeSeconds } : {})
    },
    ordering: input.ordering ?? defaults.ordering,
    qos: {
      class: input.qos?.class ?? defaults.qos,
      max_latency_millis: input.qos?.maxLatencyMillis ?? defaults.latencyMillis,
      preferred_rate_bps: input.qos?.preferredRateBps ?? defaults.preferredRateBps
    },
    limits: {
      max_payload_bytes: limits.maxPayloadBytes ?? defaults.maxPayloadBytes,
      max_rate_bps: limits.maxRateBps ?? MIB,
      max_inflight: limits.maxInflight ?? 16,
      max_queue_messages: limits.maxQueueMessages ?? 64,
      max_queue_bytes: limits.maxQueueBytes ?? MIB,
      max_subscribers: limits.maxSubscribers ?? 64,
      max_fanout_degree: limits.maxFanoutDegree ?? 4,
      max_tree_depth: limits.maxTreeDepth ?? 4,
      deduplication_window_seconds: limits.deduplicationWindowSeconds ?? 60,
      publication_ttl_seconds: limits.publicationTtlSeconds ?? 60
    }
  };
}

function positive(value: number | undefined): boolean {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}
