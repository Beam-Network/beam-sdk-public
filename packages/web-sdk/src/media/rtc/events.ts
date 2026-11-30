/**
 * The event channel `beam.events.v1` (docs/media-delivery.md section 8.4).
 *
 * One reliable, ordered data channel on the WHEP connection. Server messages
 * are validated against the frozen schema, ordered by `seq`, and the initial
 * snapshot (`welcome`, then `snapshot` pages until `complete`) is assembled
 * before any live event is delivered, so the session never sees a
 * `participant_left` for someone the snapshot has not announced yet.
 */

import { EventEmitter } from "../../core/events/index.js";
import type { Logger } from "../../core/logger/index.js";
import { EVENT_MESSAGE_MAX_BYTES, clientCommandSchema, serverEventSchema } from "../contracts/wire.js";
import { BeamMediaError } from "../errors.js";
import type { ParticipantLeftReason, ParticipantRole, TrackCodec, TrackSource } from "../types.js";
import type { ParticipantActivity, ParticipantKind } from "./bots.js";

// The vendored zod schemas validate every message at runtime. Their inferred
// TypeScript type widens `type` to `string` (the schema helpers take a plain
// string), which defeats narrowing, so the shapes of section 8.4 are spelled
// out here and applied after validation.

export interface WireParticipant {
  participant_id: string;
  identity: string;
  name: string | null;
  role: ParticipantRole;
  meta: string | null;
  joined_at_ms: number;
  /** S63: written for a bot only (absent = human). */
  kind?: ParticipantKind;
  /** S65: written only when not empty (absent = none). */
  activities?: ParticipantActivity[];
}

export interface WireTrack {
  track_id: string;
  participant_id: string;
  kind: "audio" | "video";
  source: TrackSource;
  codec: TrackCodec;
  muted: boolean;
  layers: { rid: string; spatial: number; width: number; height: number; max_bitrate_bps: number }[];
}

/** The receipt reasons (S68) reach receipt-bound connections only, where receipts are enforced. */
export type ConnectionClosedReason =
  "replaced" | "kicked" | "token_revoked" | "draining" | "receipt_missing" | "receipt_mismatch";

export type ServerEvent = { seq: number; ts_ms: number } & (
  | {
      type: "welcome";
      participant_id: string;
      identity: string;
      role: ParticipantRole;
      session_id: string;
      node_id: string;
      topology_epoch: number;
      participants: WireParticipant[];
      tracks: WireTrack[];
      listeners: number;
      snapshot_complete: boolean;
    }
  | { type: "snapshot"; participants: WireParticipant[]; tracks: WireTrack[]; complete: boolean }
  | { type: "listener_count"; listeners: number }
  | { type: "participant_joined"; participant: WireParticipant }
  | { type: "participant_left"; participant_id: string; reason: ParticipantLeftReason }
  | { type: "participant_updated"; participant: WireParticipant }
  | { type: "track_published"; track: WireTrack }
  | { type: "track_unpublished"; track_id: string; participant_id: string }
  | { type: "track_muted"; track_id: string; participant_id: string; muted: boolean }
  | {
      type: "active_speakers";
      speakers: { participant_id: string; track_id: string; level_dbov: number }[];
      dominant_id: string | null;
    }
  | { type: "slot_assigned"; mid: string; track_id: string; participant_id: string }
  | { type: "slot_released"; mid: string }
  | {
      type: "layer_changed";
      track_id: string;
      participant_id: string;
      layer: { spatial: number; temporal: number };
      reason: "bandwidth" | "request" | "publisher";
    }
  | { type: "migrate"; reason: "drain" | "epoch" | "rebalance"; after_ms: number }
  | { type: "kicked"; reason: string }
  | { type: "connection_closed"; reason: ConnectionClosedReason; connection_id?: string }
  | { type: "answer"; id: string; sdp: string }
  | { type: "ack"; id: string }
  | { type: "error"; id: string | null; code: string; detail: string | null }
);

export type ClientCommand =
  | {
      type: "subscribe";
      track_id: string;
      mid: string | null;
      max_spatial: number | null;
      max_temporal: number | null;
      width: number | null;
      height: number | null;
      rid: string | null;
    }
  | { type: "unsubscribe"; track_id: string }
  | { type: "mute"; track_id: string; muted: boolean }
  | { type: "mute_participant"; participant_id: string; track_id: string | null }
  | { type: "kick"; participant_id: string; reason: string | null }
  | { type: "offer"; sdp: string }
  | { type: "set_activities"; activities: ParticipantActivity[] }
  | { type: "receipt"; receipt: string };

export type WelcomeEvent = Extract<ServerEvent, { type: "welcome" }>;
export type LiveEvent = Exclude<ServerEvent, { type: "welcome" | "snapshot" | "ack" | "error" | "answer" }>;

/** The complete initial state, after every snapshot page arrived. */
export interface ChannelSnapshot {
  welcome: WelcomeEvent;
  participants: WelcomeEvent["participants"];
  tracks: WelcomeEvent["tracks"];
}

export type EventChannelEvents = {
  snapshot: ChannelSnapshot;
  event: LiveEvent;
  /** A server `error` without a command id. */
  error: BeamMediaError;
  close: void;
};

const COMMAND_TIMEOUT_MS = 10_000;

interface PendingCommand {
  resolve: (event: ServerEvent) => void;
  reject: (error: unknown) => void;
  timer: ReturnType<typeof setTimeout>;
  type: string;
}

export class EventChannel extends EventEmitter<EventChannelEvents> {
  readonly #channel: RTCDataChannel;
  readonly #logger: Logger;
  readonly #pending = new Map<string, PendingCommand>();
  #lastSeq = 0;
  #nextId = 0;
  #snapshot: ChannelSnapshot | undefined;
  #snapshotComplete = false;
  /** Live events received while snapshot pages are still arriving. */
  #held: LiveEvent[] = [];
  #released = false;
  #closed = false;

  constructor(channel: RTCDataChannel, logger: Logger) {
    super((error, event) => logger.warn(`an event channel "${event}" listener threw`, error));
    this.#channel = channel;
    this.#logger = logger;
    channel.addEventListener("message", (event: MessageEvent) => this.#onMessage(event.data));
    channel.addEventListener("close", () => this.#onClose());
  }

  get open(): boolean {
    return this.#channel.readyState === "open";
  }

  /** Resolves once the channel is open. */
  opened(timeoutMs = 15_000): Promise<void> {
    if (this.#channel.readyState === "open") return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        cleanup();
        reject(new BeamMediaError("timeout", "The event channel did not open."));
      }, timeoutMs);
      const onOpen = (): void => {
        cleanup();
        resolve();
      };
      const onClose = (): void => {
        cleanup();
        reject(new BeamMediaError("connection_failed", "The event channel closed before opening."));
      };
      const cleanup = (): void => {
        clearTimeout(timer);
        this.#channel.removeEventListener("open", onOpen);
        this.#channel.removeEventListener("close", onClose);
      };
      this.#channel.addEventListener("open", onOpen);
      this.#channel.addEventListener("close", onClose);
    });
  }

  /** Resolves with the assembled snapshot (welcome plus every page). */
  snapshot(timeoutMs = 15_000): Promise<ChannelSnapshot> {
    if (this.#snapshot && this.#snapshotComplete) return Promise.resolve(this.#snapshot);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        off();
        offClose();
        reject(new BeamMediaError("timeout", "The node sent no welcome on the event channel."));
      }, timeoutMs);
      const off = this.once("snapshot", (snapshot) => {
        clearTimeout(timer);
        offClose();
        resolve(snapshot);
      });
      const offClose = this.once("close", () => {
        clearTimeout(timer);
        off();
        reject(new BeamMediaError("connection_failed", "The event channel closed before the welcome."));
      });
    });
  }

  /**
   * Sends a command and resolves with its `ack` (or `answer` for `offer`).
   * Rejects with the server's `error` code as a `BeamMediaError`.
   */
  send(command: ClientCommand): Promise<ServerEvent> {
    if (this.#closed || this.#channel.readyState !== "open") {
      return Promise.reject(new BeamMediaError("closed", "The event channel is not open."));
    }
    this.#nextId += 1;
    const id = `c${this.#nextId}`;
    const message = { ...command, id };
    const parsed = clientCommandSchema.safeParse(message);
    if (!parsed.success) {
      return Promise.reject(new BeamMediaError("invalid_command", `Invalid ${command.type} command.`));
    }
    return new Promise<ServerEvent>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#pending.delete(id);
        reject(new BeamMediaError("command_timeout", `No answer to the ${command.type} command.`));
      }, COMMAND_TIMEOUT_MS);
      this.#pending.set(id, { resolve, reject, timer, type: command.type });
      try {
        this.#channel.send(JSON.stringify(parsed.data));
      } catch (error) {
        clearTimeout(timer);
        this.#pending.delete(id);
        reject(new BeamMediaError("closed", "The event channel refused the message.", { cause: error }));
      }
    });
  }

  close(): void {
    if (this.#closed) return;
    try {
      this.#channel.close();
    } catch {
      // Already closing.
    }
    this.#onClose();
  }

  #onClose(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const [id, pending] of this.#pending) {
      clearTimeout(pending.timer);
      pending.reject(new BeamMediaError("closed", `The event channel closed before answering ${pending.type}.`));
      this.#pending.delete(id);
    }
    this.emit("close", undefined);
  }

  #onMessage(data: unknown): void {
    if (typeof data !== "string") return;
    // Cheap bound first (a UTF-16 unit is at most 3 UTF-8 bytes), exact byte count only when it matters.
    if (
      data.length > EVENT_MESSAGE_MAX_BYTES ||
      (data.length * 3 > EVENT_MESSAGE_MAX_BYTES && new TextEncoder().encode(data).byteLength > EVENT_MESSAGE_MAX_BYTES)
    ) {
      this.#logger.warn("event channel message over 256 KiB dropped");
      return;
    }
    let json: unknown;
    try {
      json = JSON.parse(data);
    } catch {
      this.#logger.warn("event channel message is not JSON");
      return;
    }
    const parsed = serverEventSchema.safeParse(json);
    if (!parsed.success) {
      this.#logger.warn("event channel message refused", {
        type: (json as { type?: unknown } | null)?.type,
        issues: parsed.error.issues.slice(0, 3),
      });
      return;
    }
    const event = parsed.data as unknown as ServerEvent;
    if (event.seq <= this.#lastSeq) return;
    if (event.seq !== this.#lastSeq + 1) {
      this.#logger.warn("event channel gap", { expected: this.#lastSeq + 1, got: event.seq });
    }
    this.#lastSeq = event.seq;
    this.#dispatch(event);
  }

  #dispatch(event: ServerEvent): void {
    switch (event.type) {
      case "ack":
      case "answer": {
        const pending = this.#pending.get(event.id);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.#pending.delete(event.id);
        pending.resolve(event);
        return;
      }
      case "error": {
        const error = new BeamMediaError(event.code, `The node refused a command: ${event.code}.`, {
          detail: event.detail,
        });
        const pending = event.id === null ? undefined : this.#pending.get(event.id);
        if (pending && event.id !== null) {
          clearTimeout(pending.timer);
          this.#pending.delete(event.id);
          pending.reject(error);
        } else {
          this.emit("error", error);
        }
        return;
      }
      case "welcome":
        this.#snapshot = { welcome: event, participants: [...event.participants], tracks: [...event.tracks] };
        this.#snapshotComplete = event.snapshot_complete;
        if (this.#snapshotComplete) this.#releaseSnapshot();
        return;
      case "snapshot":
        if (!this.#snapshot || this.#snapshotComplete) return;
        this.#snapshot.participants.push(...event.participants);
        this.#snapshot.tracks.push(...event.tracks);
        if (event.complete) {
          this.#snapshotComplete = true;
          this.#releaseSnapshot();
        }
        return;
      default:
        if (!this.#snapshotComplete || !this.#released) {
          this.#held.push(event);
          return;
        }
        this.emit("event", event);
    }
  }

  #releaseSnapshot(): void {
    if (!this.#snapshot) return;
    this.emit("snapshot", this.#snapshot);
  }

  /**
   * Starts delivering live events: first those held since the welcome, then
   * the rest as they arrive. The session calls it once it has applied the
   * snapshot and made this channel its current one, so no event is lost.
   */
  release(): void {
    if (this.#released) return;
    this.#released = true;
    const held = this.#held;
    this.#held = [];
    for (const event of held) this.emit("event", event);
  }
}
