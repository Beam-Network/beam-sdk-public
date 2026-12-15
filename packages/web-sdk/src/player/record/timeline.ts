/**
 * The timeline of an end-to-end encrypted recording (docs/media-delivery.md 9.14): who was in the session and which
 * tracks they published, replayed to any moment. Pure: no fetching and no drawing.
 *
 * Every generation's pages are merged in order of `at_ms`. A generation's first page opens with a `state` event that
 * lists everyone at that moment; it replaces what came before, and the participants it keeps keep their join order.
 * Generations overlap by up to the handover, so the same join or publication can arrive twice: applying it again
 * changes nothing.
 */

import type { RecordTimelineEvent, RecordTimelinePage } from "../../media/contracts/record.js";

type WireParticipant = Extract<RecordTimelineEvent, { type: "participant_joined" }>["participant"];
type WireTrack = Extract<RecordTimelineEvent, { type: "track_published" }>["track"];

export interface RecordParticipant {
  participantId: string;
  identity: string;
  kind: WireParticipant["kind"];
  role: WireParticipant["role"];
  /** Join order: a participant who joined earlier has a smaller value. */
  order: number;
  /** The last `active_speakers` event that listed the participant, or null. */
  spokeAtMs: number | null;
}

export interface RecordTrackState {
  trackId: string;
  participantId: string;
  kind: WireTrack["kind"];
  source: WireTrack["source"];
  codec: WireTrack["codec"];
  muted: boolean;
}

export interface RecordTimelineState {
  atMs: number;
  participants: ReadonlyMap<string, RecordParticipant>;
  tracks: ReadonlyMap<string, RecordTrackState>;
}

/** A track that was published at some point of the recording, with its participant's identity. */
export interface RecordTrackSummary {
  trackId: string;
  identity: string | null;
  kind: WireTrack["kind"];
  source: WireTrack["source"];
  codec: WireTrack["codec"];
  /** When the timeline first and last listed the track (unix ms). */
  firstAtMs: number;
  lastAtMs: number;
}

function trackOf(track: WireTrack): RecordTrackState {
  return {
    trackId: track.track_id,
    participantId: track.participant_id,
    kind: track.kind,
    source: track.source,
    codec: track.codec,
    muted: track.muted,
  };
}

/** The session state at one moment, built by applying events in order. */
class TimelineReplay {
  participants = new Map<string, RecordParticipant>();
  tracks = new Map<string, RecordTrackState>();
  atMs = Number.NEGATIVE_INFINITY;
  #nextOrder = 0;

  #join(participant: WireParticipant, previous: RecordParticipant | undefined): RecordParticipant {
    return {
      participantId: participant.participant_id,
      identity: participant.identity,
      kind: participant.kind,
      role: participant.role,
      order: previous?.order ?? this.#nextOrder++,
      spokeAtMs: previous?.spokeAtMs ?? null,
    };
  }

  /** Applies one event; returns whether the state changed. */
  apply(event: RecordTimelineEvent): boolean {
    this.atMs = event.at_ms;
    switch (event.type) {
      case "state": {
        const participants = new Map<string, RecordParticipant>();
        for (const participant of event.participants) {
          participants.set(
            participant.participant_id,
            this.#join(participant, this.participants.get(participant.participant_id)),
          );
        }
        this.participants = participants;
        this.tracks = new Map(event.tracks.map((track) => [track.track_id, trackOf(track)]));
        return true;
      }
      case "participant_joined": {
        const previous = this.participants.get(event.participant.participant_id);
        const next = this.#join(event.participant, previous);
        this.participants.set(next.participantId, next);
        return previous === undefined || previous.identity !== next.identity || previous.role !== next.role;
      }
      case "participant_left": {
        let changed = this.participants.delete(event.participant_id);
        for (const [trackId, track] of this.tracks) {
          if (track.participantId === event.participant_id) {
            this.tracks.delete(trackId);
            changed = true;
          }
        }
        return changed;
      }
      case "track_published": {
        const previous = this.tracks.get(event.track.track_id);
        const next = trackOf(event.track);
        this.tracks.set(next.trackId, next);
        return previous === undefined || previous.muted !== next.muted;
      }
      case "track_unpublished":
        return this.tracks.delete(event.track_id);
      case "track_muted":
      case "track_unmuted": {
        const track = this.tracks.get(event.track_id);
        const muted = event.type === "track_muted";
        if (!track || track.muted === muted) return false;
        this.tracks.set(event.track_id, { ...track, muted });
        return true;
      }
      case "active_speakers": {
        for (const speaker of event.speakers) {
          const participant = this.participants.get(speaker.participant_id);
          if (participant) this.participants.set(participant.participantId, { ...participant, spokeAtMs: event.at_ms });
        }
        // Who spoke last only matters past nine speakers (four beside a screen).
        return event.speakers.length > 0;
      }
    }
  }

  snapshot(): RecordTimelineState {
    return { atMs: this.atMs, participants: new Map(this.participants), tracks: new Map(this.tracks) };
  }
}

/** Replays a timeline forward: `advance` applies the events up to a moment. */
export class TimelineCursor {
  readonly #events: readonly RecordTimelineEvent[];
  readonly #replay = new TimelineReplay();
  #next = 0;

  constructor(events: readonly RecordTimelineEvent[]) {
    this.#events = events;
  }

  /** Applies every event at or before `atMs`; returns whether the state changed. */
  advance(atMs: number): boolean {
    let changed = false;
    for (let event = this.#events[this.#next]; event && event.at_ms <= atMs; event = this.#events[this.#next]) {
      if (this.#replay.apply(event)) changed = true;
      this.#next += 1;
    }
    return changed;
  }

  get state(): RecordTimelineState {
    return this.#replay.snapshot();
  }
}

export class RecordTimeline {
  /** Every event of every generation, in order of `at_ms` (a generation's own order kept for equal times). */
  readonly events: readonly RecordTimelineEvent[];

  constructor(pages: readonly RecordTimelinePage[]) {
    const ordered = [...pages].sort((left, right) => left.generation - right.generation || left.page - right.page);
    const events = ordered.flatMap((page) => page.events);
    // Array.prototype.sort is stable: events with the same at_ms stay in generation and page order.
    this.events = events.sort((left, right) => left.at_ms - right.at_ms);
  }

  /** The first event's time (unix ms), or null for an empty timeline. */
  get startMs(): number | null {
    return this.events[0]?.at_ms ?? null;
  }

  cursor(): TimelineCursor {
    return new TimelineCursor(this.events);
  }

  /** The state at `atMs`: every event at or before it applied. */
  stateAt(atMs: number): RecordTimelineState {
    const cursor = this.cursor();
    cursor.advance(atMs);
    return cursor.state;
  }

  /** Every track the recording's timeline ever lists, in order of first appearance. */
  tracks(): RecordTrackSummary[] {
    const replay = new TimelineReplay();
    const out = new Map<string, RecordTrackSummary>();
    let listed = new Set<string>();
    for (const event of this.events) {
      replay.apply(event);
      if (event.type === "active_speakers" || event.type === "track_muted" || event.type === "track_unmuted") continue;
      const now = new Set(replay.tracks.keys());
      // Tracks no longer listed were last listed just before this event.
      for (const trackId of listed) {
        const summary = out.get(trackId);
        if (summary && !now.has(trackId)) summary.lastAtMs = event.at_ms;
      }
      for (const track of replay.tracks.values()) {
        if (out.has(track.trackId)) continue;
        out.set(track.trackId, {
          trackId: track.trackId,
          identity: replay.participants.get(track.participantId)?.identity ?? null,
          kind: track.kind,
          source: track.source,
          codec: track.codec,
          firstAtMs: event.at_ms,
          lastAtMs: event.at_ms,
        });
      }
      listed = now;
    }
    const endMs = this.events.at(-1)?.at_ms;
    for (const trackId of listed) {
      const summary = out.get(trackId);
      if (summary && endMs !== undefined) summary.lastAtMs = endMs;
    }
    return [...out.values()];
  }
}
