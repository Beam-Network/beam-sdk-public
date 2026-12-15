/**
 * The real-time session shared by `Call` and `Stage`
 * (docs/media-delivery.md section 8).
 *
 * A session is one participant: one WHEP connection with the event channel to
 * the best-ranked subscribe node, and one WHIP resource per published group on
 * the origin SFU. It keeps the participant/track model from the channel,
 * routes receive slots to `RemoteTrack`s, and recovers on its own:
 *
 * 1. ICE restart (`PATCH`) on the connections whose ICE failed;
 * 2. otherwise a new directory join, excluding the placement that failed (its
 *    node id with the topology epoch it failed in, S56: a node Core re-placed
 *    under the same id is a new placement), then a new WHEP connection (made
 *    before the old one is closed) and new WHIP resources carrying the same
 *    local tracks;
 * 3. on `migrate`, the same after the node's delay, without excluding the node
 *    unless it drains.
 */

import { EventEmitter } from "../../core/events/index.js";
import type { Emitter, Listener, Unsubscribe } from "../../core/events/index.js";
import type { Logger } from "../../core/logger/index.js";
import { whenOnline } from "../../core/retry/index.js";
import { camera as captureCamera, screen as captureScreen } from "../capture.js";
import type { JoinResponse } from "../contracts/wire.js";
import type { Directory, JoinEndpoint } from "../directory.js";
import { BeaconReporter } from "../beacons.js";
import type { BeaconSample } from "../beacons.js";
import { E2eeController } from "../e2ee/controller.js";
import { RecordingKeyGate, RecordingKeySealer } from "../e2ee/recording-keys.js";
import { BeamMediaError, isMediaError } from "../errors.js";
import { sleep } from "../http.js";
import { RtcReceipts, grantForToken } from "../receipts.js";
import type { ReceiptGrantHandle, ReceiptIdentity } from "../receipts.js";
import { noPublishEndpointError, withPublishRetry } from "./publish-retry.js";
import type { MediaTokenSource } from "../token.js";
import type {
  ActiveSpeaker,
  CloseReason,
  Participant,
  ParticipantActivity,
  ParticipantKind,
  ParticipantLeftReason,
  PublishCameraOptions,
  PublishMicrophoneOptions,
  PublishMusicOptions,
  PublishScreenOptions,
  RealtimeEvents,
  RealtimeOptions,
  SessionState,
  SubscribeOptions,
  TrackInfo,
  TrackSource,
  VideoSize,
} from "../types.js";
import { participantKind } from "../contracts/token.js";
import { checkActivities, sameActivities } from "./bots.js";
import type { ChannelSnapshot, LiveEvent, WireParticipant, WireTrack } from "./events.js";
import { NodeExclusions } from "./exclusions.js";
import { PublisherConnection } from "./publisher.js";
import type { PublishGroup, PublishedTrackSpec } from "./publisher.js";
import { RemoteTrack } from "./remote-track.js";
import type { RemoteTrackHost } from "./remote-track.js";
import { fetchNodeIceServers } from "./resource.js";
import type { BoundConnection, ReceiptOffer } from "./resource.js";
import { SubscriberConnection } from "./subscriber.js";

/**
 * The QoE error code (section 9.7) of an SFrame worker count. `sframe_kid_limit` (section 7.5) and
 * `sframe_replay` keep their own codes: a replay is a frame seen already (the session's receivers
 * outlive connections, so the overlap of the old and the new connection during a reconnect
 * delivers some frames twice), never a decrypt failure.
 */
function qoeSFrameCode(code: string): string {
  if (code.startsWith("sframe_no_key")) return "sframe_no_key";
  if (code === "sframe_kid_limit" || code === "sframe_replay") return code;
  return "sframe_decrypt_failed";
}

/** How long a recovery keeps the failed node excluded when the directory names no other one. */
const SECOND_CHANCE_MS = 2_500;

/** Errors that no reconnect can fix: the token or the session is the problem. */
const FATAL_CODES = new Set([
  "token_malformed",
  "token_unsupported_version",
  "token_key_unknown",
  "token_signature_invalid",
  "token_claims_invalid",
  "token_audience_mismatch",
  "token_project_mismatch",
  "token_session_mismatch",
  "token_expired",
  "token_revoked",
  "token_role_forbidden",
  "token_track_forbidden",
  "session_not_found",
  "session_ended",
  "e2ee_members_only",
  "e2ee_unsupported",
  "e2ee_key_provider_required",
  "e2ee_key_provider_mismatch",
  "codec_not_allowed",
]);

const ICE_DISCONNECTED_GRACE_MS = 3_000;
/** Re-join instead of using endpoints this close to the join's expiry. */
const JOIN_EXPIRY_MARGIN_MS = 5_000;
const ICE_RESTART_TIMEOUT_MS = 8_000;
/** The node ended a connection for its receipts (S68): the client joins again, and the node is not at fault. */
const RECEIPT_CLOSE_REASONS = new Set(["receipt_missing", "receipt_mismatch"]);
const DEFAULT_VIDEO_SIZE: VideoSize = { width: 320, height: 180 };
const GROUP_OF: Record<TrackSource, PublishGroup> = {
  camera: "camera",
  microphone: "camera",
  screen: "screen",
  screen_audio: "screen",
  custom: "custom",
  music: "music",
};

export interface SessionInit {
  join: JoinResponse;
  tokens: MediaTokenSource;
  directory: Directory;
  options: RealtimeOptions;
  logger: Logger;
  fetch: typeof fetch;
  receipts: ReceiptIdentity;
}

interface Subscription {
  trackId: string;
  options: SubscribeOptions;
  mid: string | null;
  remote: RemoteTrack | null;
  hidden: boolean;
  /** Identity and source, to find the track again after a reconnect gave it a new id. */
  identity: string;
  source: TrackSource;
}

function toParticipant(wire: WireParticipant, localId: string | undefined): Participant {
  return {
    id: wire.participant_id,
    identity: wire.identity,
    name: wire.name,
    role: wire.role,
    meta: wire.meta,
    joinedAtMs: wire.joined_at_ms,
    isLocal: wire.participant_id === localId,
    kind: wire.kind ?? "human",
    activities: wire.activities ?? [],
  };
}

function toTrack(wire: WireTrack): TrackInfo {
  return {
    id: wire.track_id,
    participantId: wire.participant_id,
    kind: wire.kind,
    source: wire.source,
    codec: wire.codec,
    muted: wire.muted,
    layers: wire.layers.map((layer) => ({
      rid: layer.rid,
      spatial: layer.spatial,
      width: layer.width,
      height: layer.height,
      maxBitrateBps: layer.max_bitrate_bps,
    })),
  };
}

function iceServersOf(join: JoinResponse): RTCIceServer[] {
  return (join.rtc?.ice_servers ?? []).map((server) => ({
    urls: server.urls,
    ...(server.username !== null ? { username: server.username } : {}),
    ...(server.credential !== null ? { credential: server.credential } : {}),
  }));
}

function ranked(endpoints: readonly JoinEndpoint[] | undefined): JoinEndpoint[] {
  return [...(endpoints ?? [])].sort((left, right) => left.rank - right.rank);
}

export abstract class RealtimeSession implements Emitter<RealtimeEvents>, RemoteTrackHost {
  readonly #events: EventEmitter<RealtimeEvents>;
  protected readonly tokens: MediaTokenSource;
  protected readonly directory: Directory;
  protected readonly logger: Logger;
  readonly #options: RealtimeOptions;
  readonly #fetch: typeof fetch;
  readonly #receipts: ReceiptIdentity;
  /** Fires when the page goes away while the last receipts of a leave are being sent. */
  readonly #finalReceipts = new AbortController();
  #join: JoinResponse;
  #state: SessionState = "connecting";
  #subscriber: SubscriberConnection | undefined;
  readonly #publishers = new Map<PublishGroup, PublisherConnection>();
  /** By group: settles once the last publish or unpublish of the group has, and the next one waits for it. */
  readonly #groupWork = new Map<PublishGroup, Promise<void>>();
  readonly #participants = new Map<string, Participant>();
  readonly #tracks = new Map<string, TrackInfo>();
  readonly #subscriptions = new Map<string, Subscription>();
  /** mid → track id bound by the node (`slot_assigned`) or reserved by a pending subscribe. */
  readonly #slotTracks = new Map<string, string>();
  readonly #localTrackIds = new Map<TrackSource, string>();
  /** The user's mute of each source (`mute()`, or an admin's mute of a live track): what a (re)published track starts with. */
  readonly #localMuted = new Map<TrackSource, boolean>();
  /** Own `mute` commands not answered yet, by source: the `track_muted` they cause is not news. */
  readonly #muteCommands = new Map<TrackSource, number>();
  readonly #ownedTracks = new Set<MediaStreamTrack>();
  readonly #excluded = new NodeExclusions();
  /** The `topology_epoch` of the join the current subscriber connected from. */
  #subscriberEpoch = 0;
  #localId: string | undefined;
  #listeners = 0;
  #speakers: ActiveSpeaker[] = [];
  #dominantId: string | null = null;
  #e2ee: E2eeController | undefined;
  readonly #beacons: BeaconReporter;
  #recovering: Promise<void> | undefined;
  /**
   * A recovery asked for while one runs. `from` lists the connections whose failure asked for it (null: a
   * request not tied to a connection, such as `migrate` or `reconnect()`).
   */
  #recoverAgain: { reason: string; rejoin: boolean; from: Set<RTCPeerConnection> | null } | undefined;
  #migrateTimer: ReturnType<typeof setTimeout> | undefined;
  #iceTimers = new Map<RTCPeerConnection, ReturnType<typeof setTimeout>>();
  #closed = false;
  readonly #abort = new AbortController();
  // A closed page leaves (left); a page kept in the back/forward cache leaves too, with its own
  // reason, so the app can join again on pageshow.
  readonly #onPageHide = (event: PageTransitionEvent): void => {
    // The DELETEs do not wait for receipts on a page that goes away.
    this.#finalReceipts.abort();
    void this.#close(event.persisted ? "page_hidden" : "left");
  };
  // A hidden page may be frozen or closed next: sign now what it counted so far (S68, best effort).
  readonly #onVisibility = (): void => {
    if (document.visibilityState === "hidden")
      for (const receipts of this.#connectionReceipts()) void receipts.poll(true);
  };
  #edgeSwitches = 0;
  #lastStats: Map<string, number> = new Map();
  /** Subscribers being replaced by a re-join: their events and closure are ignored. */
  readonly #retiring = new Set<SubscriberConnection>();
  /** Publishers a node closed for their receipts (S68), being opened again. */
  readonly #refused = new Set<PublisherConnection>();
  /** Decides, for every join, whether key epochs may be sealed to its recording key (S85): pinned or approved only. */
  readonly #recordingKeys: RecordingKeyGate;

  protected constructor(init: SessionInit) {
    this.#events = new EventEmitter<RealtimeEvents>((error, event) =>
      init.logger.warn(`a "${event}" listener threw`, error),
    );
    this.#join = init.join;
    this.tokens = init.tokens;
    this.directory = init.directory;
    this.#options = init.options;
    this.logger = init.logger;
    this.#fetch = init.fetch;
    this.#receipts = init.receipts;
    this.#recordingKeys = new RecordingKeyGate({
      options: init.options.e2ee?.recording,
      logger: init.logger.child("recording-keys"),
      onRefused: (refused) => this.emit("e2ee.recording_key_refused", refused),
    });
    this.#beacons = new BeaconReporter({
      fetch: init.fetch,
      logger: init.logger,
      tokens: init.tokens,
      sample: () => this.#sample(),
    });
    init.options.signal?.addEventListener("abort", () => void this.leave(), { once: true });
    // A closed tab or browser leaves the session: the DELETEs go out (keepalive) before the page
    // is gone, instead of the node waiting for the connections to time out.
    if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
      window.addEventListener("pagehide", this.#onPageHide);
      window.document?.addEventListener("visibilitychange", this.#onVisibility);
    }
  }

  // ---- Events ----

  on<K extends keyof RealtimeEvents & string>(event: K, listener: Listener<RealtimeEvents[K]>): Unsubscribe {
    return this.#events.on(event, listener);
  }

  once<K extends keyof RealtimeEvents & string>(event: K, listener: Listener<RealtimeEvents[K]>): Unsubscribe {
    return this.#events.once(event, listener);
  }

  off<K extends keyof RealtimeEvents & string>(event: K, listener: Listener<RealtimeEvents[K]>): void {
    this.#events.off(event, listener);
  }

  protected emit<K extends keyof RealtimeEvents & string>(event: K, payload: RealtimeEvents[K]): void {
    this.#events.emit(event, payload);
  }

  // ---- Public state ----

  get state(): SessionState {
    return this.#state;
  }

  get sessionId(): string {
    return this.#join.session_id;
  }

  /** `e2ee`, `public` (or `protected`, broadcasts only). */
  get protection(): JoinResponse["protection"]["mode"] {
    return this.#join.protection.mode;
  }

  get localParticipant(): Participant | undefined {
    return this.#localId ? this.#participants.get(this.#localId) : undefined;
  }

  get participants(): readonly Participant[] {
    return [...this.#participants.values()];
  }

  get remoteParticipants(): readonly Participant[] {
    return this.participants.filter((participant) => !participant.isLocal);
  }

  get tracks(): readonly TrackInfo[] {
    return [...this.#tracks.values()];
  }

  tracksOf(participantId: string): TrackInfo[] {
    return this.tracks.filter((track) => track.participantId === participantId);
  }

  /** Subscribed remote tracks, playing in receive slots. */
  get subscribedTracks(): readonly RemoteTrack[] {
    return [...this.#subscriptions.values()].flatMap((item) => (item.remote ? [item.remote] : []));
  }

  get activeSpeakers(): readonly ActiveSpeaker[] {
    return this.#speakers;
  }

  get dominantSpeaker(): Participant | null {
    return this.#dominantId ? (this.#participants.get(this.#dominantId) ?? null) : null;
  }

  /** Subscribe-only participants (counted by the node, not announced). */
  get listenerCount(): number {
    return this.#listeners;
  }

  /** Whether the current token may publish. */
  get canPublish(): boolean {
    const role = this.tokens.current?.claims.role;
    return role === "publish" || role === "admin";
  }

  /** Local tracks currently published, by source. */
  get localTracks(): ReadonlyMap<TrackSource, MediaStreamTrack> {
    const out = new Map<TrackSource, MediaStreamTrack>();
    for (const publisher of this.#publishers.values()) {
      for (const source of publisher.sources) {
        const track = publisher.track(source);
        if (track) out.set(source, track);
      }
    }
    return out;
  }

  // ---- Lifecycle ----

  /** @internal Connects for the first time. */
  protected async start(): Promise<void> {
    try {
      await this.#startE2ee();
      const { subscriber, snapshot } = await this.#connectSubscriber(this.#join);
      this.#subscriber = subscriber;
      this.#subscriberEpoch = this.#join.topology_epoch;
      this.#applySnapshot(snapshot, false);
      this.#resetStats();
      this.#startBeacons();
      this.#setState("connected");
      subscriber.channel.release();
    } catch (error) {
      await this.#teardown();
      this.#closed = true;
      this.#setState("closed");
      throw error;
    }
  }

  /** Leaves the session: closes every connection, stops captured tracks. */
  async leave(): Promise<void> {
    const receipts = this.#connectionReceipts();
    // The last receipts go before the DELETEs: for a moment at most, and not once the page goes away.
    if (!this.#closed && receipts.length > 0)
      await Promise.all(receipts.map((item) => item.finish(this.#finalReceipts.signal)));
    await this.#close("left");
  }

  /** Reconnects now through the directory (normally automatic). */
  async reconnect(): Promise<void> {
    await this.#recover("manual", true);
  }

  // ---- Publishing ----

  async publishCamera(options: PublishCameraOptions = {}): Promise<MediaStreamTrack> {
    const track = options.track ?? (await this.#capture("camera", options.constraints));
    await this.#inOrder("camera", () =>
      this.#publish("camera", track, {
        simulcast: options.simulcast ?? true,
        ...(options.maxBitrateBps !== undefined ? { maxBitrateBps: options.maxBitrateBps } : {}),
      }),
    );
    return track;
  }

  async publishMicrophone(options: PublishMicrophoneOptions = {}): Promise<MediaStreamTrack> {
    const track = options.track ?? (await this.#capture("microphone", options.constraints));
    await this.#inOrder("camera", () => this.#publish("microphone", track, { simulcast: false }));
    return track;
  }

  /** Publishes a screen (and its audio when given) as one group. */
  async publishScreen(options: PublishScreenOptions = {}): Promise<MediaStream> {
    this.#requirePublish("screen");
    const wantsAudio = options.audio ?? true;
    const stream = options.stream ?? (await captureScreen(options.displayMedia ?? { video: true, audio: wantsAudio }));
    if (!options.stream) for (const track of stream.getTracks()) this.#ownedTracks.add(track);
    const video = stream.getVideoTracks()[0];
    if (!video) throw new BeamMediaError("not_found", "The screen capture has no video track.");
    const audio = wantsAudio && this.#trackAllowed("screen_audio") ? stream.getAudioTracks()[0] : undefined;
    const specs: PublishedTrackSpec[] = [
      {
        source: "screen",
        kind: "video",
        track: video,
        simulcast: options.simulcast ?? true,
        ...(options.maxBitrateBps !== undefined ? { maxBitrateBps: options.maxBitrateBps } : {}),
      },
      ...(audio ? [{ source: "screen_audio" as const, kind: "audio" as const, track: audio, simulcast: false }] : []),
    ];
    await this.#inOrder("screen", () => this.#replaceGroup("screen", specs));
    // The browser's own "stop sharing" button ends the track: unpublish with it.
    video.addEventListener("ended", () => void this.unpublish("screen").catch(() => undefined), { once: true });
    this.emit("local.published", { source: "screen", track: video });
    if (audio) this.emit("local.published", { source: "screen_audio", track: audio });
    return stream;
  }

  /** Publishes an app-made track (canvas, processed audio, …) as the `custom` source. */
  async publishTrack(track: MediaStreamTrack, options: { simulcast?: boolean } = {}): Promise<void> {
    this.#requirePublish("custom");
    await this.#inOrder("custom", () =>
      this.#replaceGroup("custom", [
        {
          source: "custom",
          kind: track.kind === "audio" ? "audio" : "video",
          track,
          simulcast: options.simulcast ?? false,
        },
      ]),
    );
    this.emit("local.published", { source: "custom", track });
  }

  /**
   * Publishes an audio track as the `music` source (S64): negotiated in stereo without DTX, at
   * `maxBitrateBps` (default 128 kbit/s), and never counted as an active speaker. Use a stereo
   * track (a file or Web Audio graph) without voice processing.
   */
  async publishMusic(track: MediaStreamTrack, options: PublishMusicOptions = {}): Promise<void> {
    if (track.kind !== "audio") throw new BeamMediaError("invalid_request", "Music is an audio track.");
    this.#requirePublish("music");
    await this.#inOrder("music", () =>
      this.#replaceGroup("music", [
        { source: "music", kind: "audio", track, simulcast: false, maxBitrateBps: options.maxBitrateBps ?? 128_000 },
      ]),
    );
    this.emit("local.published", { source: "music", track });
  }

  /** Stops publishing a source. Camera and microphone share one WHIP resource; the other one keeps going. */
  unpublish(source: TrackSource): Promise<void> {
    return this.#inOrder(GROUP_OF[source], () => this.#unpublish(source));
  }

  async #unpublish(source: TrackSource): Promise<void> {
    const group = GROUP_OF[source];
    const publisher = this.#publishers.get(group);
    if (!publisher || !publisher.hasSource(source)) return;
    const track = publisher.track(source);
    const others = publisher.sources.filter((item) => item !== source && publisher.track(item) !== null);
    if (group === "camera" && others.length > 0) {
      // The slot stays negotiated and silent: others see it muted. That is not the user's mute (#localMuted
      // keeps it), so publishing the source again restores the user's state.
      await publisher.replaceTrack(source, null);
      void this.#sendMute(source, true);
    } else {
      this.#publishers.delete(group);
      await publisher.receipts?.finish(this.#finalReceipts.signal);
      await publisher.close();
    }
    if (track && this.#ownedTracks.has(track)) {
      track.stop();
      this.#ownedTracks.delete(track);
    }
    this.emit("local.unpublished", { source });
  }

  /** Mutes or unmutes a published source: the track sends silence/black and others see `muted`. */
  async mute(source: TrackSource, muted: boolean): Promise<void> {
    const publisher = this.#publishers.get(GROUP_OF[source]);
    const track = publisher?.track(source);
    if (track) track.enabled = !muted;
    this.#localMuted.set(source, muted);
    await this.#sendMute(source, muted);
  }

  isMuted(source: TrackSource): boolean {
    return this.#localMuted.get(source) ?? false;
  }

  // ---- Subscriptions ----

  /**
   * Receives a remote track. `size` is the rendered tile: the node picks the
   * simulcast layer that fits it. `attach()` on the resulting `RemoteTrack`
   * keeps it in sync with the element.
   */
  async subscribe(trackId: string, options: SubscribeOptions = {}): Promise<void> {
    const info = this.#tracks.get(trackId);
    if (!info) throw new BeamMediaError("not_found", `No track ${trackId} in the session.`);
    if (info.participantId === this.#localId) throw new BeamMediaError("invalid_request", "That track is your own.");
    const participant = this.#participants.get(info.participantId);
    let subscription = this.#subscriptions.get(trackId);
    if (!subscription) {
      subscription = {
        trackId,
        options: {},
        mid: null,
        remote: null,
        hidden: false,
        identity: participant?.identity ?? "",
        source: info.source,
      };
      this.#subscriptions.set(trackId, subscription);
    }
    subscription.options = { ...subscription.options, ...options };
    await this.#sendSubscribe(subscription);
  }

  async unsubscribe(trackId: string): Promise<void> {
    const subscription = this.#subscriptions.get(trackId);
    if (!subscription) return;
    this.#subscriptions.delete(trackId);
    this.#releaseSubscription(subscription);
    await this.#subscriber?.channel.send({ type: "unsubscribe", track_id: trackId }).catch((error: unknown) => {
      this.logger.debug("unsubscribe failed", error);
    });
  }

  /** @internal RemoteTrackHost: the tile was resized or the layer capped. */
  resize(trackId: string, options: SubscribeOptions): void {
    const subscription = this.#subscriptions.get(trackId);
    if (!subscription) return;
    subscription.options = { ...subscription.options, ...options };
    if (!subscription.hidden)
      void this.#sendSubscribe(subscription).catch((error) => this.logger.debug("resize failed", error));
  }

  /** @internal RemoteTrackHost: the tile left or entered the viewport. */
  setVisible(trackId: string, visible: boolean): void {
    const subscription = this.#subscriptions.get(trackId);
    if (!subscription || subscription.hidden === !visible) return;
    subscription.hidden = !visible;
    void this.#sendSubscribe(subscription).catch((error) => this.logger.debug("visibility update failed", error));
  }

  // ---- Activities (S65) ----

  /**
   * Shows what this participant does with the media, for the others' consent badges: replaces
   * the previous set (an empty list clears it). `recording` and `transcribing` are for bot
   * participants only: the node refuses them for anyone else with `forbidden`.
   */
  async setActivities(activities: readonly ParticipantActivity[]): Promise<void> {
    const checked = checkActivities(activities);
    if (!checked) {
      throw new BeamMediaError(
        "invalid_request",
        "Activities are at most 4 of recording, transcribing, translating and assisting.",
      );
    }
    await this.#channel().send({ type: "set_activities", activities: checked });
    // Acknowledged: the node holds the set (its participant_updated may come later, or not to a listener's own
    // channel on older nodes).
    const local = this.localParticipant;
    if (local && !sameActivities(local.activities, checked)) {
      const next: Participant = { ...local, activities: checked };
      this.#participants.set(local.id, next);
      this.emit("participant.updated", next);
      this.#activitiesChanged(next, local.activities);
    }
  }

  /** This participant's kind: the token's `kind` claim (S63), `human` when absent. */
  #localKind(): ParticipantKind {
    const claims = this.tokens.current?.claims;
    return claims ? participantKind(claims) : "human";
  }

  // ---- Moderation (admin tokens) ----

  async kick(participantId: string, reason: string | null = null): Promise<void> {
    this.tokens.requireRole("admin");
    await this.#channel().send({ type: "kick", participant_id: participantId, reason });
  }

  /** Mutes another participant's track (all their tracks when `trackId` is omitted). */
  async muteParticipant(participantId: string, trackId: string | null = null): Promise<void> {
    this.tokens.requireRole("admin");
    await this.#channel().send({ type: "mute_participant", participant_id: participantId, track_id: trackId });
  }

  // ---- Internals: E2EE ----

  async #startE2ee(): Promise<void> {
    const protection = this.#join.protection;
    if (protection.mode !== "e2ee") return;
    const options = this.#options.e2ee;
    if (!options) {
      throw new BeamMediaError(
        "e2ee_key_provider_required",
        "This session is end-to-end encrypted: pass `e2ee: { keyProvider }` (customerKeyProvider for your backend's keys).",
      );
    }
    if (protection.key_provider !== null && options.keyProvider.keyProvider !== protection.key_provider) {
      throw new BeamMediaError(
        "e2ee_key_provider_mismatch",
        `The session takes its keys from \`${protection.key_provider}\`, the SDK was given a \`${options.keyProvider.keyProvider}\` provider.`,
      );
    }
    const sealer = await this.#approvedSealer(this.#join);
    this.#e2ee = new E2eeController({
      options,
      sessionId: this.#join.session_id,
      tokens: this.tokens,
      logger: this.logger,
      ...(sealer ? { sealer } : {}),
      onErrors: (errors) => {
        for (const [code, count] of Object.entries(errors)) {
          this.#beacons.countError(qoeSFrameCode(code), count);
        }
        this.emit("e2ee.errors", errors);
      },
    });
    await this.#e2ee.start(this.#abort.signal);
  }

  /**
   * The only way to a `RecordingKeySealer`: a publisher of a recorded `e2ee` session (its join carries
   * `recording_key`) seals its key epochs to that key only when the app pinned or approved it (S85). Undefined when
   * the join has no recording key or the gate refused it.
   */
  async #approvedSealer(join: JoinResponse): Promise<RecordingKeySealer | undefined> {
    const recordingKey = join.recording_key;
    if (!recordingKey) return undefined;
    if (!(await this.#recordingKeys.allows(join.session_id, recordingKey))) return undefined;
    return new RecordingKeySealer({
      sessionId: join.session_id,
      recordingKey,
      tokens: this.tokens,
      fetch: this.#fetch,
      logger: this.logger.child("recording-keys"),
    });
  }

  /**
   * A later join (a re-join, a stage promotion) may be the first to carry `recording_key`: the controller starts
   * sealing once the gate allows that key. A controller that seals already keeps the key it was allowed.
   */
  async #sealForJoin(join: JoinResponse): Promise<void> {
    const e2ee = this.#e2ee;
    if (!e2ee || e2ee.sealing || !join.recording_key) return;
    const sealer = await this.#approvedSealer(join);
    if (!sealer) return;
    if (this.#closed || this.#e2ee !== e2ee) {
      sealer.close();
      return;
    }
    await e2ee.startSealing(sealer);
  }

  // ---- Internals: connections ----

  async #connectSubscriber(
    join: JoinResponse,
  ): Promise<{ subscriber: SubscriberConnection; snapshot: ChannelSnapshot }> {
    // A newer epoch than the exclusions' means the nodes they name may run elsewhere now (S56).
    this.#excluded.observe(join.topology_epoch);
    const endpoints = ranked(join.rtc?.subscribe).filter((endpoint) => !this.#excluded.has(endpoint.node_id));
    const candidates = endpoints.length > 0 ? endpoints : ranked(join.rtc?.subscribe);
    if (candidates.length === 0)
      throw new BeamMediaError("no_capacity", "The directory returned no subscribe endpoint.");
    let lastError: unknown;
    for (const endpoint of candidates) {
      const { token } = await this.tokens.get("join", this.#abort.signal);
      const iceServers = [
        ...iceServersOf(join),
        ...(await fetchNodeIceServers(this.#fetch, endpoint.url, token, this.logger, this.#abort.signal)),
        ...(this.#options.iceServers ?? []),
      ];
      const subscriber: SubscriberConnection = new SubscriberConnection({
        endpoint: endpoint.url,
        nodeId: endpoint.node_id,
        region: endpoint.region,
        token,
        iceServers,
        ...(this.#options.iceTransportPolicy ? { iceTransportPolicy: this.#options.iceTransportPolicy } : {}),
        videoSlots: this.#options.videoSlots ?? 3,
        audioSlots: this.#options.audioSlots ?? 8,
        e2ee: this.#e2ee,
        fetch: this.#fetch,
        logger: this.logger,
        ...this.#receiptOffer(join, token, endpoint, "inbound", () => subscriber.channel),
      });
      this.#wireSubscriber(subscriber);
      try {
        const snapshot = await subscriber.connect(this.#abort.signal);
        return { subscriber, snapshot };
      } catch (error) {
        await subscriber.close();
        if (isMediaError(error) && FATAL_CODES.has(error.mediaCode)) throw error;
        this.logger.info("subscribe endpoint failed", { node: endpoint.node_id, error });
        this.#excluded.add(endpoint.node_id, join.topology_epoch);
        lastError = error;
      }
    }
    throw lastError instanceof Error
      ? lastError
      : new BeamMediaError("connection_failed", "No subscribe endpoint answered.");
  }

  /**
   * Whether `subscriber` speaks for the session. A subscriber being replaced
   * (a re-join opens the new WHEP connection before closing the old one) does
   * not: the node legitimately ends it with `connection_closed: replaced`, and
   * that must neither close the session nor start another recovery.
   */
  #isCurrent(subscriber: SubscriberConnection): boolean {
    return this.#subscriber === subscriber && !this.#retiring.has(subscriber);
  }

  #wireSubscriber(subscriber: SubscriberConnection): void {
    subscriber.channel.on("event", (event) => {
      if (this.#isCurrent(subscriber)) this.#onEvent(event);
    });
    subscriber.channel.on("error", (error) => {
      if (this.#isCurrent(subscriber)) this.emit("error", error);
    });
    subscriber.channel.on("close", () => {
      if (this.#isCurrent(subscriber) && !this.#closed)
        void this.#recover("event channel closed", true, subscriber.peerConnection);
    });
    this.#watchIce(subscriber.peerConnection, () => this.#isCurrent(subscriber));
  }

  #watchIce(pc: RTCPeerConnection, current: () => boolean): void {
    pc.addEventListener("iceconnectionstatechange", () => {
      if (!current() || this.#closed || this.#state === "connecting") return;
      const state = pc.iceConnectionState;
      const timer = this.#iceTimers.get(pc);
      if (state === "connected" || state === "completed") {
        if (timer !== undefined) clearTimeout(timer);
        this.#iceTimers.delete(pc);
        return;
      }
      if (state === "failed") {
        if (timer !== undefined) clearTimeout(timer);
        this.#iceTimers.delete(pc);
        this.#beacons.countError("ice_failed");
        void this.#recover("ice failed", false, pc);
        return;
      }
      if (state === "disconnected" && timer === undefined) {
        this.#iceTimers.set(
          pc,
          setTimeout(() => {
            this.#iceTimers.delete(pc);
            if (current() && pc.iceConnectionState === "disconnected")
              void this.#recover("ice disconnected", false, pc);
          }, ICE_DISCONNECTED_GRACE_MS),
        );
      }
    });
  }

  /**
   * Opens a WHIP resource for `group`, retrying with backoff (`withPublishRetry`): each retry asks the
   * directory again, which lists only nodes on ready hosts. Reconnects do not use it: their own loop retries
   * (`#runRecovery`).
   */
  #connectPublisherWithRetry(
    group: PublishGroup,
    specs: PublishedTrackSpec[],
    rejoin = false,
  ): Promise<PublisherConnection> {
    return withPublishRetry((attempt) => this.#connectPublisher(group, specs, rejoin || attempt > 0), {
      fatal: FATAL_CODES,
      signal: this.#abort.signal,
      closed: () => this.#closed,
      onRetry: (attempt, wait, error) =>
        this.logger.info("publish attempt failed, retrying", { group, attempt, wait, error }),
    });
  }

  async #connectPublisher(
    group: PublishGroup,
    specs: PublishedTrackSpec[],
    rejoin = false,
  ): Promise<PublisherConnection> {
    // Join endpoints are valid until `expires_at_ms` (section 8.2): past it, ask the directory again. A retry
    // asks again too: the node that failed may have been replaced, or another one may be ready now.
    if (rejoin || Date.now() >= this.#join.expires_at_ms - JOIN_EXPIRY_MARGIN_MS) {
      const join = await this.directory.join(this.tokens, {
        transport: "rtc",
        reason: "reconnect",
        signal: this.#abort.signal,
      });
      this.useJoin(join);
    }
    const endpoints = ranked(this.#join.rtc?.publish);
    if (endpoints.length === 0) throw noPublishEndpointError(this.canPublish);
    let lastError: unknown;
    for (const endpoint of endpoints) {
      const { token } = await this.tokens.get("join", this.#abort.signal);
      const iceServers = [
        ...iceServersOf(this.#join),
        ...(await fetchNodeIceServers(this.#fetch, endpoint.url, token, this.logger, this.#abort.signal)),
        ...(this.#options.iceServers ?? []),
      ];
      const publisher = new PublisherConnection({
        group,
        endpoint: endpoint.url,
        nodeId: endpoint.node_id,
        token,
        iceServers,
        ...(this.#options.iceTransportPolicy ? { iceTransportPolicy: this.#options.iceTransportPolicy } : {}),
        specs,
        e2ee: this.#e2ee,
        videoCodec: this.#options.videoCodec ?? "vp8",
        fetch: this.#fetch,
        logger: this.logger,
        ...this.#receiptOffer(this.#join, token, endpoint, "outbound", () => this.#channelOf(endpoint)),
      });
      try {
        await publisher.connect(this.#abort.signal);
        this.#watchIce(
          publisher.peerConnection,
          () => this.#publishers.get(group) === publisher && !this.#refused.has(publisher),
        );
        return publisher;
      } catch (error) {
        await publisher.close();
        if (isMediaError(error) && FATAL_CODES.has(error.mediaCode)) throw error;
        lastError = error;
      }
    }
    throw lastError instanceof Error
      ? lastError
      : new BeamMediaError("connection_failed", "No publish endpoint answered.");
  }

  // ---- Internals: delivery receipts (S68) ----

  /** The receipt grant of the join for a connection opened with `token`, and how its receipts are signed and sent. */
  #receiptOffer(
    join: JoinResponse,
    token: string,
    endpoint: JoinEndpoint,
    direction: "inbound" | "outbound",
    channel: () => SubscriberConnection["channel"] | undefined,
  ): { receipts?: ReceiptOffer } {
    const grant = grantForToken(this.#receipts.grantOf(join), token);
    if (!grant) return {};
    return {
      receipts: {
        grant: grant.value,
        bound: (bound) => this.#bindReceipts(grant, endpoint, direction, bound, channel),
      },
    };
  }

  #bindReceipts(
    grant: ReceiptGrantHandle,
    endpoint: JoinEndpoint,
    direction: "inbound" | "outbound",
    bound: BoundConnection,
    channel: () => SubscriberConnection["channel"] | undefined,
  ): RtcReceipts {
    return new RtcReceipts(
      {
        pc: bound.pc,
        binding: {
          session: grant.session,
          node: endpoint.node_id,
          connection: bound.connectionId,
          nonce: grant.nonce,
        },
        direction,
        intervalMs: grant.intervalMs,
        // Over the event channel on that node, else to the resource (section 8.5).
        send: async (receipt) => {
          const open = channel();
          if (open?.open) await open.send({ type: "receipt", receipt });
          else await bound.post(receipt);
        },
      },
      this.#receipts,
    );
  }

  /** The event channel on the node serving `endpoint`: a node re-placed under its id is another host (S56). */
  #channelOf(endpoint: JoinEndpoint): SubscriberConnection["channel"] | undefined {
    const subscriber = this.#subscriber;
    if (!subscriber || subscriber.nodeId !== endpoint.node_id || this.#retiring.has(subscriber)) return undefined;
    return new URL(subscriber.endpoint).origin === new URL(endpoint.url).origin ? subscriber.channel : undefined;
  }

  /**
   * Whether a `connection_closed` is about another connection than this event channel's: a publisher of this
   * session, opened again on its own, or one replaced since. Without an id it is this channel's connection.
   */
  #closedElsewhere(connectionId: string | undefined): boolean {
    const own = this.#subscriber?.receipts?.connectionId;
    if (connectionId === undefined || connectionId === own) return false;
    for (const [group, publisher] of this.#publishers) {
      if (publisher.receipts?.connectionId !== connectionId) continue;
      void this.#republish(group, publisher);
      return true;
    }
    // Holding no receipts for the event connection, its id is not known here: it may be this one.
    return own !== undefined;
  }

  /** Opens the WHIP resource of a publisher its node closed for its receipts again, through a new join. */
  async #republish(group: PublishGroup, publisher: PublisherConnection): Promise<void> {
    if (this.#closed || this.#refused.has(publisher)) return;
    this.#refused.add(publisher);
    try {
      await this.#recovering?.catch(() => undefined);
      // A recovery may have replaced it.
      if (this.#closed || this.#publishers.get(group) !== publisher) return;
      const next = await this.#connectPublisherWithRetry(group, publisher.specs(), true);
      await carryTracks(publisher, next);
      if (this.#closed || this.#publishers.get(group) !== publisher) {
        await next.close();
        return;
      }
      this.#publishers.set(group, next);
      await publisher.close();
    } catch (error) {
      this.logger.info("publisher not opened again", { group, error });
      if (!this.#closed && this.#publishers.get(group) === publisher) void this.#recover("receipt_missing", true);
    } finally {
      this.#refused.delete(publisher);
    }
  }

  #connectionReceipts(): RtcReceipts[] {
    return [this.#subscriber, ...this.#publishers.values()].flatMap((item) => (item?.receipts ? [item.receipts] : []));
  }

  // ---- Internals: publishing ----

  #trackAllowed(source: TrackSource): boolean {
    const tracks = this.tokens.current?.claims.tracks;
    return tracks === undefined || tracks.includes(source);
  }

  #requirePublish(source: TrackSource): void {
    if (this.#closed) throw new BeamMediaError("closed", "The session is closed.");
    this.tokens.requireRole("publish");
    if (!this.#trackAllowed(source)) {
      throw new BeamMediaError("token_track_forbidden", `The token does not allow publishing ${source}.`);
    }
  }

  async #capture(
    source: "camera" | "microphone",
    constraints: MediaTrackConstraints | boolean | undefined,
  ): Promise<MediaStreamTrack> {
    this.#requirePublish(source);
    const stream = await captureCamera(
      source === "camera" ? { video: constraints ?? true, audio: false } : { audio: constraints ?? true, video: false },
    );
    const track = source === "camera" ? stream.getVideoTracks()[0] : stream.getAudioTracks()[0];
    if (!track) throw new BeamMediaError("not_found", `No ${source} track was captured.`);
    this.#ownedTracks.add(track);
    return track;
  }

  /**
   * Runs a publish or unpublish of `group` at once when the group is idle, else once the previous one has
   * settled, so that it reads the publisher that one left. Camera and microphone share one WHIP resource: a
   * call that opened its own resource while another was connecting would replace that resource and drop the
   * other call's source.
   */
  #inOrder<T>(group: PublishGroup, run: () => Promise<T>): Promise<T> {
    const previous = this.#groupWork.get(group);
    const result = previous ? previous.then(run) : run();
    const settled = result.then(
      () => undefined,
      () => undefined,
    );
    this.#groupWork.set(group, settled);
    void settled.then(() => {
      if (this.#groupWork.get(group) === settled) this.#groupWork.delete(group);
    });
    return result;
  }

  async #publish(
    source: "camera" | "microphone",
    track: MediaStreamTrack,
    options: { simulcast: boolean; maxBitrateBps?: number },
  ): Promise<void> {
    this.#requirePublish(source);
    const publisher = this.#publishers.get("camera");
    if (publisher?.hasSource(source)) {
      const previous = publisher.track(source);
      await publisher.replaceTrack(source, track);
      if (previous && previous !== track && this.#ownedTracks.has(previous)) {
        previous.stop();
        this.#ownedTracks.delete(previous);
      }
      // The slot was muted while it carried no track (reserved, or unpublished): the new track starts
      // with the user's own state, which others must see.
      const muted = this.#localMuted.get(source) ?? false;
      track.enabled = !muted;
      void this.#sendMute(source, muted);
    } else {
      // Camera and microphone share one WHIP resource. The other source gets a
      // reserved, silent slot when the token allows it, so adding it later is a
      // track swap rather than a new connection.
      const specs: PublishedTrackSpec[] = [];
      for (const item of ["camera", "microphone"] as const) {
        const current = item === source ? track : (publisher?.track(item) ?? null);
        if (item !== source && current === null && !this.#trackAllowed(item)) continue;
        specs.push({
          source: item,
          kind: item === "camera" ? "video" : "audio",
          track: current,
          simulcast: item === "camera" ? (item === source ? options.simulcast : true) : false,
          ...(item === source && options.maxBitrateBps !== undefined ? { maxBitrateBps: options.maxBitrateBps } : {}),
        });
      }
      // A new WHIP resource starts unmuted on the node (its track_published then brings the mute): the track
      // must not send real frames meanwhile when the user muted the source.
      track.enabled = !(this.#localMuted.get(source) ?? false);
      await this.#replaceGroup("camera", specs);
    }
    this.emit("local.published", { source, track });
  }

  async #replaceGroup(group: PublishGroup, specs: PublishedTrackSpec[]): Promise<void> {
    const next = await this.#connectPublisherWithRetry(group, specs);
    const previous = this.#publishers.get(group);
    this.#publishers.set(group, next);
    if (previous) {
      for (const source of previous.sources) {
        const track = previous.track(source);
        if (track && !specs.some((spec) => spec.track === track) && this.#ownedTracks.has(track)) {
          track.stop();
          this.#ownedTracks.delete(track);
        }
      }
      await previous.close();
    }
  }

  /**
   * Whether a `track_muted` of an own track is someone else's doing (an admin's `mute_participant`), to be kept
   * as the user's state. It is not while an own `mute` command is in flight: the event is its echo (the node
   * broadcasts `track_muted` before its `ack`), for example of the mute the SDK sends for a reserved or
   * unpublished slot.
   * An admin's mute of an empty slot is kept, so the next publish starts muted.
   */
  #isOutsideMute(source: TrackSource): boolean {
    return !this.#muteCommands.has(source);
  }

  async #sendMute(source: TrackSource, muted: boolean): Promise<void> {
    const trackId = this.#localTrackIds.get(source);
    const channel = this.#subscriber?.channel;
    if (!trackId || !channel?.open) return;
    this.#muteCommands.set(source, (this.#muteCommands.get(source) ?? 0) + 1);
    try {
      await channel.send({ type: "mute", track_id: trackId, muted });
    } catch (error) {
      if (!muted && isMediaError(error, "forbidden")) {
        // An admin muted the track: the node refuses the unmute, so the source stays muted here too.
        this.#localMuted.set(source, true);
        const track = this.#publishers.get(GROUP_OF[source])?.track(source);
        if (track) track.enabled = false;
        this.logger.info("unmute refused: muted by an admin", { source });
      } else {
        this.logger.debug("mute command failed", error);
      }
    } finally {
      const left = (this.#muteCommands.get(source) ?? 1) - 1;
      if (left > 0) this.#muteCommands.set(source, left);
      else this.#muteCommands.delete(source);
    }
  }

  // ---- Internals: subscriptions ----

  #channel(): SubscriberConnection["channel"] {
    const channel = this.#subscriber?.channel;
    if (!channel?.open) throw new BeamMediaError("closed", "The session is not connected.");
    return channel;
  }

  #freeSlot(kind: "audio" | "video"): string | undefined {
    return this.#subscriber?.slots().find((slot) => slot.kind === kind && !this.#slotTracks.has(slot.mid))?.mid;
  }

  async #sendSubscribe(subscription: Subscription, retried = false): Promise<void> {
    const subscriber = this.#subscriber;
    const info = this.#tracks.get(subscription.trackId);
    if (!subscriber || !info) return;
    let mid = subscription.mid;
    if (mid === null) {
      mid = this.#freeSlot(info.kind) ?? null;
      if (mid === null) {
        await subscriber.addSlots(info.kind, info.kind === "video" ? 2 : 4);
        mid = this.#freeSlot(info.kind) ?? null;
      }
      if (mid === null) throw new BeamMediaError("no_slot", `No ${info.kind} receive slot is free.`);
      this.#slotTracks.set(mid, subscription.trackId);
      subscription.mid = mid;
    }
    const ratio = Math.max(1, Math.min(3, globalThis.devicePixelRatio || 1));
    const size =
      info.kind === "video"
        ? (subscription.options.size ?? this.#options.defaultVideoSize ?? DEFAULT_VIDEO_SIZE)
        : undefined;
    const hidden = subscription.hidden && info.kind === "video";
    try {
      await subscriber.channel.send({
        type: "subscribe",
        track_id: subscription.trackId,
        mid,
        max_spatial: hidden ? 0 : (subscription.options.maxSpatial ?? null),
        max_temporal: hidden ? 0 : (subscription.options.maxTemporal ?? null),
        width: size ? Math.round(size.width * ratio) : null,
        height: size ? Math.round(size.height * ratio) : null,
        rid: null,
      });
    } catch (error) {
      if (!retried && isMediaError(error, "no_slot")) {
        this.#slotTracks.delete(mid);
        subscription.mid = null;
        await subscriber.addSlots(info.kind, 2);
        return this.#sendSubscribe(subscription, true);
      }
      if (subscription.remote === null && this.#slotTracks.get(mid) === subscription.trackId) {
        this.#slotTracks.delete(mid);
        subscription.mid = null;
      }
      throw error;
    }
  }

  #releaseSubscription(subscription: Subscription): void {
    if (subscription.mid !== null && this.#slotTracks.get(subscription.mid) === subscription.trackId) {
      this.#slotTracks.delete(subscription.mid);
    }
    const remote = subscription.remote;
    subscription.mid = null;
    subscription.remote = null;
    if (remote) {
      remote.dispose();
      this.emit("track.unsubscribed", remote);
    }
  }

  #autoSubscribe(info: TrackInfo): void {
    if (info.participantId === this.#localId) return;
    const policy = this.#options.autoSubscribe ?? "all";
    if (policy === "none" || (policy === "audio" && info.kind !== "audio")) return;
    if (this.#subscriptions.has(info.id)) return;
    void this.subscribe(info.id).catch((error: unknown) =>
      this.logger.info("auto-subscribe failed", { track: info.id, error }),
    );
  }

  #bindSlot(mid: string, trackId: string): void {
    const subscriber = this.#subscriber;
    const slot = subscriber?.slot(mid);
    const info = this.#tracks.get(trackId);
    if (!slot || !info) {
      this.logger.debug("slot_assigned for an unknown slot or track", { mid, trackId });
      return;
    }
    const previousTrack = this.#slotTracks.get(mid);
    if (previousTrack && previousTrack !== trackId) {
      const previous = this.#subscriptions.get(previousTrack);
      if (previous) this.#releaseSubscription(previous);
    }
    let subscription = this.#subscriptions.get(trackId);
    if (!subscription) {
      // The node assigned a track we did not ask for (for example after a re-join): keep it.
      subscription = {
        trackId,
        options: {},
        mid,
        remote: null,
        hidden: false,
        identity: this.#participants.get(info.participantId)?.identity ?? "",
        source: info.source,
      };
      this.#subscriptions.set(trackId, subscription);
    }
    if (subscription.remote && subscription.mid === mid) return;
    if (subscription.remote) this.#releaseSubscription(subscription);
    subscription.mid = mid;
    this.#slotTracks.set(mid, trackId);
    subscription.remote = new RemoteTrack(info, slot.transceiver.receiver.track, this);
    this.emit("track.subscribed", subscription.remote);
  }

  #unbindSlot(mid: string): void {
    const trackId = this.#slotTracks.get(mid);
    if (!trackId) return;
    const subscription = this.#subscriptions.get(trackId);
    if (subscription) {
      this.#releaseSubscription(subscription);
      this.#subscriptions.delete(trackId);
    } else {
      this.#slotTracks.delete(mid);
    }
  }

  // ---- Internals: the participant model ----

  #applySnapshot(snapshot: ChannelSnapshot, replace: boolean): void {
    const { welcome } = snapshot;
    this.#localId = welcome.participant_id;
    const previousParticipants = new Map(this.#participants);
    const previousTracks = new Map(this.#tracks);

    // Subscriptions belong to the old connection's slots: release them, keep what was wanted.
    const wanted = replace
      ? [...this.#subscriptions.values()].map((item) => ({
          identity: item.identity,
          source: item.source,
          options: item.options,
          hidden: item.hidden,
        }))
      : [];
    if (replace) {
      for (const subscription of this.#subscriptions.values()) this.#releaseSubscription(subscription);
      this.#subscriptions.clear();
      this.#slotTracks.clear();
    }

    this.#participants.clear();
    for (const wire of snapshot.participants)
      this.#participants.set(wire.participant_id, toParticipant(wire, this.#localId));
    if (!this.#participants.has(this.#localId)) {
      this.#participants.set(this.#localId, {
        id: this.#localId,
        identity: welcome.identity,
        name: this.tokens.current?.claims.name ?? null,
        role: welcome.role,
        meta: this.tokens.current?.claims.meta ?? null,
        joinedAtMs: welcome.ts_ms,
        isLocal: true,
        kind: this.#localKind(),
        activities: [],
      });
    }
    this.#tracks.clear();
    this.#localTrackIds.clear();
    for (const wire of snapshot.tracks) {
      const info = toTrack(wire);
      this.#tracks.set(info.id, info);
      if (info.participantId === this.#localId) this.#localTrackIds.set(info.source, info.id);
    }
    if (welcome.listeners !== this.#listeners) {
      this.#listeners = welcome.listeners;
      this.emit("listeners.changed", { count: this.#listeners });
    }

    if (replace) {
      const byIdentity = new Map([...this.#participants.values()].map((item) => [item.identity, item]));
      for (const old of previousParticipants.values()) {
        if (old.isLocal) continue;
        const now = byIdentity.get(old.identity);
        if (!now) this.emit("participant.left", { participant: old, reason: "left" });
        else if (
          now.id !== old.id ||
          now.role !== old.role ||
          now.kind !== old.kind ||
          !sameActivities(now.activities, old.activities)
        )
          this.emit("participant.updated", now);
      }
      const oldIdentities = new Set([...previousParticipants.values()].map((item) => item.identity));
      for (const participant of this.#participants.values()) {
        if (!participant.isLocal && !oldIdentities.has(participant.identity))
          this.emit("participant.joined", participant);
      }
      for (const old of previousTracks.values()) if (!this.#tracks.has(old.id)) this.emit("track.unpublished", old);
      for (const info of this.#tracks.values()) if (!previousTracks.has(info.id)) this.emit("track.published", info);
    } else {
      for (const participant of this.#participants.values()) {
        if (!participant.isLocal) this.emit("participant.joined", participant);
      }
      for (const info of this.#tracks.values())
        if (info.participantId !== this.#localId) this.emit("track.published", info);
    }

    // Restore what was received before the reconnect, then the auto-subscribe policy.
    for (const item of wanted) {
      const info = [...this.#tracks.values()].find(
        (track) =>
          track.source === item.source && this.#participants.get(track.participantId)?.identity === item.identity,
      );
      if (!info) continue;
      const subscription: Subscription = {
        trackId: info.id,
        options: item.options,
        mid: null,
        remote: null,
        hidden: item.hidden,
        identity: item.identity,
        source: item.source,
      };
      this.#subscriptions.set(info.id, subscription);
      void this.#sendSubscribe(subscription).catch((error) => this.logger.info("re-subscribe failed", error));
    }
    for (const info of this.#tracks.values()) this.#autoSubscribe(info);
    for (const [source, muted] of this.#localMuted) if (muted) void this.#sendMute(source, true);
    const before = new Map([...previousParticipants.values()].map((item) => [item.identity, item.activities]));
    for (const participant of this.#participants.values())
      this.#activitiesChanged(participant, before.get(participant.identity) ?? []);
  }

  /** Emits `activities.changed` when a participant's activities differ from `previous`. */
  #activitiesChanged(participant: Participant, previous: readonly ParticipantActivity[]): void {
    if (sameActivities(participant.activities, previous)) return;
    this.emit("activities.changed", { participant, activities: participant.activities, previous });
  }

  #onEvent(event: LiveEvent): void {
    switch (event.type) {
      case "listener_count":
        this.#listeners = event.listeners;
        this.emit("listeners.changed", { count: event.listeners });
        return;
      case "participant_joined":
      case "participant_updated": {
        const participant = toParticipant(event.participant, this.#localId);
        const previous = this.#participants.get(participant.id);
        this.#participants.set(participant.id, participant);
        if (participant.isLocal) {
          if (previous?.role !== participant.role || !sameActivities(previous.activities, participant.activities))
            this.emit("participant.updated", participant);
        } else {
          this.emit(
            previous || event.type === "participant_updated" ? "participant.updated" : "participant.joined",
            participant,
          );
        }
        this.#activitiesChanged(participant, previous?.activities ?? []);
        return;
      }
      case "participant_left": {
        const participant = this.#participants.get(event.participant_id);
        this.#participants.delete(event.participant_id);
        for (const info of [...this.#tracks.values()]) {
          if (info.participantId !== event.participant_id) continue;
          this.#tracks.delete(info.id);
          const subscription = this.#subscriptions.get(info.id);
          if (subscription) {
            this.#releaseSubscription(subscription);
            this.#subscriptions.delete(info.id);
          }
          this.emit("track.unpublished", info);
        }
        if (participant) this.emit("participant.left", { participant, reason: event.reason as ParticipantLeftReason });
        this.#e2ee?.participantLeft();
        return;
      }
      case "track_published": {
        const info = toTrack(event.track);
        this.#tracks.set(info.id, info);
        if (info.participantId === this.#localId) {
          this.#localTrackIds.set(info.source, info.id);
          const publisher = this.#publishers.get(GROUP_OF[info.source]);
          // A reserved slot (no track yet) or a muted source shows as muted to everyone.
          if (this.#localMuted.get(info.source) || (publisher && publisher.track(info.source) === null)) {
            void this.#sendMute(info.source, true);
          }
          return;
        }
        this.emit("track.published", info);
        this.#autoSubscribe(info);
        return;
      }
      case "track_unpublished": {
        const info = this.#tracks.get(event.track_id);
        this.#tracks.delete(event.track_id);
        const subscription = this.#subscriptions.get(event.track_id);
        if (subscription) {
          this.#releaseSubscription(subscription);
          this.#subscriptions.delete(event.track_id);
        }
        if (info && info.participantId === this.#localId) {
          if (this.#localTrackIds.get(info.source) === info.id) this.#localTrackIds.delete(info.source);
        } else if (info) {
          this.emit("track.unpublished", info);
        }
        return;
      }
      case "track_muted": {
        const info = this.#tracks.get(event.track_id);
        if (!info) return;
        const next = { ...info, muted: event.muted };
        this.#tracks.set(info.id, next);
        this.#subscriptions.get(info.id)?.remote?.update(next);
        if (info.participantId === this.#localId && this.#isOutsideMute(info.source)) {
          this.#localMuted.set(info.source, event.muted);
        }
        this.emit("track.muted", next);
        return;
      }
      case "active_speakers":
        this.#speakers = event.speakers.map((speaker) => ({
          participantId: speaker.participant_id,
          trackId: speaker.track_id,
          levelDbov: speaker.level_dbov,
        }));
        this.#dominantId = event.dominant_id;
        this.emit("speakers.changed", { speakers: this.#speakers, dominantId: this.#dominantId });
        return;
      case "slot_assigned":
        this.#bindSlot(event.mid, event.track_id);
        return;
      case "slot_released":
        this.#unbindSlot(event.mid);
        return;
      case "layer_changed":
        this.emit("layer.changed", {
          trackId: event.track_id,
          spatial: event.layer.spatial,
          temporal: event.layer.temporal,
          reason: event.reason,
        });
        return;
      case "migrate": {
        if (this.#migrateTimer !== undefined) return;
        const node = this.#subscriber?.nodeId;
        // Spread the re-joins of everyone on the node over the allowed delay.
        const wait = Math.floor(Math.random() * Math.max(0, event.after_ms) * 0.8);
        this.#migrateTimer = setTimeout(() => {
          this.#migrateTimer = undefined;
          if (event.reason === "drain" && node) this.#excluded.add(node, this.#subscriberEpoch);
          void this.#recover(`migrate (${event.reason})`, true);
        }, wait);
        return;
      }
      case "kicked":
        void this.#close("kicked");
        return;
      case "connection_closed":
        if (this.#closedElsewhere(event.connection_id)) return;
        if (RECEIPT_CLOSE_REASONS.has(event.reason)) {
          void this.#recover(event.reason, true);
        } else if (event.reason === "draining") {
          const node = this.#subscriber?.nodeId;
          if (node) this.#excluded.add(node, this.#subscriberEpoch);
          void this.#recover("node draining", true);
        } else {
          void this.#close(event.reason as CloseReason);
        }
        return;
    }
  }

  // ---- Internals: recovery ----

  /**
   * Single-flight recovery. `rejoin: false` tries an ICE restart first; a
   * request arriving while one runs is merged into a follow-up run. `from` is
   * the connection whose failure asks for it.
   */
  async #recover(reason: string, rejoin: boolean, from?: RTCPeerConnection): Promise<void> {
    if (this.#closed) return;
    if (this.#recovering) {
      const queued = this.#recoverAgain;
      const sources = from === undefined || queued?.from === null ? null : new Set([...(queued?.from ?? []), from]);
      this.#recoverAgain = { reason, rejoin: rejoin || (queued?.rejoin ?? false), from: sources };
      return this.#recovering;
    }
    this.#recovering = this.#runRecovery(reason, rejoin).finally(() => {
      this.#recovering = undefined;
      const again = this.#recoverAgain;
      this.#recoverAgain = undefined;
      if (!again || this.#closed) return;
      // A follow-up asked for by connections the recovery has replaced since speaks of them, not of the new
      // ones: running it would ICE-restart the publisher just opened on the recovered SFU and re-join
      // excluding that SFU.
      if (again.from !== null && ![...again.from].some((pc) => this.#isLive(pc))) {
        this.logger.debug("follow-up recovery dropped: its connections were replaced", { reason: again.reason });
        return;
      }
      void this.#recover(again.reason, again.rejoin);
    });
    return this.#recovering;
  }

  /** Whether `pc` is one of the session's current connections. */
  #isLive(pc: RTCPeerConnection): boolean {
    if (this.#subscriber && this.#isCurrent(this.#subscriber) && this.#subscriber.peerConnection === pc) return true;
    for (const publisher of this.#publishers.values()) if (publisher.peerConnection === pc) return true;
    return false;
  }

  async #runRecovery(reason: string, rejoinFirst: boolean): Promise<void> {
    this.logger.info("reconnecting", { reason });
    this.#setState("reconnecting");
    this.emit("reconnecting", { reason });
    const timeoutMs = this.#options.reconnectTimeoutMs ?? 60_000;
    const deadline = Date.now() + timeoutMs;
    // Excluded nodes get a second chance soon (and after a third of the deadline at the latest): a join that
    // sends exclusions waits that long on topology_pending, so a wrong exclusion (the only origin, healthy)
    // cannot hold the recovery. A node restarted in place keeps its epoch, so its exclusion never lapses by
    // itself.
    const secondChanceMs = Math.min(SECOND_CHANCE_MS, Math.max(1_000, Math.floor(timeoutMs / 3)));
    let excludingSince: number | undefined;
    let rejoin = rejoinFirst;
    // The node that failed is excluded once for this recovery, with the epoch it failed in, so that the second
    // chance below can lift it.
    let excludedPrevious = false;
    for (let attempt = 0; !this.#closed && Date.now() < deadline; attempt += 1) {
      try {
        await whenOnline(this.#abort.signal);
        if (!rejoin) {
          await this.#restartIce();
          this.#setState("connected");
          this.emit("reconnected", { migrated: false });
          return;
        }
        const previousNode = this.#subscriber?.nodeId;
        // The subscriber's node is excluded only when the subscriber's own connection failed. A publisher
        // that fails while the subscriber's ICE to the same node is healthy says nothing about the node, and
        // excluding it at the current epoch leaves a publisher no origin: the directory answers
        // topology_pending until the deadline.
        const subscriberHealthy =
          this.#subscriber !== undefined &&
          reason !== "event channel closed" &&
          iceHealthy(this.#subscriber.peerConnection.iceConnectionState);
        if (
          previousNode &&
          !excludedPrevious &&
          !subscriberHealthy &&
          reason !== "manual" &&
          !RECEIPT_CLOSE_REASONS.has(reason) &&
          !reason.startsWith("migrate")
        ) {
          this.#excluded.add(previousNode, this.#subscriberEpoch);
          excludedPrevious = true;
        }
        const exclusions = this.#excluded.request();
        const excluding = exclusions.excludeNodeIds.length > 0;
        if (excluding) excludingSince ??= Date.now();
        const join = await this.directory.join(this.tokens, {
          transport: "rtc",
          excludeNodeIds: exclusions.excludeNodeIds,
          ...(exclusions.excludeEpoch !== undefined ? { excludeEpoch: exclusions.excludeEpoch } : {}),
          ...(excluding
            ? {
                maxWaitMs: Math.max(
                  0,
                  Math.min(secondChanceMs - (Date.now() - (excludingSince ?? Date.now())), deadline - Date.now()),
                ),
              }
            : {}),
          reason: "reconnect",
          signal: this.#abort.signal,
        });
        await this.#switchTo(join);
        const migrated = this.#subscriber?.nodeId !== previousNode;
        if (migrated) this.#edgeSwitches += 1;
        this.#setState("connected");
        this.emit("reconnected", { migrated });
        return;
      } catch (error) {
        if (this.#closed) return;
        if (isMediaError(error) && FATAL_CODES.has(error.mediaCode)) {
          const code = error.mediaCode;
          const reason: CloseReason =
            code === "token_revoked"
              ? "token_revoked"
              : code === "token_expired"
                ? "token_expired"
                : code === "session_ended" || code === "session_not_found"
                  ? "session_ended"
                  : "error";
          await this.#close(reason, error);
          return;
        }
        this.logger.info("reconnect attempt failed", { attempt, rejoin, error });
        rejoin = true;
        const wait = Math.min(5_000, 250 * 2 ** attempt) * (0.5 + Math.random() / 2);
        await sleep(Math.min(wait, Math.max(0, deadline - Date.now())), this.#abort.signal).catch(() => undefined);
        // Excluded nodes get a second chance once every ranked node failed, or once they were excluded for
        // a third of the deadline.
        if (
          (attempt > 0 && attempt % 3 === 0) ||
          (excludingSince !== undefined && Date.now() - excludingSince >= secondChanceMs)
        ) {
          if (this.#excluded.size > 0) this.logger.info("excluded nodes get a second chance", { attempt });
          this.#excluded.clear();
          excludingSince = undefined;
        }
      }
    }
    if (!this.#closed) {
      await this.#close(
        "connection_failed",
        new BeamMediaError("connection_failed", "Could not reconnect to the session."),
      );
    }
  }

  async #restartIce(): Promise<void> {
    const targets: { restart: () => Promise<void>; pc: RTCPeerConnection }[] = [];
    if (this.#subscriber) {
      const subscriber = this.#subscriber;
      targets.push({ restart: () => subscriber.restartIce(this.#abort.signal), pc: subscriber.peerConnection });
    }
    for (const publisher of this.#publishers.values()) {
      if (this.#refused.has(publisher)) continue;
      targets.push({ restart: () => publisher.restartIce(this.#abort.signal), pc: publisher.peerConnection });
    }
    // A connection still establishing (`new`, `checking`) is waited for, never restarted: a restart in the
    // middle of its first checks only replaces credentials the node has just learned.
    const establishing = targets.filter((target) => iceEstablishing(target.pc.iceConnectionState));
    const broken = targets.filter(
      (target) => !iceHealthy(target.pc.iceConnectionState) && !iceEstablishing(target.pc.iceConnectionState),
    );
    if (broken.length === 0 && establishing.length === 0) return;
    await Promise.all([
      ...broken.map(async (target) => {
        await target.restart();
        await iceConnected(target.pc, ICE_RESTART_TIMEOUT_MS);
      }),
      ...establishing.map((target) => iceConnected(target.pc, ICE_RESTART_TIMEOUT_MS)),
    ]);
  }

  async #switchTo(join: JoinResponse): Promise<void> {
    const previousJoin = this.#join;
    this.#join = join;
    const previous = this.#subscriber;
    if (previous) this.#retiring.add(previous);
    try {
      const { subscriber, snapshot } = await this.#connectSubscriber(join);
      this.#subscriber = subscriber;
      this.#subscriberEpoch = join.topology_epoch;
      this.#applySnapshot(snapshot, true);
      subscriber.channel.release();
      this.#resetStats();
    } catch (error) {
      this.#join = previousJoin;
      if (previous) this.#retiring.delete(previous);
      throw error;
    }
    if (previous) void previous.close().finally(() => this.#retiring.delete(previous));
    this.#startBeacons();
    this.#startSealingFor(join);
    // Publishers keep their tracks; a new WHIP resource on the (possibly new) origin carries them.
    for (const [group, publisher] of [...this.#publishers]) {
      if (!this.canPublish) {
        this.#publishers.delete(group);
        await publisher.close();
        continue;
      }
      const healthy = iceHealthy(publisher.peerConnection.iceConnectionState);
      // The same node id may name a new placement (S56): compare the endpoint, whose host is the Worker's.
      const sameOrigin = ranked(join.rtc?.publish)[0]?.url === publisher.endpoint;
      if (healthy && sameOrigin) continue;
      const next = await this.#connectPublisher(group, publisher.specs());
      const current = this.#publishers.get(group);
      if (!current) {
        // Unpublished meanwhile.
        await next.close();
        continue;
      }
      if (current !== publisher) {
        // Opened again for its receipts meanwhile.
        await carryTracks(current, next);
        await current.close();
      }
      this.#publishers.set(group, next);
      await publisher.close();
    }
  }

  // ---- Internals: beacons and teardown ----

  #startBeacons(): void {
    this.#beacons.start({
      url: this.#join.beacon.url,
      interval_ms: this.#join.beacon.interval_ms,
      session_id: this.#join.session_id,
    });
  }

  async #sample(): Promise<BeaconSample | null> {
    const subscriber = this.#subscriber;
    if (!subscriber || this.#state !== "connected") return null;
    let report: RTCStatsReport;
    try {
      report = await subscriber.peerConnection.getStats();
    } catch {
      return null;
    }
    const totals = { bytes: 0, lost: 0, received: 0, decoded: 0, dropped: 0, freezes: 0, freezeS: 0 };
    let rtt: number | null = null;
    const jitters: number[] = [];
    report.forEach((stat: Record<string, unknown>) => {
      if (stat.type === "inbound-rtp") {
        totals.bytes += Number(stat.bytesReceived ?? 0);
        totals.lost += Number(stat.packetsLost ?? 0);
        totals.received += Number(stat.packetsReceived ?? 0);
        if (stat.kind === "video") {
          totals.decoded += Number(stat.framesDecoded ?? 0);
          totals.dropped += Number(stat.framesDropped ?? 0);
          totals.freezes += Number(stat.freezeCount ?? 0);
          totals.freezeS += Number(stat.totalFreezesDuration ?? 0);
        }
        if (typeof stat.jitter === "number") jitters.push(stat.jitter);
      } else if (
        stat.type === "candidate-pair" &&
        stat.nominated === true &&
        typeof stat.currentRoundTripTime === "number"
      ) {
        rtt = stat.currentRoundTripTime * 1000;
      }
    });
    const delta = (key: string, value: number): number => {
      const previous = this.#lastStats.get(key) ?? 0;
      this.#lastStats.set(key, value);
      return Math.max(0, value - previous);
    };
    const now = Date.now();
    const periodMs = delta("time", now) || this.#join.beacon.interval_ms;
    const bytes = delta("bytes", totals.bytes);
    const lost = delta("lost", totals.lost);
    const received = delta("received", totals.received);
    const edgeSwitches = delta("switches", this.#edgeSwitches);
    if (rtt !== null) this.directory.rtt.record(subscriber.region, rtt);
    return {
      node_id: subscriber.nodeId,
      transport: "rtc",
      bytes_received: bytes,
      media_ms: Math.min(periodMs, 600_000),
      stalls: delta("freezes", totals.freezes),
      stall_ms: delta("freezeMs", totals.freezeS * 1000),
      rtt_ms: rtt,
      jitter_ms: jitters.length > 0 ? Math.max(...jitters) * 1000 : null,
      packet_loss_ppm: received + lost > 0 ? (lost / (received + lost)) * 1_000_000 : null,
      latency_ms: null,
      frames_decoded: delta("decoded", totals.decoded),
      frames_dropped: delta("dropped", totals.dropped),
      bitrate_bps: periodMs > 0 ? (bytes * 8 * 1000) / periodMs : null,
      rendition_id: null,
      edge_switches: edgeSwitches,
    };
  }

  /** Beacon baselines for a new subscriber connection (its counters start at zero). */
  #resetStats(): void {
    this.#lastStats = new Map([
      ["time", Date.now()],
      ["switches", this.#edgeSwitches],
    ]);
  }

  #setState(state: SessionState): void {
    if (this.#state === state) return;
    this.#state = state;
    this.emit("state.changed", { state });
  }

  async #teardown(): Promise<void> {
    if (typeof window !== "undefined" && typeof window.removeEventListener === "function") {
      window.removeEventListener("pagehide", this.#onPageHide);
      window.document?.removeEventListener("visibilitychange", this.#onVisibility);
    }
    this.#abort.abort();
    if (this.#migrateTimer !== undefined) clearTimeout(this.#migrateTimer);
    for (const timer of this.#iceTimers.values()) clearTimeout(timer);
    this.#iceTimers.clear();
    this.#beacons.stop();
    for (const subscription of this.#subscriptions.values()) this.#releaseSubscription(subscription);
    this.#subscriptions.clear();
    const closing: Promise<void>[] = [];
    if (this.#subscriber) closing.push(this.#subscriber.close());
    for (const publisher of this.#publishers.values()) closing.push(publisher.close());
    this.#subscriber = undefined;
    this.#publishers.clear();
    await Promise.allSettled(closing);
    this.#e2ee?.close();
    for (const track of this.#ownedTracks) track.stop();
    this.#ownedTracks.clear();
  }

  async #close(reason: CloseReason, error?: BeamMediaError): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    // The teardown (its DELETEs) does not wait for the last beacon: on pagehide the page is gone
    // long before getStats and the beacon POST complete. That final beacon (the partial period
    // since the last tick) is best effort and is lost on unload: it cannot be sampled
    // synchronously, and the last tick's sample is already reported (its counters are deltas).
    const flushed = this.#beacons.flush();
    await this.#teardown();
    await flushed;
    this.#setState("closed");
    if (error) this.emit("error", error);
    this.emit("closed", { reason, ...(error ? { error } : {}) });
  }

  /** @internal For subclasses: the join response currently in use. */
  protected get join(): JoinResponse {
    return this.#join;
  }

  /** @internal For subclasses: swaps in a newer join (stage promotion). */
  protected useJoin(join: JoinResponse): void {
    this.#join = join;
    this.#excluded.observe(join.topology_epoch);
    this.#startBeacons();
    // A listener promoted in a recorded e2ee stage: only its publish join carries the recording key, so its
    // controller, made at the listener's join, starts sealing now, if the app pinned or approved that key.
    this.#startSealingFor(join);
  }

  #startSealingFor(join: JoinResponse): void {
    void this.#sealForJoin(join).catch((error) => this.logger.warn("recording key sealing failed", error));
  }
}

/** Gives `next` the tracks that were swapped on `previous` while `next` was being opened. */
async function carryTracks(previous: PublisherConnection, next: PublisherConnection): Promise<void> {
  for (;;) {
    const source = previous.sources.find((item) => previous.track(item) !== next.track(item));
    if (source === undefined) return;
    await next.replaceTrack(source, previous.track(source));
  }
}

function iceHealthy(state: RTCIceConnectionState): boolean {
  return state === "connected" || state === "completed";
}

function iceEstablishing(state: RTCIceConnectionState): boolean {
  return state === "new" || state === "checking";
}

function iceConnected(pc: RTCPeerConnection, timeoutMs: number): Promise<void> {
  if (pc.iceConnectionState === "connected" || pc.iceConnectionState === "completed") return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      pc.removeEventListener("iceconnectionstatechange", onChange);
      reject(new BeamMediaError("ice_failed", "ICE did not reconnect after the restart."));
    }, timeoutMs);
    const onChange = (): void => {
      const state = pc.iceConnectionState;
      if (state === "connected" || state === "completed") {
        clearTimeout(timer);
        pc.removeEventListener("iceconnectionstatechange", onChange);
        resolve();
      } else if (state === "failed" || state === "closed") {
        clearTimeout(timer);
        pc.removeEventListener("iceconnectionstatechange", onChange);
        reject(new BeamMediaError("ice_failed", "ICE failed after the restart."));
      }
    };
    pc.addEventListener("iceconnectionstatechange", onChange);
  });
}
