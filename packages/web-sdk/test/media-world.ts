/**
 * A fake media deployment for session tests: the directory (`POST /v1/media/join`, with the S56 exclusion
 * rule), SFU placements serving WHEP/WHIP and the `beam.events.v1` channel, and the browser's WebRTC objects.
 *
 * Only what `RealtimeSession` touches is modelled. An SFU keeps each track's `muted` flag the way the real
 * one does: it changes on a `mute` command (or an admin's mute) and is
 * broadcast as `track_muted` on every channel, the publisher's own included.
 *
 * ICE is modelled by credentials: a connection reaches `connected` only while its local ufrag is the one
 * its resource on the node runs and its remote ufrag is the node's, and the placement is alive. A WHIP or
 * WHEP `PATCH` behaves like the earlier SFU: a fragment whose ufrag is
 * not the resource's is an ICE restart (`200` with the node's new credentials), any other fragment is a
 * trickle (`204`); no `ETag`. With `world.sfu = "s58"` it behaves like the SFU of S58:
 * answers carry the resource's `ETag`, new credentials restart only with `If-Match: *` or none, a trickle
 * naming the resource with new credentials gets `422`, and a `*` restart repeating the running credentials
 * gets `200` with the node's credentials. `gatherMs` > 0 makes gathering take that long, with a host
 * candidate at once, as a browser does.
 */

import { b64url } from "../src/media/contracts/encoding.js";
import {
  ReceiptConnection,
  ReceiptError,
  mintReceiptGrant,
  receiptGrantFor,
  receiptWireError,
  verifyReceiptGrant,
} from "../src/media/contracts/receipts.js";
import { mintToken, parseTokenUnverified, participantKind } from "../src/media/contracts/token.js";
import type { TokenClaims } from "../src/media/contracts/token.js";

export const SESSION_ID = "msn_test0000000000000000000000";
export const PROJECT_ID = "mprj_test0000000000000000000000";
const DIRECTORY_URL = "https://directory.test";

let counter = 0;
const nextId = (prefix: string): string => `${prefix}${(++counter).toString().padStart(22, "0")}`;

interface WorldTrack {
  track_id: string;
  participant_id: string;
  kind: "audio" | "video";
  source: string;
  codec: "opus" | "vp8";
  muted: boolean;
  layers: [];
}

interface BoundChannel {
  channel: FakeDataChannel;
  participantId: string;
  seq: number;
}

/** One placement of the node `sfu-1` on a Worker. */
export class Placement {
  readonly host: string;
  alive = true;
  readonly tracks = new Map<string, WorldTrack>();
  readonly participants = new Map<
    string,
    {
      participant_id: string;
      identity: string;
      role: string;
      joined_at_ms: number;
      /** S63/S65, as the SFU carries them. */
      kind: "human" | "bot";
      activities: string[];
    }
  >();
  readonly channels: BoundChannel[] = [];
  /** WHIP/WHEP resources by id: the client's ufrag the node runs, and the node's own. */
  readonly resources = new Map<
    string,
    { clientUfrag: string; serverUfrag: string; serverPwd: string; deleted: boolean }
  >();
  /** Receipt-bound connections (S68) by their id, as a node keeps them. */
  readonly bound = new Map<string, BoundReceipts>();
  /** How receipts reached the node. */
  readonly receiptsBy: ("channel" | "http")[] = [];
  /** ICE restarts the node performed (a PATCH with credentials it did not run). */
  restarts = 0;
  /** Every PATCH: its If-Match and the status answered. */
  readonly patches: { ifMatch: string | null; status: number }[] = [];
  readonly #whip = new Map<string, string[]>();
  readonly #world: MediaWorld;

  constructor(world: MediaWorld, worker: string) {
    this.#world = world;
    this.host = `${worker}.edge.example.net`;
  }

  url(kind: "whip" | "whep"): string {
    return `https://${this.host}/v1/rtc/${SESSION_ID}/${kind}`;
  }

  /** The tracks a listener sees, by source, for the participant with `identity`. */
  tracksOf(identity: string): Record<string, WorldTrack> {
    const participant = this.participants.get(identity);
    const out: Record<string, WorldTrack> = {};
    for (const track of this.tracks.values())
      if (track.participant_id === participant?.participant_id) out[track.source] = track;
    return out;
  }

  /** An admin's `mute_participant` (server side). */
  /** Tracks an admin muted: the publisher may not unmute them (`forbidden`, as `roommedia/sfu`). */
  readonly serverMuted = new Set<string>();

  adminMute(trackId: string): void {
    const track = this.tracks.get(trackId);
    if (track) this.serverMuted.add(trackId);
    if (track && !track.muted) {
      track.muted = true;
      this.#broadcast({
        type: "track_muted",
        track_id: track.track_id,
        participant_id: track.participant_id,
        muted: true,
      });
    }
  }

  #participant(identity: string, role: string, kind?: string): string {
    let participant = this.participants.get(identity);
    if (!participant) {
      const bot = kind === "bot" || this.#world.bots.has(identity);
      participant = {
        participant_id: nextId("p_"),
        identity,
        role,
        joined_at_ms: Date.now(),
        kind: bot ? "bot" : "human",
        activities: [],
      };
      this.participants.set(identity, participant);
    }
    return participant.participant_id;
  }

  #send(bound: BoundChannel, message: Record<string, unknown>): void {
    if (bound.channel.readyState !== "open") return;
    bound.seq += 1;
    bound.channel.deliver(JSON.stringify({ ...message, seq: bound.seq, ts_ms: Date.now() }));
  }

  #broadcast(message: Record<string, unknown>): void {
    for (const bound of this.channels) this.#send(bound, message);
  }

  /** Registers a resource for `offer` and answers with the node's credentials. */
  #resource(kind: "whip" | "whep", offer: string): { id: string; answer: string } {
    const id = nextId("r_");
    const client = ufragOf(offer);
    const server = nextCredentials("s");
    this.resources.set(id, {
      clientUfrag: client ?? "",
      serverUfrag: server.ufrag,
      serverPwd: server.pwd,
      deleted: false,
    });
    return { id, answer: answerSdp(server) };
  }

  /** Whether a connection with these credentials reaches this node. */
  reaches(localUfrag: string | null, remoteUfrag: string | null): boolean {
    if (!this.alive || !localUfrag || !remoteUfrag) return false;
    for (const resource of this.resources.values())
      if (!resource.deleted && resource.serverUfrag === remoteUfrag && resource.clientUfrag === localUfrag) return true;
    return false;
  }

  /** `PATCH` of a resource, as an SFU from before S58 (or an S58 one) answers it. */
  patch(path: string, fragment: string, ifMatch: string | null): Response {
    const response = this.#patch(path, fragment, ifMatch);
    this.patches.push({ ifMatch, status: response.status });
    return response;
  }

  #patch(path: string, fragment: string, ifMatch: string | null): Response {
    const id = path.split("/").at(-1) ?? "";
    const resource = this.resources.get(id);
    if (!resource || resource.deleted) return jsonResponse(404, { error: "resource_gone", detail: null });
    const ufrag = ufragOf(fragment);
    const s58 = this.#world.sfu === "s58";
    const wildcard = ifMatch === "*" || ifMatch === '"*"';
    const restart = !s58 || ifMatch === null || wildcard;
    const fragmentHeaders = { "content-type": "application/trickle-ice-sdpfrag", ...(s58 ? { etag: etagOf(id) } : {}) };
    if (ufrag && ufrag !== resource.clientUfrag) {
      if (!restart) return jsonResponse(422, { error: "invalid_request", detail: "not the resource's ICE session" });
      const server = nextCredentials("s");
      resource.clientUfrag = ufrag;
      resource.serverUfrag = server.ufrag;
      resource.serverPwd = server.pwd;
      this.restarts += 1;
      this.#world.reevaluate();
      return new Response(fragmentOf(server), { status: 200, headers: fragmentHeaders });
    }
    if (s58 && ufrag && wildcard)
      return new Response(fragmentOf({ ufrag: resource.serverUfrag, pwd: resource.serverPwd }), {
        status: 200,
        headers: fragmentHeaders,
      });
    return new Response(null, { status: 204 });
  }

  whep(claims: TokenClaims, offer: string): Response {
    const channel = this.#world.takeChannel();
    const participantId = this.#participant(claims.identity, claims.role, claims.kind);
    const bound: BoundChannel = { channel, participantId, seq: 0 };
    this.channels.push(bound);
    channel.onCommand = (command) => this.#command(bound, command);
    setTimeout(() => {
      channel.open();
      this.#send(bound, {
        type: "welcome",
        participant_id: participantId,
        identity: claims.identity,
        role: claims.role,
        session_id: SESSION_ID,
        node_id: "sfu-1",
        topology_epoch: this.#world.epoch,
        participants: [...this.participants.values()].map(wireParticipant),
        tracks: [...this.tracks.values()],
        listeners: 0,
        snapshot_complete: true,
      });
    }, 0);
    const { id, answer } = this.#resource("whep", offer);
    return created(`/v1/rtc/${SESSION_ID}/whep/${id}`, answer, this.#world.sfu === "s58" ? etagOf(id) : undefined);
  }

  whip(claims: TokenClaims, sources: string, offer: string): Response {
    const participantId = this.#participant(claims.identity, claims.role, claims.kind);
    const { id: resource, answer } = this.#resource("whip", offer);
    const ids: string[] = [];
    for (const pair of sources.split(",").filter(Boolean)) {
      const source = pair.split("=")[1] ?? "";
      const kind = source === "microphone" || source === "screen_audio" || source === "music" ? "audio" : "video";
      const track: WorldTrack = {
        track_id: nextId("t_"),
        participant_id: participantId,
        kind,
        source,
        codec: kind === "audio" ? "opus" : "vp8",
        muted: false,
        layers: [],
      };
      this.tracks.set(track.track_id, track);
      ids.push(track.track_id);
      this.#broadcast({ type: "track_published", track });
    }
    this.#whip.set(resource, ids);
    return created(
      `/v1/rtc/${SESSION_ID}/whip/${resource}`,
      answer,
      this.#world.sfu === "s58" ? etagOf(resource) : undefined,
    );
  }

  deleteResource(path: string): void {
    const resource = path.split("/").at(-1) ?? "";
    const entry = this.resources.get(resource);
    if (entry) entry.deleted = true;
    for (const trackId of this.#whip.get(resource) ?? []) {
      const track = this.tracks.get(trackId);
      if (!track) continue;
      this.tracks.delete(trackId);
      this.#broadcast({ type: "track_unpublished", track_id: trackId, participant_id: track.participant_id });
    }
    this.#whip.delete(resource);
  }

  /** Every command the node received, in order. */
  readonly commands: Record<string, unknown>[] = [];

  /** The ids of its WHIP resources. */
  whipResources(): string[] {
    return [...this.#whip.keys()];
  }

  /** Takes a receipt of any bound connection here; null when accepted, else the wire error. */
  async takeReceipt(value: string, by: "channel" | "http"): Promise<string | null> {
    this.receiptsBy.push(by);
    if (this.#world.hangReceipts) return new Promise(() => undefined);
    const payload = JSON.parse(atob(value.split(".")[1]!.replace(/-/g, "+").replace(/_/g, "/"))) as {
      connection: string;
    };
    const entry = this.bound.get(payload.connection);
    if (!entry) return "receipt_connection";
    try {
      await entry.connection.accept(value, Date.now(), { connected_ms: 0, media_bytes: 0 });
      entry.accepted.push(payload as unknown as Record<string, unknown>);
      return null;
    } catch (error) {
      if (error instanceof ReceiptError) return receiptWireError(error.code);
      throw error;
    }
  }

  /** Enforcement on a WHIP connection: only the event names it, its channel goes on (A2). */
  refusePublisher(connectionId: string): void {
    for (const bound of [...this.channels])
      this.#send(bound, { type: "connection_closed", reason: "receipt_missing", connection_id: connectionId });
  }

  /** Enforcement: the node ends the event connection for its receipts (11.7). */
  refuse(reason: "receipt_missing" | "receipt_mismatch", connectionId?: string): void {
    for (const bound of [...this.channels]) {
      this.#send(bound, {
        type: "connection_closed",
        reason,
        ...(connectionId !== undefined ? { connection_id: connectionId } : {}),
      });
      setTimeout(() => bound.channel.drop(), 5);
    }
  }

  #command(bound: BoundChannel, command: Record<string, unknown>): void {
    const id = command.id as string;
    this.commands.push(command);
    if (command.type === "receipt") {
      void this.takeReceipt(command.receipt as string, "channel").then((code) =>
        this.#send(bound, code ? { type: "error", id, code, detail: null } : { type: "ack", id }),
      );
      return;
    }
    if (command.type === "set_activities") {
      // As roommedia/sfu (S65): recording and transcribing are for bots; the set replaces the previous one.
      const participant = [...this.participants.values()].find((item) => item.participant_id === bound.participantId);
      const activities = command.activities as string[];
      if (!participant) return this.#send(bound, { type: "error", id, code: "forbidden", detail: null });
      if (participant.kind !== "bot" && activities.some((item) => item === "recording" || item === "transcribing")) {
        this.#send(bound, { type: "error", id, code: "forbidden", detail: "for bot participants only" });
        return;
      }
      participant.activities = [...activities];
      const update = { type: "participant_updated", participant: wireParticipant(participant) };
      // ownUpdates false: a node that does not echo the change to the sender's own channel.
      for (const other of this.channels) if (this.#world.ownUpdates || other !== bound) this.#send(other, update);
      this.#send(bound, { type: "ack", id });
      return;
    }
    if (command.type === "mute") {
      const track = this.tracks.get(command.track_id as string);
      if (!track || track.participant_id !== bound.participantId) {
        this.#send(bound, { type: "error", id, code: "not_found", detail: null });
        return;
      }
      if (this.serverMuted.has(track.track_id) && !command.muted) {
        this.#send(bound, { type: "error", id, code: "forbidden", detail: "muted by an admin" });
        return;
      }
      if (track.muted !== command.muted) {
        track.muted = command.muted as boolean;
        this.#broadcast({
          type: "track_muted",
          track_id: track.track_id,
          participant_id: track.participant_id,
          muted: track.muted,
        });
      }
    }
    this.#send(bound, { type: "ack", id });
  }

  /** The Worker dies: connections drop, ICE fails, every request to its host is refused. */
  kill(options: { iceLags?: boolean } = {}): void {
    this.alive = false;
    for (const bound of this.channels) bound.channel.drop();
    // iceLags: the event channel closed first and the publishers' ICE still says connected.
    if (!options.iceLags) for (const pc of this.#world.peerConnections) pc.fail();
  }
}

interface BoundReceipts {
  connection: ReceiptConnection;
  kind: "whip" | "whep";
  accepted: Record<string, unknown>[];
}

function created(location: string, answer: string, etag?: string): Response {
  return new Response(answer, { status: 201, headers: { location, ...(etag ? { etag } : {}) } });
}

function etagOf(id: string): string {
  return `"${id}"`;
}

let credentialCounter = 0;
function nextCredentials(prefix: string): { ufrag: string; pwd: string } {
  credentialCounter += 1;
  return { ufrag: `${prefix}${credentialCounter}`, pwd: `${prefix}pwd${credentialCounter}`.padEnd(24, "x") };
}

function ufragOf(sdp: string): string | null {
  return /a=ice-ufrag:(\S+)/.exec(sdp)?.[1] ?? null;
}

const HOST_CANDIDATE = "candidate:1 1 udp 2122260223 10.0.0.2 50000 typ host";

function answerSdp(credentials: { ufrag: string; pwd: string }): string {
  return [
    "v=0",
    "o=- fake answer",
    "m=video 9 UDP/TLS/RTP/SAVPF 96",
    "a=mid:0",
    `a=ice-ufrag:${credentials.ufrag}`,
    `a=ice-pwd:${credentials.pwd}`,
    "a=candidate:1 1 udp 2122260223 203.0.113.10 3478 typ host",
    "",
  ].join("\r\n");
}

function fragmentOf(credentials: { ufrag: string; pwd: string }): string {
  return [
    `a=ice-ufrag:${credentials.ufrag}`,
    `a=ice-pwd:${credentials.pwd}`,
    "m=video 9 UDP/TLS/RTP/SAVPF 96",
    "a=mid:0",
    "a=candidate:1 1 udp 2122260223 203.0.113.10 3478 typ host",
    "a=end-of-candidates",
    "",
  ].join("\r\n");
}

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

export class FakeDataChannel extends EventTarget {
  readonly label: string;
  readyState: RTCDataChannelState = "connecting";
  onCommand: ((command: Record<string, unknown>) => void) | undefined;

  constructor(label: string) {
    super();
    this.label = label;
  }

  open(): void {
    if (this.readyState !== "connecting") return;
    this.readyState = "open";
    this.dispatchEvent(new Event("open"));
  }

  deliver(data: string): void {
    // The channel is ordered and asynchronous, as a real one.
    setTimeout(() => {
      if (this.readyState === "open") this.dispatchEvent(new MessageEvent("message", { data }));
    }, 0);
  }

  send(data: string): void {
    if (this.readyState !== "open") throw new Error("channel not open");
    const command = JSON.parse(data) as Record<string, unknown>;
    setTimeout(() => this.onCommand?.(command), 0);
  }

  close(): void {
    this.drop();
  }

  drop(): void {
    if (this.readyState === "closed") return;
    this.readyState = "closed";
    this.dispatchEvent(new Event("close"));
  }
}

interface FakeTransceiver {
  mid: string | null;
  direction: string;
  sender: { track: unknown; replaceTrack: (track: unknown) => Promise<void> };
  receiver: { track: { kind: string } };
}

export class WorldPeerConnection extends EventTarget {
  iceGatheringState: RTCIceGatheringState = "complete";
  iceConnectionState: RTCIceConnectionState = "new";
  connectionState: RTCPeerConnectionState = "new";
  signalingState: RTCSignalingState = "stable";
  localDescription: { type: string; sdp: string } | null = null;
  remoteDescription: { type: string; sdp: string } | null = null;
  readonly #transceivers: FakeTransceiver[] = [];
  readonly #world: MediaWorld;
  #mids = 0;
  #credentials: { ufrag: string; pwd: string } | undefined;
  #previousLocal: { type: string; sdp: string } | null = null;
  #localUfrag: string | null = null;
  #remoteUfrag: string | null = null;
  /** Bumped by every ICE re-evaluation: a pending timer of an older one does nothing. */
  #generation = 0;

  constructor(world: MediaWorld) {
    super();
    this.#world = world;
    world.peerConnections.push(this);
  }

  createDataChannel(label: string): FakeDataChannel {
    const channel = new FakeDataChannel(label);
    MediaWorld.current?.pendingChannels.push(channel);
    return channel;
  }

  addTransceiver(trackOrKind: unknown, init?: { direction?: string }): FakeTransceiver {
    const kind = typeof trackOrKind === "string" ? trackOrKind : (trackOrKind as { kind: string }).kind;
    const sender = {
      track: typeof trackOrKind === "string" ? null : trackOrKind,
      replaceTrack: async (track: unknown) => {
        sender.track = track;
      },
    };
    const transceiver = { mid: null, direction: init?.direction ?? "sendrecv", sender, receiver: { track: { kind } } };
    this.#transceivers.push(transceiver);
    return transceiver;
  }

  getTransceivers(): FakeTransceiver[] {
    return [...this.#transceivers];
  }

  async createOffer(options?: { iceRestart?: boolean }): Promise<{ type: string; sdp: string }> {
    if (!this.#credentials || options?.iceRestart) this.#credentials = nextCredentials("c");
    const { ufrag, pwd } = this.#credentials;
    return {
      type: "offer",
      sdp: [
        "v=0",
        "o=- fake offer",
        "m=video 9 UDP/TLS/RTP/SAVPF 96",
        "a=mid:0",
        `a=ice-ufrag:${ufrag}`,
        `a=ice-pwd:${pwd}`,
        "",
      ].join("\r\n"),
    };
  }

  async setLocalDescription(description: { type: string; sdp?: string }): Promise<void> {
    if (description.type === "rollback") {
      this.signalingState = "stable";
      this.localDescription = this.#previousLocal;
      this.#localUfrag = this.localDescription ? ufragOf(this.localDescription.sdp) : null;
      this.#credentials = this.#localUfrag ? { ufrag: this.#localUfrag, pwd: "" } : undefined;
      this.reevaluate();
      return;
    }
    for (const transceiver of this.#transceivers) if (transceiver.mid === null) transceiver.mid = String(this.#mids++);
    this.#previousLocal = this.localDescription;
    this.localDescription = { type: description.type, sdp: description.sdp ?? "v=0\r\n" };
    this.signalingState = description.type === "offer" ? "have-local-offer" : "stable";
    const ufrag = ufragOf(this.localDescription.sdp);
    const restarted = ufrag !== null && this.#localUfrag !== null && ufrag !== this.#localUfrag;
    this.#localUfrag = ufrag ?? this.#localUfrag;
    if (restarted) {
      // An ICE restart takes a failed connection back to checking, as browsers do.
      if (this.iceConnectionState === "failed") this.#ice("checking");
      this.reevaluate();
    }
    this.#gather();
  }

  async setRemoteDescription(description: { type: string; sdp: string }): Promise<void> {
    this.remoteDescription = description;
    this.signalingState = "stable";
    this.#remoteUfrag = ufragOf(description.sdp) ?? this.#remoteUfrag;
    if (this.#world.gatherMs === 0 && this.#world.iceDelayMs === 0) {
      // The plain model: connected at once while the node runs these credentials.
      if (this.#reaches()) this.#ice("connected");
      else this.reevaluate();
      return;
    }
    this.reevaluate();
  }

  /** Browser gathering: a host candidate at once, end of candidates after `gatherMs`. */
  #gather(): void {
    const gatherMs = this.#world.gatherMs;
    if (gatherMs === 0) return;
    this.iceGatheringState = "gathering";
    const generation = ++this.#gatherGeneration;
    setTimeout(() => {
      if (generation !== this.#gatherGeneration || this.iceConnectionState === "closed") return;
      this.dispatchEvent(
        Object.assign(new Event("icecandidate"), { candidate: { candidate: HOST_CANDIDATE, sdpMid: "0" } }),
      );
    }, 5);
    setTimeout(() => {
      if (generation !== this.#gatherGeneration || this.iceConnectionState === "closed") return;
      this.iceGatheringState = "complete";
      this.dispatchEvent(new Event("icegatheringstatechange"));
      this.dispatchEvent(Object.assign(new Event("icecandidate"), { candidate: null }));
    }, gatherMs);
  }

  #gatherGeneration = 0;

  #reaches(): boolean {
    return this.#world.placements.some((placement) => placement.reaches(this.#localUfrag, this.#remoteUfrag));
  }

  /** ICE after a change of credentials on either side: connects after `iceDelayMs` if they match, else fails. */
  reevaluate(): void {
    if (this.iceConnectionState === "closed" || this.iceConnectionState === "failed" || !this.#remoteUfrag) return;
    const generation = ++this.#generation;
    const reaches = this.#reaches();
    if (!reaches && (this.iceConnectionState === "connected" || this.iceConnectionState === "completed"))
      this.#ice("disconnected");
    else if (!reaches || this.iceConnectionState === "new") this.#ice("checking");
    setTimeout(
      () => {
        if (generation !== this.#generation || this.iceConnectionState === "closed") return;
        if (this.#reaches()) {
          if (this.iceConnectionState !== "connected") this.#ice("connected");
        } else this.#ice("failed");
      },
      reaches ? this.#world.iceDelayMs : this.#world.iceFailMs,
    );
  }

  async addIceCandidate(): Promise<void> {}

  /** What `getStats` answers. */
  readonly stats = new Map<string, unknown>();

  async getStats(): Promise<Map<string, unknown>> {
    return this.stats;
  }

  restartIce(): void {}

  close(): void {
    this.iceConnectionState = "closed";
    this.connectionState = "closed";
  }

  fail(): void {
    if (this.iceConnectionState === "closed") return;
    this.#generation += 1;
    this.#ice("failed");
  }

  #ice(state: RTCIceConnectionState): void {
    this.iceConnectionState = state;
    this.connectionState =
      state === "completed" ? "connected" : state === "checking" ? "connecting" : (state as RTCPeerConnectionState);
    setTimeout(() => {
      this.dispatchEvent(new Event("iceconnectionstatechange"));
      this.dispatchEvent(new Event("connectionstatechange"));
    }, 0);
  }
}

export interface JoinRecord {
  body: Record<string, unknown>;
  status: number;
}

/** The deployment: one session whose only SFU is `sfu-1`, placed on a Worker. */
export class MediaWorld {
  static current: MediaWorld | undefined;
  epoch = 3;
  /** The placement the directory lists; null while Core re-places the node. */
  placement: Placement | null;
  /** Where publishers are sent when it is not `placement` (the same node id on another Worker). */
  publishOn: Placement | null = null;
  /** Time a WHIP POST takes. */
  whipDelayMs = 0;
  /** The node binds no grant on WHEP connections. */
  unboundWhep = false;
  /** The node never answers receipts. */
  hangReceipts = false;
  readonly placements: Placement[] = [];
  readonly peerConnections: WorldPeerConnection[] = [];
  readonly pendingChannels: FakeDataChannel[] = [];
  readonly joins: JoinRecord[] = [];
  /** Identities whose tokens carry `kind: bot` (S63). */
  readonly bots = new Set<string>();
  /** S68: "off" a directory without a grant key, "on" one with it and nodes that bind grants, "old" one from before S68. */
  receipts: "off" | "on" | "old" = "off";
  /** `interval_ms` of the join responses (S68). */
  receiptIntervalMs = 5_000;
  readonly #grantKeys = crypto.subtle.generateKey({ name: "Ed25519" }, true, [
    "sign",
    "verify",
  ]) as Promise<CryptoKeyPair>;
  /** Whether set_activities echoes participant_updated to the sender's own channel too. */
  ownUpdates = true;
  /** The SFU's PATCH behaviour: the earlier one (before S58), or S58. */
  sfu: "pre-s58" | "s58" = "pre-s58";
  /** Browser gathering time (0: complete at once, no trickle). */
  gatherMs = 0;
  /** Time ICE takes to connect once both sides run the same credentials. */
  iceDelayMs = 0;
  /** Time a connection whose credentials do not match keeps checking before it fails. */
  iceFailMs = 1_000;
  /** The session's protection and delivery profile, as join responses carry them. */
  protection: Record<string, unknown> = {
    mode: "public",
    frame_scheme: null,
    key_provider: null,
    segment_encryption: null,
  };
  deliveryProfile: "interactive" | "stage" = "interactive";
  /** S85: the `recording_key` publish and admin joins carry (a recorded e2ee session); null for none. */
  recordingKey: { public_key: string; recording_key_id: string; url: string } | null = null;
  /** Bodies POSTed to the recording key URL (sealed key epochs). */
  readonly sealedPosts: Record<string, unknown>[] = [];
  #restore: (() => void) | undefined;

  constructor() {
    this.placement = this.place("worker-sfu-1");
  }

  place(worker: string): Placement {
    const placement = new Placement(this, worker);
    this.placements.push(placement);
    return placement;
  }

  /** Core notices the dead Worker (`node_lost`, new epoch), then places the node on `worker` (new epoch). */
  replace(worker: string, afterMs: number): Promise<Placement> {
    this.placement = null;
    this.epoch += 1;
    return new Promise((resolve) =>
      setTimeout(() => {
        const next = this.place(worker);
        this.placement = next;
        this.epoch += 1;
        resolve(next);
      }, afterMs),
    );
  }

  /** Every connection checks ICE again (a node changed the credentials it runs). */
  reevaluate(): void {
    for (const pc of this.peerConnections) pc.reevaluate();
  }

  takeChannel(): FakeDataChannel {
    const channel = this.pendingChannels.pop();
    if (!channel) throw new Error("WHEP POST without an events channel");
    return channel;
  }

  install(): void {
    MediaWorld.current = this;
    const original = { RTCPeerConnection: globalThis.RTCPeerConnection, MediaStream: globalThis.MediaStream };
    (globalThis as Record<string, unknown>).RTCPeerConnection = class extends WorldPeerConnection {
      constructor() {
        super(MediaWorld.current!);
      }
    };
    (globalThis as Record<string, unknown>).MediaStream = class {
      readonly tracks: unknown[];
      constructor(tracks: unknown[] = []) {
        this.tracks = tracks;
      }
    };
    this.#restore = () => {
      (globalThis as Record<string, unknown>).RTCPeerConnection = original.RTCPeerConnection;
      (globalThis as Record<string, unknown>).MediaStream = original.MediaStream;
      MediaWorld.current = undefined;
    };
  }

  uninstall(): void {
    this.#restore?.();
  }

  readonly fetch = async (input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> => {
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
    const method = (init.method ?? "GET").toUpperCase();
    const headers = new Headers(init.headers);
    const token = (headers.get("authorization") ?? "").replace(/^Bearer /, "");
    if (url.origin === DIRECTORY_URL)
      return this.#join(JSON.parse(String(init.body)) as Record<string, unknown>, token);
    if (url.pathname.endsWith("/beacons")) return new Response(null, { status: 204 });
    if (this.recordingKey && url.toString() === this.recordingKey.url && method === "POST") {
      this.sealedPosts.push(JSON.parse(String(init.body)) as Record<string, unknown>);
      return new Response(null, { status: 204 });
    }
    const placement = this.placements.find((item) => item.host === url.hostname);
    if (!placement || !placement.alive) throw new TypeError("fetch failed: ECONNREFUSED");
    const claims = parseTokenUnverified(token);
    if (method === "GET" && url.pathname.endsWith("/ice"))
      return jsonResponse(200, { ice_servers: [], expires_at_ms: Date.now() + 60_000 });
    if (method === "POST" && url.pathname.endsWith("/whep"))
      return this.#bind(placement, "whep", url, claims, placement.whep(claims, String(init.body ?? "")));
    if (method === "POST" && url.pathname.endsWith("/whip")) {
      if (this.whipDelayMs > 0) await settle(this.whipDelayMs);
      return this.#bind(
        placement,
        "whip",
        url,
        claims,
        placement.whip(claims, headers.get("beam-track-sources") ?? "", String(init.body ?? "")),
      );
    }
    if (method === "POST" && url.pathname.endsWith("/receipt")) {
      const { receipt } = JSON.parse(String(init.body)) as { receipt: string };
      const code = await placement.takeReceipt(receipt, "http");
      return code ? jsonResponse(409, { error: code, detail: null }) : new Response(null, { status: 204 });
    }
    if (method === "PATCH") return placement.patch(url.pathname, String(init.body ?? ""), headers.get("if-match"));
    if (method === "DELETE") {
      placement.deleteResource(url.pathname);
      return new Response(null, { status: 200 });
    }
    return new Response(null, { status: 404 });
  };

  /** A node of S68 binds the grant of a POST and names the connection. */
  async #bind(
    placement: Placement,
    kind: "whip" | "whep",
    url: URL,
    claims: TokenClaims,
    response: Response,
  ): Promise<Response> {
    const values = url.searchParams.getAll("receipt_grant");
    if (this.receipts !== "on" || values.length !== 1 || (this.unboundWhep && kind === "whep")) return response;
    const { publicKey } = await this.#grantKeys;
    const grant = await verifyReceiptGrant(values[0]!, {
      keys: [{ kid: "rgk-1", public_key: b64url(new Uint8Array(await crypto.subtle.exportKey("raw", publicKey))) }],
      session: claims.session,
      nonce: claims.nonce,
      identity: claims.identity,
      role: claims.role,
      kind: participantKind(claims),
      now: Math.floor(Date.now() / 1000),
    });
    const connection = nextId("c_");
    placement.bound.set(connection, {
      connection: new ReceiptConnection(
        { session: SESSION_ID, node: "sfu-1", connection, nonce: grant.nonce },
        grant.key,
        Date.now(),
      ),
      kind,
      accepted: [],
    });
    response.headers.set("Beam-Receipt-Connection", connection);
    return response;
  }

  async #receiptsOf(body: Record<string, unknown>, claims: TokenClaims): Promise<Record<string, unknown>> {
    if (this.receipts !== "on" || typeof body.receipt_key !== "string") return {};
    const { privateKey } = await this.#grantKeys;
    const grant = await mintReceiptGrant(receiptGrantFor(claims, "rgk-1", body.receipt_key), privateKey);
    return { receipts: { grant, interval_ms: this.receiptIntervalMs } };
  }

  /** The directory: only the current placement, healthy; exclusions per S56 (ignored past `exclude_epoch`). */
  async #join(body: Record<string, unknown>, token: string): Promise<Response> {
    const claims = parseTokenUnverified(token);
    if (this.receipts === "old" && "receipt_key" in body) {
      this.joins.push({ body, status: 400 });
      return jsonResponse(400, { error: "unknown_field", detail: null, field: "receipt_key" });
    }
    const receipts = await this.#receiptsOf(body, claims);
    const excludeEpoch = body.exclude_epoch as number | undefined;
    const excluded =
      excludeEpoch !== undefined && this.epoch > excludeEpoch ? [] : ((body.exclude_node_ids as string[]) ?? []);
    const placement = this.placement;
    if (!placement || !placement.alive || excluded.includes("sfu-1")) {
      this.joins.push({ body, status: 503 });
      return jsonResponse(503, { error: "topology_pending", detail: null, retry_after_ms: 100 });
    }
    this.joins.push({ body, status: 200 });
    const endpoint = (kind: "whip" | "whep") => ({
      node_id: "sfu-1",
      role: "sfu",
      region: "weur",
      url: (kind === "whip" ? (this.publishOn ?? placement) : placement).url(kind),
      rank: 1,
    });
    return jsonResponse(200, {
      schema_version: "media-join/v1",
      session_id: SESSION_ID,
      project_id: PROJECT_ID,
      delivery_profile: this.deliveryProfile,
      role: claims.role,
      identity: claims.identity,
      topology_epoch: this.epoch,
      expires_at_ms: Date.now() + 240_000,
      protection: this.protection,
      rtc: {
        publish: claims.role === "subscribe" ? [] : [endpoint("whip")],
        subscribe: [endpoint("whep")],
        ice_servers: [],
      },
      hls: null,
      beacon: { url: "https://directory.test/v1/media/beacons", interval_ms: 600_000 },
      ...receipts,
      ...(this.recordingKey && claims.role !== "subscribe" ? { recording_key: this.recordingKey } : {}),
    });
  }

  static directoryUrl = DIRECTORY_URL;
}

/** A publish token for `identity` (signed with a throwaway key: the fake nodes only read the claims). */
/** A participant object as the SFU writes it: `kind` for a bot only, `activities` only when not empty (S63, S65). */
function wireParticipant(item: {
  participant_id: string;
  identity: string;
  role: string;
  joined_at_ms: number;
  kind: string;
  activities: string[];
}): Record<string, unknown> {
  const { kind, activities, ...rest } = item;
  return {
    ...rest,
    name: null,
    meta: null,
    ...(kind === "bot" ? { kind } : {}),
    ...(activities.length ? { activities } : {}),
  };
}

export async function publishToken(
  identity: string,
  tracks?: ("camera" | "microphone")[],
  kind?: "human" | "bot",
  role: "publish" | "subscribe" = "publish",
): Promise<string> {
  const keys = (await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"])) as CryptoKeyPair;
  const now = Math.floor(Date.now() / 1000);
  return mintToken(
    {
      aud: "beam-media",
      kid: "test-key",
      project: PROJECT_ID,
      session: SESSION_ID,
      role,
      identity,
      ...(tracks ? { tracks } : {}),
      ...(kind ? { kind } : {}),
      iat: now,
      exp: now + 3600,
      nonce: nextId("nonce").slice(0, 32),
    },
    keys.privateKey,
  );
}

/** A local track as `getUserMedia` returns it. */
export function localTrack(kind: "audio" | "video"): MediaStreamTrack {
  const track = Object.assign(new EventTarget(), {
    kind,
    id: nextId(`${kind}-`),
    enabled: true,
    readyState: "live",
    contentHint: "",
    stop() {
      track.readyState = "ended";
    },
  });
  return track as unknown as MediaStreamTrack;
}

export function settle(ms = 30): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
