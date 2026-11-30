/**
 * The WHEP subscriber connection (docs/media-delivery.md section 8.5): one per
 * participant, `recvonly` receive slots and the `beam.events.v1` channel. The
 * node maps tracks onto slots (`slot_assigned`); more slots are added by
 * renegotiating over the channel (`offer` → `answer`).
 */

import type { Logger } from "../../core/logger/index.js";
import { requirePeerConnection } from "../../core/webrtc.js";
import { EVENTS_CHANNEL_LABEL, OPUS_FMTP_WHEP_SLOT } from "../contracts/wire.js";
import type { E2eeController } from "../e2ee/controller.js";
import { BeamMediaError } from "../errors.js";
import { EventChannel } from "./events.js";
import type { ChannelSnapshot } from "./events.js";
import type { RtcReceipts } from "../receipts.js";
import { RtcResource, setLocalOffer } from "./resource.js";
import type { ReceiptOffer } from "./resource.js";
import { withOpusFmtp } from "./sdp.js";

/**
 * Receives Opus in stereo (S64): every audio slot offers OPUS_FMTP_WHEP_SLOT, since the browser's decoder follows its
 * own description's `stereo`. Mono tracks play as before; `music` tracks play in stereo.
 */
export function stereoReceive(sdp: string): string {
  return withOpusFmtp(sdp, () => true, OPUS_FMTP_WHEP_SLOT);
}

export interface SubscriberOptions {
  endpoint: string;
  nodeId: string;
  region: string;
  token: string;
  iceServers: RTCIceServer[];
  iceTransportPolicy?: RTCIceTransportPolicy;
  videoSlots: number;
  audioSlots: number;
  e2ee: E2eeController | undefined;
  fetch: typeof fetch;
  logger: Logger;
  receipts?: ReceiptOffer;
}

export interface ReceiveSlot {
  mid: string;
  kind: "audio" | "video";
  transceiver: RTCRtpTransceiver;
}

/** Upper bounds on slots one connection opens. */
const MAX_SLOTS = { audio: 32, video: 25 } as const;

export class SubscriberConnection {
  readonly nodeId: string;
  /** The WHEP endpoint URL: its host names the Worker serving the node (S56). */
  readonly endpoint: string;
  readonly region: string;
  readonly channel: EventChannel;
  readonly #options: SubscriberOptions;
  readonly #logger: Logger;
  readonly #pc: RTCPeerConnection;
  readonly #resource: RtcResource;
  readonly #transceivers: { kind: "audio" | "video"; transceiver: RTCRtpTransceiver }[] = [];
  #negotiating: Promise<void> = Promise.resolve();
  #closed = false;

  constructor(options: SubscriberOptions) {
    const PeerConnection = requirePeerConnection();
    this.nodeId = options.nodeId;
    this.endpoint = options.endpoint;
    this.region = options.region;
    this.#options = options;
    this.#logger = options.logger.child("subscribe");
    this.#pc = new PeerConnection({
      iceServers: options.iceServers,
      bundlePolicy: "max-bundle",
      rtcpMuxPolicy: "require",
      ...(options.iceTransportPolicy ? { iceTransportPolicy: options.iceTransportPolicy } : {}),
      ...(options.e2ee?.peerConnectionConfig ?? {}),
    } as RTCConfiguration);
    this.channel = new EventChannel(this.#pc.createDataChannel(EVENTS_CHANNEL_LABEL, { ordered: true }), this.#logger);
    this.#resource = new RtcResource({
      endpoint: options.endpoint,
      fetch: options.fetch,
      logger: this.#logger,
      token: options.token,
      what: "WHEP",
      transformOffer: stereoReceive,
      ...(options.receipts ? { receipts: options.receipts } : {}),
    });
  }

  get peerConnection(): RTCPeerConnection {
    return this.#pc;
  }

  get receipts(): RtcReceipts | undefined {
    return this.#resource.receipts;
  }

  /** Opens the connection and resolves with the node's complete snapshot. */
  async connect(signal?: AbortSignal): Promise<ChannelSnapshot> {
    this.#addTransceivers("video", this.#options.videoSlots);
    this.#addTransceivers("audio", this.#options.audioSlots);
    await this.#resource.create(this.#pc, () => ({}), signal);
    await this.channel.opened();
    return this.channel.snapshot();
  }

  /** Every receive slot whose mid is negotiated. */
  slots(): ReceiveSlot[] {
    return this.#transceivers
      .filter((item) => item.transceiver.mid !== null)
      .map((item) => ({ mid: item.transceiver.mid as string, kind: item.kind, transceiver: item.transceiver }));
  }

  slot(mid: string): ReceiveSlot | undefined {
    return this.slots().find((item) => item.mid === mid);
  }

  count(kind: "audio" | "video"): number {
    return this.#transceivers.filter((item) => item.kind === kind).length;
  }

  /**
   * Adds `count` slots of `kind` by renegotiating over the event channel.
   * Serialised: overlapping calls queue behind each other.
   */
  addSlots(kind: "audio" | "video", count: number): Promise<void> {
    const run = async (): Promise<void> => {
      const room = MAX_SLOTS[kind] - this.count(kind);
      const adding = Math.min(count, room);
      if (adding <= 0) throw new BeamMediaError("no_slot", `No more ${kind} receive slots.`);
      if (this.#pc.signalingState !== "stable")
        throw new BeamMediaError("renegotiation_failed", "Negotiation in progress.");
      this.#addTransceivers(kind, adding);
      const offer = await this.#pc.createOffer();
      await setLocalOffer(this.#pc, offer, stereoReceive, this.#logger);
      try {
        const answer = await this.channel.send({
          type: "offer",
          sdp: this.#pc.localDescription?.sdp ?? offer.sdp ?? "",
        });
        if (answer.type !== "answer")
          throw new BeamMediaError("renegotiation_failed", "The node did not answer the offer.");
        await this.#pc.setRemoteDescription({ type: "answer", sdp: answer.sdp });
      } catch (error) {
        await this.#pc.setLocalDescription({ type: "rollback" }).catch(() => undefined);
        throw error;
      }
    };
    const next = this.#negotiating.then(run, run);
    this.#negotiating = next.catch(() => undefined);
    return next;
  }

  restartIce(signal?: AbortSignal): Promise<void> {
    return this.#resource.restartIce(signal);
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.channel.close();
    await this.#resource.close();
    this.#pc.close();
  }

  #addTransceivers(kind: "audio" | "video", count: number): void {
    for (let index = 0; index < count; index += 1) {
      const transceiver = this.#pc.addTransceiver(kind, { direction: "recvonly" });
      this.#options.e2ee?.attachReceiver(transceiver.receiver, kind);
      this.#transceivers.push({ kind, transceiver });
    }
    this.#logger.debug("receive slots", { kind, count: this.count(kind) });
  }
}
