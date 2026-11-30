/**
 * One published group over WHIP (docs/media-delivery.md section 8.5): camera +
 * microphone, screen + screen audio, or a custom track, each its own WHIP
 * resource and RTCPeerConnection.
 *
 * Video goes out as VP8 simulcast with RIDs `q`, `h`, `f` (quarter, half,
 * full). E2EE sessions negotiate Opus and VP8 only, with an SFrame transform on
 * every sender before negotiation.
 */

import type { Logger } from "../../core/logger/index.js";
import { requirePeerConnection } from "../../core/webrtc.js";
import { OPUS_FMTP_MUSIC, TRACK_SOURCES_HEADER } from "../contracts/wire.js";
import type { E2eeController } from "../e2ee/controller.js";
import { BeamMediaError } from "../errors.js";
import type { TrackSource } from "../types.js";
import type { RtcReceipts } from "../receipts.js";
import { RtcResource } from "./resource.js";
import type { ReceiptOffer } from "./resource.js";
import { withOpusFmtp } from "./sdp.js";

export type PublishGroup = "camera" | "screen" | "custom" | "music";

/**
 * Opus parameters of a `music` section (S64): the publisher offers OPUS_FMTP_MUSIC (stereo, no DTX) and the node
 * answers the same; `maxaveragebitrate` in the applied answer sets the encoder's bitrate.
 */
export function musicOffer(sdp: string, sections: readonly number[]): string {
  return withOpusFmtp(sdp, (index) => sections.includes(index), OPUS_FMTP_MUSIC);
}

export function musicAnswer(sdp: string, sections: readonly number[], bitrateBps: number): string {
  return withOpusFmtp(
    sdp,
    (index) => sections.includes(index),
    `${OPUS_FMTP_MUSIC};maxaveragebitrate=${Math.round(bitrateBps)}`,
  );
}

export interface PublishedTrackSpec {
  source: TrackSource;
  kind: "audio" | "video";
  /** null keeps a negotiated, silent slot so the track can be added later without a new WHIP resource. */
  track: MediaStreamTrack | null;
  simulcast: boolean;
  maxBitrateBps?: number;
}

export interface PublisherOptions {
  group: PublishGroup;
  endpoint: string;
  nodeId: string;
  token: string;
  iceServers: RTCIceServer[];
  iceTransportPolicy?: RTCIceTransportPolicy;
  specs: PublishedTrackSpec[];
  e2ee: E2eeController | undefined;
  videoCodec: "vp8" | "vp9" | "h264" | "av1";
  fetch: typeof fetch;
  logger: Logger;
  receipts?: ReceiptOffer;
}

/** Header extensions worth negotiating (section 7.4); the dependency descriptor is a SHOULD. */
const WANTED_EXTENSIONS = new Set([
  "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension",
  "urn:ietf:params:rtp-hdrext:ssrc-audio-level",
  "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01",
  "urn:ietf:params:rtp-hdrext:sdes:mid",
  "urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id",
  "urn:ietf:params:rtp-hdrext:sdes:repaired-rtp-stream-id",
]);

interface HeaderExtensionCapability {
  uri: string;
  direction: string;
}

type TransceiverWithExtensions = RTCRtpTransceiver & {
  getHeaderExtensionsToNegotiate?: () => HeaderExtensionCapability[];
  setHeaderExtensionsToNegotiate?: (extensions: HeaderExtensionCapability[]) => void;
};

function simulcastEncodings(
  maxBitrateBps: number,
  screen: boolean,
  temporalLayers: boolean,
): RTCRtpEncodingParameters[] {
  // L1T3 (three temporal layers) is what the SFU's layer selection expects for VP8 (section 7.4).
  const scalability = temporalLayers ? ({ scalabilityMode: "L1T3" } as Record<string, string>) : {};
  return [
    {
      rid: "q",
      scaleResolutionDownBy: 4,
      maxBitrate: Math.round(maxBitrateBps * (screen ? 0.15 : 0.09)),
      ...scalability,
    },
    {
      rid: "h",
      scaleResolutionDownBy: 2,
      maxBitrate: Math.round(maxBitrateBps * (screen ? 0.4 : 0.3)),
      ...scalability,
    },
    { rid: "f", scaleResolutionDownBy: 1, maxBitrate: maxBitrateBps, ...scalability },
  ];
}

function preferCodecs(transceiver: RTCRtpTransceiver, kind: "audio" | "video", wanted: string): void {
  const capabilities = globalThis.RTCRtpSender?.getCapabilities?.(kind);
  if (!capabilities || typeof transceiver.setCodecPreferences !== "function") return;
  const primary = capabilities.codecs.filter((codec) => codec.mimeType.toLowerCase() === wanted);
  if (primary.length === 0) {
    throw new BeamMediaError("codec_not_allowed", `This browser cannot send ${wanted}.`);
  }
  // RTX keeps NACK retransmission; FEC and RED are left out: they wrap frames the SFU must forward as is.
  const helpers = capabilities.codecs.filter((codec) => codec.mimeType.toLowerCase() === `${kind}/rtx`);
  transceiver.setCodecPreferences([...primary, ...helpers]);
}

function negotiateExtensions(transceiver: TransceiverWithExtensions): void {
  if (!transceiver.getHeaderExtensionsToNegotiate || !transceiver.setHeaderExtensionsToNegotiate) return;
  try {
    const extensions = transceiver
      .getHeaderExtensionsToNegotiate()
      .map((extension) =>
        WANTED_EXTENSIONS.has(extension.uri) && extension.direction === "stopped"
          ? { ...extension, direction: "sendrecv" }
          : extension,
      );
    transceiver.setHeaderExtensionsToNegotiate(extensions);
  } catch {
    // Older implementations refuse some direction changes; the defaults still work (S23).
  }
}

export class PublisherConnection {
  readonly group: PublishGroup;
  readonly nodeId: string;
  /** The WHIP endpoint URL: its host names the Worker serving the node (a node re-placed keeps its id, S56). */
  readonly endpoint: string;
  readonly #options: PublisherOptions;
  readonly #logger: Logger;
  readonly #pc: RTCPeerConnection;
  readonly #resource: RtcResource;
  readonly #senders = new Map<TrackSource, RTCRtpSender>();
  readonly #specs: PublishedTrackSpec[];
  #closed = false;

  constructor(options: PublisherOptions) {
    const PeerConnection = requirePeerConnection();
    this.group = options.group;
    this.nodeId = options.nodeId;
    this.endpoint = options.endpoint;
    this.#options = options;
    this.#specs = options.specs.map((spec) => ({ ...spec }));
    this.#logger = options.logger.child(`publish:${options.group}`);
    this.#pc = new PeerConnection({
      iceServers: options.iceServers,
      bundlePolicy: "max-bundle",
      rtcpMuxPolicy: "require",
      ...(options.iceTransportPolicy ? { iceTransportPolicy: options.iceTransportPolicy } : {}),
      ...(options.e2ee?.peerConnectionConfig ?? {}),
    } as RTCConfiguration);
    // Media sections follow the transceivers, one per spec in order.
    const music = this.#specs.flatMap((spec, index) => (spec.source === "music" ? [index] : []));
    const musicBitrate = this.#specs.find((spec) => spec.source === "music")?.maxBitrateBps ?? 128_000;
    this.#resource = new RtcResource({
      endpoint: options.endpoint,
      fetch: options.fetch,
      logger: this.#logger,
      token: options.token,
      what: "WHIP",
      ...(options.receipts ? { receipts: options.receipts } : {}),
      ...(music.length > 0
        ? {
            transformOffer: (sdp: string) => musicOffer(sdp, music),
            transformAnswer: (sdp: string) => musicAnswer(sdp, music, musicBitrate),
          }
        : {}),
    });
  }

  get peerConnection(): RTCPeerConnection {
    return this.#pc;
  }

  get receipts(): RtcReceipts | undefined {
    return this.#resource.receipts;
  }

  get sources(): TrackSource[] {
    return this.#specs.map((spec) => spec.source);
  }

  track(source: TrackSource): MediaStreamTrack | null {
    return this.#specs.find((spec) => spec.source === source)?.track ?? null;
  }

  hasSource(source: TrackSource): boolean {
    return this.#specs.some((spec) => spec.source === source);
  }

  async connect(signal?: AbortSignal): Promise<void> {
    const e2ee = this.#options.e2ee;
    const stream = new MediaStream(this.#specs.flatMap((spec) => (spec.track ? [spec.track] : [])));
    const mids: { transceiver: RTCRtpTransceiver; source: TrackSource }[] = [];
    const videoCodec = e2ee ? "vp8" : this.#options.videoCodec;
    for (const spec of this.#specs) {
      const screen = spec.source === "screen";
      const init: RTCRtpTransceiverInit = {
        direction: "sendonly",
        streams: [stream],
        ...(spec.kind === "video" && spec.simulcast
          ? {
              sendEncodings: simulcastEncodings(
                spec.maxBitrateBps ?? (screen ? 2_500_000 : 1_700_000),
                screen,
                videoCodec === "vp8",
              ),
            }
          : spec.kind === "video"
            ? { sendEncodings: [{ maxBitrate: spec.maxBitrateBps ?? 1_700_000 }] }
            : spec.maxBitrateBps !== undefined
              ? { sendEncodings: [{ maxBitrate: spec.maxBitrateBps }] }
              : {}),
      };
      if (spec.track && spec.kind === "video") spec.track.contentHint = screen ? "detail" : "motion";
      if (spec.track && spec.kind === "audio" && spec.source === "microphone") spec.track.contentHint = "speech";
      if (spec.track && spec.source === "music") spec.track.contentHint = "music";
      const transceiver = this.#pc.addTransceiver(spec.track ?? spec.kind, init);
      preferCodecs(transceiver, spec.kind, spec.kind === "audio" ? "audio/opus" : `video/${videoCodec}`);
      negotiateExtensions(transceiver as TransceiverWithExtensions);
      e2ee?.attachSender(transceiver.sender, spec.source, spec.kind);
      this.#senders.set(spec.source, transceiver.sender);
      mids.push({ transceiver, source: spec.source });
    }
    await this.#resource.create(
      this.#pc,
      () => ({
        [TRACK_SOURCES_HEADER]: mids
          .filter((item) => item.transceiver.mid !== null)
          .map((item) => `${item.transceiver.mid}=${item.source}`)
          .join(","),
      }),
      signal,
    );
    this.#logger.debug("published", { sources: this.sources });
  }

  /** Swaps (or adds into a reserved slot) the track of a source without renegotiation. */
  async replaceTrack(source: TrackSource, track: MediaStreamTrack | null): Promise<void> {
    const sender = this.#senders.get(source);
    const spec = this.#specs.find((item) => item.source === source);
    if (!sender || !spec) throw new BeamMediaError("not_found", `This group does not publish ${source}.`);
    await sender.replaceTrack(track);
    spec.track = track;
  }

  /** The specs with their current tracks, to rebuild the group on another node. */
  specs(): PublishedTrackSpec[] {
    return this.#specs.map((spec) => ({ ...spec }));
  }

  restartIce(signal?: AbortSignal): Promise<void> {
    return this.#resource.restartIce(signal);
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#resource.close();
    this.#pc.close();
  }
}
