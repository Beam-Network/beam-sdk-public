import type { Emitter } from "../core/events/index.js";
import type { BeamError } from "../core/errors/index.js";

export interface AgentRequestOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
}
export interface WebAgentOptions {
  /** Full endpoint, e.g. wss://agent.example/v1/connect. ws is loopback-only. */
  url: string;
  /** Instance API credential only; never a Beam API key or agent credential. */
  getCredential: (signal: AbortSignal) => string | Promise<string>;
  /** Pin the enrolled identity for server-side control. Requires agentId and bootId; changes close the connection. */
  expectedAgentId?: string;
  timeoutMs?: number;
  iceServers?: RTCIceServer[];
  iceGatheringTimeoutMs?: number;
  mediaConnectionTimeoutMs?: number;
  webSocketFactory?: (url: string, protocol: string) => WebSocket;
  peerConnectionFactory?: (configuration: RTCConfiguration) => RTCPeerConnection;
}
export interface AgentSession {
  id: string;
  connected: boolean;
  /** Stable enrolled identity, when supplied by the Web Agent. */
  agentId?: string;
  /** Changes when the Web Agent process restarts, when supplied. */
  bootId?: string;
}
export interface AgentMembership {
  roomId: string;
  memberId: string;
  state: string;
}
export interface AgentChannel {
  id: string;
  name: string;
  kind: "message" | "media" | "stream";
  state: string;
  publish: boolean;
  subscribe: boolean;
  ready: boolean;
}
export interface AgentChannelScope {
  roomId: string;
  channelId: string;
}
/** Direct access to a room media channel (Web Agent `media.access`). */
export interface AgentMediaAccess {
  /** Member token (`member:<member_id>`), minted with this Web Agent's room credentials. */
  token: string;
  role: string;
  sessionId: string;
  projectId: string | null;
  /** Media directory base URL for `Call`, `Stage` and `Player`. */
  directoryUrl: string;
  expiresAtMs: number;
  deliveryProfile: string;
  protection: { mode: string; keyProvider: string | null };
  /** `beam-media-keys/v1` document on an E2EE (MLS) channel, else null. */
  keys: unknown;
}

export interface AgentBroadcast {
  id: string;
  updatedAt: string;
}
export interface AgentMessage {
  id: string;
  senderId: string;
  sequence: number;
  contentType: string;
  payload: Uint8Array;
  receivedAt: string;
}
export interface AgentPublication {
  id: string;
  sequence: number;
  online: number;
  accepted: number;
  delivered: number;
  failed: number;
  expired: number;
  skipped: number;
  duplicate: boolean;
  queued: boolean;
}
export type WebAgentEvents = {
  state: { state: "connecting" | "connected" | "disconnected" };
  availability: { connected: boolean };
  membership: AgentMembership;
  error: BeamError;
};
export type AgentSubscriptionEvents = {
  ready: undefined;
  message: AgentMessage;
  broadcasts: readonly AgentBroadcast[];
  error: BeamError;
  closed: undefined;
};
export type AgentMediaEvents = {
  state: { state: RTCPeerConnectionState };
  track: { track: MediaStreamTrack; stream: MediaStream };
  error: BeamError;
  closed: undefined;
};
/** Result of a completed byte-stream publication. */
export interface AgentStreamResult {
  /** Publication ID, when the Web Agent reports one. */
  id?: string;
  /** Bytes the Web Agent read from this upload and published. */
  bytes: number;
}
export type AgentStreamSubscriptionEvents = {
  ready: undefined;
  /** The subscription is bound to one incoming stream; bytes follow. */
  started: undefined;
  /** The publisher's authenticated end-of-stream arrived after every byte. */
  end: undefined;
  error: BeamError;
  closed: undefined;
};
export type AgentStreamUploadEvents = {
  completed: AgentStreamResult;
  error: BeamError;
  closed: undefined;
};
export interface AgentPublishMediaOptions extends AgentRequestOptions {
  /** Defaults to false: caller-provided capture tracks remain caller-owned. */
  stopTracksOnClose?: boolean;
}

export interface AgentSubscription extends Emitter<AgentSubscriptionEvents> {
  readonly scope: Readonly<AgentChannelScope>;
  readonly kind: "message" | "media";
  readonly state: "preparing" | "ready" | "closed";
  readonly ready: Promise<void>;
  readonly broadcasts: readonly AgentBroadcast[];
  close(): Promise<void>;
}
export interface AgentMediaSession extends Emitter<AgentMediaEvents> {
  readonly stream: MediaStream;
  readonly state: RTCPeerConnectionState;
  /** Resolves when WebRTC connects, not merely when signaling returns an answer. */
  readonly ready: Promise<void>;
  close(): Promise<void>;
}

/**
 * Receives one incoming byte stream on a stream channel. Read it from `readable`;
 * read bytes return flow-control credit to the Web Agent in 256 KiB batches. A
 * reader more than about 768 KiB behind (the 1 MiB window less one unreturned
 * batch) is closed with `resource_exhausted` (slow consumer).
 */
export interface AgentStreamSubscription extends Emitter<AgentStreamSubscriptionEvents> {
  readonly scope: Readonly<AgentChannelScope>;
  readonly kind: "stream";
  readonly state: "preparing" | "ready" | "streaming" | "ended" | "closed";
  readonly ready: Promise<void>;
  /** Bytes of the bound stream, in order. Closes only after the authenticated end-of-stream; errors otherwise. */
  readonly readable: ReadableStream<Uint8Array>;
  /** Bytes received from the Web Agent so far. */
  readonly received: number;
  close(): Promise<void>;
}
/** Publishes one byte stream on a stream channel, within the Web Agent's credit window. */
export interface AgentStreamUpload extends Emitter<AgentStreamUploadEvents> {
  readonly scope: Readonly<AgentChannelScope>;
  readonly state: "open" | "finishing" | "completed" | "closed";
  /** Bytes handed to the WebSocket so far. */
  readonly sent: number;
  /** A sink for `pipeTo`: closing it finishes the stream, aborting it cancels the stream. */
  readonly writable: WritableStream<Uint8Array>;
  /**
   * Resolves once every byte is sent within credit. Writes are ordered; it does not mean receivers have them.
   * Aborting `signal` cancels the whole upload, since part of the data may already be sent.
   */
  write(data: string | Uint8Array, options?: Pick<AgentRequestOptions, "signal">): Promise<void>;
  /** Sends end-of-stream after pending writes and resolves with the publication result. */
  finish(options?: Pick<AgentRequestOptions, "signal">): Promise<AgentStreamResult>;
  /** Cancels the upload and the remote publication where still active. */
  cancel(): Promise<void>;
}
