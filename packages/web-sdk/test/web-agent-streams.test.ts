import { afterEach, describe, expect, it, vi } from "vitest";
import { WebAgent } from "../src/web-agent/index.js";
import type { AgentStreamSubscription } from "../src/web-agent/index.js";
import { BeamAbortError } from "../src/core/errors/index.js";

// Wire shapes follow the Web Agent API v1 "Stream framing and flow control".
class Socket {
  static all: Socket[] = [];
  readyState = 0;
  bufferedAmount = 0;
  binaryType = "";
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onerror: (() => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;
  sent: Record<string, any>[] = [];
  frames: { id: string; sequence: number; payload: Uint8Array }[] = [];
  constructor(
    readonly url: string,
    readonly protocol: string,
  ) {
    Socket.all.push(this);
  }
  send(data: string | Uint8Array) {
    if (typeof data === "string") {
      this.sent.push(JSON.parse(data));
      return;
    }
    const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
    expect([data[0], data[1], data[2], data[3]]).toEqual([1, 1, 0, 0]);
    expect(view.getUint32(28)).toBe(data.length - 32);
    this.frames.push({
      id: hex(data.subarray(4, 20)),
      sequence: view.getUint32(20) * 2 ** 32 + view.getUint32(24),
      payload: data.slice(32),
    });
  }
  close() {
    this.readyState = 3;
  }
  open() {
    this.readyState = 1;
    this.onopen?.();
  }
  receive(data: unknown) {
    this.onmessage?.({ data: JSON.stringify(data) });
  }
  reply(data: unknown, request = this.sent.at(-1)!, error?: unknown) {
    this.receive({ type: "response", requestId: request.requestId, data, error });
  }
  bytes(id: string, sequence: number, payload: Uint8Array) {
    const frame = new Uint8Array(32 + payload.length);
    const view = new DataView(frame.buffer);
    frame[0] = 1;
    frame[1] = 1;
    frame.set(
      Uint8Array.from(id.match(/../g)!, (pair) => parseInt(pair, 16)),
      4,
    );
    view.setUint32(24, sequence);
    view.setUint32(28, payload.length);
    frame.set(payload, 32);
    this.onmessage?.({ data: frame.buffer });
  }
}
function hex(bytes: Uint8Array) {
  return Array.from(bytes, (value) => value.toString(16).padStart(2, "0")).join("");
}
function pattern(length: number, seed = 0) {
  return Uint8Array.from({ length }, (_, i) => (i + seed) % 251);
}
const ids = { download: "0123456789abcdef0123456789abcdef", upload: "fedcba9876543210fedcba9876543210" };
const clients: WebAgent[] = [];
const scope = { roomId: "room", channelId: "stream-channel" };
async function connected() {
  const agent = new WebAgent({
    url: "ws://127.0.0.1/v1/connect",
    getCredential: () => "local-instance-credential",
    webSocketFactory: (url, protocol) => new Socket(url, protocol) as unknown as WebSocket,
  });
  clients.push(agent);
  const connection = agent.connect();
  await Promise.resolve();
  await Promise.resolve();
  const socket = Socket.all.at(-1)!;
  socket.open();
  socket.receive({
    type: "session.ready",
    requestId: "auth",
    data: { sessionId: "session", protocol: "beam.web-agent.v1", streamWindow: 1 << 20, status: { connected: true } },
  });
  await connection;
  return { agent, socket };
}
async function streaming(agent: WebAgent, socket: Socket, id = ids.download) {
  const pending = agent.subscribe(scope, "stream");
  expect(socket.sent.at(-1)).toMatchObject({ type: "channel.subscribe", kind: "stream" });
  socket.reply({ resourceId: id, kind: "stream", state: "preparing" });
  const subscription = await pending;
  socket.receive({ type: "subscription.ready", resourceId: id, data: { kind: "stream" } });
  await subscription.ready;
  socket.receive({ type: "stream.started", resourceId: id, data: { flowId: "private-flow" } });
  return subscription;
}
async function opened(agent: WebAgent, socket: Socket, credit = 1 << 20) {
  const pending = agent.openStream(scope);
  expect(socket.sent.at(-1)).toMatchObject({ type: "stream.open", roomId: "room", channelId: "stream-channel" });
  socket.reply({ resourceId: ids.upload, credit });
  return pending;
}
async function readAll(subscription: AgentStreamSubscription) {
  const reader = subscription.readable.getReader();
  const chunks: Uint8Array[] = [];
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    chunks.push(value);
  }
  const out = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.length;
  }
  return out;
}
const tick = () => new Promise((resolve) => setTimeout(resolve, 0));
afterEach(() => {
  for (const agent of clients.splice(0)) agent.disconnect();
  Socket.all = [];
  vi.useRealTimers();
});

describe("Web Agent byte streams: receiving", () => {
  it("delivers ordered bytes and completes only at the authenticated end-of-stream", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    const events: string[] = [];
    subscription.on("end", () => events.push("end"));
    subscription.on("closed", () => events.push("closed"));
    expect(subscription.state).toBe("streaming");
    const payload = pattern(150_000);
    socket.bytes(ids.download, 1, payload.subarray(0, 65536));
    socket.bytes(ids.download, 2, payload.subarray(65536, 131072));
    socket.bytes(ids.download, 3, payload.subarray(131072));
    socket.receive({ type: "stream.eof", resourceId: ids.download, data: { flowId: "private-flow" } });
    expect(await readAll(subscription)).toEqual(payload);
    expect(subscription.received).toBe(150_000);
    expect(subscription.state).toBe("ended");
    expect(events).toEqual(["end", "closed"]);
    // The Web Agent closes the subscription after EOF: nothing else is sent.
    expect(socket.sent.at(-1)?.type).toBe("channel.subscribe");
    expect(JSON.stringify(subscription)).not.toContain("private-flow");
  });
  it("returns credit in batches, only for bytes the application has read", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    for (let sequence = 1; sequence <= 6; sequence++) socket.bytes(ids.download, sequence, pattern(65536, sequence));
    await tick();
    expect(socket.sent.filter((message) => message.type === "stream.credit")).toHaveLength(0);
    const reader = subscription.readable.getReader();
    for (let i = 0; i < 3; i++) await reader.read();
    expect(socket.sent.filter((message) => message.type === "stream.credit")).toHaveLength(0);
    await reader.read();
    const credit = socket.sent.filter((message) => message.type === "stream.credit");
    expect(credit).toEqual([expect.objectContaining({ resourceId: ids.download, bytes: 262144 })]);
    socket.reply(null, credit[0]);
    expect(agent.connected).toBe(true);
  });
  it("does not fail a finished stream when its last credit return is refused", async () => {
    // After the last frames the Web Agent drops the resource before the browser
    // reads the EOF, so a credit sent then is answered with invalid_request.
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    for (let sequence = 1; sequence <= 5; sequence++) socket.bytes(ids.download, sequence, pattern(65536));
    const reader = subscription.readable.getReader();
    for (let i = 0; i < 4; i++) await reader.read();
    const credit = socket.sent.filter((message) => message.type === "stream.credit");
    expect(credit).toHaveLength(1);
    socket.reply(null, credit[0], { code: "invalid_request", message: "invalid request", retryable: false });
    await tick();
    expect(subscription.state).toBe("streaming");
    socket.receive({ type: "stream.eof", resourceId: ids.download, data: { flowId: "f" } });
    expect((await reader.read()).value).toHaveLength(65536);
    expect((await reader.read()).done).toBe(true);
    expect(subscription.state).toBe("ended");
  });
  it("re-sends credit the client could not send instead of losing it", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    const blockers = Array.from({ length: 28 }, () => agent.listChannels("room").catch(() => {}));
    for (let sequence = 1; sequence <= 8; sequence++) socket.bytes(ids.download, sequence, pattern(65536));
    const reader = subscription.readable.getReader();
    for (let i = 0; i < 4; i++) await reader.read();
    await tick();
    expect(socket.sent.filter((message) => message.type === "stream.credit")).toHaveLength(0);
    for (const message of socket.sent.filter((entry) => entry.type === "channel.list")) socket.reply([], message);
    await Promise.all(blockers);
    await reader.read();
    expect(socket.sent.filter((message) => message.type === "stream.credit")).toEqual([
      expect.objectContaining({ bytes: 5 * 65536 }),
    ]);
  });
  it("accepts a stream start that arrives before the subscription's readiness event", async () => {
    const { agent, socket } = await connected();
    const pending = agent.subscribe(scope, "stream");
    socket.reply({ resourceId: ids.download, kind: "stream", state: "preparing" });
    const subscription = await pending;
    socket.receive({ type: "stream.started", resourceId: ids.download, data: { flowId: "f" } });
    socket.receive({ type: "subscription.ready", resourceId: ids.download, data: { kind: "stream" } });
    await subscription.ready;
    socket.bytes(ids.download, 1, pattern(3));
    socket.receive({ type: "stream.eof", resourceId: ids.download, data: { flowId: "f" } });
    expect(await readAll(subscription)).toEqual(pattern(3));
  });
  it("fails only this subscription when the Web Agent cuts a slow consumer", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    const errors = vi.fn();
    subscription.on("error", errors);
    socket.bytes(ids.download, 1, pattern(10));
    socket.receive({
      type: "resource.error",
      resourceId: ids.download,
      error: { code: "slow_consumer", message: "secret detail", retryable: false },
    });
    await expect(readAll(subscription)).rejects.toMatchObject({ code: "resource_exhausted", retryable: false });
    expect(errors.mock.calls[0]?.[0].message).not.toContain("secret");
    expect(subscription.state).toBe("closed");
    expect(agent.connected).toBe(true);
  });
  it("reports a truncated stream as an error, never as a complete one", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    socket.bytes(ids.download, 1, pattern(100));
    socket.receive({
      type: "resource.error",
      resourceId: ids.download,
      error: { code: "stream_truncated", message: "stream truncated", retryable: false },
    });
    await expect(readAll(subscription)).rejects.toMatchObject({
      code: "unavailable",
      message: expect.stringContaining("incomplete"),
    });
  });
  it("rejects an out-of-order or over-window frame by closing only that subscription", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    socket.bytes(ids.download, 2, pattern(10));
    expect(subscription.state).toBe("closed");
    expect(socket.sent.at(-1)).toMatchObject({ type: "channel.unsubscribe", resourceId: ids.download });
    expect(agent.connected).toBe(true);
    const next = await streaming(agent, socket, "00000000000000000000000000000001");
    for (let sequence = 1; sequence <= 16; sequence++)
      socket.bytes("00000000000000000000000000000001", sequence, pattern(65536));
    expect(next.state).toBe("streaming");
    socket.bytes("00000000000000000000000000000001", 17, pattern(1));
    expect(next.state).toBe("closed");
  });
  it("closes locally, unsubscribes, and ignores frames still in flight", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    const reading = readAll(subscription);
    const closing = subscription.close();
    expect(socket.sent.at(-1)).toMatchObject({ type: "channel.unsubscribe", resourceId: ids.download });
    socket.reply({ state: "closed" });
    await closing;
    await expect(reading).rejects.toBeInstanceOf(BeamAbortError);
    socket.bytes(ids.download, 1, pattern(10));
    expect(agent.connected).toBe(true);
  });
  it("cancelling the readable closes the subscription", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    await subscription.readable.cancel();
    expect(subscription.state).toBe("closed");
    expect(socket.sent.at(-1)).toMatchObject({ type: "channel.unsubscribe", resourceId: ids.download });
  });
  it("errors the readable on disconnect and does not resume after reconnect", async () => {
    const { agent, socket } = await connected();
    const subscription = await streaming(agent, socket);
    socket.bytes(ids.download, 1, pattern(10));
    socket.onclose?.({ code: 1006 });
    await expect(readAll(subscription)).rejects.toMatchObject({ code: "network" });
    const next = await connected();
    expect(next.socket.sent).toHaveLength(1);
    expect(subscription.state).toBe("closed");
  });
  it("maps a subscription that joins mid-stream to a conflict", async () => {
    const { agent, socket } = await connected();
    const pending = agent.subscribe(scope, "stream");
    socket.reply({ resourceId: ids.download, kind: "stream", state: "preparing" });
    const subscription = await pending;
    socket.receive({
      type: "resource.error",
      resourceId: ids.download,
      error: { code: "stream_in_progress", message: "stream in progress", retryable: false },
    });
    await expect(subscription.ready).rejects.toMatchObject({ code: "conflict" });
  });
  it("refuses a stream subscription on a channel of another kind", async () => {
    const { agent, socket } = await connected();
    const pending = agent.subscribe(scope, "stream");
    socket.reply({ resourceId: ids.download, kind: "message", state: "preparing" });
    await expect(pending).rejects.toMatchObject({ code: "config_invalid" });
  });
  it("drops frames for unknown resources and disconnects on malformed frames", async () => {
    const { agent, socket } = await connected();
    socket.bytes("ffffffffffffffffffffffffffffffff", 1, pattern(10));
    expect(agent.connected).toBe(true);
    socket.onmessage?.({ data: new Uint8Array([2, 1, 0, 0]).buffer });
    expect(agent.connected).toBe(false);
  });
});

describe("Web Agent byte streams: publishing", () => {
  it("frames writes in order within credit and finishes after the last frame", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    const payload = pattern(150_000);
    await upload.write(payload);
    expect(socket.frames.map((frame) => [frame.id, frame.sequence, frame.payload.length])).toEqual([
      [ids.upload, 1, 65536],
      [ids.upload, 2, 65536],
      [ids.upload, 3, 18928],
    ]);
    expect(upload.sent).toBe(150_000);
    const finishing = upload.finish();
    expect(upload.state).toBe("finishing");
    await tick();
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.finish", resourceId: ids.upload });
    socket.reply({ state: "finishing" });
    const completed = vi.fn();
    upload.on("completed", completed);
    socket.receive({
      type: "stream.completed",
      resourceId: ids.upload,
      data: {
        state: "completed",
        flow_id: "flow",
        publication_id: "publication-1",
        records: 3,
        bytes: 150_000,
        relay_id: "secret",
        worker_id: "secret",
        plan_version: 4,
        transport_profile: "secret",
      },
    });
    expect(await finishing).toEqual({ id: "publication-1", bytes: 150_000 });
    expect(completed).toHaveBeenCalledWith({ id: "publication-1", bytes: 150_000 });
    expect(upload.state).toBe("completed");
  });
  it("waits for credit before sending more bytes", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket, 65536);
    let done = false;
    const writing = upload.write(pattern(100_000)).then(() => (done = true));
    await tick();
    expect(socket.frames).toHaveLength(1);
    expect(done).toBe(false);
    socket.receive({ type: "stream.credit", resourceId: ids.upload, data: { bytes: 65536 } });
    await writing;
    expect(socket.frames.map((frame) => frame.payload.length)).toEqual([65536, 34464]);
  });
  it("waits for the socket buffer to drain before sending more frames", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    socket.bufferedAmount = 768 << 10;
    let done = false;
    const writing = upload.write(pattern(10)).then(() => (done = true));
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(done).toBe(false);
    socket.bufferedAmount = 0;
    await writing;
    expect(socket.frames).toHaveLength(1);
  });
  it("cancels: pending writes reject, the remote stream is cancelled, nothing more is sent", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket, 10);
    const writing = upload.write(pattern(100));
    const cancelling = upload.cancel();
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.cancel", resourceId: ids.upload });
    socket.reply({ state: "closed" });
    await cancelling;
    await expect(writing).rejects.toBeInstanceOf(BeamAbortError);
    await expect(upload.finish()).rejects.toBeInstanceOf(BeamAbortError);
    socket.receive({ type: "stream.credit", resourceId: ids.upload, data: { bytes: 100 } });
    expect(socket.frames).toHaveLength(0);
    expect(upload.state).toBe("closed");
  });
  it("surfaces a remote stream failure to pending writes and finish", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket, 10);
    const writing = upload.write(pattern(100));
    socket.receive({
      type: "resource.error",
      resourceId: ids.upload,
      error: { code: "no_active_targets", message: "no active targets", retryable: true },
    });
    await expect(writing).rejects.toMatchObject({ code: "unavailable", retryable: true });
    await expect(upload.finish()).rejects.toMatchObject({ code: "unavailable" });
    expect(agent.connected).toBe(true);
  });
  it("leaves an interrupted finish uncertain and never replays it after reconnect", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    await upload.write("hello");
    const finishing = upload.finish();
    await tick();
    socket.reply({ state: "finishing" });
    socket.onclose?.({ code: 1006 });
    await expect(finishing).rejects.toMatchObject({ code: "network" });
    const next = await connected();
    expect(next.socket.sent).toHaveLength(1);
    expect(next.socket.frames).toHaveLength(0);
  });
  it("an aborted write cancels the whole upload so no bytes are spliced", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket, 65536);
    const abort = new AbortController();
    const first = upload.write(pattern(100_000), { signal: abort.signal });
    const second = upload.write(pattern(10));
    await tick();
    expect(socket.frames).toHaveLength(1);
    abort.abort();
    await expect(first).rejects.toBeInstanceOf(BeamAbortError);
    await expect(second).rejects.toBeInstanceOf(BeamAbortError);
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.cancel", resourceId: ids.upload });
    socket.receive({ type: "stream.credit", resourceId: ids.upload, data: { bytes: 65536 } });
    expect(socket.frames).toHaveLength(1);
    expect(upload.state).toBe("closed");
  });
  it("retries a finish refused for load instead of cancelling a complete upload", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    await upload.write("all bytes");
    const finishing = upload.finish();
    await tick();
    socket.reply(null, socket.sent.at(-1), { code: "resource_limit", message: "resource limit", retryable: true });
    await vi.waitFor(() => expect(socket.sent.filter((m) => m.type === "stream.finish")).toHaveLength(2), {
      timeout: 1000,
    });
    expect(socket.sent.some((message) => message.type === "stream.cancel")).toBe(false);
    socket.reply({ state: "finishing" });
    socket.receive({ type: "stream.completed", resourceId: ids.upload, data: { publication_id: "p", bytes: 9 } });
    expect(await finishing).toEqual({ id: "p", bytes: 9 });
  });
  it("cancels the upload when a sink write fails", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    const writer = upload.writable.getWriter();
    await expect(writer.write(new ArrayBuffer(4) as unknown as Uint8Array)).rejects.toMatchObject({
      code: "config_invalid",
    });
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.cancel", resourceId: ids.upload });
    expect(upload.state).toBe("closed");
  });
  it("still releases the remote resource when the close request is refused locally", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    const blockers = Array.from({ length: 28 }, () => agent.listChannels("room").catch(() => {}));
    await expect(upload.cancel()).rejects.toMatchObject({ code: "resource_exhausted" });
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.cancel", resourceId: ids.upload });
    agent.disconnect();
    await Promise.all(blockers);
  });
  it("refuses writes once finishing has started", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    void upload.finish().catch(() => {});
    await expect(upload.write("late")).rejects.toMatchObject({ code: "config_invalid" });
  });
  it("aborting finish cancels the stream", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    const abort = new AbortController();
    const finishing = upload.finish({ signal: abort.signal });
    await tick();
    abort.abort();
    await expect(finishing).rejects.toBeInstanceOf(BeamAbortError);
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.cancel", resourceId: ids.upload });
  });
  it("pipes a ReadableStream through writable and finishes on close", async () => {
    const { agent, socket } = await connected();
    const upload = await opened(agent, socket);
    const source = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(pattern(70_000));
        controller.enqueue(pattern(5));
        controller.close();
      },
    });
    const piping = source.pipeTo(upload.writable);
    await vi.waitFor(() => expect(socket.sent.at(-1)?.type).toBe("stream.finish"));
    socket.reply({ state: "finishing" });
    socket.receive({ type: "stream.completed", resourceId: ids.upload, data: { publication_id: "p", bytes: 70_005 } });
    await piping;
    expect(socket.frames.map((frame) => frame.payload.length)).toEqual([65536, 4464, 5]);
  });
  it("cancels a stream whose open result arrives after the caller aborted", async () => {
    const { agent, socket } = await connected();
    const abort = new AbortController();
    const pending = agent.openStream(scope, { signal: abort.signal });
    const original = socket.sent.at(-1)!;
    abort.abort();
    await expect(pending).rejects.toBeInstanceOf(BeamAbortError);
    socket.reply({ resourceId: ids.upload, credit: 1 << 20 }, original);
    expect(socket.sent.at(-1)).toMatchObject({ type: "stream.cancel", resourceId: ids.upload });
    expect(agent.connected).toBe(true);
  });
  it("rejects credit beyond the window as a protocol violation", async () => {
    const { agent, socket } = await connected();
    await opened(agent, socket);
    socket.receive({ type: "stream.credit", resourceId: ids.upload, data: { bytes: 1 } });
    expect(agent.connected).toBe(false);
  });
});

describe("Web Agent error mapping", () => {
  it("does not treat inherited property names as error codes", async () => {
    const { agent, socket } = await connected();
    const pending = agent.listChannels("room");
    socket.reply(null, socket.sent.at(-1), { code: "constructor", message: "x", retryable: false });
    await expect(pending).rejects.toMatchObject({ code: "internal" });
  });
});
