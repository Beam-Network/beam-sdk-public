import { BeamAbortError, BeamConfigError, BeamTimeoutError } from "../core/errors/index.js";
import type { BeamError } from "../core/errors/index.js";
import { EventEmitter } from "../core/events/index.js";
import {
  asError,
  encodeFrame,
  FRAME_PAYLOAD,
  object,
  protocolError,
  remoteError,
  STREAM_WINDOW,
  streamResult,
} from "./protocol.js";
import { BINARY_BUFFER_MARK } from "./transport.js";
import type { AgentTransport, WireResource } from "./transport.js";
import type {
  AgentChannelScope,
  AgentStreamResult,
  AgentStreamSubscription,
  AgentStreamSubscriptionEvents,
  AgentStreamUpload,
  AgentStreamUploadEvents,
} from "./types.js";

/**
 * Consumed bytes are returned as credit in batches: every credit return uses one
 * of the session's request IDs (4,096 per connection), so returning per frame
 * would exhaust a session after 256 MiB. A quarter window keeps 3/4 of the
 * window available to the sender and lets one session receive about 1 GiB.
 */
const CREDIT_BATCH = STREAM_WINDOW / 4;

/** Receives one incoming byte stream; credit returns only for bytes the application read. */
export class StreamSubscription
  extends EventEmitter<AgentStreamSubscriptionEvents>
  implements AgentStreamSubscription, WireResource
{
  readonly scope: Readonly<AgentChannelScope>;
  readonly kind = "stream" as const;
  readonly ready: Promise<void>;
  readonly readable: ReadableStream<Uint8Array>;
  readonly id: string;
  readonly #owner: AgentTransport;
  #state: "preparing" | "ready" | "streaming" | "ended" | "closed" = "preparing";
  #resolve!: () => void;
  #reject!: (error: BeamError) => void;
  #timer: ReturnType<typeof setTimeout>;
  #closed?: Promise<void>;
  #controller!: ReadableStreamDefaultController<Uint8Array>;
  #queue: Uint8Array[] = [];
  #queued = 0;
  #received = 0;
  #sequence = 1;
  #unreturned = 0;
  #wake?: () => void;

  constructor(owner: AgentTransport, id: string, scope: AgentChannelScope) {
    super();
    this.#owner = owner;
    this.id = id;
    this.scope = Object.freeze({ ...scope });
    this.ready = new Promise<void>((resolve, reject) => {
      this.#resolve = resolve;
      this.#reject = reject;
    });
    void this.ready.catch(() => {});
    this.readable = new ReadableStream<Uint8Array>(
      {
        start: (controller) => {
          this.#controller = controller;
        },
        // Called only when the application asks for bytes (high-water mark 0),
        // so credit tracks what the application actually consumed.
        pull: (controller) => this.#pull(controller),
        // Do not hold the application's cancel() on the Web Agent's reply.
        cancel: () => {
          this.close().catch(() => {});
        },
      },
      { highWaterMark: 0 },
    );
    this.#timer = setTimeout(() => {
      this.disconnected(new BeamTimeoutError("Stream subscription did not become ready."));
      owner.control("channel.unsubscribe", { resourceId: id });
    }, 35000);
    owner.resources.set(id, this);
  }
  get state(): "preparing" | "ready" | "streaming" | "ended" | "closed" {
    return this.#state;
  }
  get received(): number {
    return this.#received;
  }
  event(type: string, data: unknown, error: unknown): void {
    if (this.#state === "closed" || this.#state === "ended") return;
    if (type === "resource.error") {
      this.disconnected(remoteError(error));
    } else if (type === "subscription.ready") {
      this.#ready();
    } else if (type === "stream.started") {
      object(data);
      // A subscription joining a ready listener can see the start before its
      // own readiness event: the start implies readiness.
      this.#ready();
      if (this.#state === "ready") {
        this.#state = "streaming";
        this.emit("started", undefined);
      }
    } else if (type === "stream.eof") {
      if (this.#state !== "streaming") {
        this.#fail(protocolError());
        return;
      }
      // The Web Agent closes its side after EOF: no unsubscribe is needed.
      this.#state = "ended";
      this.#owner.resources.delete(this.id);
      this.#wake?.();
      this.emit("end", undefined);
      this.emit("closed", undefined);
      this.removeAllListeners();
    }
  }
  #ready(): void {
    if (this.#state !== "preparing") return;
    clearTimeout(this.#timer);
    this.#state = "ready";
    this.#resolve();
    this.emit("ready", undefined);
  }
  frame(sequence: number, payload: Uint8Array): void {
    if (this.#state === "closed" || this.#state === "ended") return;
    // Bytes arrive only within the window this client granted, in order.
    if (
      this.#state !== "streaming" ||
      sequence !== this.#sequence ||
      this.#queued + this.#unreturned + payload.length > STREAM_WINDOW
    ) {
      this.#fail(protocolError());
      return;
    }
    this.#sequence++;
    this.#received += payload.length;
    this.#queued += payload.length;
    this.#queue.push(payload);
    this.#wake?.();
  }
  #pull(controller: ReadableStreamDefaultController<Uint8Array>): Promise<void> | void {
    const chunk = this.#queue.shift();
    if (chunk) {
      this.#queued -= chunk.length;
      controller.enqueue(chunk);
      this.#consumed(chunk.length);
      return;
    }
    if (this.#state === "ended") {
      controller.close();
      return;
    }
    if (this.#state === "closed") return;
    return new Promise<void>((resolve) => {
      this.#wake = () => {
        this.#wake = undefined;
        resolve(this.#state === "closed" ? undefined : this.#pull(controller));
      };
    });
  }
  #consumed(bytes: number): void {
    if (this.#state !== "streaming") return;
    this.#unreturned += bytes;
    if (this.#unreturned < CREDIT_BATCH) return;
    const credit = this.#unreturned;
    this.#unreturned = 0;
    // A refused credit never fails the stream: after the last frames the Web
    // Agent drops the resource before the browser reads its EOF and answers
    // invalid_request. Keep the bytes owed; if credit is truly missing, the Web
    // Agent ends the subscription itself (slow consumer).
    this.#owner
      .request("stream.credit", { resourceId: this.id, bytes: credit }, () => undefined)
      .catch((error: unknown) => {
        // A timed-out or aborted credit may have been applied: never count it twice.
        if (error instanceof BeamTimeoutError || error instanceof BeamAbortError) return;
        if (this.#state === "streaming") this.#unreturned += credit;
      });
  }
  #fail(reason: BeamError): void {
    if (this.#state === "closed" || this.#state === "ended") return;
    this.disconnected(reason);
    this.#owner.control("channel.unsubscribe", { resourceId: this.id });
  }
  disconnected(reason: BeamError): void {
    if (this.#state === "closed" || this.#state === "ended") return;
    this.#state = "closed";
    clearTimeout(this.#timer);
    this.#reject(reason);
    this.#owner.resources.delete(this.id);
    this.#queue = [];
    this.#queued = 0;
    // Never close the readable here: only an authenticated EOF completes a stream.
    try {
      this.#controller.error(reason);
    } catch {
      /* Already closed by the application. */
    }
    this.#wake?.();
    if (!(reason instanceof BeamAbortError)) this.emit("error", reason);
    this.emit("closed", undefined);
    this.removeAllListeners();
  }
  close(): Promise<void> {
    if (this.#closed) return this.#closed;
    if (this.#state === "closed" || this.#state === "ended") return Promise.resolve();
    this.disconnected(new BeamAbortError("Stream subscription closed."));
    this.#closed = this.#owner.connected ? release(this.#owner, "channel.unsubscribe", this.id) : Promise.resolve();
    return this.#closed;
  }
}

interface Waiter {
  ready: () => boolean;
  resolve: () => void;
  reject: (error: BeamError) => void;
}

/** Publishes one byte stream: frames are sent only within credit granted by the Web Agent. */
export class StreamUpload extends EventEmitter<AgentStreamUploadEvents> implements AgentStreamUpload, WireResource {
  readonly scope: Readonly<AgentChannelScope>;
  readonly id: string;
  readonly #owner: AgentTransport;
  #state: "open" | "finishing" | "completed" | "closed" = "open";
  #credit: number;
  #sequence = 1;
  #sent = 0;
  #writes: Promise<void> = Promise.resolve();
  #waiters = new Set<Waiter>();
  #poll?: ReturnType<typeof setTimeout>;
  #result: Promise<AgentStreamResult>;
  #resolveResult!: (result: AgentStreamResult) => void;
  #rejectResult!: (error: BeamError) => void;
  #finishing?: Promise<AgentStreamResult>;
  #closing?: Promise<void>;
  #reason?: BeamError;
  #writable?: WritableStream<Uint8Array>;

  constructor(owner: AgentTransport, id: string, scope: AgentChannelScope, credit: number) {
    super();
    this.#owner = owner;
    this.id = id;
    this.scope = Object.freeze({ ...scope });
    this.#credit = credit;
    this.#result = new Promise<AgentStreamResult>((resolve, reject) => {
      this.#resolveResult = resolve;
      this.#rejectResult = reject;
    });
    void this.#result.catch(() => {});
    owner.resources.set(id, this);
  }
  get state(): "open" | "finishing" | "completed" | "closed" {
    return this.#state;
  }
  get sent(): number {
    return this.#sent;
  }
  get writable(): WritableStream<Uint8Array> {
    this.#writable ??= new WritableStream<Uint8Array>({
      // A sink write that fails (for example a chunk that is not bytes) leaves a
      // partial stream: cancel it rather than wait for the server's idle timeout.
      write: (chunk) =>
        this.write(chunk).catch((error: unknown) => {
          this.#cancelQuietly();
          throw error;
        }),
      close: async () => {
        await this.finish();
      },
      abort: () => this.cancel(),
    });
    return this.#writable;
  }
  event(type: string, data: unknown, error: unknown): void {
    if (this.#state === "closed" || this.#state === "completed") return;
    if (type === "resource.error") {
      this.disconnected(remoteError(error));
    } else if (type === "stream.credit") {
      const bytes = object(data).bytes;
      if (!Number.isSafeInteger(bytes) || (bytes as number) <= 0 || this.#credit + (bytes as number) > STREAM_WINDOW)
        throw protocolError();
      this.#credit += bytes as number;
      this.#check();
    } else if (type === "stream.completed") {
      if (this.#state !== "finishing") throw protocolError();
      const result = streamResult(data);
      this.#state = "completed";
      this.#owner.resources.delete(this.id);
      this.#resolveResult(result);
      this.emit("completed", { ...result });
      this.emit("closed", undefined);
      this.removeAllListeners();
    }
  }
  write(data: string | Uint8Array, options: { signal?: AbortSignal } = {}): Promise<void> {
    const bytes = typeof data === "string" ? new TextEncoder().encode(data) : data;
    if (!(bytes instanceof Uint8Array))
      return Promise.reject(new BeamConfigError("Stream data must be bytes or text."));
    if (this.#state !== "open")
      return Promise.reject(this.#reason ?? new BeamConfigError("The stream no longer accepts writes."));
    // Copy now: the caller may reuse its buffer once write() returns.
    const copy = bytes.slice();
    const write = this.#writes.then(() => this.#send(copy, options.signal));
    this.#writes = write.catch(() => {});
    return write;
  }
  async #send(bytes: Uint8Array, signal?: AbortSignal): Promise<void> {
    for (let offset = 0; offset < bytes.length;) {
      const size = Math.min(FRAME_PAYLOAD, bytes.length - offset);
      await this.#wait(
        () => this.#credit >= size && this.#owner.bufferedAmount + size + 32 <= BINARY_BUFFER_MARK,
        signal,
      );
      if (this.#state !== "open" && this.#state !== "finishing") throw this.#reason ?? new BeamAbortError();
      try {
        this.#owner.sendBinary(encodeFrame(this.id, this.#sequence, bytes.subarray(offset, offset + size)));
      } catch (error) {
        const failure = asError(error);
        this.#fail(failure);
        throw failure;
      }
      this.#sequence++;
      this.#credit -= size;
      this.#sent += size;
      offset += size;
    }
  }
  #wait(ready: () => boolean, signal?: AbortSignal): Promise<void> {
    if (this.#reason) return Promise.reject(this.#reason);
    // Part of this write may already be sent: continuing with later writes would
    // splice bytes, so an aborted write cancels the whole upload.
    if (signal?.aborted) {
      this.#cancelQuietly();
      return Promise.reject(new BeamAbortError());
    }
    if (ready()) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      const abort = (): void => {
        this.#waiters.delete(waiter);
        reject(new BeamAbortError());
        this.#cancelQuietly();
      };
      const waiter: Waiter = {
        ready,
        resolve: () => {
          signal?.removeEventListener("abort", abort);
          resolve();
        },
        reject: (error) => {
          signal?.removeEventListener("abort", abort);
          reject(error);
        },
      };
      signal?.addEventListener("abort", abort, { once: true });
      this.#waiters.add(waiter);
      this.#check();
    });
  }
  /** Releases waiters whose condition holds; polls while the socket buffer drains (it has no event). */
  #check(): void {
    clearTimeout(this.#poll);
    this.#poll = undefined;
    for (const waiter of [...this.#waiters]) {
      if (!waiter.ready()) continue;
      this.#waiters.delete(waiter);
      waiter.resolve();
    }
    if (this.#waiters.size && this.#owner.bufferedAmount > 0 && this.#owner.bufferedAmount !== Infinity)
      this.#poll = setTimeout(() => this.#check(), 20);
  }
  finish(options: { signal?: AbortSignal } = {}): Promise<AgentStreamResult> {
    if (!this.#finishing) {
      if (this.#state !== "open")
        return Promise.reject(this.#reason ?? new BeamConfigError("The stream is no longer open."));
      // Refuse new writes now; queued writes still drain before end-of-stream.
      this.#state = "finishing";
      this.#finishing = (async () => {
        await this.#writes;
        if (this.#reason) throw this.#reason;
        // A refusal for load (local request limit or the server's rate limit) is
        // known not to have applied: retry it rather than cancel a complete upload.
        for (let attempt = 1; ; attempt++) {
          try {
            await this.#owner.request("stream.finish", { resourceId: this.id }, () => undefined);
            break;
          } catch (error) {
            if (asError(error).code !== "resource_exhausted" || attempt >= 5 || this.#reason) throw error;
            await new Promise((resolve) => setTimeout(resolve, 200 * attempt));
          }
        }
        return this.#result;
      })();
      // An uncertain end is never left running: the caller decides whether to publish again.
      this.#finishing.catch((error: unknown) => this.#fail(asError(error)));
    }
    const finishing = this.#finishing;
    const signal = options.signal;
    if (!signal) return finishing;
    if (signal.aborted) {
      this.#cancelQuietly();
      return Promise.reject(new BeamAbortError());
    }
    return new Promise<AgentStreamResult>((resolve, reject) => {
      const abort = (): void => {
        this.#cancelQuietly();
        reject(new BeamAbortError());
      };
      signal.addEventListener("abort", abort, { once: true });
      finishing.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
    });
  }
  #cancelQuietly(): void {
    this.cancel().catch(() => {});
  }
  #fail(reason: BeamError): void {
    if (this.#state === "closed" || this.#state === "completed") return;
    this.disconnected(reason);
    this.#owner.control("stream.cancel", { resourceId: this.id });
  }
  disconnected(reason: BeamError): void {
    if (this.#state === "closed" || this.#state === "completed") return;
    this.#state = "closed";
    this.#reason = reason;
    clearTimeout(this.#poll);
    this.#owner.resources.delete(this.id);
    for (const waiter of [...this.#waiters]) waiter.reject(reason);
    this.#waiters.clear();
    this.#rejectResult(reason);
    if (!(reason instanceof BeamAbortError)) this.emit("error", reason);
    this.emit("closed", undefined);
    this.removeAllListeners();
  }
  cancel(): Promise<void> {
    if (this.#closing) return this.#closing;
    if (this.#state === "closed" || this.#state === "completed") return Promise.resolve();
    this.disconnected(new BeamAbortError("Stream upload cancelled."));
    this.#closing = this.#owner.connected ? release(this.#owner, "stream.cancel", this.id) : Promise.resolve();
    return this.#closing;
  }
}

/**
 * Closes a resource on the Web Agent. If the request is refused (for example at
 * the client's pending-request limit), still send the idempotent close.
 */
function release(owner: AgentTransport, type: "channel.unsubscribe" | "stream.cancel", id: string): Promise<void> {
  return owner
    .request(type, { resourceId: id }, () => undefined)
    .catch((error: unknown) => {
      owner.control(type, { resourceId: id });
      throw error;
    });
}
