import { brokenAgentConnection, type LocalAgentResponse } from "./agent-transport.js";
import { RoomsError, jsonObject } from "./errors.js";

/** Longest line a stream buffers while waiting for its end: far above any channel's payload limit. */
const MAX_LINE_CHARS = 32 << 20;

/**
 * An NDJSON stream of the local agent (a channel listen, a whisper listen, the event stream),
 * iterated with `for await`: one value per line, as the agent writes it.
 *
 * Leave `for await`, call `close()` or abort the call's `signal` to stop: each ends the iteration
 * without an error. The stream also ends without an error when the agent ends it (it fell more
 * than 256 messages behind, the member lost access, or the agent stopped): `endedByAgent` is then
 * `true`; resume a listen with `history: true` and `since` a little before the last message seen,
 * and drop the publications already handled. The event stream instead rejects with
 * {@link RoomsStreamEndedError} when the agent says it dropped events. A connection that breaks
 * (the agent crashed) rejects with a retryable {@link RoomsUnavailableError}.
 *
 * The agent sends no heartbeat: a quiet stream is not a dead one, so put no read timeout on it.
 */
export class AgentStream<T> implements AsyncIterable<T> {
  /** The agent registered the subscription before answering (`Beam-Stream-Ready`): nothing published after the answer is missed. */
  readonly ready: boolean;
  /** The listen shares the agent's one subscription of the channel (`Beam-Listen-Retained`). */
  readonly retained: boolean;
  /** Kept messages come first (`"transport": "local-history"`), then live ones, without gap or duplicate (`Beam-Listen-History`). */
  readonly history: boolean;
  /** The answer's headers, by lower-case name. */
  readonly headers: Readonly<Record<string, string | undefined>>;
  readonly #values: AsyncGenerator<T, void, undefined>;
  readonly #response: LocalAgentResponse;
  readonly #stopped: AbortSignal;
  readonly #stop: () => void;
  readonly #parse: (line: Record<string, unknown>) => T;
  #closed = false;
  #endedByAgent = false;

  /**
   * `stopped` aborts when the caller's signal stops the stream; `stop` releases what the call
   * holds; `parse` turns one decoded line into a value (and may throw a {@link RoomsError}).
   */
  constructor(response: LocalAgentResponse, stopped: AbortSignal, stop: () => void, parse: (line: Record<string, unknown>) => T) {
    this.#response = response;
    this.headers = response.headers;
    this.ready = response.headers["beam-stream-ready"] === "true";
    this.retained = response.headers["beam-listen-retained"] === "true";
    this.history = response.headers["beam-listen-history"] === "true";
    this.#stopped = stopped;
    this.#stop = stop;
    this.#parse = parse;
    this.#values = this.read();
  }

  /** The agent ended the stream (not `close()`, not the caller's signal). */
  get endedByAgent(): boolean {
    return this.#endedByAgent;
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return this.#values;
  }

  /** Stops the stream. */
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#response.close();
    this.#stop();
    await this.#values.return(undefined);
  }

  private async *read(): AsyncGenerator<T, void, undefined> {
    const decoder = new TextDecoder();
    let buffer = "";
    try {
      for await (const chunk of this.#response.body) {
        buffer += decoder.decode(chunk, { stream: true });
        for (let end = buffer.indexOf("\n"); end !== -1; end = buffer.indexOf("\n")) {
          const line = buffer.slice(0, end).trim();
          buffer = buffer.slice(end + 1);
          if (line) yield this.value(line);
        }
        if (buffer.length > MAX_LINE_CHARS) {
          throw new RoomsError({ status: 200, source: "agent", message: `The local agent sent a stream line over ${MAX_LINE_CHARS} characters.` });
        }
      }
      buffer += decoder.decode();
      if (buffer.trim()) yield this.value(buffer.trim());
      if (!this.#closed && !this.#stopped.aborted) this.#endedByAgent = true;
    } catch (error) {
      // Closing the stream, or aborting the caller's signal, cuts the connection under the reader:
      // that is its end, not a failure.
      if (this.#closed || this.#stopped.aborted) return;
      if (error instanceof RoomsError) throw error;
      throw brokenAgentConnection(error, "The connection to the local Beam agent broke while streaming.");
    } finally {
      if (!this.#closed) {
        this.#closed = true;
        this.#response.close();
        this.#stop();
      }
    }
  }

  private value(line: string): T {
    const decoded = jsonObject(line);
    if (!decoded) throw new RoomsError({ status: 200, source: "agent", message: "The local agent sent a stream line that is not a JSON object." });
    return this.#parse(decoded);
  }
}
