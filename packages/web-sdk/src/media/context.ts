/**
 * What every entry point (`connect`, `Call.join`, `Stage.join`, `Player.load`)
 * builds first: a logger, a bound `fetch`, the token source and the directory.
 */

import { BeamUnsupportedError } from "../core/errors/index.js";
import { createLogger } from "../core/logger/index.js";
import type { LogLevel, LogSink, Logger } from "../core/logger/index.js";
import { Directory } from "./directory.js";
import { ReceiptIdentity } from "./receipts.js";
import { MediaTokenSource } from "./token.js";
import type { TokenSource } from "./token.js";

export interface BaseMediaOptions {
  directoryUrl: string;
  fetch?: typeof fetch;
  logLevel?: LogLevel;
  logSink?: LogSink;
  debug?: boolean;
  /** How long the first join waits for the session's nodes to start. Default 30 s. */
  joinTimeoutMs?: number;
}

export interface MediaContext {
  logger: Logger;
  fetch: typeof fetch;
  tokens: MediaTokenSource;
  directory: Directory;
  /** The receipt key of the call, stage or player this context is for (S68). */
  receipts: ReceiptIdentity;
}

export function createMediaContext(token: TokenSource, options: BaseMediaOptions, scope: string): MediaContext {
  const logger = createLogger({
    level: options.logLevel ?? (options.debug === true ? "debug" : "warn"),
    ...(options.logSink ? { sink: options.logSink } : {}),
    scope: `beam:${scope}`,
  });
  const fetchImpl = options.fetch ?? globalThis.fetch;
  if (typeof fetchImpl !== "function") {
    throw new BeamUnsupportedError("No fetch implementation was found. Pass one as `fetch`.");
  }
  const boundFetch = fetchImpl.bind(globalThis);
  const receipts = new ReceiptIdentity();
  return {
    logger,
    fetch: boundFetch,
    tokens: new MediaTokenSource(token),
    receipts,
    directory: new Directory({
      directoryUrl: options.directoryUrl,
      fetch: boundFetch,
      logger,
      receipts,
      ...(options.joinTimeoutMs !== undefined ? { maxWaitMs: options.joinTimeoutMs } : {}),
    }),
  };
}
