import { describe, expect, it } from "vitest";

import { BeamMediaError } from "../src/media/errors.js";
import { mediaFetch } from "../src/media/http.js";
import { noPublishEndpointError, retryablePublishError, withPublishRetry } from "../src/media/rtc/publish-retry.js";

const FATAL = new Set(["token_expired", "session_ended", "codec_not_allowed"]);

function clock() {
  let now = 0;
  return { now: () => now, advance: (ms: number) => (now += ms) };
}

describe("withPublishRetry", () => {
  it("retries a WHIP POST that cannot reach a host without DNS or certificate yet, then connects", async () => {
    // The publisher starts right after the session was created; its first POSTs fail at the
    // network level (unresolvable host, TLS refused) until the host is ready, then the node answers.
    let calls = 0;
    const unreachable = async () => {
      calls += 1;
      if (calls <= 3) throw new TypeError("fetch failed: getaddrinfo ENOTFOUND");
      return new Response("v=0\r\n", { status: 201, headers: { location: "/v1/rtc/msn_x/whip/r1" } });
    };
    const time = clock();
    const waits: number[] = [];
    const attempts: number[] = [];
    const response = await withPublishRetry(
      async (attempt) => {
        attempts.push(attempt);
        return mediaFetch(unreachable as typeof fetch, "https://worker-ingest-1.edge.example.net/v1/rtc/msn_x/whip", {
          method: "POST",
        });
      },
      {
        fatal: FATAL,
        signal: new AbortController().signal,
        closed: () => false,
        onRetry: (_attempt, wait) => {
          waits.push(wait);
          time.advance(wait);
        },
        now: time.now,
        random: () => 0,
        retryMs: 60_000,
      },
    ).catch((error: unknown) => error);
    expect(response).toBeInstanceOf(Response);
    expect((response as Response).status).toBe(201);
    expect(attempts).toEqual([0, 1, 2, 3]);
    // Backoff doubles from 500 ms.
    expect(waits).toEqual([500, 1000, 2000]);
  }, 10_000);

  it("waits at least the node's retry_after_ms on 503 topology_pending and draining", async () => {
    let calls = 0;
    const waits: number[] = [];
    const result = await withPublishRetry(
      async () => {
        calls += 1;
        if (calls === 1) throw new BeamMediaError("topology_pending", "pending", { status: 503, retryAfterMs: 2_000 });
        if (calls === 2) throw new BeamMediaError("draining", "draining", { status: 503 });
        return "connected";
      },
      {
        fatal: FATAL,
        signal: new AbortController().signal,
        closed: () => false,
        onRetry: (_a, wait) => waits.push(wait),
        random: () => 0,
      },
    );
    expect(result).toBe("connected");
    expect(waits[0]).toBe(2_000);
  }, 10_000);

  it("fails at once on errors no retry can fix, and after the retry window", async () => {
    let calls = 0;
    const fatal = withPublishRetry(
      async () => {
        calls += 1;
        throw new BeamMediaError("token_expired", "expired", { status: 401 });
      },
      { fatal: FATAL, signal: new AbortController().signal, closed: () => false },
    );
    await expect(fatal).rejects.toMatchObject({ mediaCode: "token_expired" });
    expect(calls).toBe(1);

    const time = clock();
    let tries = 0;
    const late = withPublishRetry(
      async () => {
        tries += 1;
        throw new BeamMediaError("network", "unreachable");
      },
      {
        fatal: FATAL,
        signal: new AbortController().signal,
        closed: () => false,
        now: time.now,
        onRetry: (_attempt, wait) => time.advance(wait),
        retryMs: 0,
      },
    );
    await expect(late).rejects.toMatchObject({ mediaCode: "network" });
    expect(tries).toBe(1);
  });

  it("classifies publish errors", () => {
    expect(retryablePublishError(new BeamMediaError("network", "x"), FATAL)).toBe(true);
    expect(retryablePublishError(new BeamMediaError("session_full", "x", { status: 409 }), FATAL)).toBe(true);
    expect(retryablePublishError(new BeamMediaError("http_502", "x", { status: 502 }), FATAL)).toBe(true);
    expect(retryablePublishError(new BeamMediaError("session_ended", "x", { status: 410 }), FATAL)).toBe(false);
    expect(retryablePublishError(new BeamMediaError("invalid_request", "x", { status: 400 }), FATAL)).toBe(false);
    expect(retryablePublishError(new Error("other"), FATAL)).toBe(false);
  });

  it("retries a join without publish endpoint for a publish token (origin not ready), not for a subscriber", async () => {
    // The stage's SFU host is not ready while a relay's is.
    expect(retryablePublishError(noPublishEndpointError(true), FATAL)).toBe(true);
    expect(retryablePublishError(noPublishEndpointError(false), new Set(["token_role_forbidden"]))).toBe(false);
    let joins = 0;
    const result = await withPublishRetry(
      async () => {
        joins += 1;
        if (joins < 3) throw noPublishEndpointError(true);
        return "published";
      },
      { fatal: FATAL, signal: new AbortController().signal, closed: () => false, random: () => 0, retryMs: 60_000 },
    );
    expect(result).toBe("published");
    expect(joins).toBe(3);
  }, 10_000);
});
