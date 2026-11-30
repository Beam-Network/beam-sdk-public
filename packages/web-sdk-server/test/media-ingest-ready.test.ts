import { describe, expect, it } from "vitest";

import { MediaApiClient } from "../src/media/api.js";
import { MediaIngestInactiveError } from "../src/media/errors.js";

const SESSION = "msn_test0000000000000000000000";
const KEY_ID = "msk_0123456789abcdefghijklmnop";

function streamKey(ready: boolean, retryAfterMs: number | null, status: "active" | "revoked" = "active") {
  return {
    id: KEY_ID,
    session_id: SESSION,
    label: null,
    status,
    created_at: "2027-01-01T00:00:00Z",
    revoked_at: null,
    last_used_at: null,
    ingest: {
      whip_url: `https://0123456789abcdefghijklmnop.ingest.example.net/v1/ingest/${SESSION}/whip`,
      rtmp_server_url: "rtmp://0123456789abcdefghijklmnop.ingest.example.net:1935/live",
      rtmps_server_url: "rtmps://0123456789abcdefghijklmnop.ingest.example.net:1936/live",
      srt_url: `srt://0123456789abcdefghijklmnop.ingest.example.net:9000?streamid=#!::r=${SESSION},m=publish,s={stream_key}`,
      ready,
      retry_after_ms: retryAfterMs,
    },
  };
}

function client(answers: unknown[]) {
  const requests: string[] = [];
  const fetchStub = (async (url: string | URL) => {
    requests.push(String(url));
    const body = answers.shift();
    return new Response(JSON.stringify({ stream_keys: [body] }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  }) as unknown as typeof fetch;
  return { api: new MediaApiClient({ apiKey: "bk_test", baseUrl: "https://api.test", fetch: fetchStub }), requests };
}

describe("waitForIngestReady", () => {
  it("polls the stream key after each retry_after_ms until its ingest is ready", async () => {
    // Created right after the session: node starting, then host waiting for its certificate, then ready.
    const { api, requests } = client([streamKey(false, 20), streamKey(false, 20), streamKey(true, null)]);
    const key = await api.waitForIngestReady(SESSION, KEY_ID);
    expect(key.ingest.ready).toBe(true);
    expect(requests).toHaveLength(3);
    expect(requests[0]).toBe(`https://api.test/v1/media/sessions/${SESSION}/stream-keys`);
  });

  it("fails at once for a key that can no longer become ready, and past its timeout", async () => {
    // Spec 9.4: retry_after_ms null ends the wait at once, as an outcome distinct from a timeout.
    const revoked = client([streamKey(false, null, "revoked")]).api.waitForIngestReady(SESSION, KEY_ID);
    await expect(revoked).rejects.toBeInstanceOf(MediaIngestInactiveError);
    await expect(revoked).rejects.toMatchObject({ code: "ingest_inactive", status: 409, reason: "revoked" });
    await expect(
      client([streamKey(false, null, "active")]).api.waitForIngestReady(SESSION, KEY_ID),
    ).rejects.toMatchObject({ code: "ingest_inactive", reason: "session_ended" });
    await expect(
      client([streamKey(false, 50)]).api.waitForIngestReady(SESSION, KEY_ID, { timeoutMs: 0 }),
    ).rejects.toMatchObject({
      code: "ingest_not_ready",
      status: 503,
      retryAfterMs: 50,
    });
  });
});
