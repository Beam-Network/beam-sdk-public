import { describe, expect, it } from "vitest";

import { channelIngestUrls } from "../src/contracts/signed.js";
import { MediaApiClient } from "../src/media/api.js";
import { MediaIngestInactiveError } from "../src/media/errors.js";

// Spec 9.2, 9.4 and 9.11 (S60): broadcast channels and channel stream keys.

const CHANNEL = "mch_0123456789abcdefghijklmnop";
const PROJECT = "mprj_0123456789abcdefghijklmnop";
const SESSION = "msn_0123456789abcdefghijklmnop";
const KEY_ID = "msk_0123456789abcdefghijklmnop";

function channel(standbyError: unknown = null) {
  return {
    id: CHANNEL,
    project_id: PROJECT,
    name: "Main stage",
    template: {
      ladder: null,
      recording: { enabled: true, dvr_window_s: 7200 },
      regions: null,
      protection: { mode: "public", key_provider: null },
      start_grace_s: 86400,
      idle_end_s: 604800,
      max_participants: null,
      metadata: null,
    },
    ingest_standby: true,
    current_session_id: standbyError ? null : SESSION,
    standby_error: standbyError,
    created_at: "2027-01-01T00:00:00Z",
    updated_at: "2027-01-01T00:00:00Z",
  };
}

function session() {
  return {
    id: SESSION,
    project_id: PROJECT,
    room: null,
    delivery_profile: "broadcast",
    name: "Main stage",
    status: "idle",
    protection: { mode: "public", key_provider: null },
    hls_output: true,
    ladder: null,
    recording: { enabled: true, dvr_window_s: 7200 },
    regions: null,
    max_participants: null,
    metadata: null,
    topology_epoch: null,
    start_grace_s: 86400,
    idle_end_s: 604800,
    channel_id: CHANNEL,
    created_at: "2027-01-01T00:00:00Z",
    started_at: null,
    ended_at: null,
  };
}

function channelKey(ready: boolean, retryAfterMs: number | null, status: "active" | "revoked" = "active") {
  const urls = channelIngestUrls(CHANNEL, "example.net", null);
  return {
    id: KEY_ID,
    session_id: null,
    channel_id: CHANNEL,
    label: null,
    status,
    created_at: "2027-01-01T00:00:00Z",
    revoked_at: null,
    last_used_at: null,
    ingest: { ...urls, rtmps_server_url: null, ready, retry_after_ms: retryAfterMs },
  };
}

interface Call {
  method: string;
  url: string;
  body: unknown;
}

/** A fake Media API: `answers` maps "METHOD path" to successive `[status, body]` answers. */
function fake(answers: Record<string, [number, unknown][]>) {
  const calls: Call[] = [];
  const fetchStub = (async (url: string | URL, init?: RequestInit) => {
    const parsed = new URL(String(url));
    const method = init?.method ?? "GET";
    calls.push({ method, url: String(url), body: init?.body ? JSON.parse(String(init.body)) : undefined });
    const list = answers[`${method} ${parsed.pathname}`];
    if (!list) return new Response(JSON.stringify({ error: "not_found", detail: null }), { status: 404 });
    const [status, body] = list.length > 1 ? list.shift()! : list[0]!;
    return new Response(status === 204 ? null : JSON.stringify(body), {
      status,
      headers: { "content-type": "application/json" },
    });
  }) as unknown as typeof fetch;
  return { api: new MediaApiClient({ apiKey: "bk_test", baseUrl: "https://api.test", fetch: fetchStub }), calls };
}

describe("broadcast channels (S60)", () => {
  it("creates, lists, reads, updates and deletes channels", async () => {
    const standbyError = { error: "insufficient_credits", detail: null, retry_at: "2027-01-01T00:01:00Z" };
    const { api, calls } = fake({
      "POST /v1/media/channels": [[201, channel()]],
      "GET /v1/media/channels": [[200, { channels: [channel()], next_cursor: null }]],
      [`GET /v1/media/channels/${CHANNEL}`]: [[200, channel(standbyError)]],
      [`PATCH /v1/media/channels/${CHANNEL}`]: [[200, channel()]],
      [`DELETE /v1/media/channels/${CHANNEL}`]: [[204, null]],
      "GET /v1/media/sessions": [[200, { sessions: [session()], next_cursor: null }]],
    });
    await api.createChannel({
      project_id: PROJECT,
      name: "Main stage",
      ingest_standby: true,
      template: { ladder: "source", idle_end_s: 604800, recording: { enabled: true, dvr_window_s: 7200 } },
    });
    expect(calls[0]?.body).toMatchObject({ ingest_standby: true, template: { ladder: "source", idle_end_s: 604800 } });
    expect((await api.listChannels({ project_id: PROJECT, limit: 10 })).channels).toHaveLength(1);
    expect(calls[1]?.url).toBe(`https://api.test/v1/media/channels?project_id=${PROJECT}&limit=10`);
    const read = await api.getChannel(CHANNEL);
    expect(read.standby_error?.error).toBe("insufficient_credits");
    expect(read.current_session_id).toBeNull();
    await api.updateChannel(CHANNEL, { ingest_standby: false });
    expect(calls[3]).toMatchObject({ method: "PATCH", body: { ingest_standby: false } });
    await api.deleteChannel(CHANNEL);
    const sessions = await api.listSessions({ channel_id: CHANNEL });
    expect(calls[5]?.url).toBe(`https://api.test/v1/media/sessions?channel_id=${CHANNEL}`);
    expect(sessions.sessions[0]?.channel_id).toBe(CHANNEL);
  });

  it("refuses invalid create and update requests locally", async () => {
    const { api, calls } = fake({});
    await expect(api.createChannel({ project_id: PROJECT, name: "" })).rejects.toMatchObject({
      code: "invalid_request",
    });
    await expect(
      api.createChannel({ project_id: PROJECT, name: "x", template: { protection: { mode: "e2ee" as "public" } } }),
    ).rejects.toMatchObject({ code: "invalid_request" });
    await expect(api.updateChannel(CHANNEL, { template: { idle_end_s: 10 } })).rejects.toMatchObject({
      code: "invalid_request",
    });
    expect(calls).toHaveLength(0);
  });

  it("opens or reuses the channel's session", async () => {
    const { api, calls } = fake({
      [`POST /v1/media/channels/${CHANNEL}/session`]: [
        [201, session()],
        [200, session()],
      ],
    });
    expect(await api.openChannelSession(CHANNEL)).toMatchObject({ created: true, session: { channel_id: CHANNEL } });
    expect((await api.openChannelSession(CHANNEL)).created).toBe(false);
    expect(calls[0]?.body).toEqual({});
  });

  it("surfaces channel_standby_limit as a Media API error", async () => {
    const { api } = fake({
      "POST /v1/media/channels": [[409, { error: "channel_standby_limit", detail: "10 standby channels" }]],
    });
    await expect(api.createChannel({ project_id: PROJECT, name: "x", ingest_standby: true })).rejects.toMatchObject({
      status: 409,
      code: "channel_standby_limit",
    });
  });
});

describe("channel stream keys (S60)", () => {
  it("manages keys and waits for a channel key to be ready", async () => {
    const { api, calls } = fake({
      [`POST /v1/media/channels/${CHANNEL}/stream-keys`]: [[201, channelKey(false, 20)]],
      [`GET /v1/media/channels/${CHANNEL}/stream-keys`]: [
        [200, { stream_keys: [channelKey(false, 20)] }],
        [200, { stream_keys: [channelKey(true, null)] }],
      ],
      [`POST /v1/media/channels/${CHANNEL}/stream-keys/${KEY_ID}/rotate`]: [[200, channelKey(false, 20)]],
      [`DELETE /v1/media/channels/${CHANNEL}/stream-keys/${KEY_ID}`]: [[204, null]],
    });
    const key = await api.createChannelStreamKey(CHANNEL, { label: "obs" });
    expect(key.session_id).toBeNull();
    expect(key.ingest.whip_url).toBe(`https://ingest.example.net/v1/channels/${CHANNEL}/whip`);
    expect((await api.waitForChannelIngestReady(CHANNEL, KEY_ID)).ingest.ready).toBe(true);
    await api.rotateChannelStreamKey(CHANNEL, KEY_ID);
    await api.revokeChannelStreamKey(CHANNEL, KEY_ID);
    expect(calls.map((call) => call.method)).toEqual(["POST", "GET", "GET", "POST", "DELETE"]);
  });

  it("ends the wait at once when the channel has no open session", async () => {
    const { api, calls } = fake({
      [`GET /v1/media/channels/${CHANNEL}/stream-keys`]: [[200, { stream_keys: [channelKey(false, null)] }]],
    });
    const wait = api.waitForChannelIngestReady(CHANNEL, KEY_ID, { timeoutMs: 60_000 });
    await expect(wait).rejects.toBeInstanceOf(MediaIngestInactiveError);
    await expect(wait).rejects.toMatchObject({ code: "ingest_inactive", status: 409, reason: "no_session" });
    expect(calls).toHaveLength(1);
  });
});
