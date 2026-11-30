import { describe, expect, it } from "vitest";

import { MediaApiClient } from "../src/media/api.js";
import { SESSION_IDLE_END_MAX_S, SESSION_IDLE_END_MIN_S } from "../src/media/index.js";

const PROJECT = "mprj_0123456789abcdefghijklmnop";

function session(idleEndS: number | null) {
  return {
    id: "msn_0123456789abcdefghijklmnop",
    project_id: PROJECT,
    room: null,
    delivery_profile: "broadcast",
    name: null,
    status: "idle",
    protection: { mode: "public", key_provider: null },
    hls_output: true,
    ladder: null,
    recording: { enabled: false, dvr_window_s: 7200 },
    regions: null,
    max_participants: null,
    metadata: null,
    topology_epoch: null,
    start_grace_s: 86400,
    idle_end_s: idleEndS,
    created_at: "2027-01-01T00:00:00Z",
    started_at: null,
    ended_at: null,
  };
}

function client() {
  const bodies: Record<string, unknown>[] = [];
  const fetchStub = (async (_url: string | URL, init?: RequestInit) => {
    const body = JSON.parse(String(init?.body)) as Record<string, unknown>;
    bodies.push(body);
    return new Response(JSON.stringify(session((body.idle_end_s as number | undefined) ?? null)), {
      status: 201,
      headers: { "content-type": "application/json" },
    });
  }) as unknown as typeof fetch;
  return { api: new MediaApiClient({ apiKey: "bk_test", baseUrl: "https://api.test", fetch: fetchStub }), bodies };
}

describe("createSession idle_end_s (spec 9.3, S55)", () => {
  it("sends idle_end_s for a broadcast and returns it in the session", async () => {
    const { api, bodies } = client();
    const created = await api.createSession({
      project_id: PROJECT,
      delivery_profile: "broadcast",
      idle_end_s: SESSION_IDLE_END_MAX_S,
    });
    expect(bodies[0]).toMatchObject({ delivery_profile: "broadcast", idle_end_s: 604_800 });
    expect(created.idle_end_s).toBe(604_800);
    const plain = await api.createSession({ project_id: PROJECT, delivery_profile: "broadcast" });
    expect(bodies[1]).not.toHaveProperty("idle_end_s");
    expect(plain.idle_end_s).toBeNull();
    await api.createSession({ project_id: PROJECT, delivery_profile: "broadcast", idle_end_s: SESSION_IDLE_END_MIN_S });
    expect(bodies[2]).toMatchObject({ idle_end_s: 600 });
  });

  it("refuses idle_end_s out of range or on other profiles before calling Core", async () => {
    const { api, bodies } = client();
    for (const request of [
      { project_id: PROJECT, delivery_profile: "broadcast" as const, idle_end_s: 599 },
      { project_id: PROJECT, delivery_profile: "broadcast" as const, idle_end_s: 604_801 },
      { project_id: PROJECT, delivery_profile: "stage" as const, idle_end_s: 3_600 },
      { project_id: PROJECT, delivery_profile: "interactive" as const, idle_end_s: null },
    ]) {
      await expect(api.createSession(request)).rejects.toMatchObject({ code: "invalid_request" });
    }
    expect(bodies).toHaveLength(0);
  });
});
