import { describe, expect, it } from "vitest";

import { MediaApiClient } from "../src/media/api.js";

const SESSION = "msn_0123456789abcdefghijklmnop";
const RECORDING = "mrec_0123456789abcdefghijklmnop";

function recording(status: string, purgedAt: string | null) {
  return {
    id: RECORDING,
    session_id: SESSION,
    status,
    format: "hls",
    started_at: "2027-01-01T00:00:00Z",
    ended_at: "2027-01-01T00:10:00Z",
    duration_ms: 600_000,
    bytes: 52_428_800,
    created_at: "2027-01-01T00:00:00Z",
    purged_at: purgedAt,
  };
}

function client(answer: (url: URL, init?: RequestInit) => Response) {
  const calls: string[] = [];
  const fetchStub = (async (url: string | URL, init?: RequestInit) => {
    const target = new URL(String(url));
    calls.push(`${init?.method ?? "GET"} ${target.pathname}`);
    return answer(target, init);
  }) as unknown as typeof fetch;
  return { api: new MediaApiClient({ apiKey: "bk_test", baseUrl: "https://api.test", fetch: fetchStub }), calls };
}

function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

describe("recordings (spec 9.5)", () => {
  it("reads recordings with purged_at, null until the files are purged", async () => {
    const live = recording("ready", null);
    const purged = recording("deleted", "2027-01-02T00:00:00Z");
    const { api } = client((url) =>
      url.pathname.endsWith("/recordings") ? json({ recordings: [live, purged] }) : json(purged),
    );
    expect(await api.listRecordings(SESSION)).toEqual([live, purged]);
    expect((await api.getRecording(RECORDING)).purged_at).toBe("2027-01-02T00:00:00Z");
  });

  it("reads an end-to-end encrypted recording with its recording key (9.14)", async () => {
    const sealed = {
      ...recording("ready", null),
      format: "sframe",
      public_key: "P0gBBQvPZgWk6vdPThAb2EpsTsajQ_bxQiCwK98BTn4",
      recording_key_id: "388c5a74b3802e03",
    };
    const { api } = client(() => json(sealed));
    expect(await api.getRecording(RECORDING)).toEqual(sealed);
  });

  it("refuses a recording without purged_at", async () => {
    const { purged_at: _, ...before } = recording("ready", null);
    const { api } = client(() => json(before));
    await expect(api.getRecording(RECORDING)).rejects.toMatchObject({ code: "invalid_response" });
  });

  it("deletes a recording whether its files are purged at once (204) or later (202)", async () => {
    let pending = true;
    const { api, calls } = client(() =>
      pending ? json(recording("deleted", null), 202) : new Response(null, { status: 204 }),
    );
    await expect(api.deleteRecording(RECORDING)).resolves.toBeUndefined();
    pending = false;
    await expect(api.deleteRecording(RECORDING)).resolves.toBeUndefined();
    expect(calls).toEqual([`DELETE /v1/media/recordings/${RECORDING}`, `DELETE /v1/media/recordings/${RECORDING}`]);
  });
});
