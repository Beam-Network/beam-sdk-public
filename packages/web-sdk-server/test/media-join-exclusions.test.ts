import { describe, expect, it } from "vitest";

import { joinRequestSchema } from "../src/contracts/wire.js";
import { MediaApiClient } from "../src/media/api.js";

describe("MediaApiClient.join exclusions (S56)", () => {
  it("sends exclude_epoch with the excluded nodes, and only with them", async () => {
    const bodies: unknown[] = [];
    const fetchStub = (async (_url: string | URL, init?: RequestInit) => {
      bodies.push(JSON.parse(String(init?.body)));
      return new Response(JSON.stringify({ error: "topology_pending", detail: null, retry_after_ms: 1000 }), {
        status: 503,
        headers: { "content-type": "application/json" },
      });
    }) as unknown as typeof fetch;
    const api = new MediaApiClient({
      apiKey: "bk_test",
      baseUrl: "https://api.test",
      directoryUrl: "https://directory.test",
      fetch: fetchStub,
    });
    await api
      .join("bmt1.token", { transport: "rtc", excludeNodeIds: ["sfu-1"], excludeEpoch: 3 })
      .catch(() => undefined);
    await api.join("bmt1.token", { transport: "rtc", excludeEpoch: 3 }).catch(() => undefined);
    expect(bodies[0]).toMatchObject({ exclude_node_ids: ["sfu-1"], exclude_epoch: 3 });
    expect(bodies[1]).not.toHaveProperty("exclude_epoch");
    for (const body of bodies) expect(joinRequestSchema.safeParse(body).success).toBe(true);
  });
});
