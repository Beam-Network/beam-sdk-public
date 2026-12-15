import { describe, expect, it } from "vitest";

import { utf8 } from "../src/contracts/encoding.js";
import { signWebhook } from "../src/contracts/signed.js";
import { MediaWebhookError, verifyMediaWebhook } from "../src/media/index.js";

const SECRET = "whsec_mGwJ96AVFwQHM8xyYs4SE79k6NYKyesqfiCOT7XkmmM=";
const EVENT_ID = "evt_01hz8k3m4n5p6q7r8s9t0v1w2z";
const NOW = 1798761600;
const SESSION = "msn_test0000000000000000000000";

async function deliver(type: string, data: Record<string, unknown>) {
  const body = utf8(
    JSON.stringify({
      id: EVENT_ID,
      type,
      created_at: "2027-01-01T00:00:00Z",
      project_id: "mprj_test0000000000000000000000",
      data,
    }),
  );
  const headers = {
    "webhook-id": EVENT_ID,
    "webhook-timestamp": String(NOW),
    "webhook-signature": await signWebhook(SECRET, EVENT_ID, NOW, body),
  };
  return verifyMediaWebhook({ secret: SECRET, headers, body, now: NOW });
}

async function refusal(type: string, data: Record<string, unknown>) {
  const refused = await deliver(type, data).catch((error: unknown) => error);
  expect(refused).toBeInstanceOf(MediaWebhookError);
  return (refused as MediaWebhookError).code;
}

describe("session.ended webhook", () => {
  const ended = (reason: string) => ({ session_id: SESSION, ended_at: "2027-01-01T00:00:00Z", reason });

  it.each(["deleted", "idle", "project_deleted", "credits_exhausted"])("verifies the reason %s", async (reason) => {
    const event = await deliver("session.ended", ended(reason));
    expect(event.type).toBe("session.ended");
    expect(event.type === "session.ended" && event.data.reason).toBe(reason);
  });

  it("refuses a reason the contract does not define", async () => {
    expect(await refusal("session.ended", ended("expired"))).toBe("body");
  });
});

describe("recording.deleted webhook", () => {
  const deleted = { session_id: SESSION, recording_id: "mrec_test0000000000000000000000" };

  it("verifies a purged recording's event", async () => {
    const event = await deliver("recording.deleted", deleted);
    expect(event.type).toBe("recording.deleted");
    expect(event.data).toEqual(deleted);
  });

  it("refuses extra data and a type the contract does not define", async () => {
    expect(await refusal("recording.deleted", { ...deleted, reason: "purged" })).toBe("body");
    expect(await refusal("recording.purged", deleted)).toBe("body");
  });
});
