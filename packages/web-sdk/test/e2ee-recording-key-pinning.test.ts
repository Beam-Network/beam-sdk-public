/**
 * Pinning the recording key (S85): a publisher of a recorded `e2ee` session seals its key epochs only to a recording
 * key the app pinned (`e2ee.recording.expectedKey`) or approved (`e2ee.recording.approve`). The join response is
 * Beam's: these tests exist because a join naming any `recording_key` used to receive every publisher's base keys,
 * so whoever could add one (Core, the directory, the app server) could read an end-to-end encrypted call.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { silentLogger } from "../src/core/logger/index.js";
import { Call } from "../src/media/call.js";
import { b64url, decodeB64url } from "../src/media/contracts/encoding.js";
import { recordingKeyId } from "../src/media/contracts/record.js";
import type { MediaKeys } from "../src/media/contracts/wire.js";
import { customerKeyProvider } from "../src/media/e2ee/keys.js";
import { RecordingKeyGate } from "../src/media/e2ee/recording-keys.js";
import type { E2eeRecordingOptions, JoinRecordingKey, RecordingKeyRefused } from "../src/media/e2ee/recording-keys.js";
import { Stage } from "../src/media/stage.js";
import type { RealtimeSession } from "../src/media/rtc/session.js";
import { MediaWorld, SESSION_ID, publishToken, settle } from "./media-world.js";
import { RECORDING_KEY } from "./record-world.js";

const KEYS_URL = "https://api.example/v1/media/recording-keys";

/** The app's recording key, as the join offers it. */
const APP_KEY: JoinRecordingKey = {
  public_key: RECORDING_KEY.publicKey,
  recording_key_id: RECORDING_KEY.keyId,
  url: KEYS_URL,
};

/** Another well-formed recording key: what a compromised Core, directory or app server would add to a join. */
async function foreignKey(): Promise<JoinRecordingKey> {
  const bytes = new Uint8Array(32).fill(9);
  return { public_key: b64url(bytes), recording_key_id: await recordingKeyId(bytes), url: KEYS_URL };
}

const document: MediaKeys = {
  schema_version: "beam-media-keys/v1",
  session_id: SESSION_ID,
  cipher_suite: 4,
  sender_index: 1,
  sender_slot: 0,
  current_epoch: 2,
  keys: [
    { epoch: 1, base_key: "000102030405060708090a0b0c0d0e0f" },
    { epoch: 2, base_key: "101112131415161718191a1b1c1d1e1f" },
  ],
  refresh_after_ms: 3_600_000,
};

describe("the recording key gate", () => {
  function gate(options: E2eeRecordingOptions | undefined): { gate: RecordingKeyGate; refused: RecordingKeyRefused[] } {
    const refused: RecordingKeyRefused[] = [];
    return {
      gate: new RecordingKeyGate({ options, logger: silentLogger, onRefused: (item) => refused.push(item) }),
      refused,
    };
  }

  it("refuses every key when the app pinned and approved none (default deny)", async () => {
    const { gate: subject, refused } = gate(undefined);
    expect(await subject.allows(SESSION_ID, APP_KEY)).toBe(false);
    expect(refused).toEqual([
      {
        sessionId: SESSION_ID,
        publicKey: APP_KEY.public_key,
        recordingKeyId: APP_KEY.recording_key_id,
        reason: "not_configured",
      },
    ]);
    const empty = gate({});
    expect(await empty.gate.allows(SESSION_ID, APP_KEY)).toBe(false);
    expect(empty.refused.map((item) => item.reason)).toEqual(["not_configured"]);
  });

  it("allows the pinned key, as B64URL or bytes", async () => {
    for (const expectedKey of [RECORDING_KEY.publicKey, decodeB64url(RECORDING_KEY.publicKey) as Uint8Array]) {
      const { gate: subject, refused } = gate({ expectedKey });
      expect(await subject.allows(SESSION_ID, APP_KEY)).toBe(true);
      expect(refused).toEqual([]);
    }
  });

  it("refuses a key that is not the pinned one, and a pinned value that is no key", async () => {
    const foreign = await foreignKey();
    const { gate: subject, refused } = gate({ expectedKey: RECORDING_KEY.publicKey });
    expect(await subject.allows(SESSION_ID, foreign)).toBe(false);
    expect(refused).toEqual([
      {
        sessionId: SESSION_ID,
        publicKey: foreign.public_key,
        recordingKeyId: foreign.recording_key_id,
        reason: "mismatch",
      },
    ]);
    const garbage = gate({ expectedKey: "not-a-key" });
    expect(await garbage.gate.allows(SESSION_ID, APP_KEY)).toBe(false);
    expect(garbage.refused.map((item) => item.reason)).toEqual(["mismatch"]);
  });

  it("asks approve once per key and seals only on true", async () => {
    const approve = vi.fn(async () => true);
    const { gate: subject } = gate({ approve });
    expect(await subject.allows(SESSION_ID, APP_KEY)).toBe(true);
    expect(await subject.allows(SESSION_ID, APP_KEY)).toBe(true);
    expect(approve).toHaveBeenCalledOnce();
    expect(approve).toHaveBeenCalledWith({
      sessionId: SESSION_ID,
      publicKey: APP_KEY.public_key,
      recordingKeyId: APP_KEY.recording_key_id,
    });

    for (const answer of [
      () => false,
      () => Promise.reject(new Error("no")),
      () => {
        throw new Error("no");
      },
    ]) {
      const { gate: refusing, refused } = gate({ approve: answer as () => boolean });
      expect(await refusing.allows(SESSION_ID, APP_KEY)).toBe(false);
      expect(await refusing.allows(SESSION_ID, APP_KEY)).toBe(false);
      // Reported once per key, not on every re-join.
      expect(refused.map((item) => item.reason)).toEqual(["rejected"]);
    }
  });

  it("needs both the pin and the approval when both are given", async () => {
    const approve = vi.fn(() => true);
    const { gate: subject, refused } = gate({ expectedKey: RECORDING_KEY.publicKey, approve });
    expect(await subject.allows(SESSION_ID, await foreignKey())).toBe(false);
    expect(approve).not.toHaveBeenCalled();
    expect(refused.map((item) => item.reason)).toEqual(["mismatch"]);
    const declined = gate({ expectedKey: RECORDING_KEY.publicKey, approve: () => false });
    expect(await declined.gate.allows(SESSION_ID, APP_KEY)).toBe(false);
    expect(declined.refused.map((item) => item.reason)).toEqual(["rejected"]);
  });

  it("refuses a key whose recording_key_id is not its own, even when approved", async () => {
    const { gate: subject, refused } = gate({ approve: () => true });
    expect(await subject.allows(SESSION_ID, { ...APP_KEY, recording_key_id: "0000000000000000" })).toBe(false);
    expect(refused.map((item) => item.reason)).toEqual(["invalid"]);
  });

  it("calls the app's onRefused too", async () => {
    const seen: string[] = [];
    const { gate: subject, refused } = gate({
      expectedKey: RECORDING_KEY.publicKey,
      onRefused: (item) => seen.push(item.reason),
    });
    await subject.allows(SESSION_ID, await foreignKey());
    expect(seen).toEqual(["mismatch"]);
    expect(refused).toHaveLength(1);
  });
});

describe("publishers of a recorded e2ee session", () => {
  let world: MediaWorld;
  let session: RealtimeSession | undefined;

  beforeEach(() => {
    vi.stubGlobal(
      "Worker",
      class {
        onmessage: unknown = null;
        onerror: unknown = null;
        postMessage(): void {}
        terminate(): void {}
      },
    );
    vi.stubGlobal("RTCRtpScriptTransform", class {});
    world = new MediaWorld();
    world.protection = {
      mode: "e2ee",
      frame_scheme: "beam-sframe-v1",
      key_provider: "customer",
      segment_encryption: null,
    };
    world.recordingKey = APP_KEY;
    world.install();
  });

  afterEach(async () => {
    await session?.leave();
    session = undefined;
    world.uninstall();
    vi.unstubAllGlobals();
  });

  function options(recording?: E2eeRecordingOptions) {
    return {
      directoryUrl: MediaWorld.directoryUrl,
      fetch: world.fetch,
      autoSubscribe: "none" as const,
      logLevel: "silent" as const,
      e2ee: {
        keyProvider: customerKeyProvider({ fetchKeys: async () => document }),
        workerUrl: "w.js",
        ...(recording ? { recording } : {}),
      },
    };
  }

  async function joinCall(recording?: E2eeRecordingOptions): Promise<{ call: Call; refused: RecordingKeyRefused[] }> {
    const refused: RecordingKeyRefused[] = [];
    const call = await Call.join(
      await publishToken("speaker"),
      options(recording ? { ...recording, onRefused: (item) => refused.push(item) } : undefined),
    );
    session = call;
    return { call, refused };
  }

  async function posted(): Promise<number[]> {
    await settle(50);
    return world.sealedPosts.map((post) => post.epoch as number);
  }

  it("seal nothing when the app neither pinned nor approved the key", async () => {
    const { call } = await joinCall();
    const events: RecordingKeyRefused[] = [];
    call.on("e2ee.recording_key_refused", (item) => events.push(item));
    expect(await posted()).toEqual([]);
    // A re-join offering the same key is not reported again.
    await call.reconnect();
    expect(await posted()).toEqual([]);
    expect(events).toEqual([]);
  });

  it("seal every epoch to the pinned key", async () => {
    const { refused } = await joinCall({ expectedKey: RECORDING_KEY.publicKey });
    expect(await posted()).toEqual([1, 2]);
    expect(world.sealedPosts[0]?.recording_key_id).toBe(RECORDING_KEY.keyId);
    expect(refused).toEqual([]);
  });

  it("seal nothing to a key that is not the pinned one, and say so", async () => {
    const foreign = await foreignKey();
    world.recordingKey = foreign;
    const { refused } = await joinCall({ expectedKey: RECORDING_KEY.publicKey });
    expect(await posted()).toEqual([]);
    expect(refused).toEqual([
      {
        sessionId: SESSION_ID,
        publicKey: foreign.public_key,
        recordingKeyId: foreign.recording_key_id,
        reason: "mismatch",
      },
    ]);
  });

  it("seal to the key the app approved", async () => {
    const approve = vi.fn(() => true);
    await joinCall({ approve });
    expect(await posted()).toEqual([1, 2]);
    expect(approve).toHaveBeenCalledOnce();
  });

  it("check a key that only a re-join offers", async () => {
    world.recordingKey = null;
    const { call, refused } = await joinCall({ expectedKey: RECORDING_KEY.publicKey });
    const events: RecordingKeyRefused[] = [];
    call.on("e2ee.recording_key_refused", (item) => events.push(item));
    world.recordingKey = await foreignKey();
    await call.reconnect();
    expect(await posted()).toEqual([]);
    expect(events.map((item) => item.reason)).toEqual(["mismatch"]);
    expect(refused.map((item) => item.reason)).toEqual(["mismatch"]);
  });

  describe("a stage listener promoted to speak", () => {
    async function joinListener(recording?: E2eeRecordingOptions): Promise<Stage> {
      world.deliveryProfile = "stage";
      const stage = await Stage.join(
        await publishToken("listener", undefined, undefined, "subscribe"),
        options(recording),
      );
      session = stage;
      return stage;
    }

    it("seals nothing to an unpinned key", async () => {
      const stage = await joinListener();
      const events: RecordingKeyRefused[] = [];
      stage.on("e2ee.recording_key_refused", (item) => events.push(item));
      await stage.promote(await publishToken("listener"));
      expect(await posted()).toEqual([]);
      expect(events.map((item) => item.reason)).toEqual(["not_configured"]);
    });

    it("seals nothing to a key that is not the pinned one", async () => {
      world.recordingKey = await foreignKey();
      const stage = await joinListener({ expectedKey: RECORDING_KEY.publicKey });
      const events: RecordingKeyRefused[] = [];
      stage.on("e2ee.recording_key_refused", (item) => events.push(item));
      await stage.promote(await publishToken("listener"));
      expect(await posted()).toEqual([]);
      expect(events.map((item) => item.reason)).toEqual(["mismatch"]);
    });

    it("seals the epochs it holds to the pinned key", async () => {
      const stage = await joinListener({ expectedKey: RECORDING_KEY.publicKey });
      expect(await posted()).toEqual([]);
      await stage.promote(await publishToken("listener"));
      expect(await posted()).toEqual([1, 2]);
    });
  });
});
