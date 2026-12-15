import { afterEach, describe, expect, it, vi } from "vitest";

import { silentLogger } from "../src/core/logger/index.js";
import { b64url, decodeB64url, fromHex, hex } from "../src/media/contracts/encoding.js";
import { openRecordingKey, sealRecordingKey } from "../src/media/contracts/record.js";
import { sframeKid } from "../src/media/contracts/sframe.js";
import type { SFrameSender } from "../src/media/contracts/sframe.js";
import type { MediaKeys } from "../src/media/contracts/wire.js";
import { E2eeController } from "../src/media/e2ee/controller.js";
import { RECORDING_KEY_POST_ATTEMPTS, RecordingKeySealer } from "../src/media/e2ee/recording-keys.js";
import { RecordDecryptor, RecordingKeyRing, recordingKeyOpener } from "../src/player/record/keys.js";
import type { SealedRecordingKey } from "../src/player/record/keys.js";
import { LIVE_SESSION, newSender, opusPacket, RECORDING_KEY, recordVectors, vp8Delta, vp8Key } from "./record-world.js";

const KEYS_URL = "https://api.example/v1/media/recording-keys";
const epochOf = (value: string): number => Number(BigInt(`0x${value}`));

interface Post {
  url: string;
  authorization: string | null;
  body: Record<string, unknown>;
}

/** A Media API answering each recording-keys POST with the next response (the last one repeats). */
function keysApi(answers: (number | { status: number; retryAfter?: string } | "network")[]): {
  fetch: typeof fetch;
  posts: Post[];
} {
  const posts: Post[] = [];
  const queue = [...answers];
  const fetchImpl = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    posts.push({
      url: String(input),
      authorization: new Headers(init?.headers).get("authorization"),
      body: JSON.parse(String(init?.body)) as Record<string, unknown>,
    });
    const answer = queue.length > 1 ? queue.shift() : queue[0];
    if (answer === "network" || answer === undefined) throw new TypeError("Failed to fetch");
    const { status, retryAfter } = typeof answer === "number" ? { status: answer, retryAfter: undefined } : answer;
    return new Response(null, { status, headers: retryAfter ? { "Retry-After": retryAfter } : {} });
  };
  return { fetch: fetchImpl as typeof fetch, posts };
}

function sealer(fetchImpl: typeof fetch, waits: number[], recordingKey = RECORDING_KEY): RecordingKeySealer {
  return new RecordingKeySealer({
    sessionId: LIVE_SESSION,
    recordingKey: { public_key: recordingKey.publicKey, recording_key_id: recordingKey.keyId, url: KEYS_URL },
    tokens: { get: async () => ({ token: "publisher-token" }) } as never,
    fetch: fetchImpl,
    logger: silentLogger,
    sleep: async (ms) => {
      waits.push(ms);
    },
  });
}

describe("sealing key epochs to the recording key", () => {
  it("matches the vectors (HPKE with the vectors' ephemeral keys)", async () => {
    const publicKey = decodeB64url(RECORDING_KEY.publicKey) as Uint8Array;
    for (const vector of recordVectors.sealed) {
      const epoch = epochOf(vector.epoch);
      const sealed = await sealRecordingKey(
        publicKey,
        vector.session_id,
        epoch,
        fromHex(vector.base_key),
        fromHex(vector.ephemeral),
      );
      expect(b64url(sealed.enc), vector.name).toBe(vector.enc);
      expect(b64url(sealed.ciphertext), vector.name).toBe(vector.ciphertext);
    }
  });

  it("posts each installed epoch once, with the media token, sealed so the recording key opens it", async () => {
    const api = keysApi([204]);
    const waits: number[] = [];
    const seal = sealer(api.fetch, waits);
    const baseKey = fromHex(recordVectors.sealed[0]?.base_key ?? "");
    seal.seal(1, baseKey);
    seal.seal(1, baseKey);
    seal.seal(2, fromHex("00112233445566778899aabbccddeeff"));
    await seal.idle();
    expect(api.posts.map((post) => post.body.epoch)).toEqual([1, 2]);
    const [first] = api.posts;
    expect(first?.url).toBe(KEYS_URL);
    expect(first?.authorization).toBe("Bearer publisher-token");
    expect(Object.keys(first?.body ?? {}).sort()).toEqual([
      "ciphertext",
      "enc",
      "epoch",
      "recording_key_id",
      "session_id",
    ]);
    expect(first?.body.session_id).toBe(LIVE_SESSION);
    expect(first?.body.recording_key_id).toBe(RECORDING_KEY.keyId);
    const opened = await openRecordingKey(
      RECORDING_KEY.privateKey,
      LIVE_SESSION,
      1,
      RECORDING_KEY.keyId,
      decodeB64url(String(first?.body.enc)) as Uint8Array,
      decodeB64url(String(first?.body.ciphertext)) as Uint8Array,
    );
    expect(hex(opened as Uint8Array)).toBe(recordVectors.sealed[0]?.base_key);
    expect(waits).toEqual([]);
  });

  it("posts nothing when the join's recording_key_id is not its key's", async () => {
    const api = keysApi([204]);
    const seal = sealer(api.fetch, [], { ...RECORDING_KEY, keyId: "0000000000000000" });
    seal.seal(1, new Uint8Array(16));
    await seal.idle();
    expect(api.posts).toEqual([]);
  });

  it("seals every epoch of each key document the controller installs", async () => {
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
    const document: MediaKeys = {
      schema_version: "beam-media-keys/v1",
      session_id: LIVE_SESSION,
      cipher_suite: 4,
      sender_index: 1,
      sender_slot: 0,
      current_epoch: 5,
      keys: [
        { epoch: 4, base_key: "000102030405060708090a0b0c0d0e0f" },
        { epoch: 5, base_key: "101112131415161718191a1b1c1d1e1f" },
      ],
      refresh_after_ms: 60_000,
    };
    const sealed: { epoch: number; key: string }[] = [];
    const controller = new E2eeController({
      options: {
        keyProvider: { keyProvider: "customer", fetchKeys: async () => document } as never,
        workerUrl: "w.js",
      },
      sessionId: LIVE_SESSION,
      tokens: { get: async () => ({ token: "t" }) } as never,
      logger: silentLogger,
      onErrors: () => {},
      sealer: {
        seal: (epoch: number, key: Uint8Array) => sealed.push({ epoch, key: hex(key) }),
        close: () => {},
      } as never,
    });
    await controller.start();
    expect(sealed).toEqual([
      { epoch: 4, key: "000102030405060708090a0b0c0d0e0f" },
      { epoch: 5, key: "101112131415161718191a1b1c1d1e1f" },
    ]);
    controller.close();
  });

  it("seals what it holds once a promotion gives it a recording key, fetching keys again", async () => {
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
    const reasons: string[] = [];
    const document: MediaKeys = {
      schema_version: "beam-media-keys/v1",
      session_id: LIVE_SESSION,
      cipher_suite: 4,
      sender_index: 2,
      sender_slot: 0,
      current_epoch: 1,
      keys: [{ epoch: 1, base_key: "202122232425262728292a2b2c2d2e2f" }],
      refresh_after_ms: 3_600_000,
    };
    const controller = new E2eeController({
      options: {
        keyProvider: {
          keyProvider: "customer",
          fetchKeys: async (request: { reason: string }) => {
            reasons.push(request.reason);
            return document;
          },
        } as never,
        workerUrl: "w.js",
      },
      sessionId: LIVE_SESSION,
      tokens: { get: async () => ({ token: "t" }) } as never,
      logger: silentLogger,
      onErrors: () => {},
    });
    // A listener: its join had no recording_key, so nothing is sealed.
    await controller.start();
    expect(controller.sealing).toBe(false);
    const sealed: { epoch: number; key: string }[] = [];
    const later = {
      seal: (epoch: number, key: Uint8Array) => sealed.push({ epoch, key: hex(key) }),
      close: vi.fn(),
    };
    await controller.startSealing(later as never);
    expect(controller.sealing).toBe(true);
    expect(reasons).toEqual(["start", "refresh"]);
    expect(sealed).toEqual([{ epoch: 1, key: "202122232425262728292a2b2c2d2e2f" }]);
    // A second recording key (a later join of the same session) changes nothing.
    const other = { seal: vi.fn(), close: vi.fn() };
    await controller.startSealing(other as never);
    expect(other.close).toHaveBeenCalledOnce();
    expect(reasons).toEqual(["start", "refresh"]);
    controller.close();
    expect(later.close).toHaveBeenCalledOnce();
  });

  afterEach(() => vi.unstubAllGlobals());
});

describe("seal post retries", () => {
  it("waits for Retry-After on 429, then posts again", async () => {
    const api = keysApi([{ status: 429, retryAfter: "3" }, 204]);
    const waits: number[] = [];
    const seal = sealer(api.fetch, waits);
    seal.seal(1, new Uint8Array(16));
    await seal.idle();
    expect(api.posts).toHaveLength(2);
    expect(waits).toEqual([3_000]);
  });

  it("backs off on 5xx and network errors, doubling from 1 s", async () => {
    const api = keysApi([503, "network", 500, 204]);
    const waits: number[] = [];
    const seal = sealer(api.fetch, waits);
    seal.seal(1, new Uint8Array(16));
    await seal.idle();
    expect(api.posts).toHaveLength(4);
    expect(waits).toEqual([1_000, 2_000, 4_000]);
  });

  it.each([400, 401, 403, 404, 409, 422])("never retries a %i", async (status) => {
    const api = keysApi([status, 204]);
    const waits: number[] = [];
    const seal = sealer(api.fetch, waits);
    seal.seal(1, new Uint8Array(16));
    seal.seal(2, new Uint8Array(16));
    await seal.idle();
    // One attempt per epoch: the refusal is final, the next epoch is still posted.
    expect(api.posts.map((post) => post.body.epoch)).toEqual([1, 2]);
    expect(waits).toEqual([]);
  });

  it(`gives up after ${RECORDING_KEY_POST_ATTEMPTS} attempts, the backoff capped at 30 s`, async () => {
    const api = keysApi([503]);
    const waits: number[] = [];
    const seal = sealer(api.fetch, waits);
    seal.seal(1, new Uint8Array(16));
    await seal.idle();
    expect(api.posts).toHaveLength(RECORDING_KEY_POST_ATTEMPTS);
    expect(waits).toEqual([1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]);
  });

  it("stops retrying once closed", async () => {
    const api = keysApi([503]);
    const waits: number[] = [];
    const seal = sealer(api.fetch, waits);
    seal.seal(1, new Uint8Array(16));
    seal.close();
    await seal.idle();
    expect(api.posts.length).toBeLessThanOrEqual(1);
  });
});

describe("unsealing a recording's keys", () => {
  const entries = recordVectors.sealed.map((vector) => ({
    epoch: epochOf(vector.epoch),
    enc: vector.enc,
    ciphertext: vector.ciphertext,
  }));

  it("opens the vectors with the private key, as bytes or B64URL", async () => {
    for (const privateKey of [RECORDING_KEY.privateKey, b64url(RECORDING_KEY.privateKey)]) {
      const open = await recordingKeyOpener({ privateKey }, LIVE_SESSION, RECORDING_KEY.keyId, silentLogger);
      for (const [index, entry] of entries.entries()) {
        expect(hex((await open(entry)) as Uint8Array)).toBe(recordVectors.sealed[index]?.base_key);
      }
    }
  });

  it("opens nothing the vectors say must fail", async () => {
    const open = await recordingKeyOpener(
      { privateKey: RECORDING_KEY.privateKey },
      LIVE_SESSION,
      RECORDING_KEY.keyId,
      silentLogger,
    );
    for (const failure of recordVectors.open_failures) {
      const opener =
        failure.session_id === LIVE_SESSION
          ? open
          : await recordingKeyOpener(
              { privateKey: RECORDING_KEY.privateKey },
              failure.session_id,
              RECORDING_KEY.keyId,
              silentLogger,
            );
      const entry = { epoch: epochOf(failure.epoch), enc: failure.enc, ciphertext: failure.ciphertext };
      expect(await opener(entry), failure.name).toBeNull();
    }
  });

  it("refuses a private key that is not the recording's", async () => {
    await expect(
      recordingKeyOpener({ privateKey: new Uint8Array(32).fill(7) }, LIVE_SESSION, RECORDING_KEY.keyId, silentLogger),
    ).rejects.toMatchObject({ mediaCode: "invalid_request" });
    await expect(recordingKeyOpener({}, LIVE_SESSION, RECORDING_KEY.keyId, silentLogger)).rejects.toMatchObject({
      mediaCode: "invalid_request",
    });
  });

  it("hands each sealed entry to `unseal` and keeps what opens", async () => {
    const seen: SealedRecordingKey[] = [];
    const open = await recordingKeyOpener(
      {
        unseal: async (key) => {
          seen.push(key);
          return openRecordingKey(
            RECORDING_KEY.privateKey,
            key.session_id,
            key.epoch,
            key.recording_key_id,
            decodeB64url(key.enc) as Uint8Array,
            decodeB64url(key.ciphertext) as Uint8Array,
          );
        },
      },
      LIVE_SESSION,
      RECORDING_KEY.keyId,
      silentLogger,
    );
    const first = entries[0] as (typeof entries)[number];
    expect(hex((await open(first)) as Uint8Array)).toBe(recordVectors.sealed[0]?.base_key);
    expect(seen).toEqual([
      {
        session_id: LIVE_SESSION,
        epoch: first.epoch,
        recording_key_id: RECORDING_KEY.keyId,
        enc: first.enc,
        ciphertext: first.ciphertext,
      },
    ]);
    const throwing = await recordingKeyOpener(
      {
        unseal: () => {
          throw new Error("vault offline");
        },
      },
      LIVE_SESSION,
      RECORDING_KEY.keyId,
      silentLogger,
    );
    expect(await throwing(first)).toBeNull();
  });

  it("keeps each epoch's distinct keys, dropping entries that do not open", async () => {
    const keys = new Map([
      ["good", fromHex("000102030405060708090a0b0c0d0e0f")],
      ["dup", fromHex("000102030405060708090a0b0c0d0e0f")],
      ["other", fromHex("ffeeddccbbaa99887766554433221100")],
    ]);
    const enc = b64url(new Uint8Array(32));
    const ring = new RecordingKeyRing(
      [
        { epoch: 3, enc, ciphertext: b64url(new Uint8Array(32).fill(1)) },
        { epoch: 3, enc, ciphertext: b64url(new Uint8Array(32).fill(2)) },
        { epoch: 3, enc, ciphertext: b64url(new Uint8Array(32).fill(3)) },
        { epoch: 3, enc, ciphertext: b64url(new Uint8Array(32).fill(4)) },
        { epoch: 259, enc, ciphertext: b64url(new Uint8Array(32).fill(1)) },
      ],
      async (entry) => {
        const tag = decodeB64url(entry.ciphertext)?.[0];
        return tag === 1
          ? (keys.get("good") ?? null)
          : tag === 2
            ? (keys.get("dup") ?? null)
            : tag === 3
              ? (keys.get("other") ?? null)
              : null;
      },
    );
    expect((await ring.keys(3)).map(hex)).toEqual([
      "000102030405060708090a0b0c0d0e0f",
      "ffeeddccbbaa99887766554433221100",
    ]);
    expect(ring.epochsFor(3)).toEqual([3, 259]);
    expect(ring.epochs).toBe(2);
  });
});

describe("decrypting a recording's frames", () => {
  const goodKey = fromHex("000102030405060708090a0b0c0d0e0f");
  const badKey = fromHex("0f0e0d0c0b0a09080706050403020100");
  const enc = b64url(new Uint8Array(32));
  const entry = (epoch: number, tag: number) => ({ epoch, enc, ciphertext: b64url(new Uint8Array(32).fill(tag)) });

  it("keeps the entry whose key authenticates frames, whatever its place", async () => {
    // A hostile publisher's entry comes first: it opens, but to a key that authenticates nothing.
    const ring = new RecordingKeyRing([entry(7, 1), entry(7, 2)], async (sealed) =>
      decodeB64url(sealed.ciphertext)?.[0] === 1 ? badKey : goodKey,
    );
    const decryptor = new RecordDecryptor(ring);
    const video = newSender("vp8");
    const audio = newSender("opus", 2);
    const key = await video.protect(7, goodKey, vp8Key());
    const delta = await video.protect(7, goodKey, vp8Delta());
    const sound = await audio.protect(7, goodKey, opusPacket());
    const kidOf = (sender: SFrameSender) => sframeKid(sender.senderSlot, sender.instance, sender.senderIndex, 7);
    expect(await decryptor.decrypt("vp8", key, kidOf(video))).toEqual(vp8Key());
    expect(await decryptor.decrypt("vp8", delta, kidOf(video))).toEqual(vp8Delta());
    expect(await decryptor.decrypt("opus", sound, kidOf(audio))).toEqual(opusPacket());
    expect(Object.fromEntries(decryptor.failures)).toEqual({});
    // The good key now comes first for the epoch.
    expect(hex((await ring.keys(7))[0] as Uint8Array)).toBe(hex(goodKey));
  });

  it("finds the epoch among those sharing a KID's low 8 bits, back and forth", async () => {
    const later = fromHex("a0a1a2a3a4a5a6a7a8a9aaabacadaeaf");
    const ring = new RecordingKeyRing([entry(3, 1), entry(259, 2)], async (sealed) =>
      decodeB64url(sealed.ciphertext)?.[0] === 1 ? goodKey : later,
    );
    const decryptor = new RecordDecryptor(ring);
    const sender = newSender("opus");
    const kid = (epoch: number) => sframeKid(sender.senderSlot, sender.instance, sender.senderIndex, epoch);
    const at3 = await sender.protect(3, goodKey, opusPacket());
    const at259 = await sender.protect(259, later, opusPacket(false));
    const again3 = await sender.protect(3, goodKey, opusPacket());
    expect(await decryptor.decrypt("opus", at3, kid(3))).toEqual(opusPacket());
    expect(await decryptor.decrypt("opus", at259, kid(259))).toEqual(opusPacket(false));
    // Going back to the older epoch with the same low bits (a seek) still decrypts.
    expect(await decryptor.decrypt("opus", again3, kid(3))).toEqual(opusPacket());
  });

  it("counts frames no key opens", async () => {
    const ring = new RecordingKeyRing([entry(1, 1)], async () => badKey);
    const decryptor = new RecordDecryptor(ring);
    const sender = newSender("opus");
    const kid = (epoch: number) => sframeKid(sender.senderSlot, sender.instance, sender.senderIndex, epoch);
    expect(await decryptor.decrypt("opus", await sender.protect(1, goodKey, opusPacket()), kid(1))).toBeNull();
    expect(await decryptor.decrypt("opus", await sender.protect(2, goodKey, opusPacket()), kid(2))).toBeNull();
    expect(Object.fromEntries(decryptor.failures)).toEqual({ authentication_failed: 1, no_key: 1 });
  });
});
