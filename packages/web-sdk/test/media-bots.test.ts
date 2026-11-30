import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { Call } from "../src/media/call.js";
import { isMediaError } from "../src/media/errors.js";
import { OPUS_FMTP_MUSIC, OPUS_FMTP_WHEP_SLOT } from "../src/media/contracts/wire.js";
import { checkActivities } from "../src/media/rtc/bots.js";
import { musicAnswer, musicOffer } from "../src/media/rtc/publisher.js";
import { setLocalOffer } from "../src/media/rtc/resource.js";
import { withOpusFmtp } from "../src/media/rtc/sdp.js";
import { stereoReceive } from "../src/media/rtc/subscriber.js";
import type { Participant, ParticipantActivity } from "../src/media/types.js";
import { MediaWorld, localTrack, publishToken, settle } from "./media-world.js";

describe("set_activities lists", () => {
  it("are deduplicated, checked and in canonical order", () => {
    expect(checkActivities(["recording", "recording"])).toEqual(["recording"]);
    expect(checkActivities(["assisting", "recording"])).toEqual(["recording", "assisting"]);
    expect(checkActivities(["recording", "transcribing", "translating", "assisting"])).toHaveLength(4);
    expect(checkActivities(["dancing"])).toBeNull();
  });
});

const SDP = [
  "v=0",
  "o=- 1 2 IN IP4 127.0.0.1",
  "s=-",
  "t=0 0",
  "m=audio 9 UDP/TLS/RTP/SAVPF 111 63",
  "a=mid:0",
  "a=rtpmap:111 opus/48000/2",
  "a=fmtp:111 minptime=10;useinbandfec=1;usedtx=1",
  "a=rtpmap:63 red/48000/2",
  "m=audio 9 UDP/TLS/RTP/SAVPF 109",
  "a=mid:1",
  "a=rtpmap:109 opus/48000/2",
  "m=video 9 UDP/TLS/RTP/SAVPF 96",
  "a=mid:2",
  "a=rtpmap:96 VP8/90000",
  "",
].join("\r\n");

describe("stereo Opus in SDP (S64)", () => {
  it("offers OPUS_FMTP_WHEP_SLOT on every receive slot", () => {
    const out = stereoReceive(SDP);
    expect(out).toContain(`a=fmtp:111 ${OPUS_FMTP_WHEP_SLOT}\r\n`);
    expect(out).toContain(`a=rtpmap:109 opus/48000/2\r\na=fmtp:109 ${OPUS_FMTP_WHEP_SLOT}\r\n`);
    expect(out).not.toContain("a=fmtp:96");
  });

  it("publishes music in stereo without DTX, at its bitrate", () => {
    const offer = musicOffer(SDP, [0]);
    expect(offer).toContain(`a=fmtp:111 ${OPUS_FMTP_MUSIC}\r\n`);
    expect(offer).not.toContain("a=fmtp:109");
    const answer = musicAnswer(SDP, [0], 128_000);
    expect(answer).toContain(`a=fmtp:111 ${OPUS_FMTP_MUSIC};maxaveragebitrate=128000\r\n`);
  });

  it("leaves sections it does not select alone", () => {
    expect(withOpusFmtp(SDP, () => false, { stereo: "1" })).toBe(SDP);
  });
});

describe("a browser refusing the rewritten offer", () => {
  const logger = { debug: () => undefined } as never;
  const pc = (refuse: boolean) => {
    const set: string[] = [];
    return {
      set,
      setLocalDescription: async (description: { sdp?: string }) => {
        if (refuse && description.sdp?.includes("stereo=1")) throw new Error("InvalidModificationError");
        set.push(description.sdp ?? "");
      },
    };
  };

  it("sets the rewritten offer when the browser takes it", async () => {
    const target = pc(false);
    await setLocalOffer(target as never, { type: "offer", sdp: SDP }, stereoReceive, logger);
    expect(target.set).toEqual([stereoReceive(SDP)]);
  });

  it("falls back to the browser's own offer when it refuses the rewrite", async () => {
    const target = pc(true);
    await setLocalOffer(target as never, { type: "offer", sdp: SDP }, stereoReceive, logger);
    expect(target.set).toEqual([SDP]);
  });
});

describe("participant kind, activities and music in a call", () => {
  let world: MediaWorld;
  let calls: Call[] = [];

  beforeEach(() => {
    world = new MediaWorld();
    world.install();
  });

  afterEach(async () => {
    for (const call of calls) await call.leave();
    calls = [];
    world.uninstall();
  });

  async function join(identity: string): Promise<Call> {
    const call = await Call.join(await publishToken(identity), {
      directoryUrl: MediaWorld.directoryUrl,
      fetch: world.fetch,
      autoSubscribe: "none",
      logLevel: "silent",
    });
    calls.push(call);
    return call;
  }

  it("shows a bot's kind and its activities to the others", async () => {
    world.bots.add("notetaker");
    const alice = await join("alice");
    const changes: { identity: string; activities: readonly ParticipantActivity[] }[] = [];
    alice.on("activities.changed", ({ participant, activities }) =>
      changes.push({ identity: participant.identity, activities }),
    );
    const joined: Participant[] = [];
    alice.on("participant.joined", (item) => joined.push(item));
    const bot = await join("notetaker");
    await settle();
    // The world announces participants on the next welcome; the bot's own view sees alice as human.
    expect(bot.participants.find((item) => item.identity === "alice")?.kind).toBe("human");
    await bot.setActivities(["transcribing", "recording"]);
    await settle();
    const seen = alice.participants.find((item) => item.identity === "notetaker");
    expect(seen?.kind).toBe("bot");
    expect(seen?.activities).toEqual(["recording", "transcribing"]);
    expect(changes.at(-1)).toEqual({ identity: "notetaker", activities: ["recording", "transcribing"] });
    expect(bot.localParticipant?.activities).toEqual(["recording", "transcribing"]);
    await bot.setActivities([]);
    await settle();
    expect(alice.participants.find((item) => item.identity === "notetaker")?.activities).toEqual([]);
    expect(changes.at(-1)).toEqual({ identity: "notetaker", activities: [] });
  });

  it("takes the local kind from a real token's kind claim (S63)", async () => {
    const call = await Call.join(await publishToken("notes-bot", undefined, "bot"), {
      directoryUrl: MediaWorld.directoryUrl,
      fetch: world.fetch,
      autoSubscribe: "none",
      logLevel: "silent",
    });
    calls.push(call);
    expect(call.localParticipant?.kind).toBe("bot");
    const human = await join("alice");
    await settle();
    expect(human.localParticipant?.kind).toBe("human");
    expect(human.participants.find((item) => item.identity === "notes-bot")?.kind).toBe("bot");
  });

  it("a listener learns its own first activities from the ack", async () => {
    world.ownUpdates = false;
    const alice = await join("alice");
    const own: (readonly ParticipantActivity[])[] = [];
    alice.on("activities.changed", ({ participant, activities }) => {
      if (participant.isLocal) own.push(activities);
    });
    await alice.setActivities(["translating"]);
    expect(alice.localParticipant?.activities).toEqual(["translating"]);
    expect(alice.localParticipant?.kind).toBe("human");
    expect(own).toEqual([["translating"]]);
  });

  it("a human may not record: the node refuses with forbidden", async () => {
    const alice = await join("alice");
    const error = await alice.setActivities(["recording"]).catch((value: unknown) => value);
    expect(isMediaError(error) && error.mediaCode).toBe("forbidden");
    await alice.setActivities(["translating"]);
    await expect(alice.setActivities(["filming" as ParticipantActivity])).rejects.toMatchObject({
      mediaCode: "invalid_request",
    });
    expect(world.placements[0]!.commands.filter((item) => item.type === "set_activities")).toHaveLength(2);
  });

  it("publishes music as its own source", async () => {
    const dj = await join("dj");
    await dj.publishMusic(localTrack("audio"));
    await settle();
    expect(world.placements[0]!.tracksOf("dj").music).toMatchObject({ kind: "audio", source: "music" });
    expect(dj.localTracks.has("music")).toBe(true);
    await expect(dj.publishMusic(localTrack("video"))).rejects.toMatchObject({ mediaCode: "invalid_request" });
    await dj.unpublish("music");
    await settle();
    expect(world.placements[0]!.tracksOf("dj").music).toBeUndefined();
  });
});
