import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { Call } from "../src/media/call.js";
import { NodeExclusions } from "../src/media/rtc/exclusions.js";
import { MediaWorld, localTrack, publishToken, settle } from "./media-world.js";

let world: MediaWorld;
let call: Call | undefined;

beforeEach(() => {
  world = new MediaWorld();
  world.install();
});

afterEach(async () => {
  await call?.leave();
  call = undefined;
  world.uninstall();
});

async function joinCall(
  identity: string,
  options: { reconnectTimeoutMs?: number; joinTimeoutMs?: number } = {},
  tracks?: ("camera" | "microphone")[],
): Promise<Call> {
  const token = await publishToken(identity, tracks);
  call = await Call.join(token, {
    directoryUrl: MediaWorld.directoryUrl,
    fetch: world.fetch,
    autoSubscribe: "none",
    logLevel: "silent",
    ...options,
  });
  return call;
}

describe("re-publishing a source", () => {
  it("a camera unpublished then published again is live for listeners", async () => {
    const session = await joinCall("speaker-1");
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle();
    const sfu = world.placements[0]!;

    await session.mute("camera", true);
    await session.mute("camera", false);
    await session.unpublish("camera");
    await settle();
    expect(sfu.tracksOf("speaker-1").camera?.muted).toBe(true); // the empty slot shows muted

    const camera = localTrack("video");
    await session.publishCamera({ track: camera });
    await settle();
    expect(session.isMuted("camera")).toBe(false);
    expect(camera.enabled).toBe(true);
    expect(sfu.tracksOf("speaker-1").camera?.muted).toBe(false);
    expect(session.tracks.find((track) => track.source === "camera")?.muted).toBe(false);
  });

  it("a microphone added into the reserved slot after the slot was announced starts unmuted", async () => {
    const session = await joinCall("speaker-2");
    // publishCamera reserves a silent microphone slot, which the SDK mutes when the node announces it.
    await session.publishCamera({ track: localTrack("video") });
    await settle();
    const sfu = world.placements[0]!;
    expect(sfu.tracksOf("speaker-2").microphone?.muted).toBe(true);

    const microphone = localTrack("audio");
    await session.publishMicrophone({ track: microphone });
    await settle();
    expect(session.isMuted("microphone")).toBe(false);
    expect(microphone.enabled).toBe(true);
    expect(sfu.tracksOf("speaker-2").microphone?.muted).toBe(false);
  });

  it("keeps the user's own mute across unpublish and publish, and an admin's mute", async () => {
    const session = await joinCall("speaker-3");
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle();
    const sfu = world.placements[0]!;

    await session.mute("camera", true);
    await session.unpublish("camera");
    const camera = localTrack("video");
    await session.publishCamera({ track: camera });
    await settle();
    expect(session.isMuted("camera")).toBe(true);
    expect(camera.enabled).toBe(false);
    expect(sfu.tracksOf("speaker-3").camera?.muted).toBe(true);

    sfu.adminMute(sfu.tracksOf("speaker-3").microphone!.track_id);
    await settle();
    expect(session.isMuted("microphone")).toBe(true);
  });
});

describe("mute state across publishes", () => {
  it("M1: an admin's mute of the empty camera slot holds when the camera is published again", async () => {
    const session = await joinCall("speaker-5");
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: localTrack("audio") });
    await session.unpublish("camera");
    await settle();
    const sfu = world.placements[0]!;
    sfu.adminMute(sfu.tracksOf("speaker-5").camera!.track_id);
    await settle();

    const camera = localTrack("video");
    await session.publishCamera({ track: camera });
    await settle();
    expect(session.isMuted("camera")).toBe(true);
    expect(camera.enabled).toBe(false);
    expect(sfu.tracksOf("speaker-5").camera?.muted).toBe(true);
  });

  it("M1: an unmute the node refuses (admin mute) keeps the source muted", async () => {
    const session = await joinCall("speaker-6");
    const microphone = localTrack("audio");
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: microphone });
    await settle();
    const sfu = world.placements[0]!;
    sfu.adminMute(sfu.tracksOf("speaker-6").microphone!.track_id);
    await settle();
    expect(session.isMuted("microphone")).toBe(true);

    await session.mute("microphone", false);
    await settle();
    expect(session.isMuted("microphone")).toBe(true);
    expect(microphone.enabled).toBe(false);
    expect(sfu.tracksOf("speaker-6").microphone?.muted).toBe(true);
  });

  it("M2: a muted camera published again through a new WHIP resource sends no frames (camera-only token)", async () => {
    const session = await joinCall("speaker-7", {}, ["camera"]);
    await session.publishCamera({ track: localTrack("video") });
    await settle();
    await session.mute("camera", true);
    await session.unpublish("camera"); // the only source: the WHIP resource closes
    await settle();

    const camera = localTrack("video");
    const publishing = session.publishCamera({ track: camera });
    expect(camera.enabled).toBe(false); // disabled before the new resource carries it
    await publishing;
    await settle();
    expect(camera.enabled).toBe(false);
    expect(session.isMuted("camera")).toBe(true);
    const sfu = world.placements[0]!;
    expect(sfu.tracksOf("speaker-7").camera?.muted).toBe(true);
    expect(sfu.tracksOf("speaker-7").microphone).toBeUndefined();
  });
});

describe("overlapping publishes of one group", () => {
  it.each([
    ["camera", "microphone"],
    ["microphone", "camera"],
  ] as const)("%s and %s published together both reach the node on one WHIP resource", async (first, second) => {
    const identity = `together-${first}`;
    const session = await joinCall(identity);
    world.whipDelayMs = 60;
    const tracks = { camera: localTrack("video"), microphone: localTrack("audio") };
    const publish = (source: "camera" | "microphone") =>
      source === "camera"
        ? session.publishCamera({ track: tracks.camera })
        : session.publishMicrophone({ track: tracks.microphone });
    await Promise.all([publish(first), publish(second)]);
    await settle();
    expect(session.localTracks.get("camera")).toBe(tracks.camera);
    expect(session.localTracks.get("microphone")).toBe(tracks.microphone);
    const sfu = world.placements[0]!;
    expect(sfu.whipResources()).toHaveLength(1);
    expect(sfu.tracksOf(identity).camera?.muted).toBe(false);
    expect(sfu.tracksOf(identity).microphone?.muted).toBe(false);
  });

  it("a microphone published while the camera's WHIP resource is being created goes into its reserved slot", async () => {
    const session = await joinCall("together-late");
    world.whipDelayMs = 80;
    const camera = localTrack("video");
    const microphone = localTrack("audio");
    const publishing = session.publishCamera({ track: camera });
    await settle(30); // the camera's WHIP POST is in flight
    await session.publishMicrophone({ track: microphone });
    await publishing;
    await settle();
    expect(session.localTracks.get("camera")).toBe(camera);
    expect(session.localTracks.get("microphone")).toBe(microphone);
    expect(world.placements[0]!.whipResources()).toHaveLength(1);
    expect(world.placements[0]!.tracksOf("together-late").microphone?.muted).toBe(false);
  });

  it("an unpublish called while the publish connects takes the source down after it", async () => {
    const session = await joinCall("together-unpublish");
    world.whipDelayMs = 60;
    const publishing = session.publishCamera({ track: localTrack("video") });
    const unpublishing = session.unpublish("camera");
    await Promise.all([publishing, unpublishing]);
    await settle();
    expect(session.localTracks.has("camera")).toBe(false);
    expect(world.placements[0]!.whipResources()).toEqual([]);
  });

  it("a refused publish does not hold the next one", async () => {
    const session = await joinCall("together-refused", {}, ["camera"]);
    const [microphone, camera] = await Promise.allSettled([
      session.publishMicrophone({ track: localTrack("audio") }),
      session.publishCamera({ track: localTrack("video") }),
    ]);
    expect(microphone.status).toBe("rejected");
    expect(camera.status).toBe("fulfilled");
    expect(session.localTracks.has("camera")).toBe(true);
  });
});

describe("reconnecting to a recovered SFU", () => {
  it("re-joins the node Core re-placed under the same id instead of waiting on topology_pending", async () => {
    const session = await joinCall("speaker-4", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle();
    const reconnected = new Promise<{ migrated: boolean }>((resolve, reject) => {
      session.on("reconnected", resolve);
      session.on("closed", ({ reason }) => reject(new Error(`closed: ${reason}`)));
    });

    // The SFU's Worker stops; Core marks the node lost, then places `sfu-1` on another Worker.
    world.placements[0]!.kill();
    const recovered = await world.replace("worker-sfu-2", 1_200);
    await reconnected;
    await settle(100);

    expect(session.state).toBe("connected");
    // The re-join excluded the failed placement with the epoch it failed in; once the epoch moved, sfu-1 came back.
    const retries = world.joins.filter((join) => Array.isArray(join.body.exclude_node_ids));
    expect(retries.length).toBeGreaterThan(0);
    for (const join of retries) expect(join.body).toMatchObject({ exclude_node_ids: ["sfu-1"], exclude_epoch: 3 });
    expect(world.joins.at(-1)?.status).toBe(200);
    // Publishing resumed on the recovered placement, unmuted.
    expect(recovered.tracksOf("speaker-4").camera?.muted).toBe(false);
    expect(recovered.tracksOf("speaker-4").microphone?.muted).toBe(false);
  }, 20_000);

  it("L3: moves a publisher whose ICE still looks healthy to the re-placed node (same id, new Worker)", async () => {
    const session = await joinCall("speaker-8", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle();
    const reconnected = new Promise<unknown>((resolve) => session.on("reconnected", resolve));
    world.placements[0]!.kill({ iceLags: true });
    const recovered = await world.replace("worker-sfu-2", 300);
    await reconnected;
    await settle(100);
    expect(recovered.tracksOf("speaker-8").camera?.muted).toBe(false);
    expect(recovered.tracksOf("speaker-8").microphone?.muted).toBe(false);
  }, 20_000);
});

describe("a speaker whose SFU is re-placed under the same id", () => {
  function closedWatch(session: Call): { reasons: string[] } {
    const seen = { reasons: [] as string[] };
    session.on("closed", ({ reason }) => seen.reasons.push(reason));
    return seen;
  }

  /** The next `reconnected`; a session that closes instead fails the test at once. */
  function nextReconnect(session: Call): Promise<unknown> {
    return new Promise((resolve, reject) => {
      session.on("reconnected", resolve);
      session.on("closed", ({ reason }) => reject(new Error(`closed: ${reason}`)));
    });
  }

  it("re-publishes on the recovered SFU at epoch N+1 and its media flows: no ICE restart of the new connection, no exclusion of the recovered placement", async () => {
    // Browser-like ICE: gathering takes 300 ms with a host candidate at once (trickled), the new connections
    // check for 150 ms before they connect, mismatched credentials fail after 1 s.
    world.gatherMs = 300;
    world.iceDelayMs = 150;
    world.iceFailMs = 1_000;
    const session = await joinCall("speaker-replaced", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await session.publishMicrophone({ track: localTrack("audio") });
    await settle(400);
    const closed = closedWatch(session);
    const reconnected = nextReconnect(session);
    const epochBefore = world.epoch;

    // 01:37:17 the Worker serving sfu-1 at epoch N stops: its event channels drop, every ICE connection fails
    // (the failures of the old WHEP and WHIP connections queue behind the recovery the channel close started).
    world.placements[0]!.kill();
    // 01:37:47 Core places sfu-1 on another Worker (epoch N+2 after node_lost).
    const recovered = await world.replace("worker-f28af84d", 1_200);
    await reconnected;
    const recoveredEpoch = world.epoch;
    expect(recoveredEpoch).toBeGreaterThan(epochBefore);
    // Past the new connections' checks and any ICE failure timer.
    await settle(2_500);

    expect(closed.reasons).toEqual([]);
    expect(session.state).toBe("connected");
    // The publisher opened on the recovered SFU was never ICE-restarted mid-check ...
    expect(recovered.restarts).toBe(0);
    // ... it is connected with the credentials the SFU runs, and its tracks are published there: media flows.
    const live = world.peerConnections.filter((pc) => pc.iceConnectionState === "connected");
    expect(live).toHaveLength(2);
    expect(Object.keys(recovered.tracksOf("speaker-replaced")).sort()).toEqual(["camera", "microphone"]);
    // No join excluded the recovered placement (sfu-1 at the recovered epoch).
    for (const join of world.joins)
      expect(Array.isArray(join.body.exclude_node_ids) && (join.body.exclude_epoch as number) >= recoveredEpoch).toBe(
        false,
      );
    expect(world.joins.at(-1)?.status).toBe(200);
  }, 20_000);

  it("an ICE restart on a live SFU keeps its candidates until the restart is answered", async () => {
    world.gatherMs = 300;
    world.iceFailMs = 1_000;
    const session = await joinCall("speaker-restart", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await settle(400);
    const closed = closedWatch(session);
    const joinsBefore = world.joins.length;
    const placement = world.placements[0]!;
    const publisher = world.peerConnections.at(-1)!;
    const reconnected = nextReconnect(session);

    // A network blip on the publish connection only: the WHIP resource and the SFU stay.
    publisher.fail();
    await reconnected;
    await settle(1_500);

    expect(closed.reasons).toEqual([]);
    expect(session.state).toBe("connected");
    // One restart, answered and applied: the node and the browser run the same credentials again.
    expect(placement.restarts).toBe(1);
    expect(publisher.iceConnectionState).toBe("connected");
    // Recovered by the ICE restart, without a re-join.
    expect(world.joins.length).toBe(joinsBefore);
  }, 20_000);

  it("a publisher whose ICE restart fails re-joins without excluding the SFU its healthy subscriber uses", async () => {
    const session = await joinCall("speaker-republish", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await settle();
    const closed = closedWatch(session);
    const placement = world.placements[0]!;
    const publisher = world.peerConnections.at(-1)!;
    const reconnected = nextReconnect(session);

    // The node dropped the WHIP resource (its restart PATCH gets 404) while the WHEP connection stays healthy.
    const whip = [...placement.resources.keys()].at(-1)!;
    placement.deleteResource(`/v1/rtc/x/whip/${whip}`);
    publisher.fail();
    await reconnected;
    await settle(200);

    expect(closed.reasons).toEqual([]);
    expect(session.state).toBe("connected");
    for (const join of world.joins) expect(join.body.exclude_node_ids).toBeUndefined();
    expect(placement.tracksOf("speaker-republish").camera).toBeDefined();
  }, 20_000);
});

describe("each recovery fix on its own", () => {
  function nextReconnect(session: Call): Promise<unknown> {
    return new Promise((resolve, reject) => {
      session.on("reconnected", resolve);
      session.on("closed", ({ reason }) => reject(new Error(`closed: ${reason}`)));
    });
  }

  it("drops a stale follow-up even when the new connections are already connected", async () => {
    const session = await joinCall("speaker-stale", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await settle();
    const placement = world.placements[0]!;
    const [subscriber] = world.peerConnections;
    let reconnecting = 0;
    session.on("reconnecting", () => (reconnecting += 1));
    const reconnected = nextReconnect(session);

    // The SFU's Worker goes away. The subscriber's ICE fails first: that recovery re-joins while Core
    // re-places the node. Then the old event channel closes (its "event channel closed" asks for a re-join).
    placement.alive = false;
    subscriber!.fail();
    await settle(20);
    placement.kill({ iceLags: true });
    await world.replace("worker-sfu-2", 600);
    await reconnected;
    const recoveredEpoch = world.epoch;
    await settle(1_500);

    // The new connections connected at once: the follow-up of the replaced event channel would have
    // re-joined excluding the recovered placement (the channel close counts as the node failing).
    expect(reconnecting).toBe(1);
    expect(session.state).toBe("connected");
    for (const join of world.joins)
      expect(Array.isArray(join.body.exclude_node_ids) && (join.body.exclude_epoch as number) >= recoveredEpoch).toBe(
        false,
      );
  }, 20_000);

  it("waits for a live connection still checking instead of ICE-restarting it", async () => {
    const session = await joinCall("speaker-checking", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    const placement = world.placements[0]!;
    const [subscriber] = world.peerConnections;
    // The WHIP connection takes 1.5 s to connect.
    world.iceDelayMs = 1_500;
    await session.publishCamera({ track: localTrack("video") });
    const publisher = world.peerConnections.at(-1)!;
    expect(publisher.iceConnectionState).toBe("checking");
    const joinsBefore = world.joins.length;
    const reconnected = nextReconnect(session);

    // The subscriber's ICE fails meanwhile: the recovery restarts it, and must leave the publisher's checks alone.
    subscriber!.fail();
    await reconnected;
    await settle(100);

    expect(placement.restarts).toBe(1);
    expect(subscriber!.iceConnectionState).toBe("connected");
    expect(publisher.iceConnectionState).toBe("connected");
    expect(world.joins.length).toBe(joinsBefore);
    expect(session.state).toBe("connected");
  }, 20_000);

  it("restarts ICE against the S58 SFU: trickles name the resource, the restart is the only 200", async () => {
    world.sfu = "s58";
    world.gatherMs = 300;
    const session = await joinCall("speaker-s58", { reconnectTimeoutMs: 8_000, joinTimeoutMs: 3_000 });
    await session.publishCamera({ track: localTrack("video") });
    await settle(400);
    const placement = world.placements[0]!;
    const publisher = world.peerConnections.at(-1)!;
    const whip = [...placement.resources.keys()].at(-1)!;
    const reconnected = nextReconnect(session);

    publisher.fail();
    await reconnected;
    await settle(600);

    expect(session.state).toBe("connected");
    expect(publisher.iceConnectionState).toBe("connected");
    expect(placement.restarts).toBe(1);
    expect(placement.patches.filter((item) => item.status === 422)).toEqual([]);
    expect(placement.patches.filter((item) => item.status === 200)).toEqual([{ ifMatch: "*", status: 200 }]);
    const trickles = placement.patches.filter((item) => item.ifMatch !== "*");
    expect(trickles.length).toBeGreaterThan(0);
    for (const trickle of trickles) expect(trickle.status).toBe(204);
    // The WHIP resource's trickles carried its ETag.
    expect(trickles.some((item) => item.ifMatch === `"${whip}"`)).toBe(true);
  }, 20_000);

  it("M5: a wrong exclusion of the only SFU gets its second chance within the deadline", async () => {
    // Each directory join may wait 6 s, the recovery has 9 s: counting attempts never reached a second chance.
    const session = await joinCall("speaker-chance", { reconnectTimeoutMs: 9_000, joinTimeoutMs: 6_000 });
    await settle();
    const placement = world.placements[0]!;
    const [subscriber] = world.peerConnections;
    const reconnected = nextReconnect(session);

    // The node dropped the WHEP resource (its ICE restart gets 404) but is alive: the recovery excludes it at
    // the current epoch, which the directory honours with topology_pending.
    const whep = [...placement.resources.keys()][0]!;
    placement.deleteResource(`/v1/rtc/x/whep/${whep}`);
    subscriber!.fail();
    await reconnected;

    expect(session.state).toBe("connected");
    expect(world.joins.some((join) => Array.isArray(join.body.exclude_node_ids))).toBe(true);
    expect(world.joins.at(-1)).toMatchObject({ status: 200 });
    expect(world.joins.at(-1)?.body.exclude_node_ids).toBeUndefined();
  }, 20_000);
});

describe("NodeExclusions (S56)", () => {
  it("excludes a placement until a join answers a newer epoch", () => {
    const exclusions = new NodeExclusions();
    exclusions.add("sfu-1", 3);
    expect(exclusions.request()).toEqual({ excludeNodeIds: ["sfu-1"], excludeEpoch: 3 });
    exclusions.observe(3);
    expect(exclusions.has("sfu-1")).toBe(true);
    exclusions.observe(5);
    expect(exclusions.has("sfu-1")).toBe(false);
    expect(exclusions.request()).toEqual({ excludeNodeIds: [] });
  });

  it("keeps the newest epoch's failures only", () => {
    const exclusions = new NodeExclusions();
    exclusions.add("relay-a", 4);
    exclusions.add("relay-b", 3); // failed in an older view: that placement is gone already
    expect(exclusions.request()).toEqual({ excludeNodeIds: ["relay-a"], excludeEpoch: 4 });
    exclusions.add("relay-c", 6);
    expect(exclusions.request()).toEqual({ excludeNodeIds: ["relay-c"], excludeEpoch: 6 });
    exclusions.clear();
    expect(exclusions.size).toBe(0);
  });
});
