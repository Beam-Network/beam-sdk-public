/**
 * A call: join with a publish token, publish camera, microphone and screen,
 * render every remote track in a tile sized by the SDK, and follow the active
 * speaker. E2EE sessions get their keys from this example's backend.
 *
 * In an app: `import { Call, customerKeyProvider } from "@beam-network/web-sdk/media"`.
 */

import { Call, customerKeyProvider } from "/vendor/media/index.js";
import { createSession, el, loadConfig, log, rememberSession, sessionFromUrl, tokenSource } from "/common.js";

const config = await loadConfig();
el("session").value = sessionFromUrl();
el("create").disabled = !config.canCreateSessions;

let call;
const tiles = new Map();

function tile(key, label) {
  let figure = tiles.get(key);
  if (!figure) {
    figure = document.createElement("figure");
    const video = document.createElement("video");
    video.autoplay = true;
    video.playsInline = true;
    const caption = document.createElement("figcaption");
    caption.textContent = label;
    figure.append(video, caption);
    el("tiles").append(figure);
    tiles.set(key, figure);
  }
  return figure;
}

function removeTile(key) {
  tiles.get(key)?.remove();
  tiles.delete(key);
}

function setPublishing(enabled) {
  for (const id of ["camera", "mic", "screen", "mute"]) el(id).disabled = !enabled;
}

el("create").addEventListener("click", async () => {
  try {
    const id = await createSession("interactive");
    el("session").value = id;
    rememberSession(id);
    log("events", `created ${id}`);
  } catch (error) {
    log("events", `create failed: ${error.message}`);
  }
});

el("join").addEventListener("click", async () => {
  const session = el("session").value.trim();
  rememberSession(session);
  try {
    call = await Call.join(tokenSource(session, "publish"), {
      directoryUrl: config.directoryUrl,
      e2ee: { keyProvider: customerKeyProvider({ url: "/api/media-keys" }) },
      debug: true,
    });
  } catch (error) {
    log("events", `join failed: ${error.mediaCode ?? error.code}: ${error.message}`);
    return;
  }
  el("state").textContent = `connected · ${call.protection}`;
  el("join").disabled = true;
  el("leave").disabled = false;
  setPublishing(true);

  const nameOf = (participantId) =>
    call.participants.find((item) => item.id === participantId)?.identity ?? participantId;
  call.on("state.changed", ({ state }) => (el("state").textContent = state));
  call.on("reconnecting", ({ reason }) => log("events", `reconnecting (${reason})`));
  call.on("reconnected", ({ migrated }) => log("events", migrated ? "reconnected on another node" : "reconnected"));
  call.on("participant.joined", (participant) => log("events", `${participant.identity} joined`));
  call.on("participant.left", ({ participant, reason }) => log("events", `${participant.identity} left (${reason})`));
  call.on("track.subscribed", (track) => {
    if (track.kind === "audio") {
      track.attach(); // an <audio> element, not in the page: audio needs no tile
      return;
    }
    const figure = tile(track.id, `${nameOf(track.participantId)} · ${track.source}`);
    figure.dataset.participant = track.participantId;
    // attach() sizes the subscription to the tile and pauses it when hidden.
    track.attach(figure.querySelector("video"));
  });
  call.on("track.unsubscribed", (track) => removeTile(track.id));
  call.on("speakers.changed", ({ dominantId }) => {
    for (const figure of tiles.values()) figure.classList.toggle("speaking", figure.dataset.participant === dominantId);
  });
  call.on("e2ee.errors", (errors) => log("events", `e2ee: ${JSON.stringify(errors)}`));
  call.on("closed", ({ reason }) => {
    log("events", `closed: ${reason}`);
    for (const key of [...tiles.keys()]) removeTile(key);
    el("join").disabled = false;
    el("leave").disabled = true;
    setPublishing(false);
  });
});

el("leave").addEventListener("click", () => call?.leave());

el("camera").addEventListener("click", async () => {
  try {
    const track = await call.publishCamera();
    const figure = tile("local-camera", "you · camera");
    const video = figure.querySelector("video");
    video.muted = true;
    video.srcObject = new MediaStream([track]);
  } catch (error) {
    log("events", `camera: ${error.message}`);
  }
});

el("mic").addEventListener("click", async () => {
  try {
    await call.publishMicrophone();
    log("events", "microphone on");
  } catch (error) {
    log("events", `microphone: ${error.message}`);
  }
});

el("screen").addEventListener("click", async () => {
  try {
    const stream = await call.publishScreen();
    const figure = tile("local-screen", "you · screen");
    figure.querySelector("video").srcObject = stream;
    stream.getVideoTracks()[0]?.addEventListener("ended", () => removeTile("local-screen"));
  } catch (error) {
    log("events", `screen: ${error.message}`);
  }
});

el("mute").addEventListener("click", async () => {
  const muted = !call.isMuted("microphone");
  await call.mute("microphone", muted);
  el("mute").textContent = muted ? "Unmute mic" : "Mute mic";
});
