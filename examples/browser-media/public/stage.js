/**
 * A stage: listen with a subscribe token (served by the nearest relay), then
 * come on stage with a publish token for the same identity. The participant
 * and the receiving connection stay the same; only a WHIP resource is added.
 *
 * In an app: `import { Stage } from "@beam-network/web-sdk/media"`.
 */

import { Stage, customerKeyProvider } from "/vendor/media/index.js";
import { createSession, el, loadConfig, log, rememberSession, sessionFromUrl, tokenSource } from "/common.js";

const config = await loadConfig();
el("session").value = sessionFromUrl();
el("create").disabled = !config.canCreateSessions;

let stage;

el("create").addEventListener("click", async () => {
  try {
    const id = await createSession("stage");
    el("session").value = id;
    rememberSession(id);
    log("events", `created ${id}`);
  } catch (error) {
    log("events", `create failed: ${error.message}`);
  }
});

el("listen").addEventListener("click", async () => {
  const session = el("session").value.trim();
  rememberSession(session);
  try {
    stage = await Stage.join(tokenSource(session, "subscribe"), {
      directoryUrl: config.directoryUrl,
      // Only used when the stage is end-to-end encrypted (stages are public by default).
      e2ee: { keyProvider: customerKeyProvider({ url: "/api/media-keys" }) },
      debug: true,
    });
  } catch (error) {
    log("events", `join failed: ${error.mediaCode ?? error.code}: ${error.message}`);
    return;
  }
  el("state").textContent = "listening";
  el("listen").disabled = true;
  el("promote").disabled = false;
  el("leave").disabled = false;

  stage.on("listeners.changed", ({ count }) => (el("listeners").textContent = `${count} listeners`));
  stage.on("participant.joined", (participant) => log("events", `${participant.identity} is on stage`));
  stage.on("participant.left", ({ participant }) => log("events", `${participant.identity} left the stage`));
  stage.on("track.subscribed", (track) => {
    if (track.kind === "audio") {
      track.attach();
      return;
    }
    const figure = document.createElement("figure");
    figure.id = `tile-${track.id}`;
    figure.append(document.createElement("video"));
    el("tiles").append(figure);
    track.attach(figure.querySelector("video"));
  });
  stage.on("track.unsubscribed", (track) => document.getElementById(`tile-${track.id}`)?.remove());
  stage.on("reconnecting", ({ reason }) => log("events", `reconnecting (${reason})`));
  stage.on("closed", ({ reason }) => {
    log("events", `closed: ${reason}`);
    el("tiles").replaceChildren();
    el("listen").disabled = false;
    el("promote").disabled = true;
    el("speak").disabled = true;
    el("leave").disabled = true;
  });
});

el("promote").addEventListener("click", async () => {
  try {
    // Your backend decides who may speak; here it signs a publish token for the same user.
    await stage.promote(tokenSource(el("session").value.trim(), "publish"));
    el("state").textContent = "on stage";
    el("promote").disabled = true;
    el("speak").disabled = false;
  } catch (error) {
    log("events", `promotion failed: ${error.mediaCode ?? error.code}: ${error.message}`);
  }
});

el("speak").addEventListener("click", async () => {
  try {
    await stage.publishMicrophone();
    await stage.publishCamera();
    el("speak").disabled = true;
    log("events", "speaking");
  } catch (error) {
    log("events", `publish failed: ${error.message}`);
  }
});

el("leave").addEventListener("click", () => stage?.leave());
