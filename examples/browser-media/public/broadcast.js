/**
 * The broadcast player: LL-HLS from Beam edges with hls.js, every segment
 * checked against the packager's signed manifest, failover between edges
 * without the viewer doing anything. Recordings play the same way with a
 * token for the `mrec_…` id.
 *
 * In an app:
 *   import Hls from "hls.js";
 *   import { Player } from "@beam-network/web-sdk/player";
 */

import Hls from "/vendor-hls/hls.mjs";
import { Player } from "/vendor/player/index.js";
import { el, loadConfig, log, rememberSession, sessionFromUrl, tokenSource } from "/common.js";

const config = await loadConfig();
el("session").value = sessionFromUrl();

let player;
let statsTimer;

el("play").addEventListener("click", async () => {
  const session = el("session").value.trim();
  rememberSession(session);
  try {
    player = await Player.load(tokenSource(session, "subscribe"), {
      directoryUrl: config.directoryUrl,
      video: el("video"),
      hls: Hls,
      debug: true,
    });
  } catch (error) {
    log("events", `play failed: ${error.mediaCode ?? error.code}: ${error.message}`);
    return;
  }
  el("play").disabled = true;
  el("stop").disabled = false;

  player.on("state.changed", ({ state }) => log("events", state));
  player.on("edge.changed", ({ region, rank }) => log("events", `edge switched (${region}, rank ${rank})`));
  player.on("integrity.failed", ({ code, uri }) => log("events", `${code} on ${uri}: fetching it from another edge`));
  player.on("rendition.changed", ({ renditionId }) => log("events", `rendition ${renditionId}`));
  player.on("error", (error) => log("events", `error ${error.mediaCode}: ${error.message}`));
  player.on("closed", ({ reason }) => {
    log("events", `closed: ${reason}`);
    clearInterval(statsTimer);
    el("play").disabled = false;
    el("stop").disabled = true;
    el("quality").disabled = true;
  });

  statsTimer = setInterval(() => {
    const select = el("quality");
    if (select.options.length === 1 && player.renditions.length > 0) {
      for (const rendition of player.renditions)
        select.add(new Option(rendition.id ?? `${rendition.height}p`, String(rendition.index)));
      select.disabled = false;
    }
    const latency = player.latencyMs;
    el("stats").textContent =
      `${player.state} · ${player.rendition?.id ?? "-"} · ` +
      `${latency === null ? "vod" : `latency ${(latency / 1000).toFixed(1)} s`} · ${player.protection}`;
  }, 1000);
});

el("quality").addEventListener("change", (event) => {
  const value = event.target.value;
  player?.setRendition(value === "auto" ? "auto" : Number(value));
});

el("stop").addEventListener("click", () => player?.destroy());
