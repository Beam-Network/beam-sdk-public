/**
 * Example application.
 *
 * The point of this file is how short it is: no Beam credentials, no NATS, no
 * relays, no orchestrators. A token endpoint and a few calls.
 *
 * Calls, stages and broadcasts use media tokens instead of this broker: see
 * examples/browser-media.
 */

// Served from packages/web-sdk/dist by this example's server. In a real app
// this is `import { Beam } from "@beam-network/web-sdk"`.
import { Beam } from "/vendor/index.js";

const beam = new Beam({
  // The only configuration required. The broker decides who this visitor is and
  // what they may do; the browser just asks it for a token.
  tokenEndpoint: "/api/beam/token",
  controlUrl: "/api/beam",
  debug: true,
});

const el = (id) => document.getElementById(id);

function log(listId, message) {
  const item = document.createElement("li");
  item.textContent = `${new Date().toLocaleTimeString()}  ${message}`;
  const list = el(listId);
  list.prepend(item);
  while (list.children.length > 40) list.lastChild.remove();
}

// ── session ────────────────────────────────────────────────────────────────

// Optional: mints the first token up front so a misconfigured broker shows up
// now rather than when someone clicks a button.
beam
  .connect()
  .then((token) => {
    el("session-state").textContent = "connected";
    el("session-state").classList.add("ok");
    el("session-scopes").textContent = token.scopes.join(" · ");
  })
  .catch((error) => {
    el("session-state").textContent = "token failed";
    el("session-state").classList.add("bad");
    log("transfer-events", `could not obtain a token: ${error.message}`);
  });

// ── transfers ──────────────────────────────────────────────────────────────

let transfer;

function formatBytes(bytes) {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${value.toFixed(unit === 0 ? 0 : 1)} ${units[unit]}`;
}

el("start-transfer").addEventListener("click", async () => {
  try {
    // The browser names endpoints. It never sees a bucket, a region, or a key —
    // the broker resolves these references against configuration it holds.
    transfer = await beam.transfers.create({
      source: el("source").value,
      destination: el("destination").value,
    });

    el("cancel-transfer").disabled = false;
    log("transfer-events", `started ${transfer.id}`);

    transfer.on("progress", (progress) => {
      const percent = progress.percent ?? 0;
      el("progress-bar").style.width = `${percent}%`;
      el("transfer-state").textContent =
        `${progress.status} — ${formatBytes(progress.bytesCompleted)}` +
        (progress.totalBytes ? ` of ${formatBytes(progress.totalBytes)} (${percent.toFixed(0)}%)` : "");
    });
    transfer.on("status", (status) => log("transfer-events", `status ${status}`));

    const result = await transfer.done();
    log("transfer-events", `completed ${result.id}`);
  } catch (error) {
    log("transfer-events", `${error.code ?? "error"}: ${error.message}`);
  } finally {
    el("cancel-transfer").disabled = true;
  }
});

el("cancel-transfer").addEventListener("click", async () => {
  await transfer?.cancel();
  log("transfer-events", "cancel requested");
});
