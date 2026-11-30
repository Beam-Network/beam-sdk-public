/**
 * Example backend + static server for the call, stage and broadcast pages.
 *
 *   npm run build -w @beam-network/web-sdk
 *   BEAM_MEDIA_DIRECTORY_URL=https://directory.<your env> \
 *   BEAM_MEDIA_PROJECT_ID=mprj_… BEAM_MEDIA_KID=k-1 BEAM_MEDIA_SIGNING_KEY=<seed, base64url> \
 *   node examples/browser-media/server.mjs
 *
 * Optional, to create sessions from the pages: BEAM_MEDIA_API_URL (the public
 * API base URL) and BEAM_API_KEY. Without them, create sessions with the Media
 * API (`POST /v1/media/sessions`) or the CLI and paste their ids.
 *
 * Everything security-relevant a real backend does is here in small: it signs
 * tokens only for the identity it decides, and serves E2EE keys only to holders
 * of a token it signed for that session. The `x-demo-user` header stands in for
 * your login: never ship that.
 */

import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { randomBytes } from "node:crypto";
import { dirname, extname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";

import { CustomerKeys, b64url, fromB64url, mintToken, readOwnToken, signingKey, verifyWebhook } from "./backend.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..", "..");
const roots = {
  "/vendor/": join(root, "packages", "web-sdk", "dist"),
  "/vendor-hls/": join(root, "node_modules", "hls.js", "dist"),
  "/": join(here, "public"),
};

const port = Number(process.env.PORT ?? 3010);
const directoryUrl = process.env.BEAM_MEDIA_DIRECTORY_URL ?? "";
const projectId = process.env.BEAM_MEDIA_PROJECT_ID ?? "";
const kid = process.env.BEAM_MEDIA_KID ?? "example-k1";
const audience = process.env.BEAM_MEDIA_TOKEN_AUDIENCE ?? "beam-media";
const apiUrl = (process.env.BEAM_MEDIA_API_URL ?? "").replace(/\/+$/, "");
const apiKey = process.env.BEAM_API_KEY ?? "";
const seed = process.env.BEAM_MEDIA_SIGNING_KEY ? fromB64url(process.env.BEAM_MEDIA_SIGNING_KEY) : randomBytes(32);
const key = signingKey(seed);
const keys = new CustomerKeys(
  process.env.BEAM_MEDIA_KEY_SECRET ? fromB64url(process.env.BEAM_MEDIA_KEY_SECRET) : undefined,
);

const TOKEN_TTL_S = 15 * 60;
const SESSION_ID = /^(msn|mrec)_[0-9a-z]{26}$/;
const webhookSecret = process.env.BEAM_MEDIA_WEBHOOK_SECRET ?? "";
/** Demo admins (may kick, rotate keys, get admin tokens): comma-separated user names. */
const admins = new Set((process.env.BEAM_DEMO_ADMINS ?? "").split(",").filter(Boolean));

function json(response, status, payload) {
  response.statusCode = status;
  response.setHeader("content-type", "application/json");
  response.end(JSON.stringify(payload));
}

const MAX_BODY_BYTES = 64 * 1024;

async function rawBody(request) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > MAX_BODY_BYTES) throw Object.assign(new Error("body too large"), { status: 413 });
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

async function body(request) {
  const raw = await rawBody(request);
  return raw.length === 0 ? {} : JSON.parse(raw.toString("utf8"));
}

/** Your login goes here. The example trusts a header so it runs without one. */
function currentUser(request) {
  const user = request.headers["x-demo-user"];
  return typeof user === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(user) ? user : null;
}

/**
 * REPLACE WITH YOUR POLICY. Decides, on the server, whether `user` may join
 * `session` and with which role; the role the page asks for is only a wish.
 * A real app checks its own data: is the user in this call, is this their
 * stream, are they a moderator, may this listener come on stage.
 *
 * Demo policy: removed users get nothing; `admin` only for BEAM_DEMO_ADMINS;
 * anyone else may listen or publish.
 */
function mediaRole(user, session, wanted) {
  if (keys.removed(session, user)) return null;
  if (wanted === "admin") return admins.has(user) ? "admin" : "publish";
  return wanted === "publish" ? "publish" : "subscribe";
}

async function handleApi(request, response, url) {
  if (url.pathname === "/api/config" && request.method === "GET") {
    return json(response, 200, { directoryUrl, canCreateSessions: Boolean(apiUrl && apiKey && projectId) });
  }

  // POST /api/token {session, role}: a media token for the signed-in user, role decided by mediaRole.
  if (url.pathname === "/api/token" && request.method === "POST") {
    const user = currentUser(request);
    if (!user) return json(response, 401, { error: "sign in first" });
    const input = await body(request);
    if (!SESSION_ID.test(input.session ?? "")) return json(response, 400, { error: "session must be msn_… or mrec_…" });
    const role = mediaRole(user, input.session, input.role);
    if (!role) return json(response, 403, { error: "not allowed in this session" });
    const now = Math.floor(Date.now() / 1000);
    const token = mintToken(
      {
        aud: audience,
        kid,
        project: projectId,
        session: input.session,
        role,
        identity: user,
        ...(typeof input.name === "string" && input.name ? { name: input.name.slice(0, 64) } : {}),
        iat: now,
        exp: now + TOKEN_TTL_S,
        nonce: b64url(randomBytes(16)),
      },
      key.privateKey,
    );
    return json(response, 200, { token });
  }

  // POST /api/media-keys {session_id, known_epoch}: the customer key provider (beam-media-keys/v1).
  if (url.pathname === "/api/media-keys" && request.method === "POST") {
    const bearer = (request.headers.authorization ?? "").replace(/^Bearer /, "");
    const claims = readOwnToken(bearer, key.publicKey);
    const input = await body(request);
    if (!claims || claims.session !== input.session_id) return json(response, 403, { error: "forbidden" });
    const document = keys.document(input.session_id, { nonce: claims.nonce, identity: claims.identity });
    if (!document) return json(response, 403, { error: "removed from this session" });
    return json(response, 200, document);
  }

  // POST /api/sessions/:id/remove {identity}: admin removes someone (no keys, no tokens, new epoch).
  // POST /api/sessions/:id/rotate: admin moves the session to a new key epoch.
  const admin = /^\/api\/sessions\/([^/]+)\/(remove|rotate)$/.exec(url.pathname);
  if (admin && request.method === "POST") {
    if (!SESSION_ID.test(admin[1])) return json(response, 400, { error: "session must be msn_… or mrec_…" });
    const user = currentUser(request);
    if (!user) return json(response, 401, { error: "sign in first" });
    if (!admins.has(user)) return json(response, 403, { error: "admins only" });
    if (admin[2] === "rotate") return json(response, 200, { epoch: keys.rotate(admin[1]) });
    const input = await body(request);
    if (typeof input.identity !== "string") return json(response, 400, { error: "identity required" });
    // Also kick them from the media session with the Media API (POST /v1/media/sessions/{id}/kick).
    return json(response, 200, { epoch: keys.remove(admin[1], input.identity) });
  }

  // POST /api/webhooks/beam: Beam webhooks (Standard Webhooks). A participant who left or was kicked
  // must not read what follows: new epoch, and a kicked identity gets no more keys.
  if (url.pathname === "/api/webhooks/beam" && request.method === "POST") {
    const event = verifyWebhook(webhookSecret, request.headers, await rawBody(request));
    if (!event) return json(response, 401, { error: "bad signature" });
    if (event.type === "participant.left") {
      const data = event.data;
      if (!data || typeof data.session_id !== "string" || typeof data.identity !== "string") {
        return json(response, 400, { error: "participant.left without data" });
      }
      // A kicked or revoked identity gets no more keys; anyone leaving moves the session to a new epoch.
      if (data.reason === "kicked" || data.reason === "token_revoked") keys.remove(data.session_id, data.identity);
      else keys.rotate(data.session_id);
    }
    response.statusCode = 204;
    return response.end();
  }

  // POST /api/sessions {delivery_profile, protection?}: creates a session through the Media API.
  if (url.pathname === "/api/sessions" && request.method === "POST") {
    if (!currentUser(request)) return json(response, 401, { error: "sign in first" });
    if (!apiUrl || !apiKey || !projectId)
      return json(response, 501, { error: "set BEAM_MEDIA_API_URL and BEAM_API_KEY" });
    const input = await body(request);
    if (!["interactive", "stage", "broadcast"].includes(input.delivery_profile)) {
      return json(response, 400, { error: "delivery_profile: interactive, stage or broadcast" });
    }
    const upstream = await fetch(`${apiUrl}/v1/media/sessions`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": apiKey },
      body: JSON.stringify({
        project_id: projectId,
        delivery_profile: input.delivery_profile,
        ...(input.recording ? { recording: { enabled: true } } : {}),
      }),
    });
    return json(response, upstream.status, await upstream.json());
  }

  return json(response, 404, { error: "not found" });
}

const CONTENT_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".map": "application/json",
};

async function serveStatic(response, url) {
  const pathname = url.pathname === "/" ? "/index.html" : url.pathname;
  const prefix = Object.keys(roots).find((candidate) => pathname.startsWith(candidate)) ?? "/";
  const base = roots[prefix];
  const target = normalize(join(base, pathname.slice(prefix.length)));
  if (!target.startsWith(base)) {
    response.statusCode = 403;
    return response.end("Forbidden");
  }
  try {
    const data = await readFile(target);
    response.statusCode = 200;
    response.setHeader("content-type", CONTENT_TYPES[extname(target)] ?? "application/octet-stream");
    response.end(data);
  } catch {
    response.statusCode = 404;
    response.end(
      prefix === "/vendor/" ? "Build the browser SDK first: npm run build -w @beam-network/web-sdk" : "Not found",
    );
  }
}

createServer(async (request, response) => {
  const url = new URL(request.url ?? "/", `http://${request.headers.host ?? "localhost"}`);
  try {
    if (url.pathname.startsWith("/api/")) await handleApi(request, response, url);
    else await serveStatic(response, url);
  } catch (error) {
    console.error("[example]", error);
    if (!response.headersSent) {
      const status = error?.status ?? (error instanceof SyntaxError ? 400 : 500);
      json(response, status, { error: status === 500 ? "internal" : error.message });
    } else response.end();
  }
}).listen(port, "127.0.0.1", () => {
  console.log(`\n  Beam browser media examples  ->  http://localhost:${port}\n`);
  console.log(`  directory     ${directoryUrl || "(set BEAM_MEDIA_DIRECTORY_URL)"}`);
  console.log(`  project       ${projectId || "(set BEAM_MEDIA_PROJECT_ID)"}`);
  console.log(`  signing key   kid ${kid}, public key ${key.publicKeyB64url}`);
  if (!process.env.BEAM_MEDIA_SIGNING_KEY) {
    console.log(`                generated for this run: register it with`);
    console.log(
      `                POST /v1/media/projects/${projectId || "<project>"}/keys {"kid": "${kid}", "public_key": "${key.publicKeyB64url}"}`,
    );
  }
  console.log(
    `  webhooks      ${webhookSecret ? "POST /api/webhooks/beam (verified)" : "(set BEAM_MEDIA_WEBHOOK_SECRET)"}`,
  );
  console.log(`\n  The x-demo-user header stands in for a login, mediaRole() for your policy.`);
  console.log(`  Replace both before using any of this for real.\n`);
});
