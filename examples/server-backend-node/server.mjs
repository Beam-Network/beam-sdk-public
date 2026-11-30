/* global Request, Response */
// A customer backend for Beam media in Node: it mints media tokens for its users,
// serves the customer key URL of e2ee sessions and verifies Media API webhooks.
//
//   npm run build -w @beam-network/web-sdk-server   (from the repository root, once)
//   BEAM_MEDIA_PROJECT_ID=mprj_… BEAM_MEDIA_KEY_ID=k-1 BEAM_MEDIA_SIGNING_KEY=<seed> \
//   BEAM_MEDIA_MASTER_SECRET=<32 bytes hex> BEAM_WEBHOOK_SECRET=whsec_… node examples/server-backend-node/server.mjs
//
// Optional: BEAM_API_KEY (and BEAM_API_URL) to create a session at start (CREATE_SESSION=interactive|stage|broadcast,
// CREATE_SESSION_LADDER=source for a broadcast without a GPU: the publisher's H.264 copied as one rendition),
// BEAM_MEDIA_TOKEN_AUDIENCE, HOST (default 127.0.0.1), PORT (default 8787). Without
// BEAM_MEDIA_SIGNING_KEY an ephemeral key pair is generated for this run only and its public key
// printed (register it with POST /v1/media/projects/{id}/keys); the private key is never printed.
//
// DEMO ONLY: authenticateUser below trusts an x-demo-user header. Replace it with your own
// authentication (session cookie, OAuth, …) before exposing the backend.
import { createServer } from "node:http";

import {
  MediaApiClient,
  MediaKeyIssuer,
  MediaTokenSigner,
  createMediaKeyEndpoint,
  createMediaWebhookHandler,
  generateMediaSigningKey,
  memoryEpochStore,
} from "@beam-network/web-sdk-server/media";

const env = process.env;
const projectId = env.BEAM_MEDIA_PROJECT_ID;
if (!projectId) throw new Error("BEAM_MEDIA_PROJECT_ID is required");
let seed = env.BEAM_MEDIA_SIGNING_KEY;
if (!seed) {
  const generated = await generateMediaSigningKey();
  seed = generated.seed;
  console.log(`generated an ephemeral signing key for this run: register public key ${generated.publicKey}`);
}
const signer = await MediaTokenSigner.create({
  projectId,
  keyId: env.BEAM_MEDIA_KEY_ID ?? "k-1",
  privateKey: seed,
  audience: env.BEAM_MEDIA_TOKEN_AUDIENCE,
});

// e2ee sessions with key_provider "customer": base keys from a master secret, one sender pair per
// document. unsafeInMemory: one process, counters lost on restart. In production pass a
// database-backed `counters` store and move every session to a new epoch after a restart.
const epochs = memoryEpochStore(1);
const issuer = env.BEAM_MEDIA_MASTER_SECRET
  ? new MediaKeyIssuer({ masterSecret: env.BEAM_MEDIA_MASTER_SECRET, epochs, unsafeInMemory: true })
  : null;
const keyEndpoint = issuer
  ? createMediaKeyEndpoint({
      issuer,
      projectId,
      audience: signer.audience,
      keys: [{ kid: signer.keyId, public_key: signer.publicKey }],
    })
  : null;

const webhooks = env.BEAM_WEBHOOK_SECRET
  ? createMediaWebhookHandler({
      secret: env.BEAM_WEBHOOK_SECRET.split(","),
      onEvent: async (event) => {
        console.log(`webhook ${event.type}`, JSON.stringify(event.data));
        // Membership changed: move the session to a new key epoch so the leaver loses new keys.
        if (issuer && event.type === "participant.left") await epochs.bump(event.data.session_id);
      },
    })
  : null;

if (env.BEAM_API_KEY && env.CREATE_SESSION) {
  const api = new MediaApiClient({ apiKey: env.BEAM_API_KEY, baseUrl: env.BEAM_API_URL });
  const session = await api.createSession({
    project_id: projectId,
    delivery_profile: env.CREATE_SESSION,
    ...(env.CREATE_SESSION_LADDER === "source" ? { ladder: "source" } : {}),
  });
  console.log(`created session ${session.id} (${session.delivery_profile}, ${session.protection.mode})`);
}

/**
 * DEMO STUB: trusts the x-demo-user header. Replace with your own authentication before
 * exposing this backend.
 */
function authenticateUser(request) {
  const id = request.headers.get("x-demo-user")?.trim();
  return id ? { id, name: undefined } : null;
}

/** Your policy: whether the user may join the session and with which role. The demo lets everyone publish. */
function roleFor(_user, session) {
  return typeof session === "string" && session ? "publish" : null;
}

/** node:http request -> WHATWG Request (the SDK handlers take WHATWG requests). */
async function toRequest(incoming) {
  const chunks = [];
  for await (const chunk of incoming) chunks.push(chunk);
  const body = chunks.length ? Buffer.concat(chunks) : undefined;
  return new Request(`http://${incoming.headers.host ?? "localhost"}${incoming.url}`, {
    method: incoming.method,
    headers: incoming.headers,
    body: incoming.method === "GET" || incoming.method === "HEAD" ? undefined : body,
  });
}

async function send(outgoing, response) {
  outgoing.writeHead(response.status, Object.fromEntries(response.headers));
  outgoing.end(Buffer.from(await response.arrayBuffer()));
}

const server = createServer(async (incoming, outgoing) => {
  try {
    const request = await toRequest(incoming);
    const path = new URL(request.url).pathname;
    if (path === "/media/token" && request.method === "POST") {
      // The identity comes from your authentication and the role from your policy, never from the body.
      const user = authenticateUser(request);
      if (!user) return send(outgoing, Response.json({ error: "unauthenticated" }, { status: 401 }));
      const { session } = await request.json();
      const role = roleFor(user, session);
      if (!role) return send(outgoing, Response.json({ error: "forbidden" }, { status: 403 }));
      const minted = await signer.mint({ session, identity: user.id, role, name: user.name });
      return send(outgoing, Response.json({ token: minted.token, expires_at: minted.expiresAt.toISOString() }));
    }
    if (path === "/media/keys" && keyEndpoint) return send(outgoing, await keyEndpoint(request));
    if (path === "/webhooks/beam" && webhooks) return send(outgoing, await webhooks(request));
    return send(outgoing, Response.json({ error: "not_found" }, { status: 404 }));
  } catch (error) {
    console.error(error);
    return send(outgoing, Response.json({ error: "internal_error" }, { status: 500 }));
  }
});
const host = env.HOST ?? "127.0.0.1";
const port = Number(env.PORT ?? 8787);
server.listen(port, host, () => console.log(`backend on ${host}:${port}`));
