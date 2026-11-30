import assert from "node:assert/strict";
import test from "node:test";

import {
  BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS,
  BeamClient,
  BoxApiError,
  BoxProviderConfig,
  boxFolderSources,
  isBoxProvider,
  prepareProviderDestination,
  prepareProviderSource,
  prepareProviderSourceForPlan,
  signSourceChunk,
  signSourceReadRange
} from "../dist/index.js";
import { BOX_DOWNLOAD_URL_TTL_SECONDS, BOX_MAX_ATTEMPTS } from "../dist/box.js";
import { multipartPartNumber } from "../dist/multipart-limits.js";

/** Every token starts with TOKEN, so searching for it finds any of them. */
const TOKEN = "box_test_access_token";
let tokenSerial = 0;
// Download links are cached per token, so each test signs with its own.
const freshToken = () => `${TOKEN}_${++tokenSerial}`;
const FILE = {
  type: "file",
  id: "123",
  etag: "3",
  name: "video.mp4",
  size: 2048,
  sha1: "85136c79cbf9fe36bb9d05d0639c70c265c18d37",
  file_version: { type: "file_version", id: "987", sha1: "85136c79cbf9fe36bb9d05d0639c70c265c18d37" }
};

test("box config validation requires a numeric file id and a token", () => {
  assert.throws(() => BoxProviderConfig.create({ file_id: "123", token: "" }), /box config requires token/);
  assert.throws(
    () => BoxProviderConfig.create({ file_id: "../folders/0", token: TOKEN }),
    /file_id must be a numeric Box file ID/
  );
  const config = BoxProviderConfig.create({ file_id: "123", token: TOKEN });
  assert.equal(config.provider, "box");
  assert.equal(isBoxProvider(config), true);
  assert.throws(() => prepareProviderDestination(config), /a BoxProviderConfig is a Box source/);
});

test("a Box file source resolves to the pre-authorised download URL pinned to its version", async () => {
  const token = freshToken();
  const box = boxApi({ files: { 123: FILE } });
  const prepared = await prepareProviderSource(
    BoxProviderConfig.create({ file_id: "123", token }),
    { index: 0, expiresIn: 3600, fetchImpl: box.fetch }
  );

  assert.deepEqual(box.requests, [
    "GET /2.0/files/123?fields=name,size,sha1,etag,file_version",
    "GET /2.0/files/123/content?version=987"
  ]);
  assert.deepEqual(box.authorizations, [`Bearer ${token}`, `Bearer ${token}`]);
  // The token is only ever sent to the API host, never along a redirect.
  assert.deepEqual(box.redirectModes, ["manual", "manual"]);

  assert.equal(prepared.provider, "box");
  assert.equal(prepared.type, "http");
  assert.equal(prepared.url, "https://dl.boxcloud.com/d/1/123-987-1/download");
  assert.equal(prepared.size, 2048);
  assert.equal(prepared.filename, "video.mp4");
  assert.equal(prepared.headers, undefined);
  assert.deepEqual(prepared.metadata, {
    driver: "box",
    file_id: "123",
    version_id: "987",
    sha1: FILE.sha1,
    box_etag: "3",
    name: "video.mp4"
  });
  // The requested hour is capped by Box's own ~15 minute URL lifetime.
  const remainingSeconds = (Date.parse(prepared.expires_at) - Date.now()) / 1000;
  assert.ok(remainingSeconds <= BOX_DOWNLOAD_URL_TTL_SECONDS, `expiry ${remainingSeconds}s`);
  assert.ok(remainingSeconds > 600, `expiry ${remainingSeconds}s is below BeamCore's minimum TTL`);
  assertNoCredential(prepared);

  const planned = await prepareProviderSourceForPlan(
    BoxProviderConfig.create({ file_id: "123", token, path: "renamed.mp4" }),
    { fetchImpl: box.fetch }
  );
  assert.equal(planned.url, undefined);
  assert.equal(planned.filename, "renamed.mp4");
  assert.equal(planned.metadata.version_id, "987");
  assertNoCredential(planned);
});

test("a just-uploaded file is retried on 202 until Box issues the download URL", async () => {
  const box = boxApi({ files: { 123: FILE }, content: { 123: [202, 202] } });
  const prepared = await prepareProviderSource(
    BoxProviderConfig.create({ file_id: "123", token: freshToken() }),
    { fetchImpl: box.fetch }
  );
  assert.equal(prepared.url, "https://dl.boxcloud.com/d/1/123-987-1/download");
  assert.equal(box.requests.filter((line) => line.includes("/content")).length, 3);

  const stuck = boxApi({ files: { 123: FILE }, content: { 123: Array(BOX_MAX_ATTEMPTS).fill(202) } });
  const token = freshToken();
  await assert.rejects(
    prepareProviderSource(BoxProviderConfig.create({ file_id: "123", token }), { fetchImpl: stuck.fetch }),
    (error) => {
      assert.ok(error instanceof BoxApiError);
      assert.equal(error.status, 202);
      assert.match(error.message, new RegExp(`still not ready after ${BOX_MAX_ATTEMPTS} attempts`));
      return true;
    }
  );
  assert.equal(stuck.requests.filter((line) => line.includes("/content")).length, BOX_MAX_ATTEMPTS);

  // The failure was not cached: the next signer asks Box again.
  const grant = await signSourceChunk({ source: BoxProviderConfig.create({ file_id: "123", token }),
    chunk: chunkAt(0), fallbackUrl: "https://unused.example/", versionId: "987", expiresIn: 3600, fetchImpl: stuck.fetch });
  assert.ok(grant.url.startsWith("https://dl.boxcloud.com/"));
  assert.equal(stuck.requests.filter((line) => line.includes("/content")).length, BOX_MAX_ATTEMPTS + 1);
});

test("rate limiting is retried and an expired token fails clearly without echoing it", async () => {
  const limited = boxApi({ files: { 123: FILE }, metadata: { 123: [429] } });
  const prepared = await prepareProviderSource(
    BoxProviderConfig.create({ file_id: "123", token: freshToken() }),
    { fetchImpl: limited.fetch }
  );
  assert.equal(prepared.size, 2048);
  assert.equal(limited.requests.filter((line) => line.startsWith("GET /2.0/files/123?")).length, 2);

  const expired = boxApi({ files: { 123: FILE }, metadata: { 123: [401] } });
  await assert.rejects(
    prepareProviderSource(BoxProviderConfig.create({ file_id: "123", token: freshToken() }), { fetchImpl: expired.fetch }),
    (error) => {
      assert.ok(error instanceof BoxApiError);
      assert.equal(error.status, 401);
      assert.equal(error.code, "invalid_token");
      assert.match(error.message, /^Box access token expired or invalid/);
      assert.ok(!error.message.includes(TOKEN));
      return true;
    }
  );

  const missing = boxApi({ files: {} });
  await assert.rejects(
    prepareProviderSource(BoxProviderConfig.create({ file_id: "555", token: freshToken() }), { fetchImpl: missing.fetch }),
    (error) => {
      assert.ok(error instanceof BoxApiError);
      assert.equal(error.message, "Box file 555 lookup failed status=404 code=not_found");
      return true;
    }
  );
});

test("a pending Retry-After wait stops as soon as the caller's signal aborts", async () => {
  const box = boxApi({ files: { 123: FILE }, metadata: { 123: [429] }, retryAfter: "30" });
  const controller = new AbortController();
  const startedAt = Date.now();
  setTimeout(() => controller.abort(new Error("caller went away")), 20);
  await assert.rejects(
    prepareProviderSource(BoxProviderConfig.create({ file_id: "123", token: freshToken() }),
      { fetchImpl: box.fetch, signal: controller.signal }),
    /caller went away/
  );
  assert.ok(Date.now() - startedAt < 5_000, "the 30 s Retry-After wait was not cut short");
  assert.equal(box.requests.length, 1);
});

test("a Box folder expands recursively into one source per file, following markers", async () => {
  const token = freshToken();
  const box = boxApi({
    files: {
      201: { ...FILE, id: "201", name: "a.bin", file_version: { type: "file_version", id: "301" } },
      202: { ...FILE, id: "202", name: "b.bin", file_version: { type: "file_version", id: "302" } },
      203: { ...FILE, id: "203", name: "c.bin", file_version: { type: "file_version", id: "303" } }
    },
    folders: {
      0: [
        [
          { type: "file", id: "201", name: "a.bin", size: 2048 },
          { type: "folder", id: "11", name: "sub" }
        ],
        [
          { type: "file", id: "204", name: "empty.txt", size: 0 },
          { type: "web_link", id: "205", name: "link" }
        ]
      ],
      11: [[
        { type: "file", id: "202", name: "b.bin", size: 2048 },
        { type: "folder", id: "12", name: "deeper" }
      ]],
      12: [[{ type: "file", id: "203", name: "c.bin", size: 2048 }]]
    }
  });

  const sources = await boxFolderSources({ folder_id: "0", token }, { fetchImpl: box.fetch });
  assert.deepEqual(sources, [
    { provider: "box", file_id: "201", token, path: "a.bin" },
    { provider: "box", file_id: "202", token, path: "sub/b.bin" },
    { provider: "box", file_id: "203", token, path: "sub/deeper/c.bin" }
  ]);
  const fields = "fields=id,type,name,size,sha1,etag,file_version";
  assert.deepEqual(box.requests, [
    `GET /2.0/folders/0/items?usemarker=true&limit=1000&${fields}`,
    `GET /2.0/folders/0/items?usemarker=true&limit=1000&${fields}&marker=m1`,
    `GET /2.0/folders/11/items?usemarker=true&limit=1000&${fields}`,
    `GET /2.0/folders/12/items?usemarker=true&limit=1000&${fields}`
  ]);
  assert.ok(box.authorizations.every((value) => value === `Bearer ${token}`));

  const prepared = await Promise.all(
    sources.map((source, index) => prepareProviderSource(source, { index, fetchImpl: box.fetch }))
  );
  assert.deepEqual(prepared.map((source) => source.filename), ["a.bin", "sub/b.bin", "sub/deeper/c.bin"]);
  assert.deepEqual(prepared.map((source) => source.metadata.version_id), ["301", "302", "303"]);
  for (const source of prepared) assertNoCredential(source);
});

test("a file's chunks share one download link until it nears BeamCore's minimum route life", async () => {
  const box = boxApi({ files: { 123: FILE } });
  const source = BoxProviderConfig.create({ file_id: "123", token: freshToken() });
  const sign = (index) => signSourceChunk({ source, chunk: chunkAt(index), fallbackUrl: "https://unused.example/",
    versionId: "987", expiresIn: 3600, fetchImpl: box.fetch });

  const grants = [];
  for (let index = 0; index < 50; index += 1) grants.push(await sign(index));
  assert.equal(contentCalls(box).length, 1);
  assert.equal(new Set(grants.map((grant) => grant.url)).size, 1);
  assert.deepEqual(grants.map((grant) => grant.headers.Range).slice(0, 2), ["bytes=0-1023", "bytes=1024-2047"]);

  // The link was issued with 840 s of life. With 670 s left it is still served...
  const reuseWindow = BOX_DOWNLOAD_URL_TTL_SECONDS - BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS;
  const stillShared = await atClockOffset(reuseWindow - 10, () => sign(50));
  assert.equal(stillShared.url, grants[0].url);
  assert.equal(contentCalls(box).length, 1);
  // ...but with 650 s left the next chunk resolves a fresh link for the same version.
  const renewed = await atClockOffset(reuseWindow + 10, () => sign(51));
  assert.notEqual(renewed.url, grants[0].url);
  assert.deepEqual(contentCalls(box), [
    "GET /2.0/files/123/content?version=987",
    "GET /2.0/files/123/content?version=987"
  ]);
});

test("concurrent signers share one in-flight resolution, and tokens never share a link", async () => {
  const box = boxApi({ files: { 123: FILE }, contentDelayMs: 20 });
  const first = BoxProviderConfig.create({ file_id: "123", token: freshToken() });
  const grants = await Promise.all(Array.from({ length: 16 }, (_, index) => signSourceChunk({ source: first,
    chunk: chunkAt(index), fallbackUrl: "https://unused.example/", versionId: "987", expiresIn: 3600,
    fetchImpl: box.fetch })));
  assert.equal(contentCalls(box).length, 1);
  assert.equal(new Set(grants.map((grant) => grant.url)).size, 1);

  const second = BoxProviderConfig.create({ file_id: "123", token: freshToken() });
  const other = await signSourceChunk({ source: second, chunk: chunkAt(0), fallbackUrl: "https://unused.example/",
    versionId: "987", expiresIn: 3600, fetchImpl: box.fetch });
  assert.equal(contentCalls(box).length, 2);
  assert.notEqual(other.url, grants[0].url);
  assert.equal(box.authorizations.at(-1), `Bearer ${second.token}`);
});

test("the download link cache stays bounded, evicting the oldest link", async () => {
  const box = boxApi({});
  const token = freshToken();
  const sign = (fileId) => signSourceChunk({ source: BoxProviderConfig.create({ file_id: String(fileId), token }),
    chunk: chunkAt(0), fallbackUrl: "https://unused.example/", versionId: "987", expiresIn: 3600,
    fetchImpl: box.fetch });
  for (let fileId = 100_000; fileId <= 101_024; fileId += 1) await sign(fileId);
  assert.equal(contentCalls(box).length, 1025);
  await sign(100_002);
  assert.equal(contentCalls(box).length, 1025, "a recent link is still cached");
  await sign(100_000);
  assert.equal(contentCalls(box).length, 1026, "the oldest link was evicted");
});

test("Box source routes carry no token, and re-signing resolves a fresh URL for the same version", async () => {
  const box = boxApi({ files: { 123: FILE } });
  const client = new BeamClient({ apiKey: "b1m_test", natsUrl: "nats://127.0.0.1:4222", fetch: box.fetch });
  const control = new FakeControl();
  client.control = control;
  const recover = (prepared) => control.routeRecoverySigner.handler({
    transfer_id: prepared.transfer_id,
    route_generation_id: "recover-box",
    chunks: [{
      source_id: "src_0",
      destination_id: "dst_0",
      chunk_index: 1,
      delivery_index: 1,
      source_offset: 1024,
      chunk_size: 1024,
      logical_attempt_index: 1,
      attempt_slot: 0,
      part_number: multipartPartNumber(1),
      route_generation_id: "recover-box",
      multipart_group_id: "",
      final_object_key: "box/video.mp4",
      upload_id: ""
    }]
  });
  try {
    const prepared = await client.prepareProviderTransfer({
      sources: [BoxProviderConfig.create({ file_id: "123", token: freshToken() })],
      destinations: [{
        provider: "hippius",
        bucket: "archive",
        key: "box/",
        api_token: "hippius-token",
        base_url: "https://api.hippius.test"
      }],
      distribute: false
    });

    const sent = control.calls.filter((call) => call.messageType.startsWith("transfer."));
    assert.deepEqual(sent.map((call) => call.messageType), [
      "transfer.prepare",
      "transfer.route_stream.begin",
      "transfer.route_stream.batch",
      "transfer.route_stream.complete"
    ]);
    assertNoCredential(sent.map((call) => call.payload));

    // Prepare resolved the link once; both chunk routes read it with their own Range.
    const preparedUrl = sent[0].payload.sources[0].url;
    const batch = sent[2].payload.route_batch;
    assert.deepEqual(batch.source_chunks.map((chunk) => chunk.source_url), [preparedUrl, preparedUrl]);
    // Chunks are signed concurrently, so the batch order is not fixed.
    // A Hippius route is a plain PUT: BeamCore refuses multipart metadata such as part_number on it.
    for (const route of batch.routes) {
      assert.equal(route.multipart_group_id, undefined);
      assert.equal(route.metadata?.part_number, undefined);
    }
    const rangeStart = (headers) => Number(headers.Range.split("=")[1].split("-")[0]);
    assert.deepEqual(batch.source_chunks.map((chunk) => chunk.headers).sort((a, b) => rangeStart(a) - rangeStart(b)), [
      { Range: "bytes=0-1023" },
      { Range: "bytes=1024-2047" }
    ]);
    for (const chunk of batch.source_chunks) {
      assert.ok(Date.parse(chunk.expires_at) <= Date.now() + BOX_DOWNLOAD_URL_TTL_SECONDS * 1000);
    }
    assert.equal(contentCalls(box).length, 1);

    // BeamCore asks for a re-sign once a route has less than its minimum life left.
    const recovered = await atClockOffset(BOX_DOWNLOAD_URL_TTL_SECONDS - 600 + 1, () => recover(prepared));
    assertNoCredential(recovered);
    const [route] = recovered.chunk_routes;
    assert.equal(route.headers.Range, "bytes=1024-2047");
    assert.ok(route.source_url.startsWith("https://dl.boxcloud.com/"));
    assert.notEqual(route.source_url, preparedUrl, "re-signing must mint a fresh download URL");
    // Every resolution, initial and recovered, asks for the version captured at prepare.
    assert.deepEqual(contentCalls(box), [
      "GET /2.0/files/123/content?version=987",
      "GET /2.0/files/123/content?version=987"
    ]);
  } finally {
    await client.close();
  }
});

test("source chunk grants require the prepared Box version and never accept an ETag pin", async () => {
  const box = boxApi({ files: { 123: FILE } });
  const source = BoxProviderConfig.create({ file_id: "123", token: freshToken() });
  const chunk = chunkAt(0);
  await assert.rejects(
    signSourceChunk({ source, chunk, fallbackUrl: chunk.source_url, expiresIn: 3600, fetchImpl: box.fetch }),
    /require the prepared file version_id/
  );
  await assert.rejects(
    signSourceChunk({ source, chunk, fallbackUrl: chunk.source_url, ifMatch: "3", versionId: "987", expiresIn: 3600,
      fetchImpl: box.fetch }),
    /pin a file version, not an ETag/
  );
  const grant = await signSourceChunk({ source, chunk, fallbackUrl: chunk.source_url, versionId: "987", expiresIn: 3600,
    fetchImpl: box.fetch });
  assert.deepEqual(grant.headers, { Range: "bytes=0-1023" });
  assert.ok(Date.parse(grant.expiresAt) <= Date.now() + BOX_DOWNLOAD_URL_TTL_SECONDS * 1000);
  assertNoCredential(grant);

  // Integrity audit reads resolve through the same version pin.
  const audit = await signSourceReadRange({ source, versionId: "987", offset: 10, length: 20, expiresIn: 3600,
    fetchImpl: box.fetch });
  assert.deepEqual(audit.headers, { Range: "bytes=10-29" });
  assert.equal(audit.url, grant.url);
  assert.ok(Date.parse(audit.expiresAt) <= Date.now() + BOX_DOWNLOAD_URL_TTL_SECONDS * 1000);
  assertNoCredential(audit);
  assert.deepEqual(contentCalls(box), ["GET /2.0/files/123/content?version=987"]);
});

function chunkAt(index) {
  return { chunk_index: index, source_id: "src_0", source_chunk_index: index, source_offset: index * 1024,
    chunk_size: 1024, source_url: "https://unused.example/", destinations: [] };
}

function contentCalls(box) {
  return box.requests.filter((line) => line.includes("/content"));
}

/** Runs `fn` with `Date.now` moved `seconds` ahead, as if that much time had passed. */
async function atClockOffset(seconds, fn) {
  const realNow = Date.now;
  Date.now = () => realNow() + seconds * 1000;
  try {
    return await fn();
  } finally {
    Date.now = realNow;
  }
}

function assertNoCredential(value) {
  const serialized = JSON.stringify(value);
  assert.ok(!serialized.includes(TOKEN), "a Box token reached a prepared source or route");
  assert.ok(!/authorization/i.test(serialized), "an Authorization header reached a prepared source or route");
}

/**
 * Stands in for api.box.com. `metadata` and `content` queue the statuses answered before the
 * normal reply for a file; folders are lists of pages linked by `m<n>` markers.
 */
function boxApi({ files = {}, folders = {}, metadata = {}, content = {}, retryAfter = "0", contentDelayMs = 0 } = {}) {
  const state = { requests: [], authorizations: [], redirectModes: [], issued: 0 };
  const queued = (plan, id) => (plan[id] ?? []).shift();
  state.fetch = async (input, init = {}) => {
    const url = new URL(String(input));
    if (url.host === "api.hippius.test") {
      const key = url.searchParams.get("key");
      return json(200, { url: `https://hippius.example/${key}?action=${url.searchParams.get("action")}` });
    }
    assert.equal(url.host, "api.box.com");
    state.requests.push(`${init.method ?? "GET"} ${url.pathname}${url.search}`);
    state.authorizations.push(new Headers(init.headers).get("authorization"));
    state.redirectModes.push(init.redirect);

    const content_ = /^\/2\.0\/files\/(\d+)\/content$/.exec(url.pathname);
    if (content_) {
      if (contentDelayMs) await new Promise((resolve) => setTimeout(resolve, contentDelayMs));
      const status = queued(content, content_[1]);
      if (status === 202) return new Response(null, { status: 202, headers: { "Retry-After": retryAfter } });
      const version = url.searchParams.get("version");
      state.issued += 1;
      return new Response(null, {
        status: 302,
        headers: { Location: `https://dl.boxcloud.com/d/1/${content_[1]}-${version}-${state.issued}/download` }
      });
    }
    const file = /^\/2\.0\/files\/(\d+)$/.exec(url.pathname);
    if (file) {
      const status = queued(metadata, file[1]);
      if (status === 429) return new Response(null, { status: 429, headers: { "Retry-After": retryAfter } });
      if (status === 401) {
        return new Response(null, {
          status: 401,
          headers: { "WWW-Authenticate": 'Bearer realm="Service", error="invalid_token"' }
        });
      }
      if (!files[file[1]]) return json(404, { type: "error", status: 404, code: "not_found", message: "Not Found" });
      return json(200, files[file[1]]);
    }
    const folder = /^\/2\.0\/folders\/(\d+)\/items$/.exec(url.pathname);
    if (folder && folders[folder[1]]) {
      const pages = folders[folder[1]];
      const index = url.searchParams.has("marker") ? Number(url.searchParams.get("marker").slice(1)) : 0;
      const last = index === pages.length - 1;
      return json(200, { entries: pages[index], limit: 1000, next_marker: last ? (index % 2 ? "" : null) : `m${index + 1}` });
    }
    return json(404, { type: "error", status: 404, code: "not_found" });
  };
  return state;
}

function json(status, body) {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

class FakeControl {
  constructor() {
    this.calls = [];
    this.leases = new Map();
    this.routeRecoverySigner = null;
  }

  async clientId() {
    return "11111111-1111-4111-8111-111111111111";
  }

  async request(messageType, payload) {
    this.calls.push({ messageType, payload });
    if (messageType === "transfer.prepare") {
      const source = payload.sources[0];
      const chunkSize = 1024;
      const chunkCount = Math.ceil(source.size / chunkSize);
      return {
        success: true,
        transfer_id: payload.transfer_id,
        transfer_key: "tk_box",
        signed_url_flow: "signed_url",
        plan_fingerprint: "a".repeat(64),
        coordinate_checksum: `sha256-xor-v1:${chunkCount}:${"0".repeat(64)}`,
        route_generation_id: payload.route_generation_id,
        plan_descriptor: {
          version: "compact-transfer-plan/v1",
          plan_nonce: "boxplan",
          chunk_size: chunkSize,
          sources: [{ ...source, global_chunk_start: 0, chunk_count: chunkCount }],
          destinations: [{
            ...payload.destinations[0],
            destination_index: 0,
            final_object_keys: { [source.source_id]: `box/${source.filename}` }
          }],
          logical_chunk_count: chunkCount,
          delivery_route_count: chunkCount,
          multipart_attempt_slots: 1,
          formulas: {
            source_offset: "source_chunk_index * chunk_size",
            delivery_index: "chunk_index * destination_count + destination_index",
            part_number: "source_chunk_index + 1",
            route_generation_id: "initial-{chunk_index}-{destination_id}"
          }
        }
      };
    }
    return { success: true, transfer_id: payload.transfer_id };
  }

  splitRoutesForPayload(_messageType, _basePayload, routes) {
    return [routes];
  }

  registerRecoveryLease(lease) {
    this.leases.set(lease.transferId, lease);
  }

  releaseRecoveryLease(transferId, owner) {
    const lease = this.leases.get(transferId);
    if (!lease || (owner && lease !== owner)) return;
    this.leases.delete(transferId);
    lease.disposeSecrets?.();
  }

  continueRecoveryLease() {}

  async serveRouteRecoverySigner(transferId, handler) {
    this.routeRecoverySigner = { transferId, handler };
    return () => {};
  }

  async close() {}
}
