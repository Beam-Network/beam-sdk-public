import assert from "node:assert/strict";
import dns from "node:dns";
import http from "node:http";
import test from "node:test";

import { BeamClient, BucketLocations } from "../dist/index.js";

const R2_ENDPOINT = "https://example-account.r2.cloudflarestorage.com";
const LOCATION_BODY = (value) => `<?xml version="1.0" encoding="UTF-8"?>\n<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${value}</LocationConstraint>`;
const credentials = { access_key_id: "ak", secret_access_key: "sk" };

function locationFetch(respond = () => new Response(LOCATION_BODY("ENAM"))) {
  const calls = [];
  const fetchImpl = async (url, init = {}) => {
    calls.push({ url: new URL(url), headers: init.headers ?? {}, started: Date.now() });
    return respond(new URL(url), init);
  };
  return { calls, fetchImpl };
}

function s3Config(overrides) {
  return { provider: "r2", bucket: "media", key: "input.bin", ...credentials, endpoint_url: R2_ENDPOINT, ...overrides };
}

const realLookup = dns.lookup;
dns.lookup = (hostname, options, callback) => {
  if (typeof options === "function") {
    callback = options;
    options = {};
  }
  if (hostname.endsWith(".r2.cloudflarestorage.com")) {
    return options.all ? callback(null, [{ address: "127.0.0.1", family: 4 }]) : callback(null, "127.0.0.1", 4);
  }
  return realLookup(hostname, options, callback);
};

test("an R2 bucket is asked for its location with a signed GET /<bucket>?location", async () => {
  const { calls, fetchImpl } = locationFetch();
  const locations = new BucketLocations(fetchImpl);
  assert.equal(await locations.lookup(s3Config()), "ENAM");
  assert.equal(calls.length, 1);
  const [{ url, headers }] = calls;
  assert.equal(url.host, "example-account.r2.cloudflarestorage.com");
  assert.equal(url.pathname, "/media");
  assert.equal(url.search, "?location");
  assert.match(headers.authorization, /^AWS4-HMAC-SHA256 Credential=ak\/\d{8}\/auto\/s3\/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=[0-9a-f]{64}$/);
  assert.match(headers["x-amz-date"], /^\d{8}T\d{6}Z$/);
});

test("R2 jurisdiction endpoints and account ids are asked", async () => {
  const { calls, fetchImpl } = locationFetch(() => new Response(LOCATION_BODY(" WEUR ")));
  const locations = new BucketLocations(fetchImpl);
  assert.equal(await locations.lookup(s3Config({ endpoint_url: "https://example-account.eu.r2.cloudflarestorage.com" })), "WEUR");
  assert.equal(await locations.lookup(s3Config({ endpoint_url: undefined, account_id: "other-account" })), "WEUR");
  assert.deepEqual(calls.map(({ url }) => url.host), ["example-account.eu.r2.cloudflarestorage.com", "other-account.r2.cloudflarestorage.com"]);
});

test("Google Cloud Storage endpoints, including a virtual-host one, are asked", async () => {
  const { calls, fetchImpl } = locationFetch(() => new Response(LOCATION_BODY("US-EAST1")));
  const locations = new BucketLocations(fetchImpl);
  assert.equal(await locations.lookup(s3Config({ provider: "gcs-hmac", driver: "s3-compatible", endpoint_url: "https://storage.googleapis.com" })), "US-EAST1");
  assert.equal(await locations.lookup(s3Config({ provider: "gcs-hmac", driver: "s3-compatible", bucket: "media", endpoint_url: "https://media.storage.googleapis.com" })), "US-EAST1");
  assert.deepEqual(calls.map(({ url }) => url.host), ["storage.googleapis.com", "media.storage.googleapis.com"]);
  assert.match(calls[0].headers.authorization, /\/us-east-1\/s3\/aws4_request/);
});

test("the endpoint host decides, not the provider id", async () => {
  const { calls, fetchImpl } = locationFetch();
  const locations = new BucketLocations(fetchImpl);
  for (const provider of ["minio", "custom-s3", "s3-compatible"]) {
    assert.equal(await locations.lookup(s3Config({ provider, driver: "s3-compatible", bucket: `media-${provider}` })), "ENAM");
  }
  assert.equal(calls.length, 3);
  for (const config of [
    s3Config({ endpoint_url: "https://r2.example.test" }),
    s3Config({ endpoint_url: "https://example-account.r2.cloudflarestorage.com.example.test" }),
    s3Config({ provider: "s3", endpoint_url: undefined }),
    s3Config({ provider: "s3", endpoint_url: "https://s3.us-west-2.amazonaws.com" }),
    s3Config({ provider: "minio", driver: "s3-compatible", endpoint_url: "http://127.0.0.1:9000" }),
    { provider: "hippius", api_token: "token", bucket: "media", key: "input.bin" },
    { provider: "huggingface", repo_id: "org/model", path: "weights.bin" },
    { provider: "box", file_id: "123", access_token: "token" }
  ]) {
    assert.equal(await locations.lookup(config), undefined);
  }
  assert.equal(calls.length, 3);
});

test("a declared storage_location is never looked up", async () => {
  const { calls, fetchImpl } = locationFetch();
  const locations = new BucketLocations(fetchImpl);
  assert.equal(await locations.lookup(s3Config({ storage_location: "weur" })), undefined);
  assert.equal(calls.length, 0);
});

test("each endpoint and bucket is asked once per client, found or not", async () => {
  let status = 200;
  const { calls, fetchImpl } = locationFetch(() => new Response(status === 200 ? LOCATION_BODY("ENAM") : "<Error/>", { status }));
  const locations = new BucketLocations(fetchImpl);
  const [first, second] = await Promise.all([locations.lookup(s3Config()), locations.lookup(s3Config({ key: "other.bin" }))]);
  assert.equal(first, "ENAM");
  assert.equal(second, "ENAM");
  assert.equal(await locations.lookup(s3Config()), "ENAM");
  status = 500;
  assert.equal(await locations.lookup(s3Config({ bucket: "missing" })), undefined);
  status = 200;
  assert.equal(await locations.lookup(s3Config({ bucket: "missing" })), undefined);
  assert.equal(calls.length, 2);
  assert.equal(await new BucketLocations(fetchImpl).lookup(s3Config({ bucket: "missing" })), "ENAM");
});

test("errors, refusals and malformed answers leave the location out", async () => {
  const answers = [
    () => new Response(LOCATION_BODY("ENAM"), { status: 403 }),
    () => new Response(LOCATION_BODY("ENAM"), { status: 301 }),
    () => new Response("<LocationConstraint/>"),
    () => new Response(LOCATION_BODY("")),
    () => new Response(LOCATION_BODY("not a location")),
    () => new Response("<html>gateway</html>"),
    () => {
      throw new TypeError("fetch failed");
    }
  ];
  for (const [index, answer] of answers.entries()) {
    const { fetchImpl } = locationFetch(answer);
    assert.equal(await new BucketLocations(fetchImpl).lookup(s3Config()), undefined, `answer ${index}`);
  }
});

test("a lookup that does not answer within 3 seconds leaves the location out", async () => {
  const { fetchImpl } = locationFetch((_url, init) => new Promise((_resolve, reject) => {
    const unanswered = setTimeout(() => reject(new Error("never aborted")), 10_000);
    init.signal.addEventListener("abort", () => {
      clearTimeout(unanswered);
      reject(init.signal.reason);
    });
  }));
  const started = Date.now();
  assert.equal(await new BucketLocations(fetchImpl).lookup(s3Config()), undefined);
  const elapsed = Date.now() - started;
  assert.ok(elapsed >= 2_900 && elapsed < 4_000, `elapsed ${elapsed} ms`);
});

function capturingClient(fetchImpl) {
  const client = new BeamClient({ apiKey: "b1m_test", natsUrl: "nats://127.0.0.1:4222", fetch: fetchImpl });
  const prepared = [];
  client.control = {
    clientId: async () => "11111111-1111-4111-8111-111111111111",
    request: async (messageType, payload) => {
      if (messageType !== "transfer.prepare") throw new Error(`unexpected ${messageType}`);
      prepared.push(payload);
      throw new Error("prepare captured");
    },
    close: async () => undefined
  };
  return { client, prepared };
}

async function delayedHeadServer(delayMs, events) {
  const server = http.createServer((request, response) => {
    events.push(["head-start", Date.now()]);
    setTimeout(() => {
      events.push(["head-end", Date.now()]);
      response.setHeader("Content-Length", "8");
      response.setHeader("ETag", "\"source\"");
      response.end();
    }, delayMs);
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return server;
}

test("provider transfers add bucket_location to R2 and GCS entries while discovering sources", async () => {
  const events = [];
  const server = await delayedHeadServer(500, events);
  try {
    const { calls, fetchImpl } = locationFetch((url) => new Promise((resolve) => {
      events.push(["lookup-start", Date.now(), url.host]);
      setTimeout(() => resolve(new Response(LOCATION_BODY(url.host === "storage.googleapis.com" ? "NAM4" : "ENAM"))), 500);
    }));
    const { client, prepared } = capturingClient(fetchImpl);
    const started = Date.now();
    await assert.rejects(client.createTransfer({
      sources: [s3Config({ endpoint_url: `http://127.0.0.1:${server.address().port}` })],
      destinations: [
        s3Config({ provider: "minio", driver: "s3-compatible", bucket: "archive", key: "out/" }),
        s3Config({ provider: "custom-s3", driver: "s3-compatible", bucket: "archive", key: "out/", endpoint_url: "https://storage.googleapis.com" }),
        s3Config({ bucket: "declared", key: "out/", storage_location: "weur" })
      ],
      distribute: false
    }), /prepare captured/);
    const elapsed = Date.now() - started;
    assert.equal(calls.length, 2);
    assert.ok(elapsed < 900, `lookups ran after source discovery: ${elapsed} ms`);
    const headEnd = events.find(([name]) => name === "head-end")[1];
    assert.ok(events.filter(([name]) => name === "lookup-start").every(([, at]) => at < headEnd));
    const [payload] = prepared;
    assert.equal(payload.sources[0].metadata.bucket_location, undefined);
    assert.deepEqual(payload.destinations.map((destination) => destination.metadata.bucket_location), ["ENAM", "NAM4", undefined]);
    assert.equal(payload.destinations[2].metadata.storage_location, "weur");
  } finally {
    server.close();
  }
});

test("an R2 source is asked alongside its HEAD and once for repeated transfers", async () => {
  const events = [];
  const server = await delayedHeadServer(500, events);
  try {
    const { calls, fetchImpl } = locationFetch(() => new Promise((resolve) => {
      events.push(["lookup-start", Date.now()]);
      setTimeout(() => resolve(new Response(LOCATION_BODY("ENAM"))), 500);
    }));
    const { client, prepared } = capturingClient(fetchImpl);
    const source = s3Config({ endpoint_url: `http://example-account.r2.cloudflarestorage.com:${server.address().port}` });
    const destination = s3Config({ provider: "minio", driver: "s3-compatible", key: "out/", endpoint_url: "http://127.0.0.1:9" });
    const started = Date.now();
    await assert.rejects(client.createTransfer({ sources: [source], destinations: [destination], distribute: false }), /prepare captured/);
    const elapsed = Date.now() - started;
    assert.ok(elapsed < 900, `lookup ran after the HEAD: ${elapsed} ms`);
    assert.ok(events.find(([name]) => name === "lookup-start")[1] < events.find(([name]) => name === "head-end")[1]);
    await assert.rejects(client.createTransfer({ sources: [{ ...source }], destinations: [{ ...destination }], distribute: false }), /prepare captured/);
    assert.equal(calls.length, 1);
    assert.equal(calls[0].url.pathname, "/media");
    assert.deepEqual(prepared.map((payload) => payload.sources[0].metadata.bucket_location), ["ENAM", "ENAM"]);
    assert.deepEqual(prepared.map((payload) => payload.destinations[0].metadata.bucket_location), [undefined, undefined]);
  } finally {
    server.close();
  }
});
