import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import http from "node:http";
import test from "node:test";

import {
  BOX_FORM_UPLOAD_MAX_BYTES,
  BeamClient,
  BoxDestinationConfig,
  BoxDestinationError,
  BoxDestinationSessionProvider,
  BoxProviderConfig,
  DESTINATION_SESSION_CAPABILITY,
  DestinationSessionError,
  fullObjectSha1Hex,
  prepareProviderDestination,
  sourceTrustedSha1
} from "../dist/index.js";
import { sourceDigestReadable } from "../dist/box.js";
import { BeamTransferControl } from "../dist/nats-control.js";

const MIB = 1024 * 1024;
const USER_TOKEN = "box_user_token_secret";
const SOURCE_TOKEN = "box_source_token_secret";
const SHA1 = "85136c79cbf9fe36bb9d05d0639c70c265c18d37";
const OTHER_SHA1 = "2fd4e1c67a2d28fced849ee1bb76e7391b93eb12";
const FOLDER = "500";
const UPLOAD = "https://upload.box.com/api/2.0";

/**
 * The fields BeamCore's `box_session` manifest schema accepts, copied from the contract so the
 * check does not depend on BeamCore code.
 */
const GROUP_FIELDS = [
  "kind", "multipart_group_id", "source_id", "destination_id", "file_id", "placeholder_created", "session_id",
  "upload_part_url", "list_parts_url", "commit_url", "abort_url", "status_url", "part_size", "expected_object_size",
  "trusted_sha1", "control_headers", "worker_credentials", "box_user_id"
];
const SESSION_FIELDS = ["session_id", "list_parts_url", "commit_url", "abort_url", "status_url"];

function assertGroupConforms(group) {
  assert.deepEqual(Object.keys(group).sort(), [...GROUP_FIELDS].sort());
  assert.equal(group.kind, "box_session");
  for (const field of ["multipart_group_id", "source_id", "destination_id", "file_id", "box_user_id"]) {
    assert.equal(typeof group[field], "string");
    assert.ok(group[field].length > 0, field);
  }
  assert.equal(typeof group.placeholder_created, "boolean");
  const present = SESSION_FIELDS.filter((field) => group[field] !== null);
  assert.ok(present.length === 0 || present.length === SESSION_FIELDS.length, "session fields are all set or all null");
  for (const field of ["upload_part_url", ...SESSION_FIELDS.slice(1)]) {
    if (group[field] !== null) assert.equal(new URL(group[field]).protocol, "https:", field);
  }
  assert.ok(Number.isSafeInteger(group.part_size) && group.part_size > 0);
  assert.ok(Number.isSafeInteger(group.expected_object_size) && group.expected_object_size >= 1);
  assert.ok(group.trusted_sha1 === null || /^[0-9a-f]{40}$/i.test(group.trusted_sha1));
  assert.ok(Object.keys(group.control_headers).some((name) => name.toLowerCase() === "authorization"));
  assert.ok(group.worker_credentials.length >= 1 && group.worker_credentials.length <= 16);
  for (const credential of group.worker_credentials) {
    assert.deepEqual(Object.keys(credential).sort(), ["credential_id", "expires_at", "headers"]);
    assert.ok(credential.credential_id.length >= 1 && credential.credential_id.length <= 256);
    const names = Object.keys(credential.headers).map((name) => name.toLowerCase());
    assert.ok(names.includes("authorization"));
    assert.ok(!names.some((name) => ["content-range", "content-md5", "content-type", "digest"].includes(name)));
    assert.ok(Number.isFinite(Date.parse(credential.expires_at)) && /T.*(Z|[+-]\d\d:\d\d)$/.test(credential.expires_at));
  }
  assert.equal(new Set(group.worker_credentials.map((credential) => credential.credential_id)).size, group.worker_credentials.length);
}

test("a Box destination config needs a folder, a token provider and one way to revoke", () => {
  const tokenProvider = async () => USER_TOKEN;
  assert.throws(() => BoxDestinationConfig.create({ folder_id: "../0", token_provider: tokenProvider, revoke_token: async () => {} }),
    /numeric Box folder ID/);
  assert.throws(() => BoxDestinationConfig.create({ folder_id: FOLDER, revoke_token: async () => {} }), /token_provider/);
  assert.throws(() => BoxDestinationConfig.create({ folder_id: FOLDER, token_provider: tokenProvider }), /revoke_token or client_id/);
  assert.throws(() => BoxDestinationConfig.create({ folder_id: FOLDER, token_provider: tokenProvider, revoke_token: async () => {},
    client_id: "id", client_secret: "secret" }), /revoke_token or client_id/);
  assert.throws(() => BoxDestinationConfig.create({ folder_id: FOLDER, token_provider: tokenProvider, revoke_token: async () => {},
    worker_credentials: 17 }), /from 1 to 16/);
  assert.throws(() => BoxDestinationConfig.create({ folder_id: FOLDER, token_provider: tokenProvider, revoke_token: async () => {},
    file_name: "a/b.bin" }), /not a valid Box file name/);

  const config = BoxDestinationConfig.create({ folder_id: FOLDER, file_name: "report.bin", token_provider: tokenProvider,
    client_id: "app-id", client_secret: "app-secret" });
  const prepared = prepareProviderDestination(config, { index: 0 });
  assert.deepEqual(prepared, {
    destination_id: "dst_0",
    provider: "box",
    logical_prefix: "report.bin",
    metadata: { driver: "box", folder_id: FOLDER }
  });
  assert.ok(!JSON.stringify(prepared).includes("app-secret"));
});

test("a source of 20 MiB or more gets a placeholder, a new-version session and file-scoped tokens", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB) } });
  const { client, control } = boxClient(box);
  try {
    const prepared = await client.createTransfer({
      sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination({ worker_credentials: 2 })],
      distribute: false
    });

    const prepare = control.sent("transfer.prepare")[0];
    assert.equal(prepare.provider_part_size, 8 * MIB);
    assert.deepEqual(prepare.destinations, [{ destination_id: "dst_0", provider: "box", metadata: { driver: "box", folder_id: FOLDER } }]);

    const [manifest] = control.sent("transfer.route_stream.manifest");
    const [group] = manifest.groups;
    assertGroupConforms(group);
    const fileId = box.folderFile(FOLDER, "video.mp4");
    const session = box.sessionOf(fileId);
    assert.deepEqual({ ...group, control_headers: undefined, worker_credentials: undefined }, {
      kind: "box_session",
      multipart_group_id: `${prepared.transfer_id}:dst_0:src_0:box_session`,
      source_id: "src_0",
      destination_id: "dst_0",
      file_id: fileId,
      placeholder_created: true,
      session_id: session.id,
      upload_part_url: `${UPLOAD}/files/upload_sessions/${session.id}`,
      list_parts_url: `${UPLOAD}/files/upload_sessions/${session.id}/parts`,
      commit_url: `${UPLOAD}/files/upload_sessions/${session.id}/commit`,
      abort_url: `${UPLOAD}/files/upload_sessions/${session.id}`,
      status_url: `${UPLOAD}/files/upload_sessions/${session.id}`,
      part_size: 8 * MIB,
      expected_object_size: 50 * MIB,
      trusted_sha1: SHA1,
      control_headers: undefined,
      worker_credentials: undefined,
      box_user_id: "9001"
    });
    assert.equal(session.fileSize, 50 * MIB);

    // Two worker tokens and one control token, each a file-scoped exchange of the user's token.
    assert.equal(box.exchanges.length, 3);
    for (const exchange of box.exchanges) {
      assert.deepEqual(exchange, {
        grant_type: "urn:ietf:params:oauth:grant-type:token-exchange",
        subject_token: USER_TOKEN,
        subject_token_type: "urn:ietf:params:oauth:token-type:access_token",
        scope: "item_upload",
        resource: `https://api.box.com/2.0/files/${fileId}`
      });
    }
    const control_ = bearerToken(group.control_headers);
    const workers = group.worker_credentials.map((credential) => bearerToken(credential.headers));
    assert.equal(new Set([control_, ...workers]).size, 3);
    for (const token of [control_, ...workers]) assert.ok(box.minted.has(token));

    // Routes target the session and name the group; they carry no credential of their own.
    const batches = control.sent("transfer.route_stream.batch");
    const routes = batches.flatMap((batch) => batch.route_batch.routes);
    assert.equal(routes.length, 7);
    for (const route of routes) {
      assert.deepEqual(Object.keys(route).sort(), ["delivery_index", "dest_url", "destination_id", "expires_at", "multipart_group_id", "source_ref"]);
      assert.equal(route.dest_url, group.upload_part_url);
      assert.equal(route.multipart_group_id, group.multipart_group_id);
    }
    const everythingSent = JSON.stringify(control.calls.map((call) => call.payload));
    assert.ok(!everythingSent.includes(USER_TOKEN), "the user's Box token reached BeamCore");
    assert.ok(!everythingSent.includes(SOURCE_TOKEN), "the Box source token reached BeamCore");
    const routeTraffic = JSON.stringify(batches);
    for (const token of [control_, ...workers]) assert.ok(!routeTraffic.includes(token), "a minted token rode on a route");

    assert.deepEqual(box.userCalls(), [
      "GET api.box.com/2.0/users/me?fields=id",
      "OPTIONS api.box.com/2.0/files/content",
      "POST upload.box.com/api/2.0/files/content",
      `GET api.box.com/2.0/files/${fileId}?fields=file_version,sha1,size`,
      `GET api.box.com/2.0/files/${fileId}/versions?fields=sha1,size&limit=1000&offset=0`,
      `POST upload.box.com/api/2.0/files/${fileId}/upload_sessions`
    ]);
    assert.equal(control.destinationSession.transferId, prepared.transfer_id);
    assert.ok(control.helloBeforeManifest, "the destination-session responder was served before the manifest");

    // A re-signed route still targets the session and names the group, with no credential.
    const recovered = await control.routeRecoverySigner.handler({
      transfer_id: prepared.transfer_id,
      route_generation_id: "recover-box",
      chunks: [{
        source_id: "src_0", destination_id: "dst_0", chunk_index: 1, delivery_index: 1, source_offset: 8 * MIB,
        chunk_size: 8 * MIB, logical_attempt_index: 1, attempt_slot: 0, part_number: 2, route_generation_id: "recover-box",
        multipart_group_id: group.multipart_group_id, final_object_key: "video.mp4", upload_id: ""
      }]
    });
    const [route] = recovered.chunk_routes;
    assert.equal(route.dest_url, group.upload_part_url);
    assert.deepEqual(route.metadata, { box_session_group_id: group.multipart_group_id, delivery_index: 1 });
    assert.equal(route.dest_headers, undefined);
    assert.ok(!JSON.stringify(recovered).includes("box-minted-"));
  } finally {
    await client.close();
  }
});

test("an existing file of that name receives a new version instead of a placeholder", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB) } });
  const existing = box.addFile(FOLDER, "video.mp4", { pastVersions: ["701", "702"] });
  const { client, control } = boxClient(box);
  try {
    await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination()], distribute: false });
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    assert.equal(group.file_id, existing);
    assert.equal(group.placeholder_created, false);
    assert.ok(!box.requests.includes("POST upload.box.com/api/2.0/files/content"), "no placeholder was created");
    assert.equal(box.sessionOf(existing).fileId, existing);
  } finally {
    await client.close();
  }
});

test("a source below 20 MiB is one chunk written by a single form upload", async () => {
  const box = boxApi({ files: { 123: sourceFile(3 * MIB) } });
  const { client, control } = boxClient(box);
  try {
    await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination({ file_name: "renamed.bin" })], distribute: false });
    assert.equal(control.sent("transfer.prepare")[0].provider_part_size, BOX_FORM_UPLOAD_MAX_BYTES);
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    assertGroupConforms(group);
    const fileId = box.folderFile(FOLDER, "renamed.bin");
    for (const field of SESSION_FIELDS) assert.equal(group[field], null, field);
    assert.equal(group.upload_part_url, `${UPLOAD}/files/${fileId}/content`);
    assert.equal(group.part_size, BOX_FORM_UPLOAD_MAX_BYTES);
    assert.equal(group.trusted_sha1, SHA1);
    assert.equal(box.sessions.size, 0, "a form upload opens no session");
    const routes = control.sent("transfer.route_stream.batch").flatMap((batch) => batch.route_batch.routes);
    assert.equal(routes.length, 1);
    assert.equal(routes[0].dest_url, group.upload_part_url);
  } finally {
    await client.close();
  }
});

test("plans Box cannot run are refused before anything is written", async () => {
  const box = boxApi({ files: { 1: sourceFile(30 * MIB, "big.bin"), 2: sourceFile(MIB, "small.bin"),
    3: sourceFile(30 * MIB, "plain.bin", { sha1: null }) } });
  const { client, control } = boxClient(box);
  const source = (id) => BoxProviderConfig.create({ file_id: id, token: SOURCE_TOKEN });
  try {
    await assert.rejects(
      client.createTransfer({ sources: [source("1"), source("2")], destinations: [boxDestination()], distribute: false }),
      (error) => error instanceof BoxDestinationError && error.code === "box_mixed_upload_kinds" && /split them/.test(error.message)
    );
    await assert.rejects(
      client.createTransfer({ sources: [source("3")], destinations: [boxDestination()], distribute: false }),
      (error) => error instanceof BoxDestinationError && error.code === "box_trusted_digest_required"
    );
    await assert.rejects(
      client.createTransfer({ sources: [source("1"), source("1")], destinations: [boxDestination({ file_name: "one.bin" })], distribute: false }),
      (error) => error.code === "box_file_name_requires_single_source"
    );
    await assert.rejects(
      client.createTransfer({ sources: [source("1")], destinations: [boxDestination(), boxDestination({ id: "second" })], distribute: false }),
      (error) => error.code === "box_destination_not_alone"
    );
    assert.deepEqual(box.writes(), [], "no Box write before the refusal");
    assert.equal(control.sent("transfer.prepare").length, 0);
  } finally {
    await client.close();
  }
});

test("BeamCore's digest pass reads only a directly readable HTTPS source", () => {
  const readable = (url, provider) => sourceDigestReadable({ url, provider });
  assert.equal(readable("https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=s", "r2"), true);
  assert.equal(readable("https://bucket.s3.us-east-1.amazonaws.com/video.mp4?X-Amz-Signature=s", "s3"), true);
  assert.equal(readable("https://files.example.com/video.mp4"), true);
  assert.equal(readable("http://acct.r2.cloudflarestorage.com/bucket/video.mp4", "r2"), false, "plain HTTP");
  assert.equal(readable("https://huggingface.co/org/repo/resolve/main/model.bin", "huggingface"), false);
  assert.equal(readable("https://files.example.com/video.mp4", " HuggingFace "), false, "by provider label");
  assert.equal(readable("https://files.example.com/video.mp4", "Box"), false, "by provider label");
  assert.equal(readable("https://huggingface.co/org/repo/resolve/main/model.bin"), false, "by URL host");
  assert.equal(readable("https://cdn-lfs.hf.co/repo/model.bin", "s3"), false, "by URL host");
  assert.equal(readable("https://dl.boxcloud.com./d/1", "r2"), false, "by URL host, with a trailing dot");
  assert.equal(readable("https://api.box.com/2.0/files/1/content"), false, "by URL host");
  assert.equal(readable("not a url", "r2"), false);
  assert.equal(readable("https://[::1/video.mp4", "r2"), false, "unparseable");
  assert.equal(sourceDigestReadable({ provider: "r2" }), false, "no URL");
});

test("a session source without a trusted SHA-1 proceeds only when BeamCore's digest pass can read it", async () => {
  let checksum = null;
  const store = http.createServer((request, response) => {
    response.statusCode = 200;
    response.setHeader("Content-Length", String(50 * MIB));
    response.setHeader("ETag", "\"etag-1\"");
    if (checksum) {
      response.setHeader("x-amz-checksum-sha1", Buffer.from(checksum, "hex").toString("base64"));
      response.setHeader("x-amz-checksum-type", "FULL_OBJECT");
    }
    response.end();
  });
  await new Promise((resolve) => store.listen(0, "127.0.0.1", resolve));
  const r2 = { provider: "r2", bucket: "bucket", key: "video.mp4", access_key_id: "ak", secret_access_key: "sk",
    endpoint_url: `http://127.0.0.1:${store.address().port}` };
  const prepared = (overrides) => ({ source_id: "src_0", type: "http", size: 50 * MIB, filename: "video.mp4",
    metadata: { etag: "\"etag-1\"" }, ...overrides });
  const r2Prepared = prepared({ provider: "r2", url: "https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=s" });
  const planOne = async (box, config, source) => {
    const provider = new BoxDestinationSessionProvider({ config: boxDestination(), destinationId: "dst_0", fetchImpl: box.fetch,
      trustedSha1: (entry, signal) => sourceTrustedSha1(entry.config, entry.prepared, signal ? { signal } : {}) });
    const planned = await provider.plan([{ prepared: source, config }]);
    provider.assertPlan(plan({ transfer_id: "33333333-3333-4333-8333-333333333333", provider_part_size: planned.providerPartSize,
      sources: [source], destinations: [prepareProviderDestination(boxDestination(), { index: 0 })] }));
    const [group] = await provider.manifestGroups();
    await provider.close();
    return group;
  };
  try {
    // An R2 object stored without a SHA-1 checksum: BeamCore digests it through its presigned URL.
    const box = boxApi();
    const digested = await planOne(box, r2, r2Prepared);
    assertGroupConforms(digested);
    assert.equal(digested.trusted_sha1, null);
    assert.equal(digested.session_id, box.sessionOf(digested.file_id).id);

    // A full-object SHA-1 checksum is still the trusted SHA-1.
    checksum = SHA1;
    assert.equal((await planOne(boxApi(), r2, r2Prepared)).trusted_sha1, SHA1);

    // BeamCore cannot digest a Hugging Face download, which redirects, or a plain-HTTP source:
    // both are refused before any Box call.
    const refusals = [
      [{ provider: "huggingface", repo_id: "org/repo", path: "video.mp4", token: "hf_token" },
        prepared({ provider: "huggingface", url: "https://cdn-lfs.hf.co/repos/ab/cd/video.mp4?X-Amz-Signature=s" })],
      [r2, prepared({ provider: "r2", url: `${r2.endpoint_url}/bucket/video.mp4?X-Amz-Signature=s` })]
    ];
    checksum = null;
    for (const [config, source] of refusals) {
      const refused = boxApi();
      await assert.rejects(planOne(refused, config, source),
        (error) => error instanceof BoxDestinationError && error.code === "box_trusted_digest_required", source.url);
      assert.deepEqual(refused.requests, [], source.url);
    }
  } finally {
    store.close();
  }
});

test("an empty source is written directly and left out of the transfer", async () => {
  const box = boxApi({ files: { 1: sourceFile(25 * MIB, "data.bin"), 2: sourceFile(0, "empty.txt") } });
  const { client, control } = boxClient(box);
  const source = (id) => BoxProviderConfig.create({ file_id: id, token: SOURCE_TOKEN });
  try {
    await client.createTransfer({ sources: [source("1"), source("2")], destinations: [boxDestination()], distribute: false });
    const prepare = control.sent("transfer.prepare")[0];
    assert.deepEqual(prepare.sources.map((entry) => entry.source_id), ["src_0"]);
    const empty = box.files.get(box.folderFile(FOLDER, "empty.txt"));
    assert.equal(empty.size, 0);
    await assert.rejects(
      client.createTransfer({ sources: [source("2")], destinations: [boxDestination({ folder_id: "501" })], distribute: false }),
      (error) => error.code === "box_nothing_to_transfer"
    );
    await assert.rejects(
      client.createTransfer({ sources: [source("2")], destinations: [{ provider: "hippius", bucket: "b", key: "k", api_token: "t",
        base_url: "https://api.hippius.test" }], distribute: false }),
      /src_0 is empty; Beam cannot transfer an empty file/
    );
  } finally {
    await client.close();
  }
});

test("destination-session operations renew, revoke, restart, finalize and abandon", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB) } });
  const revoked = [];
  const { client, control } = boxClient(box);
  try {
    const prepared = await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination({ worker_credentials: 2, client_id: undefined, client_secret: undefined,
        revoke_token: async (token) => { revoked.push(token); box.revoke(token); } })], distribute: false });
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    const call = (operation, args) => control.destinationSession.handler({ multipart_group_id: group.multipart_group_id, operation, args });
    const [firstWorker, secondWorker] = group.worker_credentials;

    const fresh = await call("renew_credentials", {});
    assert.equal(fresh.worker_credentials.length, 2);
    assert.ok(fresh.worker_credentials.every((credential) => !group.worker_credentials.some((old) => old.credential_id === credential.credential_id)));
    assert.ok(Date.parse(fresh.control_expires_at) > Date.now() + 3_000_000);
    assert.notEqual(bearerToken(fresh.control_headers), bearerToken(group.control_headers));

    const replaced = await call("renew_credentials", { credential_ids: [firstWorker.credential_id] });
    assert.equal(replaced.worker_credentials.length, 1);
    await assert.rejects(call("renew_credentials", { credential_ids: ["nope"] }), (error) => error.code === "box_unknown_credential");

    const revocation = await call("revoke_credentials", { credential_ids: [firstWorker.credential_id, secondWorker.credential_id, "nope"] });
    assert.deepEqual(revocation, { revoked: [firstWorker.credential_id, secondWorker.credential_id], failed: ["nope"] });
    assert.deepEqual(revoked, [bearerToken(firstWorker.headers), bearerToken(secondWorker.headers)]);
    assert.ok(!revoked.includes(bearerToken(group.control_headers)), "revoke_credentials never revokes the control token");

    const oldSession = box.sessionOf(group.file_id);
    const restarted = await call("restart_session", { reason: "part_preempted" });
    assertGroupConforms(restarted);
    assert.equal(restarted.multipart_group_id, group.multipart_group_id);
    assert.notEqual(restarted.session_id, oldSession.id);
    assert.equal(oldSession.aborted, true);
    assert.ok(box.minted.size > 0 && [...box.liveTokens()].every((token) =>
      [bearerToken(restarted.control_headers), ...restarted.worker_credentials.map((credential) => bearerToken(credential.headers))].includes(token)),
    "restarting revokes every token minted before it");
    await assert.rejects(call("restart_session", { reason: "because" }), (error) => error.code === "destination_session_invalid_request");
    const digestRetry = await call("restart_session", { reason: "content_digest_mismatch" });
    assertGroupConforms(digestRetry);
    assert.notEqual(digestRetry.session_id, restarted.session_id);

    // BeamCore commits the session: the file's current version is now the committed one.
    const committed = box.commit(group.file_id, { sha1: SHA1, size: 50 * MIB });
    const finalized = await call("finalize", { committed: { file_id: group.file_id, version_id: committed, sha1: SHA1, size: 50 * MIB } });
    assert.deepEqual(finalized, { verified: true, current_version_id: committed, current_sha1: SHA1, unexpected_versions: [] });
    assert.deepEqual([...box.liveTokens()], [], "finalize revokes every token, the control token included");
    await assert.rejects(call("renew_credentials", {}), (error) => error.code === "destination_session_closed");

    const abandoned = await call("abandon", { reason: "transfer_failed" });
    assert.deepEqual(abandoned, { placeholder_deleted: false, revoked: [] }, "a verified file is never deleted");
    assert.ok(box.files.has(group.file_id));
    void prepared;
  } finally {
    await client.close();
  }
});

test("a route replay carries no Box group, and describe_group recovers it with the same session and fresh tokens", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB) } });
  let failRevocation = false;
  const { client, control } = boxClient(box);
  try {
    const prepared = await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination({ worker_credentials: 2, client_id: undefined, client_secret: undefined,
        revoke_token: async (token) => {
          if (failRevocation) throw new Error("Box revocation is down");
          box.revoke(token);
        } })], distribute: false });
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    const call = (operation, args) => control.destinationSession.handler({ multipart_group_id: group.multipart_group_id, operation, args });
    const exchanges = box.exchanges.length;

    // BeamCore lost the transfer's route stream: the SDK replays its routes, which name the group
    // and its session, without the group itself.
    const generation = "55555555-5555-4555-8555-555555555555";
    await control.recoveryLease.replayRoutes(generation);
    assert.equal(control.sent("transfer.route_stream.manifest").length, 1, "a replay sends no Box group");
    assert.equal(box.exchanges.length, exchanges, "a replay mints no token");
    const replayed = control.sent("transfer.route_stream.batch")
      .filter((batch) => batch.route_generation_id === generation)
      .flatMap((batch) => batch.route_batch.routes);
    assert.equal(replayed.length, 7);
    for (const route of replayed) {
      assert.equal(route.multipart_group_id, group.multipart_group_id);
      assert.equal(route.dest_url, group.upload_part_url);
    }

    // BeamCore asks for the group: the same session with fresh tokens, every earlier one revoked.
    const session = box.sessionOf(group.file_id);
    const earlier = [...box.liveTokens()];
    failRevocation = true;
    await assert.rejects(call("describe_group", {}), (error) => error instanceof DestinationSessionError && error.code === "box_revocation_failed");
    assert.equal(box.exchanges.length, exchanges, "nothing is minted while an earlier token stays live");
    failRevocation = false;
    const described = await call("describe_group", {});
    assertGroupConforms(described);
    assert.deepEqual({ ...described, control_headers: undefined, worker_credentials: undefined },
      { ...group, control_headers: undefined, worker_credentials: undefined });
    assert.equal(box.sessionOf(group.file_id), session);
    assert.equal(session.aborted, false, "describe_group never aborts the session");
    assert.equal(described.worker_credentials.length, 2);
    assert.ok(described.worker_credentials.every((credential) =>
      !group.worker_credentials.some((old) => old.credential_id === credential.credential_id)));
    const fresh = [bearerToken(described.control_headers), ...described.worker_credentials.map((credential) => bearerToken(credential.headers))];
    assert.deepEqual([...box.liveTokens()].sort(), [...fresh].sort(), "every earlier token, the control token included, is revoked");
    assert.ok(earlier.every((token) => !fresh.includes(token)));

    await assert.rejects(control.destinationSession.handler({ multipart_group_id: "other", operation: "describe_group", args: {} }),
      (error) => error.code === "destination_session_unknown_group");
    const committed = box.commit(group.file_id, { sha1: SHA1, size: 50 * MIB });
    await call("finalize", { committed: { file_id: group.file_id, version_id: committed, sha1: SHA1, size: 50 * MIB } });
    await assert.rejects(call("describe_group", {}), (error) => error.code === "destination_session_closed");
    await call("abandon", { reason: "transfer_failed" });
    await assert.rejects(call("describe_group", {}), (error) => error.code === "destination_session_abandoned");
    void prepared;
  } finally {
    await client.close();
  }
});

test("sign_source signs one GET of the group's whole source, pinned to the planned version, with a fresh expiry", async () => {
  const reads = [];
  const store = http.createServer((request, response) => {
    if (request.method === "GET") reads.push({ path: request.url.split("?")[0], range: request.headers.range, ifMatch: request.headers["if-match"] });
    response.statusCode = 200;
    response.setHeader("ETag", "\"etag-1\"");
    response.setHeader("x-amz-version-id", "version-1");
    response.setHeader("x-amz-checksum-sha1", Buffer.from(SHA1, "hex").toString("base64"));
    response.setHeader("x-amz-checksum-type", "FULL_OBJECT");
    response.setHeader("Content-Length", request.method === "HEAD" ? String(50 * MIB) : "0");
    response.end();
  });
  await new Promise((resolve) => store.listen(0, "127.0.0.1", resolve));
  const endpoint = `http://127.0.0.1:${store.address().port}`;
  const box = boxApi();
  const { client, control } = boxClient(box);
  try {
    await client.createTransfer({
      sources: [{ provider: "r2", bucket: "bucket", key: "video.mp4", access_key_id: "ak", secret_access_key: "sk", endpoint_url: endpoint }],
      destinations: [boxDestination()],
      distribute: false
    });
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    const call = (operation, args) => control.destinationSession.handler({ multipart_group_id: group.multipart_group_id, operation, args });
    const requestsBefore = box.requests.length;

    const signedAt = Date.now();
    const grant = await call("sign_source", { source_id: "src_0" });
    assert.deepEqual(Object.keys(grant).sort(), ["expires_at", "headers", "source_id", "url"]);
    assert.equal(grant.source_id, "src_0");
    assert.deepEqual(grant.headers, { "If-Match": "\"etag-1\"" }, "the planned ETag pin, and never a Range");
    const url = new URL(grant.url);
    assert.equal(`${url.origin}${url.pathname}`, `${endpoint}/bucket/video.mp4`);
    assert.equal(url.searchParams.get("versionId"), "version-1", "the planned version");
    assert.ok(url.searchParams.get("X-Amz-Signature"));
    assert.equal(url.searchParams.get("X-Amz-Expires"), "3601", "an hour plus 50 MiB at 100 MB/s");
    assert.ok(!/range/i.test(url.searchParams.get("X-Amz-SignedHeaders") ?? ""));
    assert.ok(/if-match/i.test(url.searchParams.get("X-Amz-SignedHeaders") ?? ""));
    const expiresAt = Date.parse(grant.expires_at);
    assert.ok(expiresAt >= signedAt + 3_599_000 && expiresAt <= Date.now() + 3_601_000, grant.expires_at);
    assert.equal(box.requests.length, requestsBefore, "signing calls no Box API");

    // The grant is one GET of the whole object, with the pin.
    const read = await fetch(grant.url, { headers: grant.headers });
    assert.equal(read.status, 200);
    await read.arrayBuffer();
    assert.deepEqual(reads, [{ path: "/bucket/video.mp4", range: undefined, ifMatch: "\"etag-1\"" }]);

    await assert.rejects(call("sign_source", { source_id: "src_1" }), (error) => error.code === "destination_session_invalid_request");
    await assert.rejects(call("sign_source", {}), (error) => error.code === "destination_session_invalid_request");
    await assert.rejects(control.destinationSession.handler({ multipart_group_id: "other", operation: "sign_source", args: { source_id: "src_0" } }),
      (error) => error.code === "destination_session_unknown_group");
    const committed = box.commit(group.file_id, { sha1: SHA1, size: 50 * MIB });
    await call("finalize", { committed: { file_id: group.file_id, version_id: committed, sha1: SHA1, size: 50 * MIB } });
    await assert.rejects(call("sign_source", { source_id: "src_0" }), (error) => error.code === "destination_session_closed");
    await call("abandon", { reason: "transfer_failed" });
    await assert.rejects(call("sign_source", { source_id: "src_0" }), (error) => error.code === "destination_session_abandoned");
  } finally {
    await client.close();
    store.close();
  }
});

test("a source that cannot be signed fails sign_source with source_sign_failed and no URL", async () => {
  const box = boxApi();
  const source = { source_id: "src_0", type: "http", provider: "r2", size: 50 * MIB, filename: "video.mp4",
    url: "https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=prepared", metadata: { etag: "\"etag-1\"", version_id: "version-1" } };
  const pins = [];
  const provider = new BoxDestinationSessionProvider({ config: boxDestination(), destinationId: "dst_0", fetchImpl: box.fetch,
    trustedSha1: async () => SHA1,
    signSource: async (entry, plan) => {
      pins.push({ sourceId: entry.prepared.source_id, planned: plan.sources.find((planned) => planned.source_id === entry.prepared.source_id)?.metadata });
      throw new Error("https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=secret could not be signed");
    } });
  const planned = await provider.plan([{ prepared: source, config: { provider: "r2", bucket: "bucket", key: "video.mp4" } }]);
  const transferId = "33333333-3333-4333-8333-333333333333";
  provider.assertPlan(plan({ transfer_id: transferId, provider_part_size: planned.providerPartSize, sources: [source],
    destinations: [prepareProviderDestination(boxDestination(), { index: 0 })] }));
  try {
    await assert.rejects(provider.signSource(`${transferId}:dst_0:src_0:box_session`, "src_0"), (error) =>
      error instanceof BoxDestinationError && error.code === "source_sign_failed" && !error.message.includes("http"));
    assert.deepEqual(pins, [{ sourceId: "src_0", planned: { etag: "\"etag-1\"", version_id: "version-1" } }],
      "the signer gets BeamCore's plan, which pins the read");
  } finally {
    await provider.close();
  }
});

test("the finalize post-check accepts a later version with the committed content", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB) } });
  const { client, control } = boxClient(box);
  try {
    await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination()], distribute: false });
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    const call = (operation, args) => control.destinationSession.handler({ multipart_group_id: group.multipart_group_id, operation, args });

    // A late retry of the same upload writes a second version with identical content.
    box.commit(group.file_id, { sha1: SHA1, size: 50 * MIB });
    const repeated = box.commit(group.file_id, { sha1: SHA1, size: 50 * MIB });
    const finalized = await call("finalize", { committed: { file_id: group.file_id, version_id: repeated, sha1: SHA1, size: 50 * MIB } });
    assert.deepEqual(finalized, { verified: true, current_version_id: repeated, current_sha1: SHA1, unexpected_versions: [] });
  } finally {
    await client.close();
  }
});

test("the finalize post-check flags a tampered version and abandon deletes the placeholder", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB) } });
  const { client, control } = boxClient(box);
  try {
    await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: "123", token: SOURCE_TOKEN })],
      destinations: [boxDestination()], distribute: false });
    const [group] = control.sent("transfer.route_stream.manifest")[0].groups;
    const call = (operation, args) => control.destinationSession.handler({ multipart_group_id: group.multipart_group_id, operation, args });

    const committed = box.commit(group.file_id, { sha1: SHA1, size: 50 * MIB });
    const extra = box.commit(group.file_id, { sha1: OTHER_SHA1, size: 50 * MIB });
    const finalized = await call("finalize", { committed: { file_id: group.file_id, version_id: committed, sha1: SHA1, size: 50 * MIB } });
    assert.equal(finalized.verified, false);
    assert.equal(finalized.current_version_id, extra);
    assert.equal(finalized.current_sha1, OTHER_SHA1);
    assert.deepEqual(finalized.unexpected_versions, [extra]);
    assert.match(finalized.reason, /is not the committed version/);
    assert.deepEqual([...box.liveTokens()], [], "an unverified finalize still revokes everything");

    const abandoned = await call("abandon", { reason: "destination_tampered" });
    assert.equal(abandoned.placeholder_deleted, true);
    assert.ok(!box.files.has(group.file_id));
    await assert.rejects(call("finalize", { committed: { file_id: group.file_id, version_id: committed, sha1: SHA1, size: 1 } }),
      (error) => error instanceof DestinationSessionError && error.code === "destination_session_abandoned");
    await assert.rejects(control.destinationSession.handler({ multipart_group_id: "other", operation: "abandon", args: { reason: "x" } }),
      (error) => error.code === "destination_session_unknown_group");
    await assert.rejects(call("finalize", { committed: { file_id: group.file_id } }),
      (error) => error.code === "destination_session_invalid_request");
  } finally {
    await client.close();
  }
});

test("a terminal transfer or a closed client revokes every live token, abandoning what did not complete", async () => {
  const box = boxApi({ files: { 123: sourceFile(50 * MIB), 124: sourceFile(50 * MIB, "second.bin"),
    125: sourceFile(50 * MIB, "third.bin"), 126: sourceFile(50 * MIB, "fourth.bin") } });
  const { client, control } = boxClient(box);
  const start = async (fileId) => {
    control.status = "running";
    const prepared = await client.createTransfer({ sources: [BoxProviderConfig.create({ file_id: fileId, token: SOURCE_TOKEN })],
      destinations: [boxDestination()], distribute: false });
    const groups = control.sent("transfer.route_stream.manifest");
    assert.ok(box.liveTokens().size > 0);
    return { prepared, group: groups.at(-1).groups[0], session: control.destinationSession };
  };
  try {
    for (const outcome of ["failed", "cancelled"]) {
      const { prepared, group, session } = await start(outcome === "failed" ? "123" : "124");
      control.status = outcome;
      await client.transferStatus(prepared.transfer_id);
      assert.equal(box.sessionOf(group.file_id).aborted, true, outcome);
      assert.ok(!box.files.has(group.file_id), `the placeholder of a ${outcome} transfer is deleted`);
      assert.deepEqual([...box.liveTokens()], [], outcome);
      assert.equal(session.stopped, true, "the responder stops once the transfer is terminal");
    }

    const completed = await start("125");
    control.status = "completed";
    await client.transferStatus(completed.prepared.transfer_id);
    assert.deepEqual([...box.liveTokens()], [], "the safety net revokes what BeamCore left live");
    assert.ok(box.files.has(completed.group.file_id), "a completed transfer's file is kept");
    assert.equal(completed.session.stopped, true);

    await start("126");
    await client.close();
    assert.deepEqual([...box.liveTokens()], [], "closing the client revokes every live token");
    assert.equal(control.destinationSession.stopped, true);
  } finally {
    await client.close();
  }
});

test("the destination-session responder checks the scope exactly and advertises its capability", async () => {
  const control = new BeamTransferControl({ apiKey: "b1m_scope_key_123", natsUrl: "nats://127.0.0.1:4222", environment: "dev" });
  const subscriptions = [];
  control.connection = async () => ({
    subscribe(subject, options) {
      const subscription = { subject, callback: options.callback, unsubscribed: false, unsubscribe() { this.unsubscribed = true; } };
      subscriptions.push(subscription);
      return subscription;
    },
    flush: async () => {}
  });
  const hellos = [];
  control.request = async (messageType, payload) => {
    hellos.push({ messageType, payload });
    return { capabilities: [DESTINATION_SESSION_CAPABILITY], runtime_epoch: "r", transport_epoch: "t", shard_id: 0, ready: true };
  };
  const transferId = "33333333-3333-4333-8333-333333333333";
  const handled = [];
  const stop = await control.serveDestinationSession(transferId, async (request) => {
    handled.push(request);
    if (request.operation === "abandon") throw new BoxDestinationError("box_session_required", "boom");
    return { revoked: ["w-1"], failed: [] };
  });
  assert.equal(subscriptions[0].subject, `beam.transfer.client.dev.sdk.b1m_scope_ke.transfer.${transferId}.destination_session`);
  assert.deepEqual(hellos[0], { messageType: "runtime.hello",
    payload: { capabilities: ["integrity-signing/v1", "sdk-performance/v2", DESTINATION_SESSION_CAPABILITY] } });

  const scope = { schema_version: "transfer-client-control/v7", capability: DESTINATION_SESSION_CAPABILITY, request_id: "req-1",
    transfer_id: transferId, key_prefix: "b1m_scope_ke", environment: "dev", multipart_group_id: "group-1" };
  const send = async (request) => {
    let reply;
    subscriptions[0].callback(null, { reply: "inbox", data: new TextEncoder().encode(JSON.stringify(request)),
      respond: (bytes) => { reply = JSON.parse(new TextDecoder().decode(bytes)); return true; } });
    for (let index = 0; index < 50 && !reply; index += 1) await new Promise((resolve) => setTimeout(resolve, 1));
    return reply;
  };

  const ok = await send({ ...scope, producer: "transfer-runtime", operation: "revoke_credentials", args: { credential_ids: ["w-1"] } });
  assert.deepEqual(ok, { schema_version: "transfer-client-control/v7", capability: DESTINATION_SESSION_CAPABILITY, environment: "dev",
    key_prefix: "b1m_scope_ke", transfer_id: transferId, request_id: "req-1", multipart_group_id: "group-1",
    operation: "revoke_credentials", ok: true, result: { revoked: ["w-1"], failed: [] } });
  assert.deepEqual(handled, [{ multipart_group_id: "group-1", operation: "revoke_credentials", args: { credential_ids: ["w-1"] } }]);

  for (const mismatch of [
    { key_prefix: "b1m_other_ke" }, { environment: "prod" }, { transfer_id: "44444444-4444-4444-8444-444444444444" },
    { capability: "integrity-signing/v1" }, { schema_version: "transfer-client-control/v6" }, { producer: "sdk" },
    { request_id: "" }, { operation: "commit" }, { args: [] }
  ]) {
    const reply = await send({ ...scope, operation: "revoke_credentials", args: {}, ...mismatch });
    assert.equal(reply.ok, false, JSON.stringify(mismatch));
    assert.equal(reply.error.code, "destination_session_scope_mismatch");
    assert.equal(reply.transfer_id, transferId);
  }
  assert.equal(handled.length, 1, "a mismatched request never reaches the provider");

  const failed = await send({ ...scope, operation: "abandon", args: { reason: "x" } });
  assert.deepEqual(failed.error, { code: "box_session_required", message: "box_session_required: boom" });
  stop();
  assert.equal(subscriptions[0].unsubscribed, true);
  await control.close();
});

test("trusted SHA-1: a Box source's version SHA-1, an S3 full-object checksum, otherwise none", async () => {
  assert.equal(fullObjectSha1Hex(Buffer.from(SHA1, "hex").toString("base64"), "FULL_OBJECT"), SHA1);
  assert.equal(fullObjectSha1Hex(Buffer.from(SHA1, "hex").toString("base64"), undefined), SHA1);
  assert.equal(fullObjectSha1Hex(`${Buffer.from(SHA1, "hex").toString("base64")}-3`, undefined), null);
  assert.equal(fullObjectSha1Hex(Buffer.from(SHA1, "hex").toString("base64"), "COMPOSITE"), null);
  assert.equal(fullObjectSha1Hex("bm90LWEtc2hhMQ==", "FULL_OBJECT"), null);

  const box = BoxProviderConfig.create({ file_id: "1", token: SOURCE_TOKEN });
  assert.equal(await sourceTrustedSha1(box, { source_id: "s", type: "http", url: "https://x", size: 1, metadata: { sha1: SHA1.toUpperCase() } }), SHA1);
  assert.equal(await sourceTrustedSha1({ provider: "hippius", bucket: "b", key: "k", api_token: "t" },
    { source_id: "s", type: "http", url: "https://x", size: 1, metadata: {} }), null);

  const heads = [];
  let checksumType = "FULL_OBJECT";
  const server = http.createServer((request, response) => {
    heads.push({ method: request.method, mode: request.headers["x-amz-checksum-mode"], ifMatch: request.headers["if-match"] });
    response.statusCode = 200;
    response.setHeader("Content-Length", "10");
    response.setHeader("ETag", "\"etag-1\"");
    response.setHeader("x-amz-checksum-sha1", Buffer.from(SHA1, "hex").toString("base64"));
    response.setHeader("x-amz-checksum-type", checksumType);
    response.end();
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const s3 = { provider: "s3", bucket: "bucket", key: "file.bin", region: "us-east-1", access_key_id: "ak", secret_access_key: "sk",
      endpoint_url: `http://127.0.0.1:${server.address().port}` };
    const prepared = { source_id: "s", type: "http", url: "https://x", size: 10, metadata: { etag: "\"etag-1\"" } };
    assert.equal(await sourceTrustedSha1(s3, prepared), SHA1);
    assert.deepEqual(heads[0], { method: "HEAD", mode: "ENABLED", ifMatch: "\"etag-1\"" });
    checksumType = "COMPOSITE";
    assert.equal(await sourceTrustedSha1(s3, prepared), null);
  } finally {
    server.close();
  }
});

function boxDestination(overrides = {}) {
  return BoxDestinationConfig.create({
    folder_id: FOLDER,
    token_provider: async () => USER_TOKEN,
    client_id: "app-client-id",
    client_secret: "app-client-secret",
    ...overrides
  });
}

function sourceFile(size, name = "video.mp4", { sha1 = SHA1 } = {}) {
  return { name, size, sha1, versionId: `9${size}` };
}

function bearerToken(headers) {
  return headers.Authorization.replace(/^Bearer /, "");
}

function boxClient(box) {
  const client = new BeamClient({ apiKey: "b1m_box_dest", natsUrl: "nats://127.0.0.1:4222", fetch: box.fetch });
  const control = new FakeControl();
  client.control = control;
  return { client, control };
}

/**
 * Stands in for api.box.com and upload.box.com: source files are read as by the Box source,
 * destination folders hold named files with versions, and OAuth mints and revokes tokens.
 */
function boxApi({ files = {} } = {}) {
  const state = {
    requests: [],
    exchanges: [],
    minted: new Set(),
    revokedTokens: new Set(),
    files: new Map(),
    folders: new Map(),
    sessions: new Map(),
    serial: 1000
  };
  const next = () => String(++state.serial);
  for (const [id, file] of Object.entries(files)) {
    state.files.set(id, { name: file.name, size: file.size, sha1: file.sha1, current: file.versionId, past: [] });
  }
  state.addFile = (folderId, name, { pastVersions = [] } = {}) => {
    const id = next();
    state.files.set(id, { name, size: 4, sha1: OTHER_SHA1, current: next(), past: pastVersions.map((versionId) => ({ id: versionId, sha1: OTHER_SHA1, size: 4 })) });
    if (!state.folders.has(folderId)) state.folders.set(folderId, new Map());
    state.folders.get(folderId).set(name, id);
    return id;
  };
  state.folderFile = (folderId, name) => state.folders.get(folderId)?.get(name);
  state.sessionOf = (fileId) => [...state.sessions.values()].filter((session) => session.fileId === fileId).at(-1);
  state.commit = (fileId, { sha1, size }) => {
    const file = state.files.get(fileId);
    file.past.push({ id: file.current, sha1: file.sha1, size: file.size });
    file.current = next();
    file.sha1 = sha1;
    file.size = size;
    return file.current;
  };
  state.revoke = (token) => state.revokedTokens.add(token);
  state.liveTokens = () => new Set([...state.minted].filter((token) => !state.revokedTokens.has(token)));
  state.userCalls = () => state.requests.filter((line) => !line.includes("/oauth2/") && !/files\/(123|124|1|2|3)(\?|\/content\?)/.test(line));
  state.writes = () => state.requests.filter((line) => /^(POST|DELETE) /.test(line) && !line.includes("/oauth2/"));

  state.fetch = async (input, init = {}) => {
    const url = new URL(String(input));
    const method = init.method ?? "GET";
    state.requests.push(`${method} ${url.host}${url.pathname}${url.search}`);
    const authorization = new Headers(init.headers).get("authorization");
    assert.equal(init.redirect, "manual");

    if (url.host === "api.box.com" && url.pathname.startsWith("/oauth2/")) {
      const form = Object.fromEntries(new URLSearchParams(String(init.body)));
      assert.equal(authorization, null, "OAuth calls carry no bearer token");
      if (url.pathname === "/oauth2/token") {
        state.exchanges.push(form);
        const token = `box-minted-${next()}`;
        state.minted.add(token);
        return json(200, { access_token: token, expires_in: 4000, token_type: "bearer", restricted_to: [],
          issued_token_type: "urn:ietf:params:oauth:token-type:access_token" });
      }
      assert.deepEqual([form.client_id, form.client_secret], ["app-client-id", "app-client-secret"]);
      state.revoke(form.token);
      return json(200, {});
    }

    const sourceRead = /^\/2\.0\/files\/(\d+)(\/content)?$/.exec(url.pathname);
    if (url.host === "api.box.com" && sourceRead && authorization === `Bearer ${SOURCE_TOKEN}`) {
      const file = state.files.get(sourceRead[1]);
      if (sourceRead[2]) return new Response(null, { status: 302, headers: { Location: `https://dl.boxcloud.com/d/${sourceRead[1]}` } });
      return json(200, { type: "file", id: sourceRead[1], name: file.name, size: file.size, ...(file.sha1 ? { sha1: file.sha1 } : {}),
        etag: "1", file_version: { type: "file_version", id: file.current } });
    }

    assert.equal(authorization, `Bearer ${USER_TOKEN}`, `${method} ${url.pathname} carries the user's token`);
    if (url.host === "api.box.com" && url.pathname === "/2.0/users/me") return json(200, { type: "user", id: "9001" });
    if (url.host === "api.box.com" && url.pathname === "/2.0/files/content" && method === "OPTIONS") {
      const body = JSON.parse(String(init.body));
      const existing = state.folderFile(body.parent.id, body.name);
      if (existing) {
        return json(409, { type: "error", status: 409, code: "item_name_in_use",
          context_info: { conflicts: { type: "file", id: existing, name: body.name } } });
      }
      return json(200, { upload_url: `${UPLOAD}/files/content`, upload_token: null });
    }
    if (url.host === "upload.box.com" && url.pathname === "/api/2.0/files/content" && method === "POST") {
      assert.ok(init.body instanceof FormData);
      const attributes = JSON.parse(init.body.get("attributes"));
      assert.equal(init.body.get("file").size, 0);
      if (state.folderFile(attributes.parent.id, attributes.name)) return json(409, { code: "item_name_in_use" });
      const id = state.addFile(attributes.parent.id, attributes.name);
      Object.assign(state.files.get(id), { size: 0, sha1: "da39a3ee5e6b4b0d3255bfef95601890afd80709" });
      return json(201, { total_count: 1, entries: [{ type: "file", id, file_version: { id: state.files.get(id).current } }] });
    }
    const version = /^\/api\/2\.0\/files\/(\d+)\/content$/.exec(url.pathname);
    if (url.host === "upload.box.com" && version && method === "POST") {
      state.commit(version[1], { sha1: "da39a3ee5e6b4b0d3255bfef95601890afd80709", size: init.body.get("file").size });
      return json(201, { total_count: 1, entries: [{ type: "file", id: version[1] }] });
    }
    const sessions = /^\/api\/2\.0\/files\/(\d+)\/upload_sessions$/.exec(url.pathname);
    if (url.host === "upload.box.com" && sessions && method === "POST") {
      const { file_size: fileSize } = JSON.parse(String(init.body));
      const id = `S${next()}`;
      const base = `${UPLOAD}/files/upload_sessions/${id}`;
      state.sessions.set(id, { id, fileId: sessions[1], fileSize, aborted: false });
      return json(201, { type: "upload_session", id, part_size: 8 * MIB, total_parts: Math.ceil(fileSize / (8 * MIB)),
        session_endpoints: { upload_part: base, commit: `${base}/commit`, abort: base, list_parts: `${base}/parts`, status: base,
          log_event: `${base}/log` } });
    }
    const abort = /^\/api\/2\.0\/files\/upload_sessions\/(S\d+)$/.exec(url.pathname);
    if (url.host === "upload.box.com" && abort && method === "DELETE") {
      const session = state.sessions.get(abort[1]);
      if (!session || session.aborted) return json(404, { code: "not_found" });
      session.aborted = true;
      return new Response(null, { status: 204 });
    }
    const file = /^\/2\.0\/files\/(\d+)(\/versions)?$/.exec(url.pathname);
    if (url.host === "api.box.com" && file) {
      const entry = state.files.get(file[1]);
      if (!entry) return json(404, { code: "not_found" });
      if (method === "DELETE") {
        state.files.delete(file[1]);
        for (const names of state.folders.values()) {
          for (const [name, id] of names) if (id === file[1]) names.delete(name);
        }
        return new Response(null, { status: 204 });
      }
      if (file[2]) {
        return json(200, { total_count: entry.past.length, entries: entry.past.map((version) => ({ type: "file_version", ...version })) });
      }
      return json(200, { type: "file", id: file[1], sha1: entry.sha1, size: entry.size, file_version: { type: "file_version", id: entry.current } });
    }
    return json(404, { code: "not_found" });
  };
  return state;
}

function json(status, body) {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

class FakeControl {
  constructor() {
    this.calls = [];
    this.status = "running";
    this.destinationSession = null;
    this.helloBeforeManifest = false;
  }

  sent(messageType) {
    return this.calls.filter((call) => call.messageType === messageType).map((call) => call.payload);
  }

  async clientId() {
    return "11111111-1111-4111-8111-111111111111";
  }

  async request(messageType, payload) {
    this.calls.push({ messageType, payload });
    if (messageType === "transfer.route_stream.manifest") this.helloBeforeManifest = Boolean(this.destinationSession);
    if (messageType === "transfer.prepare") return plan(payload);
    if (messageType === "transfer.status") {
      return { transfer_id: payload.transfer_id, status: this.status, error_message: null, started_at: null, completed_at: null,
        source_bytes_total: 0, delivery_bytes_total: 0, delivery_bytes_completed: 0, delivery_tasks_total: 0,
        delivery_tasks_completed: 0, destinations_total: 1, destinations_completed: 0, destination_progress: [] };
    }
    return { success: true, transfer_id: payload.transfer_id };
  }

  splitRoutesForPayload(_messageType, _basePayload, routes) {
    return [routes];
  }

  registerRecoveryLease(lease) {
    this.recoveryLease = lease;
  }

  releaseRecoveryLease() {}
  continueRecoveryLease() {}

  async serveRouteRecoverySigner(transferId, handler) {
    this.routeRecoverySigner = { transferId, handler };
    return () => {};
  }

  async serveDestinationSession(transferId, handler) {
    const session = { transferId, handler, stopped: false };
    this.destinationSession = session;
    return () => { session.stopped = true; };
  }

  async close() {}
}

/** Plans as BeamCore does: exactly `provider_part_size`, one destination, final keys from the prefix. */
function plan(payload) {
  const chunkSize = payload.provider_part_size;
  let start = 0;
  const sources = payload.sources.map((source) => {
    const chunkCount = Math.max(1, Math.ceil(source.size / chunkSize));
    const planned = { ...source, metadata: source.metadata ?? {}, global_chunk_start: start, chunk_count: chunkCount };
    start += chunkCount;
    return planned;
  });
  const prefix = payload.destinations[0].logical_prefix ?? "";
  return {
    success: true,
    transfer_id: payload.transfer_id,
    signed_url_flow: "signed_url",
    plan_fingerprint: "a".repeat(64),
    coordinate_checksum: "b".repeat(64),
    route_generation_id: payload.route_generation_id,
    plan_descriptor: {
      version: "compact-transfer-plan/v1",
      plan_nonce: createHash("sha256").update(payload.transfer_id).digest("hex").slice(0, 12),
      chunk_size: chunkSize,
      sources,
      destinations: payload.destinations.map((destination, index) => ({
        ...destination,
        metadata: destination.metadata ?? {},
        destination_index: index,
        final_object_keys: Object.fromEntries(sources.map((source) => [source.source_id, prefix || source.filename]))
      })),
      logical_chunk_count: start,
      delivery_route_count: start * payload.destinations.length,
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
