import assert from "node:assert/strict";
import test from "node:test";
import { GetObjectCommand, S3Client, UploadPartCommand } from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { clearFastPresignTemplates, fastPresign, fastPresignTemplateState } from "../dist/s3-fast-presign.js";

const secretAccessKey = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const credentials = { accessKeyId: "AKIDEXAMPLE", secretAccessKey };
const clients = {
  r2: new S3Client({ region: "auto", endpoint: "https://acct.r2.cloudflarestorage.com", forcePathStyle: true, credentials }),
  awsRegional: new S3Client({ region: "eu-west-1", credentials }),
  awsEast: new S3Client({ region: "us-east-1", credentials }),
  sessionToken: new S3Client({ region: "us-east-1", credentials: { ...credentials, sessionToken: "tok/en+1=" } }),
  minioPort: new S3Client({ region: "us-east-1", endpoint: "http://10.0.0.1:9000", forcePathStyle: true, credentials }),
  virtualHost: new S3Client({ region: "auto", endpoint: "https://storage.example.com", forcePathStyle: false, credentials }),
};
const keys = ["plain.bin", "dir/with space/ünï+code=(1).bin", "a~b_c-d.e/!'*.bin", "dir//double/slash.bin", "percent%2Fkey?&#.bin"];
const days = [Date.parse("2026-10-30T20:00:00Z"), Date.parse("2026-10-30T20:00:59.999Z"), Date.parse("2026-10-31T00:00:01Z")];

function getRequest(name, client, key, { range, ifMatch, versionId }, nowMs, expiresIn) {
  const command = () => new GetObjectCommand({ Bucket: "bkt", Key: key, Range: range, IfMatch: ifMatch, VersionId: versionId });
  return {
    expected: (date) => getSignedUrl(client, command(), { expiresIn, signingDate: date }),
    request: {
      clientIdentity: name,
      shape: JSON.stringify(["get", key, versionId ?? null, Boolean(range), Boolean(ifMatch)]),
      secretAccessKey,
      method: "GET",
      headers: { ...(range ? { range } : {}), ...(ifMatch ? { "if-match": ifMatch } : {}) },
      expiresIn,
      nowMs,
      aws: (signingDate) => getSignedUrl(client, command(), { expiresIn, signingDate }),
    },
  };
}

function partRequest(name, client, key, { partNumber, contentMd5 }, nowMs, expiresIn) {
  const command = () => new UploadPartCommand({ Bucket: "bkt", Key: key, UploadId: "up/load+id=", PartNumber: partNumber, ContentMD5: contentMd5 });
  return {
    expected: (date) => getSignedUrl(client, command(), { expiresIn, signingDate: date }),
    request: {
      clientIdentity: name,
      shape: JSON.stringify(["part", key, Boolean(contentMd5)]),
      secretAccessKey,
      method: "PUT",
      headers: contentMd5 ? { "content-md5": contentMd5 } : {},
      partNumber,
      expiresIn,
      nowMs,
      aws: (signingDate) => getSignedUrl(client, command(), { expiresIn, signingDate }),
    },
  };
}

test("a templated signature is byte-identical to the AWS presigner", async () => {
  clearFastPresignTemplates();
  let compared = 0;
  for (const [name, client] of Object.entries(clients)) {
    for (const key of keys) {
      for (const flags of [{}, { range: "bytes=0-99" }, { range: "bytes=0-99", ifMatch: '"etag-1"' }, { range: "bytes=0-99", versionId: "v/1+2" }]) {
        await fastPresign(getRequest(name, client, key, flags, days[0], 3600).request);
        assert.equal(fastPresignTemplateState(name, getRequest(name, client, key, flags, days[0], 3600).request.shape), "template", `${name} ${key} ${JSON.stringify(flags)}`);
        for (const nowMs of days) {
          for (const expiresIn of [60, 3600, 604800]) {
            const varied = { ...flags, ...(flags.range ? { range: `bytes=${nowMs % 997}-${nowMs % 997 + 1048575}` } : {}), ...(flags.ifMatch ? { ifMatch: `"etag-${expiresIn}"` } : {}) };
            const { expected, request } = getRequest(name, client, key, varied, nowMs, expiresIn);
            assert.equal(await fastPresign(request), await expected(new Date(nowMs)));
            compared += 1;
          }
        }
      }
      for (const flags of [{ partNumber: 1 }, { partNumber: 1, contentMd5: "abc+/==" }]) {
        await fastPresign(partRequest(name, client, key, flags, days[0], 3600).request);
        assert.equal(fastPresignTemplateState(name, partRequest(name, client, key, flags, days[0], 3600).request.shape), "template", `${name} ${key} part`);
        for (const nowMs of days) {
          for (const partNumber of [1, 7, 10000]) {
            const { expected, request } = partRequest(name, client, key, { ...flags, partNumber }, nowMs, 3600);
            assert.equal(await fastPresign(request), await expected(new Date(nowMs)));
            compared += 1;
          }
        }
      }
    }
  }
  assert.ok(compared > 1000);
});

test("a shape the template cannot reproduce keeps signing through AWS", async () => {
  clearFastPresignTemplates();
  const base = { clientIdentity: "other", secretAccessKey, method: "GET", headers: {}, expiresIn: 60, nowMs: days[0] };
  let awsCalls = 0;
  const unexpected = { ...base, shape: "unexpected-url", aws: async () => { awsCalls += 1; return "https://example.test/object?token=abc"; } };
  assert.equal(await fastPresign(unexpected), "https://example.test/object?token=abc");
  assert.equal(fastPresignTemplateState("other", "unexpected-url"), "aws");
  assert.equal(await fastPresign(unexpected), "https://example.test/object?token=abc");
  assert.equal(awsCalls, 2);

  const real = getRequest("r2", clients.r2, "plain.bin", {}, days[0], 60).request;
  const wrongSecret = { ...real, clientIdentity: "wrong-secret", secretAccessKey: "not-the-signing-secret" };
  const expected = await getSignedUrl(clients.r2, new GetObjectCommand({ Bucket: "bkt", Key: "plain.bin" }), { expiresIn: 60, signingDate: new Date(days[0]) });
  assert.equal(await fastPresign(wrongSecret), expected);
  assert.equal(fastPresignTemplateState("wrong-secret", real.shape), "aws", "a template that fails its check is dropped");
  assert.equal(await fastPresign(wrongSecret), expected);
});

test("an expiry the AWS presigner must judge is never templated", async () => {
  clearFastPresignTemplates();
  const request = getRequest("r2", clients.r2, "plain.bin", {}, days[0], 3600).request;
  await fastPresign(request);
  assert.equal(fastPresignTemplateState("r2", request.shape), "template");
  await assert.rejects(fastPresign({ ...request, expiresIn: 604801, aws: (signingDate) => getSignedUrl(clients.r2, new GetObjectCommand({ Bucket: "bkt", Key: "plain.bin" }), { expiresIn: 604801, signingDate }) }));
});
