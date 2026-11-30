import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import net from "node:net";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { encode } from "@msgpack/msgpack";
import {
  ApiKeyInvalidError,
  BillingAccountNotLinkedError,
  InsufficientCreditsError,
  LifecycleRequestError,
  PermissionRequiredError
} from "@beam-network/sdk";

import { refusalText, warningText } from "../dist/refusals.js";

const cliPath = fileURLToPath(new URL("../dist/cli.js", import.meta.url));

test("beam-send rejects invalid JSON input before opening lifecycle transport", async () => {
  const result = await runCli([
    "create",
    "--api-key",
    "b1m_cli",
    "--source",
    "{nope",
    "--destination",
    '{"type":"http","url":"https://dest.example/file.bin"}',
    "--total-size",
    "1024"
  ]);

  assert.equal(result.code, 1);
  assert.match(result.stderr, /Invalid JSON for --source/);
});

test("beam-send rejects HTTP lifecycle endpoints", async () => {
  const result = await runCli([
    "status",
    "transfer_cli",
    "--api-key",
    "b1m_cli",
    "--server",
    "http://beamcore.test",
    "--json"
  ]);

  assert.equal(result.code, 1);
  assert.match(result.stderr, /must be nats:\/\/, tls:\/\//);
});

test("beam-send help states that storage credentials must not be network-restricted", async () => {
  const result = await runCli(["--help"]);

  assert.equal(result.code, 0);
  assert.match(result.stdout, /must not be restricted to specific IP\s+addresses or networks/);
});

test("beam-send help offers no chunk-size option because Beam chooses the chunk size", async () => {
  const result = await runCli(["--help"]);

  assert.equal(result.code, 0);
  assert.doesNotMatch(result.stdout, /chunk-size/);
});

test("beam-send names credit, billing, key and permission refusals with the amounts", () => {
  assert.equal(
    refusalText(new InsufficientCreditsError(402, "transfer needs an estimated 3.5 credits; the organization has 1.25", {
      credits_required: 3.5,
      credits_available: 1.25
    })),
    "insufficient_credits: needs 3.5 credits, 1.25 available"
  );
  assert.equal(
    refusalText(new InsufficientCreditsError(402, "key limit reached", {
      credits_required: 2,
      credits_available: 0,
      reason: "key_cap_exhausted"
    })),
    "insufficient_credits: needs 2 credits, 0 available (key_cap_exhausted)"
  );
  assert.equal(
    refusalText(new InsufficientCreditsError(402, "organization credit balance is exhausted", {
      credits_required: null,
      credits_available: -0.5
    })),
    "insufficient_credits: -0.5 credits available"
  );
  assert.equal(
    refusalText(new InsufficientCreditsError(402, "organization credit balance is exhausted")),
    "insufficient_credits: organization credit balance is exhausted"
  );
  assert.equal(
    refusalText(new BillingAccountNotLinkedError(402, "this API key is not linked to a billing account")),
    "billing_account_not_linked: this API key is not linked to a billing account"
  );
  assert.equal(refusalText(new ApiKeyInvalidError(401, "API key is expired")), "api_key_invalid: API key is expired");
  assert.equal(
    refusalText(new PermissionRequiredError(403, "missing permission", { permission: "transfers:create" })),
    "permission_required: the API key lacks transfers:create"
  );
  assert.equal(refusalText(new LifecycleRequestError(409, "conflict", "route_generation_mismatch")), null);
  assert.equal(refusalText(new Error("other")), null);
  assert.equal(
    warningText({ code: "credits_low", message: "Credit balance is low: 4 credits remaining." }),
    "Warning: credits_low: Credit balance is low: 4 credits remaining."
  );
});

test("beam-send exits non-zero with the credit amounts when BeamCore refuses a transfer", async () => {
  const server = await startFakeNats({
    ok: false,
    status: 402,
    error: {
      code: "insufficient_credits",
      message: "transfer needs an estimated 3.5 credits; the organization has 1.25",
      detail: { credits_required: 3.5, credits_available: 1.25 }
    }
  });
  try {
    const result = await runCli([
      "create",
      "--api-key",
      "b1m_cli_credit_test",
      "--server",
      `nats://127.0.0.1:${server.address().port}`,
      "--source",
      '{"type":"http","url":"https://source.example/file.bin"}',
      "--destination",
      '{"type":"http","url":"https://dest.example/file.bin"}',
      "--total-size",
      "1024"
    ]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /Error: insufficient_credits: needs 3\.5 credits, 1\.25 available/);
  } finally {
    server.close();
  }
});

test("beam-send prints credits_low warnings and keeps a successful exit", async () => {
  const transferId = "c61fdfd2-3c09-44c7-bbb4-048a9d0e9c7c";
  const server = await startFakeNats({
    ok: true,
    status: 200,
    payload: { transfer_id: transferId, status: "in_progress" },
    warnings: [{
      code: "credits_low",
      message: "Credit balance is low: 4 credits remaining.",
      detail: { remaining: 4, low_threshold: 5 }
    }]
  });
  try {
    const result = await runCli([
      "status",
      transferId,
      "--api-key",
      "b1m_cli_credit_test",
      "--server",
      `nats://127.0.0.1:${server.address().port}`,
      "--json"
    ]);
    assert.equal(result.code, 0);
    assert.match(result.stderr, /Warning: credits_low: Credit balance is low: 4 credits remaining\./);
    assert.equal(JSON.parse(result.stdout).transfer_id, transferId);
  } finally {
    server.close();
  }
});

function startFakeNats(lifecycleReply) {
  const server = net.createServer((socket) => {
    socket.write(`INFO ${JSON.stringify({ server_id: "fake", version: "2.10.0", proto: 1, headers: true, max_payload: 8388608 })}\r\n`);
    let buffer = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        const end = buffer.indexOf("\r\n");
        if (end < 0) return;
        const [verb, ...args] = buffer.subarray(0, end).toString().split(" ");
        if (verb === "PUB") {
          const size = Number(args[args.length - 1]);
          if (buffer.length < end + 2 + size + 2) return;
          buffer = buffer.subarray(end + 2 + size + 2);
          if (args.length !== 3) continue;
          const data = args[0].includes(".auth.")
            ? Buffer.from(JSON.stringify({ ok: true, token: unsignedTestJwt() }))
            : Buffer.from(encode({ runtime_epoch: "runtime-one", transport_epoch: "transport-one", ...lifecycleReply }));
          socket.write(Buffer.concat([Buffer.from(`MSG ${args[1]} 1 ${data.length}\r\n`), data, Buffer.from("\r\n")]));
          continue;
        }
        buffer = buffer.subarray(end + 2);
        if (verb === "PING") socket.write("PONG\r\n");
      }
    });
    socket.on("error", () => {});
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server)));
}

function unsignedTestJwt() {
  const part = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
  return `${part({ alg: "none", typ: "JWT" })}.${part({
    token_type: "beam-sdk-auth",
    client_id: "00000000-0000-4000-8000-000000000001",
    exp: Math.floor(Date.now() / 1_000) + 3_600
  })}.signature`;
}

function runCli(args) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env: { ...process.env, BEAM_API_KEY: "", BEAM_NATS_URL: "" },
      stdio: ["ignore", "pipe", "pipe"]
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (data) => {
      stdout += data;
    });
    child.stderr.on("data", (data) => {
      stderr += data;
    });
    child.on("close", (code) => {
      resolve({ code, stdout, stderr });
    });
  });
}