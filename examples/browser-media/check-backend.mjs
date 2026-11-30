/**
 * Checks the example backend against the vendored media contract vectors:
 * every `mint: true` token vector must come out byte for byte, and the
 * customer base keys must match `customer_keys`.
 *
 *   node examples/browser-media/check-backend.mjs
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { customerBaseKey, mintToken, signingKey } from "./backend.mjs";

const vectors = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "..",
  "packages",
  "web-sdk",
  "test",
  "vectors",
  "media",
);
const tokens = JSON.parse(readFileSync(join(vectors, "beam-media-token-v1.json"), "utf8"));
const sframe = JSON.parse(readFileSync(join(vectors, "beam-sframe-v1.json"), "utf8"));

let failures = 0;
const seeds = new Map(tokens.keys.filter((key) => key.seed).map((key) => [key.kid, Buffer.from(key.seed, "hex")]));
let minted = 0;
for (const vector of tokens.valid) {
  if (!vector.mint) continue;
  const seed = seeds.get(vector.signing_kid);
  if (!seed) continue;
  const token = mintToken(vector.claims, signingKey(seed).privateKey);
  minted += 1;
  if (token !== vector.token) {
    failures += 1;
    console.error(`token ${vector.name}: minted token differs`);
  }
}
for (const vector of sframe.customer_keys) {
  const key = customerBaseKey(Buffer.from(vector.master_secret, "hex"), vector.session_id, vector.epoch).toString(
    "hex",
  );
  if (key !== vector.base_key) {
    failures += 1;
    console.error(`customer key ${vector.session_id}/${vector.epoch}: ${key} != ${vector.base_key}`);
  }
}
console.log(`example backend: ${minted} tokens, ${sframe.customer_keys.length} customer keys, ${failures} failures`);
process.exit(failures === 0 ? 0 : 1);
