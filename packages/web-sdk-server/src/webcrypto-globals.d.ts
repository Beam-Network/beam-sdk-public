// The vendored media contracts (src/contracts, copied byte for byte and never edited) name the
// WebCrypto types as globals, as the DOM library declares them. This package compiles without
// the DOM library, so the same types are taken from Node's WebCrypto here.
import type { webcrypto } from "node:crypto";

declare global {
  type CryptoKey = webcrypto.CryptoKey;
  type SubtleCrypto = webcrypto.SubtleCrypto;
  type Crypto = webcrypto.Crypto;
}

export {};
