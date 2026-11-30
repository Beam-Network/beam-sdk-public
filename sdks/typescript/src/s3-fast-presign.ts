type Hmac = (key: string | Uint8Array, value: string) => Uint8Array;
type Sha256Hex = (value: string) => string;

const MAX_TEMPLATES = 4096;
const MAX_EXPIRES_SECONDS = 604_800;
const DAY_IN_CREDENTIAL = /%2F\d{8}%2F/;

interface PresignTemplate {
  method: string;
  prefix: string;
  canonicalUri: string;
  host: string;
  /** The URL's query pairs in order, encoded, with the signature's slot empty. */
  query: Array<[string, string]>;
  signatureIndex: number;
  signedHeaders: string[];
  /** Region and service of the credential scope, joined for the string to sign. */
  region: string;
  service: string;
  signingKey: { day: string; key: Uint8Array } | null;
}

export interface FastPresignRequest {
  /** Identifies the credentials, endpoint and addressing style. */
  clientIdentity: string;
  /** Everything of the request that stays the same between its signatures. */
  shape: string;
  secretAccessKey: string;
  method: "GET" | "PUT";
  /** Lower-case signed request headers other than host. */
  headers: Record<string, string>;
  partNumber?: number;
  expiresIn: number;
  /** The current time on the signer's corrected clock. */
  nowMs: number;
  /** The AWS presigner for this request at a given signing date. */
  aws: (signingDate: Date) => Promise<string>;
}

interface FastCrypto {
  hmac: Hmac;
  hmacHex: (key: Uint8Array, value: string) => string;
  sha256Hex: Sha256Hex;
}

const templates = new Map<string, PresignTemplate | null>();
let cryptoLoader: Promise<FastCrypto | null> | null = null;

function fastCrypto(): Promise<FastCrypto | null> {
  cryptoLoader ??= import("node:crypto").then(
    ({ createHash, createHmac }) => ({
      hmac: (key: string | Uint8Array, value: string) => new Uint8Array(createHmac("sha256", key).update(value).digest()),
      hmacHex: (key: Uint8Array, value: string) => createHmac("sha256", key).update(value).digest("hex"),
      sha256Hex: (value: string) => createHash("sha256").update(value).digest("hex"),
    }),
    () => null,
  );
  return cryptoLoader;
}

function amzDate(epochMs: number): string {
  return new Date(Math.floor(epochMs / 1000) * 1000).toISOString().replace(/[-:]|\.\d{3}/g, "");
}

function parseTemplate(url: string, method: string): PresignTemplate | null {
  const queryAt = url.indexOf("?");
  const schemeEnd = url.indexOf("://");
  if (queryAt < 0 || schemeEnd < 0) return null;
  const pathAt = url.indexOf("/", schemeEnd + 3);
  if (pathAt < 0 || pathAt > queryAt) return null;
  const query = url.slice(queryAt + 1).split("&").map((pair): [string, string] => {
    const separator = pair.indexOf("=");
    return separator < 0 ? [pair, ""] : [pair.slice(0, separator), pair.slice(separator + 1)];
  });
  const signatureIndex = query.findIndex(([name]) => name === "X-Amz-Signature");
  const value = (name: string) => query.find(([candidate]) => candidate === name)?.[1];
  const credential = decodeURIComponent(value("X-Amz-Credential") ?? "").split("/");
  const signedHeaders = decodeURIComponent(value("X-Amz-SignedHeaders") ?? "").split(";");
  if (signatureIndex < 0 || credential.length !== 5 || !signedHeaders.includes("host")
    || value("X-Amz-Content-Sha256") !== "UNSIGNED-PAYLOAD" || !DAY_IN_CREDENTIAL.test(value("X-Amz-Credential") ?? "")) return null;
  return {
    method,
    prefix: url.slice(0, queryAt),
    canonicalUri: url.slice(pathAt, queryAt),
    host: url.slice(schemeEnd + 3, pathAt),
    query,
    signatureIndex,
    signedHeaders,
    region: credential[2]!,
    service: credential[3]!,
    signingKey: null,
  };
}

function signWithTemplate(
  template: PresignTemplate,
  crypto: FastCrypto,
  secretAccessKey: string,
  request: Pick<FastPresignRequest, "headers" | "partNumber" | "expiresIn">,
  epochMs: number,
): string {
  const date = amzDate(epochMs);
  const day = date.slice(0, 8);
  const pairs = template.query.map(([name, value]): string => {
    if (name === "X-Amz-Date") return `${name}=${date}`;
    if (name === "X-Amz-Expires") return `${name}=${request.expiresIn}`;
    if (name === "X-Amz-Credential") return `${name}=${value.replace(DAY_IN_CREDENTIAL, `%2F${day}%2F`)}`;
    if (name === "partNumber") return `${name}=${request.partNumber}`;
    return `${name}=${value}`;
  });
  const canonicalQuery = pairs.filter((_, index) => index !== template.signatureIndex).join("&");
  const canonicalHeaders = template.signedHeaders
    .map((name) => `${name}:${name === "host" ? template.host : (request.headers[name] ?? "").trim()}\n`)
    .join("");
  const canonicalRequest = [template.method, template.canonicalUri, canonicalQuery, canonicalHeaders, template.signedHeaders.join(";"), "UNSIGNED-PAYLOAD"].join("\n");
  const scope = `${day}/${template.region}/${template.service}/aws4_request`;
  if (template.signingKey?.day !== day) {
    const dayKey = crypto.hmac(`AWS4${secretAccessKey}`, day);
    const regionKey = crypto.hmac(dayKey, template.region);
    const serviceKey = crypto.hmac(regionKey, template.service);
    template.signingKey = { day, key: crypto.hmac(serviceKey, "aws4_request") };
  }
  const stringToSign = `AWS4-HMAC-SHA256\n${date}\n${scope}\n${crypto.sha256Hex(canonicalRequest)}`;
  pairs[template.signatureIndex] = `X-Amz-Signature=${crypto.hmacHex(template.signingKey.key, stringToSign)}`;
  return `${template.prefix}?${pairs.join("&")}`;
}

/**
 * Presigns a request whose repeated signatures differ only in date, expiry, part number and signed
 * header values. The first URL of each request shape comes from the AWS presigner and teaches its
 * template; a template that does not reproduce that URL byte for byte is dropped, and the AWS presigner
 * keeps signing that shape.
 */
export async function fastPresign(request: FastPresignRequest): Promise<string> {
  const key = `${request.clientIdentity}\n${request.shape}`;
  const known = templates.get(key);
  const crypto = known === null ? null : await fastCrypto();
  const fastExpiry = Number.isInteger(request.expiresIn) && request.expiresIn > 0 && request.expiresIn <= MAX_EXPIRES_SECONDS;
  if (known && crypto && fastExpiry) return signWithTemplate(known, crypto, request.secretAccessKey, request, request.nowMs);

  const url = await request.aws(new Date(request.nowMs));
  if (known === undefined && fastExpiry) {
    if (templates.size >= MAX_TEMPLATES) templates.clear();
    const template = crypto ? parseTemplate(url, request.method) : null;
    templates.set(key, template && signWithTemplate(template, crypto!, request.secretAccessKey, request, request.nowMs) === url ? template : null);
  }
  return url;
}

/** Forgets every learned template. */
export function clearFastPresignTemplates(): void {
  templates.clear();
}

/** Whether a request shape signs from its template; undefined before its first signature. */
export function fastPresignTemplateState(clientIdentity: string, shape: string): "template" | "aws" | undefined {
  const known = templates.get(`${clientIdentity}\n${shape}`);
  return known === undefined ? undefined : known === null ? "aws" : "template";
}
