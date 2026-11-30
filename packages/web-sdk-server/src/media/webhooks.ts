/**
 * Media webhook verification (docs/media-delivery.md 9.6): Standard Webhooks, symmetric v1.
 *
 * Verify the raw body bytes exactly as received; a framework that parsed and re-serialised
 * the JSON breaks the signature (Express: `express.raw({ type: "application/json" })`).
 */

import type { z } from "zod";

import { utf8 } from "../contracts/encoding.js";
import { WebhookError, verifyWebhook } from "../contracts/signed.js";
import { webhookBodySchema, type webhookEventDataSchemas } from "../contracts/wire.js";
import { MediaWebhookError } from "./errors.js";

type DataSchemas = typeof webhookEventDataSchemas;

/** A verified webhook body; `data` is typed by `type`. */
export type MediaWebhookEvent = {
  [Type in keyof DataSchemas]: {
    id: string;
    type: Type;
    created_at: string;
    project_id: string;
    data: z.infer<DataSchemas[Type]>;
  };
}[keyof DataSchemas];

export type WebhookHeaders = Headers | Record<string, string | string[] | undefined>;

export interface VerifyMediaWebhookOptions {
  /** The endpoint secret (`whsec_…`), or several during a rotation. */
  secret: string | readonly string[];
  headers: WebhookHeaders;
  /** The raw body. */
  body: string | Uint8Array;
  /** Unix seconds (default: now). */
  now?: number;
}

function header(headers: WebhookHeaders, name: string): string | null {
  if (typeof (headers as Headers).get === "function") return (headers as Headers).get(name);
  const record = headers as Record<string, string | string[] | undefined>;
  const value =
    record[name] ??
    record[name.toLowerCase()] ??
    Object.entries(record).find(([key]) => key.toLowerCase() === name)?.[1];
  if (Array.isArray(value)) return value.join(" ");
  return value ?? null;
}

/**
 * Verifies one delivery and returns its typed event. Throws `MediaWebhookError`: `headers`
 * (a header is missing), `timestamp` (more than 300 s from now), `signature`, `secret` (a
 * malformed secret) or `body` (not a webhook body of spec 9.6). Deduplicate by `id`.
 */
export async function verifyMediaWebhook(options: VerifyMediaWebhookOptions): Promise<MediaWebhookEvent> {
  const id = header(options.headers, "webhook-id");
  const timestamp = header(options.headers, "webhook-timestamp");
  const signature = header(options.headers, "webhook-signature");
  if (!id || !timestamp || !signature)
    throw new MediaWebhookError("headers", "webhook-id, webhook-timestamp and webhook-signature are required");
  const body = typeof options.body === "string" ? utf8(options.body) : options.body;
  const now = options.now ?? Math.floor(Date.now() / 1000);
  const secrets = typeof options.secret === "string" ? [options.secret] : options.secret;
  if (secrets.length === 0) throw new MediaWebhookError("secret", "no secret configured");
  let failure: MediaWebhookError | null = null;
  let verified = false;
  for (const secret of secrets) {
    try {
      await verifyWebhook(secret, id, timestamp, signature, body, now);
      verified = true;
      break;
    } catch (error) {
      if (!(error instanceof WebhookError)) throw error;
      // A timestamp failure is the same for every secret; a signature failure may match the next.
      if (error.code === "timestamp") throw new MediaWebhookError("timestamp");
      failure = new MediaWebhookError(error.code);
    }
  }
  if (!verified) throw failure ?? new MediaWebhookError("signature");
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
  } catch {
    throw new MediaWebhookError("body", "not UTF-8 JSON");
  }
  const parsed = webhookBodySchema.safeParse(value);
  if (!parsed.success) {
    throw new MediaWebhookError(
      "body",
      parsed.error.issues.map((issue) => `${issue.path.join(".")}: ${issue.message}`).join("; "),
    );
  }
  if (parsed.data.id !== id) throw new MediaWebhookError("body", "the body id is not the webhook-id header");
  return parsed.data as MediaWebhookEvent;
}

/** Verifies a WHATWG `Request` (Next route handlers, Hono, Bun, Deno, Workers). */
export async function verifyMediaWebhookRequest(
  request: Request,
  secret: string | readonly string[],
  now?: number,
): Promise<MediaWebhookEvent> {
  const body = new Uint8Array(await request.arrayBuffer());
  return verifyMediaWebhook({ secret, headers: request.headers, body, now });
}

/**
 * A `Request → Response` handler: verifies, calls `onEvent`, answers 204 (2xx acknowledges a
 * delivery), 400 on a refused delivery and 500 when `onEvent` throws (Core retries).
 */
export function createMediaWebhookHandler(options: {
  secret: string | readonly string[];
  onEvent: (event: MediaWebhookEvent) => void | Promise<void>;
}): (request: Request) => Promise<Response> {
  return async (request) => {
    let event: MediaWebhookEvent;
    try {
      event = await verifyMediaWebhookRequest(request, options.secret);
    } catch (error) {
      if (error instanceof MediaWebhookError) return Response.json({ error: `webhook_${error.code}` }, { status: 400 });
      throw error;
    }
    try {
      await options.onEvent(event);
    } catch {
      return Response.json({ error: "handler_failed" }, { status: 500 });
    }
    return new Response(null, { status: 204 });
  };
}
