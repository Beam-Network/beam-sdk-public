#!/usr/bin/env node
// Generates src/rooms/agent-api/{schemas,operations,fields}.ts from the Beam Agent API contract
// (specs/agent-api/openapi.json):
//
//   npm run generate:agent-api            write the files
//   npm run generate:agent-api -- --check fail when the files are not what the contract gives
//
// schemas.ts has one interface per schema of the contract, with its JSON field names, types and
// required fields; operations.ts has one entry per operation (method, path, stability,
// capability, idempotency, query parameters, body and answer); fields.ts the answer fields the
// client normalizes (an array sent as `null`). The client is written against
// both, and test/agent-api.conformance.test.mjs keeps all three in step.

import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const PACKAGE = join(dirname(fileURLToPath(import.meta.url)), "..");
export const SPEC_PATH = join(PACKAGE, "..", "..", "specs", "agent-api", "openapi.json");
export const OUTPUT_DIR = join(PACKAGE, "src", "rooms", "agent-api");

const HEADER = [
  "// Generated from specs/agent-api/openapi.json by scripts/agent-api-codegen.mjs. Do not edit:",
  "// run `npm run generate:agent-api` after the contract changes.",
  ""
];
const METHODS = ["get", "post", "put", "patch", "delete"];
/**
 * Answer fields the contract requires that an agent of the same local API may still leave out:
 * they came with a later lot, so an older agent's answer lacks them. Their types make them
 * optional; a missing one means "not said", never `false`.
 */
export const READ_OPTIONAL_FIELDS = {
  content_verified: "agents before the Room platform's keeper (RP5b) do not send it"
};

/** Success statuses: 2xx, and 101 for an operation whose connection becomes a byte stream. */
const isSuccess = (code) => code.startsWith("2") || code === "101";
const IDENTIFIER = /^[A-Za-z_$][\w$]*$/;
/** The keywords that constrain a schema's type; a schema with none of them takes any JSON value. */
const TYPE_KEYWORDS = ["$ref", "oneOf", "const", "enum", "type"];

function refName(ref) {
  const prefix = "#/components/schemas/";
  if (!ref.startsWith(prefix)) throw new Error(`unsupported $ref ${ref}`);
  return ref.slice(prefix.length);
}

/** The TypeScript type of a JSON Schema; `prefix` qualifies schema names (`AgentApi.`). */
export function typeOf(schema, prefix = "") {
  // No type keyword (`{}`, or only a description): any JSON value.
  if (!schema || !TYPE_KEYWORDS.some((keyword) => keyword in schema)) return "unknown";
  if (schema.$ref) return prefix + refName(schema.$ref);
  if (schema.oneOf) return schema.oneOf.map((option) => typeOf(option, prefix)).join(" | ");
  if ("const" in schema) return JSON.stringify(schema.const);
  if (schema.enum) return schema.enum.map((value) => JSON.stringify(value)).join(" | ");
  switch (schema.type) {
    case "string":
      return "string";
    case "integer":
    case "number":
      return "number";
    case "boolean":
      return "boolean";
    case "array": {
      const item = typeOf(schema.items, prefix);
      return /[ |]/.test(item) ? `Array<${item}>` : `${item}[]`;
    }
    case "object": {
      if (schema.properties) throw new Error("inline object schemas are not supported; name them in components");
      const values = schema.additionalProperties;
      return `Record<string, ${values && typeof values === "object" ? typeOf(values, prefix) : "unknown"}>`;
    }
    default:
      throw new Error(`unsupported schema ${JSON.stringify(schema).slice(0, 120)}`);
  }
}

/** A field's description, with why it is optional when the contract requires it. */
function readOptionalNote(text, field, required = []) {
  if (!(field in READ_OPTIONAL_FIELDS) || !required.includes(field)) return text;
  const note = `Optional when read: ${READ_OPTIONAL_FIELDS[field]}; absent means not said.`;
  return text ? `${text}\n\n${note}` : note;
}

function comment(text, indent = "") {
  if (!text) return [];
  const lines = text.replaceAll("*/", "*\\/").split("\n");
  if (lines.length === 1) return [`${indent}/** ${lines[0]} */`];
  return [`${indent}/**`, ...lines.map((line) => (line ? `${indent} * ${line}` : `${indent} *`)), `${indent} */`];
}

function propertyName(name) {
  return IDENTIFIER.test(name) ? name : JSON.stringify(name);
}

/** The schema names a value may be: `Name`, or `A|B` for a oneOf of references; `null` for none. */
function schemaNames(schema) {
  if (schema?.$ref) return refName(schema.$ref);
  if (schema?.oneOf?.every((option) => option.$ref)) return schema.oneOf.map((option) => refName(option.$ref)).join("|");
  return null;
}

/**
 * The fields of each schema that a decoded answer normalizes: an array the agent may send as
 * `null` (read as `[]`), and nested schemas to walk. Codes: `[]` an array, `[]Name` an array of
 * schema `Name`, `Name` one schema `Name`, `A|B` one of the schemas `A` and `B`.
 */
function normalization(schemas) {
  const table = {};
  for (const [name, schema] of Object.entries(schemas)) {
    const fields = {};
    for (const [property, value] of Object.entries(schema.properties ?? {})) {
      if (value.type === "array") fields[property] = `[]${schemaNames(value.items) ?? ""}`;
      else if (schemaNames(value)) fields[property] = schemaNames(value);
    }
    if (Object.keys(fields).length) table[name] = fields;
  }
  return table;
}

function schemasFile(spec) {
  const schemas = spec.components.schemas;
  const out = [
    ...HEADER,
    "/*",
    ` * The schemas of the Beam Agent API ${spec.info.version} (local API ${spec.info["x-beam-local-api-version"]}): every`,
    " * request body, answer and stream line, with the contract's JSON field names. Answers may carry",
    " * fields added after this contract; requests are strict (the agent refuses an unknown field).",
    " */",
    ""
  ];
  for (const name of Object.keys(schemas).sort()) {
    const schema = schemas[name];
    out.push(...comment(schema.description));
    if (!schema.properties) {
      out.push(`export type ${name} = ${typeOf(schema)};`, "");
      continue;
    }
    const required = new Set((schema.required ?? []).filter((field) => !(field in READ_OPTIONAL_FIELDS)));
    const property = (field, indent, optional = !required.has(field)) => [
      ...comment(readOptionalNote(schema.properties[field].description, field, schema.required), indent),
      `${indent}${propertyName(field)}${optional ? "?" : ""}: ${typeOf(schema.properties[field])};`
    ];
    if (!schema.oneOf) {
      out.push(`export interface ${name} {`);
      for (const field of Object.keys(schema.properties)) out.push(...property(field, "  "));
      out.push("}", "");
      continue;
    }
    // A oneOf next to properties names the fields that exclude each other ("exactly one of"):
    // the common fields, and one branch per option with its fields required and the others'
    // fields absent (`?: never`).
    const branches = schema.oneOf.map((option) => {
      if (Object.keys(option).some((key) => key !== "required")) throw new Error(`${name}: a oneOf option other than required fields`);
      return option.required;
    });
    const exclusive = new Set(branches.flat());
    out.push(`export type ${name} = {`);
    for (const field of Object.keys(schema.properties)) if (!exclusive.has(field)) out.push(...property(field, "  "));
    out.push("} & (");
    for (const fields of branches) {
      out.push("  | {");
      for (const field of fields) out.push(...property(field, "      ", false));
      for (const field of exclusive) if (!fields.includes(field)) out.push(`      ${propertyName(field)}?: never;`);
      out.push("    }");
    }
    out.push(");", "");
  }
  return out.join("\n");
}

function fieldsFile(spec) {
  return [
    ...HEADER,
    "/**",
    " * The fields of each schema an answer normalizes (internal): `[]` an array the agent may send as",
    " * `null`, read as `[]`; `[]Name` an array of schema `Name`; `Name` a nested schema `Name`.",
    " */",
    `export const SCHEMA_FIELDS: Readonly<Record<string, Readonly<Record<string, string>>>> = ${JSON.stringify(normalization(spec.components.schemas), null, 2)};`,
    ""
  ].join("\n");
}

function parameter(spec, value) {
  if (!value.$ref) return value;
  const prefix = "#/components/parameters/";
  if (!value.$ref.startsWith(prefix)) throw new Error(`unsupported parameter ${value.$ref}`);
  return spec.components.parameters[value.$ref.slice(prefix.length)];
}

function schemaOfContent(content) {
  const [type, media] = Object.entries(content ?? {})[0] ?? [];
  if (!type) return { type: null, schema: null };
  return { type, schema: media.schema ?? null };
}

/**
 * The field of a one-field envelope (`{"rooms": [...]}`, `{"status": {...}}`) the client returns
 * instead of the envelope, as `[name, schema]`; `null` for an answer returned as it is (an
 * acknowledgement such as `{"removed": true}`, a stream line).
 */
function envelopeField(spec, schema, stream) {
  if (stream || !schema?.$ref) return null;
  const named = spec.components.schemas[refName(schema.$ref)];
  const properties = Object.entries(named?.properties ?? {});
  if (properties.length !== 1) return null;
  const [field, value] = properties[0];
  if (!(named.required ?? []).includes(field)) return null;
  return value.$ref || value.oneOf || value.type === "array" ? [field, value] : null;
}

/** One operation of the contract, as the client reads it. */
export function describeOperations(spec) {
  const operations = {};
  for (const [path, item] of Object.entries(spec.paths)) {
    for (const method of METHODS) {
      const operation = item[method];
      if (!operation) continue;
      const parameters = [...(item.parameters ?? []), ...(operation.parameters ?? [])].map((value) => parameter(spec, value));
      const success = Object.entries(operation.responses).filter(([code]) => isSuccess(code));
      const [, answer] = success[0];
      const { type, schema } = schemaOfContent(answer.content);
      const stream = type === "application/x-ndjson";
      // An answer that is JSON by default and NDJSON when asked (`stream`): the stream's line.
      const lines = stream ? null : answer.content?.["application/x-ndjson"]?.schema ?? null;
      const envelope = envelopeField(spec, schema, stream);
      let response = schema ? typeOf(envelope ? envelope[1] : schema) : null;
      if (type === "application/octet-stream") response = "binary";
      const body = operation.requestBody ? schemaOfContent(operation.requestBody.content).schema : null;
      operations[operation.operationId] = {
        method: method.toUpperCase(),
        path,
        stability: operation["x-beam-stability"],
        capability: operation["x-beam-capability"] ?? null,
        idempotent: parameters.some((value) => value.in === "header" && value.name === "Idempotency-Key"),
        stream,
        upgrade: success.some(([code]) => code === "101"),
        media: type,
        query: parameters.filter((value) => value.in === "query").map((value) => value.name),
        headers: parameters.filter((value) => value.in === "header").map((value) => value.name),
        body: body ? typeOf(body) : null,
        bodyRequired: Boolean(operation.requestBody?.required),
        response,
        responseSchema: schemaNames(schema),
        unwrap: envelope ? envelope[0] : null,
        streamLine: lines ? typeOf(lines) : null,
        status: success.map(([code]) => Number(code))
      };
    }
  }
  return operations;
}

/** The answer type of an operation, with schema names qualified for operations.ts. */
function responseType(spec, id) {
  for (const item of Object.values(spec.paths)) {
    for (const method of METHODS) {
      const operation = item[method];
      if (operation?.operationId !== id) continue;
      const [, answer] = Object.entries(operation.responses).find(([code]) => isSuccess(code));
      const { type, schema } = schemaOfContent(answer.content);
      const envelope = envelopeField(spec, schema, type === "application/x-ndjson");
      return typeOf(envelope ? envelope[1] : schema, "AgentApi.");
    }
  }
  throw new Error(`no operation ${id}`);
}

/** The NDJSON line type of an operation that streams when asked, qualified for operations.ts. */
function streamLineType(spec, id) {
  for (const item of Object.values(spec.paths)) {
    for (const method of METHODS) {
      const operation = item[method];
      if (operation?.operationId !== id) continue;
      const [, answer] = Object.entries(operation.responses).find(([code]) => isSuccess(code));
      return typeOf(answer.content["application/x-ndjson"].schema, "AgentApi.");
    }
  }
  throw new Error(`no operation ${id}`);
}

function operationsFile(spec) {
  const operations = describeOperations(spec);
  const ids = Object.keys(operations).sort();
  const out = [
    ...HEADER,
    'import type * as AgentApi from "./schemas.js";',
    "",
    `/** The contract's version (\`info.version\`). */`,
    `export const AGENT_API_CONTRACT_VERSION = ${JSON.stringify(spec.info.version)};`,
    `/** The local API version the contract describes, sent as both \`Beam-Local-API-Min\` and \`Beam-Local-API-Max\`. */`,
    `export const AGENT_API_VERSION = ${spec.info["x-beam-local-api-version"]};`,
    "",
    "export interface AgentApiOperation {",
    '  readonly method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";',
    "  /** The path template, with `{name}` for each path parameter. */",
    "  readonly path: string;",
    "  /** `stable` keeps working for as long as the agent serves this local API; `experimental` may change in any release. */",
    '  readonly stability: "stable" | "experimental";',
    "  /** The capability `GET /v1/status` lists when the agent can serve the operation; `null` for the status itself. */",
    "  readonly capability: string | null;",
    "  /** The operation takes an `Idempotency-Key`. */",
    "  readonly idempotent: boolean;",
    "  /** The answer is an NDJSON stream of `response` lines. */",
    "  readonly stream: boolean;",
    "  /** The success answer is `101 Switching Protocols`: the connection becomes the operation's byte stream. */",
    "  readonly upgrade: boolean;",
    "  /** The media type of the success answer (sent as `Accept`), or `null` for an answer without a body. */",
    "  readonly media: string | null;",
    "  /** The query parameters the contract documents. */",
    "  readonly query: readonly string[];",
    "  /** The request headers the contract documents. */",
    "  readonly headers: readonly string[];",
    "  /** The request body's schema, or `null` when the operation takes none. */",
    "  readonly body: string | null;",
    "  /** The body must be sent (`{}` when no field applies). */",
    "  readonly bodyRequired: boolean;",
    "  /** The answer's type: a schema name, `binary` for raw bytes, or `null`. With `unwrap`, the type of that field. */",
    "  readonly response: string | null;",
    "  /** The answer's schema as the agent sends it. */",
    "  readonly responseSchema: string | null;",
    "  /** The one field of an answer envelope the client returns instead of the envelope. */",
    "  readonly unwrap: string | null;",
    "  /** The line of the NDJSON stream the operation answers instead of `response` when asked for one (`stream`). */",
    "  readonly streamLine: string | null;",
    "  /** The success statuses. */",
    "  readonly status: readonly number[];",
    "}",
    "",
    "/** Every operation of the contract, by `operationId`. */",
    "export const AGENT_API_OPERATIONS = {"
  ];
  for (const id of ids) out.push(`  ${id}: ${JSON.stringify(operations[id])},`);
  out.push(
    "} as const satisfies Record<string, AgentApiOperation>;",
    "",
    "export type AgentApiOperationId = keyof typeof AGENT_API_OPERATIONS;",
    "",
    "/**",
    " * What each operation answers, as the client returns it: the answer's schema, the field of a",
    " * one-field envelope, a stream's line, or `unknown` for raw bytes.",
    " */",
    "export interface AgentApiResponses {"
  );
  for (const id of ids) {
    const operation = operations[id];
    out.push(`  ${id}: ${operation.response === null || operation.response === "binary" ? "unknown" : responseType(spec, id)};`);
  }
  out.push(
    "}",
    "",
    "/** The line of each operation that answers an NDJSON stream when asked for one (`stream`). */",
    "export interface AgentApiStreamLines {"
  );
  for (const id of ids) {
    if (operations[id].streamLine) out.push(`  ${id}: ${streamLineType(spec, id)};`);
  }
  out.push("}", "");
  return out.join("\n");
}

/** The generated files, by name. */
export function generate(spec) {
  return { "schemas.ts": schemasFile(spec), "operations.ts": operationsFile(spec), "fields.ts": fieldsFile(spec) };
}

function pascal(name) {
  return name.replace(/(^|[_-])([a-z0-9])/g, (_, __, letter) => letter.toUpperCase());
}

/**
 * Names the contract's inline object schemas in `components.schemas`, so that every object has a
 * type: a property's object is `<Schema><Property>`, an array property's item
 * `<Schema><Property>Item`, a success answer's object `<OperationId>Response`. The contract
 * itself is not changed on disk; the Python codegen names them the same way.
 */
export function nameInlineSchemas(spec) {
  const schemas = spec.components.schemas;
  const hoist = (schema, name) => {
    if (schema?.type !== "object" || !schema.properties) return schema;
    if (name in schemas) throw new Error(`the inline schema ${name} collides with a named schema`);
    schemas[name] = schema;
    return { $ref: `#/components/schemas/${name}` };
  };
  for (const name of Object.keys(schemas)) {
    for (const [field, value] of Object.entries(schemas[name].properties ?? {})) {
      const property = `${name}${pascal(field)}`;
      if (value.type === "array") value.items = hoist(value.items, `${property}Item`);
      else schemas[name].properties[field] = hoist(value, property);
    }
  }
  for (const item of Object.values(spec.paths)) {
    for (const method of METHODS) {
      const operation = item[method];
      if (!operation) continue;
      for (const [code, answer] of Object.entries(operation.responses)) {
        if (!isSuccess(code)) continue;
        for (const media of Object.values(answer.content ?? {})) {
          media.schema = hoist(media.schema, `${pascal(operation.operationId)}Response`);
        }
      }
    }
  }
  return spec;
}

/** The contract, with its inline object schemas named (`nameInlineSchemas`). */
export function readSpec() {
  return nameInlineSchemas(JSON.parse(readFileSync(SPEC_PATH, "utf8")));
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const check = process.argv.includes("--check");
  const files = generate(readSpec());
  let stale = 0;
  for (const [name, text] of Object.entries(files)) {
    const target = join(OUTPUT_DIR, name);
    let current = null;
    try {
      current = readFileSync(target, "utf8");
    } catch {
      // A missing file is stale.
    }
    if (current === text) continue;
    if (check) {
      console.error(`${target} is not what the contract gives: run npm run generate:agent-api`);
      stale += 1;
    } else {
      writeFileSync(target, text);
      console.log(`wrote ${target}`);
    }
  }
  if (stale) process.exit(1);
}
