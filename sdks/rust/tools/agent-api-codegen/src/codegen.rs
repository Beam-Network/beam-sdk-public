//! The Agent API code generator of the Rust SDK.
//!
//! It reads the contract, `specs/agent-api/openapi.json` (the Beam Agent API, OpenAPI 3.1), and
//! writes, under `sdks/rust`:
//!
//! - `src/agent_api/generated/models.rs`: one type per schema, with the contract's JSON field
//!   names, types and required fields. A request schema that refuses unknown fields refuses them
//!   here too; an answer keeps the fields added after this contract in `extra`. An array the
//!   agent sends as null reads as an empty one.
//! - `src/agent_api/generated/operations.rs`: one entry per operation (method, path, stability,
//!   capability, idempotency, parameters, body and answer).
//! - `src/agent_api/generated/client.rs`: the client method of every operation whose arguments
//!   the contract alone describes. `src/agent_api/client.rs` writes the others by hand
//!   ([`HANDWRITTEN`]): they take typed arguments the contract leaves to the client (times,
//!   lists, waits, streams and upgrades).
//! - `tests/agent_api/generated_schemas.rs`: every schema by name, for the conformance test.
//!
//! The file has no dependencies: the SDK's tests include it to check that the committed files
//! are what the contract gives.

use std::collections::{BTreeMap, BTreeSet};

/// The contract, relative to `sdks/rust`.
pub const SPEC_PATH: &str = "../../specs/agent-api/openapi.json";

const METHODS: [&str; 5] = ["get", "post", "put", "patch", "delete"];
const SCHEMA_PREFIX: &str = "#/components/schemas/";
const NDJSON: &str = "application/x-ndjson";
const HEADER: &str =
    "// Generated from specs/agent-api/openapi.json by tools/agent-api-codegen. Do not edit:\n\
// run `cargo run -p beam-agent-api-codegen` in sdks/rust after the contract changes.\n";
/// The keywords that constrain a schema's type; a schema with none of them takes any JSON value.
const TYPE_KEYWORDS: [&str; 5] = ["$ref", "oneOf", "const", "enum", "type"];
/// Answer fields the contract requires that an agent of the same local API may still leave out:
/// they came with a later lot, so an older agent's answer lacks them. Their types make them
/// optional (None when absent: "not said", never false).
const READ_OPTIONAL_FIELDS: [(&str, &str); 1] = [(
    "content_verified",
    "agents before the Room platform's keeper (RP5b) do not send it",
)];
/// The operations whose client methods `src/agent_api/client.rs` writes by hand.
pub const HANDWRITTEN: [&str; 23] = [
    "acceptHostedWebhook",
    "acceptRoomStream",
    "acquireStateLease",
    "appMemberCallMethod",
    "appMemberIncomingRequests",
    "callMethod",
    "connectRoomPort",
    "deleteStateKey",
    "execRoomDatabase",
    "getChannelHistory",
    "getStatus",
    "incomingRequests",
    "listWhisperHistory",
    "listenMessages",
    "listenWhispers",
    "openRoomStream",
    "queryRoomDatabase",
    "readEventInbox",
    "readInboxObject",
    "setStateKey",
    "streamEvents",
    "whisper",
    "writeStateOps",
];
/// The operations whose body the caller may leave out: an empty object is sent.
const OPTIONAL_BODY: [&str; 11] = [
    "acceptHostedMember",
    "appMemberCancelCall",
    "assignRole",
    "cancelCall",
    "catchUpObjects",
    "closeChannel",
    "createInvitation",
    "deleteRole",
    "revokeGrant",
    "revokeRole",
    "startBackfill",
];
const KEYWORDS: [&str; 52] = [
    "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "Self", "static", "struct", "super", "trait", "true", "try", "type",
    "typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];

/// One generated file: its path relative to `sdks/rust`, and its text.
pub struct GeneratedFile {
    pub path: &'static str,
    pub text: String,
}

/// The generated files, from the contract's text.
pub fn generate(spec_text: &str) -> Result<Vec<GeneratedFile>, String> {
    let spec = read_spec(spec_text)?;
    let mut generator = Generator::new(&spec)?;
    // The operations name the unions of their answers: the models file comes after them.
    let operations = generator.operations_file()?;
    let client = generator.client_file()?;
    let models = generator.models_file()?;
    let schemas = generator.schemas_file();
    Ok(vec![
        GeneratedFile {
            path: "src/agent_api/generated/models.rs",
            text: models,
        },
        GeneratedFile {
            path: "src/agent_api/generated/operations.rs",
            text: operations,
        },
        GeneratedFile {
            path: "src/agent_api/generated/client.rs",
            text: client,
        },
        GeneratedFile {
            path: "tests/agent_api/generated_schemas.rs",
            text: schemas,
        },
    ])
}

/// The schemas only request bodies use: their types are strict (a schema that refuses unknown
/// fields refuses them) and every field the schema requires is required.
pub fn request_only(spec_text: &str) -> Result<BTreeSet<String>, String> {
    let spec = read_spec(spec_text)?;
    Ok(Generator::new(&spec)?.strict)
}

/// The contract with its inline object schemas named ([`name_inline_schemas`]), as JSON text.
pub fn hoisted_spec(spec_text: &str) -> Result<String, String> {
    Ok(read_spec(spec_text)?.to_text())
}

/// The contract, with its inline object schemas named.
pub fn read_spec(spec_text: &str) -> Result<json::Json, String> {
    let mut spec = json::parse(spec_text)?;
    name_inline_schemas(&mut spec)?;
    Ok(spec)
}

/// The method name of an operation: its `operationId` in snake case.
pub fn snake(operation_id: &str) -> String {
    let mut out = String::new();
    for (index, character) in operation_id.chars().enumerate() {
        if index > 0 && character.is_ascii_uppercase() {
            out.push('_');
        }
        out.push(character.to_ascii_lowercase());
    }
    out
}

/// `name` in Pascal case: each `_` or `-` followed by a lowercase letter or digit goes, and that
/// character is upper-cased, as is a first lowercase letter.
pub fn pascal(name: &str) -> String {
    let characters: Vec<char> = name.chars().collect();
    let mut out = String::new();
    let mut index = 0;
    let lower = |character: char| character.is_ascii_lowercase() || character.is_ascii_digit();
    while index < characters.len() {
        let character = characters[index];
        if index == 0 && lower(character) {
            out.push(character.to_ascii_uppercase());
            index += 1;
        } else if (character == '_' || character == '-')
            && index + 1 < characters.len()
            && lower(characters[index + 1])
        {
            out.push(characters[index + 1].to_ascii_uppercase());
            index += 2;
        } else {
            out.push(character);
            index += 1;
        }
    }
    out
}

/// A success status: 2xx, and 101 for an operation whose connection becomes a byte stream.
fn is_success(code: &str) -> bool {
    code.starts_with('2') || code == "101"
}

fn ref_name(reference: &str) -> Result<String, String> {
    reference
        .strip_prefix(SCHEMA_PREFIX)
        .map(str::to_string)
        .ok_or_else(|| format!("unsupported $ref {reference}"))
}

fn schemas(spec: &json::Json) -> &[(String, json::Json)] {
    spec.get("components")
        .and_then(|components| components.get("schemas"))
        .map_or(&[], json::Json::entries)
}

fn schema_named<'a>(spec: &'a json::Json, name: &str) -> Result<&'a json::Json, String> {
    spec.get("components")
        .and_then(|components| components.get("schemas"))
        .and_then(|schemas| schemas.get(name))
        .ok_or_else(|| format!("no schema {name}"))
}

/// A parameter, response or header, its `$ref` followed.
fn resolve<'a>(spec: &'a json::Json, value: &'a json::Json) -> Result<&'a json::Json, String> {
    let Some(reference) = value.get("$ref").and_then(json::Json::as_str) else {
        return Ok(value);
    };
    let parts: Vec<&str> = reference.split('/').collect();
    if parts.len() != 4 || parts[0] != "#" || parts[1] != "components" {
        return Err(format!("unsupported $ref {reference}"));
    }
    spec.get("components")
        .and_then(|components| components.get(parts[2]))
        .and_then(|kind| kind.get(parts[3]))
        .ok_or_else(|| format!("unresolved $ref {reference}"))
}

/// Names the contract's inline object schemas in `components.schemas`.
///
/// A property's object is `<Schema><Property>`, an array property's item
/// `<Schema><Property>Item`, a success answer's object `<OperationId>Response`: the names the
/// TypeScript and Python generators give them.
pub fn name_inline_schemas(spec: &mut json::Json) -> Result<(), String> {
    let names: Vec<String> = schemas(spec).iter().map(|(name, _)| name.clone()).collect();
    let mut taken: BTreeSet<String> = names.iter().cloned().collect();
    let mut hoisted: Vec<(String, json::Json)> = Vec::new();
    {
        let schemas = spec
            .get_mut("components")
            .and_then(|components| components.get_mut("schemas"))
            .ok_or("the contract has no components.schemas")?;
        for name in &names {
            let Some(schema) = schemas.get_mut(name) else {
                continue;
            };
            let Some(json::Json::Object(properties)) = schema.get_mut("properties") else {
                continue;
            };
            for (field, value) in properties.iter_mut() {
                let property = format!("{name}{}", pascal(field));
                if value.get("type").and_then(json::Json::as_str) == Some("array") {
                    if let Some(items) = value.get_mut("items") {
                        hoist(items, &format!("{property}Item"), &mut taken, &mut hoisted)?;
                    }
                } else {
                    hoist(value, &property, &mut taken, &mut hoisted)?;
                }
            }
        }
    }
    if let Some(json::Json::Object(paths)) = spec.get_mut("paths") {
        for (_, item) in paths.iter_mut() {
            for method in METHODS {
                let Some(operation) = item.get_mut(method) else {
                    continue;
                };
                let operation_id = operation
                    .get("operationId")
                    .and_then(json::Json::as_str)
                    .ok_or("an operation without operationId")?
                    .to_string();
                let Some(json::Json::Object(responses)) = operation.get_mut("responses") else {
                    continue;
                };
                for (code, answer) in responses.iter_mut() {
                    if !is_success(code) {
                        continue;
                    }
                    let Some(json::Json::Object(content)) = answer.get_mut("content") else {
                        continue;
                    };
                    for (_, media) in content.iter_mut() {
                        if let Some(schema) = media.get_mut("schema") {
                            let name = format!("{}Response", pascal(&operation_id));
                            hoist(schema, &name, &mut taken, &mut hoisted)?;
                        }
                    }
                }
            }
        }
    }
    let schemas = spec
        .get_mut("components")
        .and_then(|components| components.get_mut("schemas"))
        .ok_or("the contract has no components.schemas")?;
    if let json::Json::Object(entries) = schemas {
        entries.extend(hoisted);
    }
    Ok(())
}

fn hoist(
    slot: &mut json::Json,
    name: &str,
    taken: &mut BTreeSet<String>,
    hoisted: &mut Vec<(String, json::Json)>,
) -> Result<(), String> {
    if slot.get("type").and_then(json::Json::as_str) != Some("object") || !has_properties(slot) {
        return Ok(());
    }
    if !taken.insert(name.to_string()) {
        return Err(format!(
            "the inline schema {name} collides with a named schema"
        ));
    }
    let reference = json::Json::Object(vec![(
        "$ref".to_string(),
        json::Json::String(format!("{SCHEMA_PREFIX}{name}")),
    )]);
    let schema = std::mem::replace(slot, reference);
    hoisted.push((name.to_string(), schema));
    Ok(())
}

fn has_properties(schema: &json::Json) -> bool {
    schema
        .get("properties")
        .is_some_and(|properties| !properties.entries().is_empty())
}

/// The schema names `value` reaches, through references.
fn references(
    spec: &json::Json,
    value: &json::Json,
    found: &mut BTreeSet<String>,
) -> Result<(), String> {
    match value {
        json::Json::Object(entries) => {
            if let Some(reference) = value.get("$ref").and_then(json::Json::as_str) {
                if reference.starts_with(SCHEMA_PREFIX) {
                    let name = ref_name(reference)?;
                    if found.insert(name.clone()) {
                        references(spec, schema_named(spec, &name)?, found)?;
                    }
                } else {
                    references(spec, resolve(spec, value)?, found)?;
                }
            }
            for (_, item) in entries {
                references(spec, item, found)?;
            }
        }
        json::Json::Array(items) => {
            for item in items {
                references(spec, item, found)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// One operation of the contract, as the generated files describe it.
struct Operation {
    id: String,
    method: String,
    path: String,
    stability: String,
    capability: Option<String>,
    summary: Option<String>,
    description: Option<String>,
    idempotent: bool,
    stream: bool,
    upgrade: bool,
    media: Option<String>,
    path_params: Vec<String>,
    /// The query parameters: name, schema and whether it is required.
    query: Vec<(String, json::Json, bool)>,
    headers: Vec<String>,
    body: Option<json::Json>,
    body_required: bool,
    /// The answer: `None`, `binary`, or its schema (the envelope's field with `unwrap`).
    response: Option<json::Json>,
    binary: bool,
    response_schema: Option<String>,
    unwrap: Option<String>,
    stream_line: Option<json::Json>,
    status: Vec<u16>,
}

struct Generator<'a> {
    spec: &'a json::Json,
    strict: BTreeSet<String>,
    operations: Vec<Operation>,
    /// Typed string enums of request schemas: name, values and where they come from.
    enums: BTreeMap<String, (Vec<String>, String)>,
    /// Unions of schemas (a `oneOf`): name and branches.
    unions: BTreeMap<String, Vec<String>>,
    /// Schemas whose type derives `Default`, computed once.
    defaults: BTreeMap<String, bool>,
}

impl<'a> Generator<'a> {
    fn new(spec: &'a json::Json) -> Result<Self, String> {
        let mut generator = Generator {
            spec,
            strict: BTreeSet::new(),
            operations: Vec::new(),
            enums: BTreeMap::new(),
            unions: BTreeMap::new(),
            defaults: BTreeMap::new(),
        };
        generator.strict = generator.request_only()?;
        generator.operations = generator.describe_operations()?;
        Ok(generator)
    }

    /// The schemas only request bodies use: strict, and typed with their enums.
    fn request_only(&self) -> Result<BTreeSet<String>, String> {
        let mut requests = BTreeSet::new();
        let mut answers = BTreeSet::new();
        for (_, item) in self.spec.get("paths").map_or(&[][..], json::Json::entries) {
            for method in METHODS {
                let Some(operation) = item.get(method) else {
                    continue;
                };
                if let Some(body) = operation.get("requestBody") {
                    references(self.spec, body, &mut requests)?;
                }
                if let Some(responses) = operation.get("responses") {
                    references(self.spec, responses, &mut answers)?;
                }
            }
        }
        Ok(requests.difference(&answers).cloned().collect())
    }

    fn describe_operations(&self) -> Result<Vec<Operation>, String> {
        let mut operations = Vec::new();
        for (path, item) in self.spec.get("paths").map_or(&[][..], json::Json::entries) {
            for method in METHODS {
                let Some(operation) = item.get(method) else {
                    continue;
                };
                let id =
                    text(operation, "operationId").ok_or("an operation without operationId")?;
                let mut parameters = Vec::new();
                for value in item
                    .get("parameters")
                    .map_or(&[][..], |list| list.as_array().unwrap_or(&[]))
                    .iter()
                    .chain(
                        operation
                            .get("parameters")
                            .map_or(&[][..], |list| list.as_array().unwrap_or(&[])),
                    )
                {
                    parameters.push(resolve(self.spec, value)?);
                }
                let mut success = Vec::new();
                for (code, answer) in operation
                    .get("responses")
                    .map_or(&[][..], json::Json::entries)
                {
                    if is_success(code) {
                        success.push((code.as_str(), resolve(self.spec, answer)?));
                    }
                }
                let first = success
                    .first()
                    .ok_or_else(|| format!("{id} has no success answer"))?;
                let content = first.1.get("content");
                let (media, answer) = match content
                    .map(json::Json::entries)
                    .and_then(|entries| entries.first())
                {
                    Some((media, answer)) => (Some(media.clone()), Some(answer)),
                    None => (None, None),
                };
                let schema = answer.and_then(|answer| answer.get("schema"));
                let stream = media.as_deref() == Some(NDJSON);
                // An answer that is JSON by default and NDJSON when asked (`stream`): the line.
                let stream_line = if stream {
                    None
                } else {
                    content
                        .and_then(|content| content.get(NDJSON))
                        .and_then(|line| line.get("schema"))
                        .cloned()
                };
                let envelope = self.envelope_field(schema, stream)?;
                let binary = media.as_deref() == Some("application/octet-stream");
                let response = if binary {
                    None
                } else {
                    match &envelope {
                        Some((_, value)) => Some(value.clone()),
                        None => schema.cloned(),
                    }
                };
                let response_schema = match schema
                    .and_then(|schema| schema.get("$ref"))
                    .and_then(json::Json::as_str)
                {
                    Some(reference) => Some(ref_name(reference)?),
                    None => None,
                };
                let body = operation.get("requestBody");
                let body_schema = body
                    .and_then(|body| body.get("content"))
                    .and_then(|content| content.entries().first())
                    .and_then(|(_, media)| media.get("schema"))
                    .cloned();
                let path_params = path_parameters(path);
                let mut status = Vec::new();
                for (code, _) in &success {
                    status.push(
                        code.parse::<u16>()
                            .map_err(|_| format!("{id}: status {code}"))?,
                    );
                }
                operations.push(Operation {
                    id: id.to_string(),
                    method: method.to_ascii_uppercase(),
                    path: path.clone(),
                    stability: text(operation, "x-beam-stability")
                        .ok_or_else(|| format!("{id} has no x-beam-stability"))?
                        .to_string(),
                    capability: text(operation, "x-beam-capability").map(str::to_string),
                    summary: text(operation, "summary").map(str::to_string),
                    description: text(operation, "description").map(str::to_string),
                    idempotent: parameters.iter().any(|value| {
                        text(value, "in") == Some("header")
                            && text(value, "name") == Some("Idempotency-Key")
                    }),
                    stream,
                    upgrade: success.iter().any(|(code, _)| *code == "101"),
                    media,
                    path_params,
                    query: parameters
                        .iter()
                        .filter(|value| text(value, "in") == Some("query"))
                        .map(|value| {
                            (
                                text(value, "name").unwrap_or_default().to_string(),
                                value
                                    .get("schema")
                                    .cloned()
                                    .unwrap_or(json::Json::Object(Vec::new())),
                                value.get("required") == Some(&json::Json::Bool(true)),
                            )
                        })
                        .collect(),
                    headers: parameters
                        .iter()
                        .filter(|value| text(value, "in") == Some("header"))
                        .map(|value| text(value, "name").unwrap_or_default().to_string())
                        .collect(),
                    body: body_schema,
                    body_required: body.and_then(|body| body.get("required"))
                        == Some(&json::Json::Bool(true)),
                    response,
                    binary,
                    response_schema,
                    unwrap: envelope.map(|(field, _)| field),
                    stream_line,
                    status,
                });
            }
        }
        operations.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(operations)
    }

    /// The field of a one-field envelope the client returns instead of the envelope.
    fn envelope_field(
        &self,
        schema: Option<&json::Json>,
        stream: bool,
    ) -> Result<Option<(String, json::Json)>, String> {
        let Some(reference) = schema
            .and_then(|schema| schema.get("$ref"))
            .and_then(json::Json::as_str)
        else {
            return Ok(None);
        };
        if stream {
            return Ok(None);
        }
        let named = schema_named(self.spec, &ref_name(reference)?)?;
        let properties = named.get("properties").map_or(&[][..], json::Json::entries);
        if properties.len() != 1 {
            return Ok(None);
        }
        let (field, value) = &properties[0];
        if !required_fields(named).contains(field) {
            return Ok(None);
        }
        if value.has("$ref") || value.has("oneOf") || text(value, "type") == Some("array") {
            return Ok(Some((field.clone(), value.clone())));
        }
        Ok(None)
    }

    fn is_model(&self, name: &str) -> bool {
        schema_named(self.spec, name).is_ok_and(has_properties)
    }

    /// The Rust type of a JSON Schema. `typed`: enums are Rust enums (a request schema), else
    /// strings. `hint` names an enum; `prefix` qualifies schema names (`models::`).
    fn type_of(
        &mut self,
        schema: Option<&json::Json>,
        typed: bool,
        hint: &str,
        prefix: &str,
    ) -> Result<String, String> {
        let Some(schema) = schema else {
            return Ok("Value".to_string());
        };
        if !TYPE_KEYWORDS.iter().any(|keyword| schema.has(keyword)) {
            // No type keyword (`{}`, or only a description): any JSON value.
            return Ok("Value".to_string());
        }
        if let Some(reference) = text(schema, "$ref") {
            return Ok(format!("{prefix}{}", ref_name(reference)?));
        }
        if let Some(options) = schema.get("oneOf") {
            let mut names = Vec::new();
            for option in options.as_array().unwrap_or(&[]) {
                let reference =
                    text(option, "$ref").ok_or("a oneOf of inline schemas is not supported")?;
                names.push(ref_name(reference)?);
            }
            let name = names.join("Or");
            if let Some(known) = self.unions.get(&name) {
                if *known != names {
                    return Err(format!("the union {name} names two different sets"));
                }
            }
            self.unions.insert(name.clone(), names);
            return Ok(format!("{prefix}{name}"));
        }
        if let Some(value) = schema.get("const") {
            return match value {
                json::Json::Bool(_) => Ok("bool".to_string()),
                json::Json::String(_) => Ok("String".to_string()),
                json::Json::Number(number) if number.contains(['.', 'e', 'E']) => {
                    Ok("f64".to_string())
                }
                json::Json::Number(_) => Ok("i64".to_string()),
                _ => Err(format!("unsupported const {}", value.to_text())),
            };
        }
        if let Some(values) = schema.get("enum") {
            if !typed {
                return Ok("String".to_string());
            }
            let mut names = Vec::new();
            for value in values.as_array().unwrap_or(&[]) {
                names.push(
                    value
                        .as_str()
                        .ok_or("an enum of non-strings is not supported")?
                        .to_string(),
                );
            }
            if let Some((known, _)) = self.enums.get(hint) {
                if *known != names {
                    return Err(format!("the enum {hint} names two different sets"));
                }
            }
            self.enums
                .insert(hint.to_string(), (names, hint.to_string()));
            return Ok(format!("{prefix}{hint}"));
        }
        match text(schema, "type") {
            Some("string") => Ok("String".to_string()),
            Some("integer") => Ok("i64".to_string()),
            Some("number") => Ok("f64".to_string()),
            Some("boolean") => Ok("bool".to_string()),
            Some("array") => {
                let item =
                    self.type_of(schema.get("items"), typed, &format!("{hint}Item"), prefix)?;
                Ok(format!("Vec<{item}>"))
            }
            Some("object") => {
                if has_properties(schema) {
                    return Err(
                        "inline object schemas are not supported; name them in components"
                            .to_string(),
                    );
                }
                match schema.get("additionalProperties") {
                    Some(values @ json::Json::Object(_)) => {
                        let item =
                            self.type_of(Some(values), typed, &format!("{hint}Value"), prefix)?;
                        Ok(format!("BTreeMap<String, {item}>"))
                    }
                    _ => Ok("Map<String, Value>".to_string()),
                }
            }
            _ => Err(format!(
                "unsupported schema {}",
                truncated(&schema.to_text())
            )),
        }
    }

    /// Whether the type of a required field has a default, so its struct derives `Default`.
    fn type_has_default(&mut self, rust_type: &str) -> bool {
        if self.enums.contains_key(rust_type) || self.unions.contains_key(rust_type) {
            return false;
        }
        if schema_named(self.spec, rust_type).is_ok() {
            return self.schema_has_default(rust_type);
        }
        true
    }

    fn schema_has_default(&mut self, name: &str) -> bool {
        if let Some(known) = self.defaults.get(name) {
            return *known;
        }
        let Ok(schema) = schema_named(self.spec, name) else {
            return true;
        };
        let schema = schema.clone();
        let typed = self.strict.contains(name);
        let mut result = true;
        let required = self.required_of(name, &schema);
        for (field, value) in schema
            .get("properties")
            .map_or(&[][..], json::Json::entries)
        {
            if !required.contains(field) || text(value, "type") == Some("array") {
                continue;
            }
            let nullable = !typed
                && (value.has("$ref")
                    || value.has("oneOf")
                    || text(value, "type") == Some("object"));
            if nullable {
                continue;
            }
            let Ok(rust_type) =
                self.type_of(Some(value), typed, &format!("{name}{}", pascal(field)), "")
            else {
                continue;
            };
            if !self.type_has_default(&rust_type) {
                result = false;
            }
        }
        self.defaults.insert(name.to_string(), result);
        result
    }

    /// The fields a schema's type requires: a read-optional field is optional in an answer.
    fn required_of(&self, name: &str, schema: &json::Json) -> BTreeSet<String> {
        let mut required = required_fields(schema);
        if !self.strict.contains(name) {
            for (field, _) in READ_OPTIONAL_FIELDS {
                required.remove(field);
            }
        }
        required
    }

    fn models_file(&mut self) -> Result<String, String> {
        let info = self.spec.get("info").ok_or("the contract has no info")?;
        let version = text(info, "version").ok_or("the contract has no info.version")?;
        let local = info
            .get("x-beam-local-api-version")
            .map(json::Json::to_text)
            .ok_or("no x-beam-local-api-version")?;
        let mut names: Vec<String> = schemas(self.spec)
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        names.sort();
        let mut body = Vec::new();
        for name in &names {
            let schema = schema_named(self.spec, name)?.clone();
            body.push(String::new());
            if has_properties(&schema) {
                self.struct_lines(name, &schema, &mut body)?;
            } else {
                let typed = self.strict.contains(name);
                body.extend(doc_lines(
                    text(&schema, "description").unwrap_or(&format!("{name}.")),
                    "",
                ));
                let rust_type = self.type_of(Some(&schema), typed, name, "")?;
                body.push(format!("pub type {name} = {rust_type};"));
            }
        }
        for (name, branches) in self.unions.clone() {
            body.push(String::new());
            self.union_lines(&name, &branches, &mut body)?;
        }
        for (name, (values, _)) in self.enums.clone() {
            body.push(String::new());
            enum_lines(&name, &values, &mut body)?;
        }
        let text_body = body.join("\n");
        let mut out = vec![
            HEADER.to_string(),
            format!("//! The schemas of the Beam Agent API {version} (local API {local})."),
            "//!".to_string(),
            "//! Every request body, answer and stream line, with the contract's JSON field names (a field".to_string(),
            "//! named after a Rust keyword takes a trailing underscore). Answers keep the fields added after".to_string(),
            "//! this contract in `extra`; requests whose schema refuses unknown fields refuse them too, as".to_string(),
            "//! the agent does. An array the agent sends as null reads as an empty one. A `oneOf` is an enum".to_string(),
            "//! that reads the schema whose fields the value carries.".to_string(),
            String::new(),
            "#![allow(clippy::doc_lazy_continuation, clippy::large_enum_variant, clippy::upper_case_acronyms)]".to_string(),
            String::new(),
        ];
        if text_body.contains("BTreeMap<") {
            out.push("use std::collections::BTreeMap;".to_string());
            out.push(String::new());
        }
        out.push("use serde::{Deserialize, Deserializer, Serialize};".to_string());
        out.push("use serde_json::{Map, Value};".to_string());
        out.push(String::new());
        out.push("use crate::agent_api::wire;".to_string());
        let mut text = out.join("\n");
        text.push('\n');
        text.push_str(&text_body);
        text.push('\n');
        Ok(text)
    }

    fn struct_lines(
        &mut self,
        name: &str,
        schema: &json::Json,
        out: &mut Vec<String>,
    ) -> Result<(), String> {
        let typed = self.strict.contains(name);
        let deny = typed && schema.get("additionalProperties") == Some(&json::Json::Bool(false));
        let required = self.required_of(name, schema);
        let default = self.schema_has_default(name);
        out.extend(doc_lines(
            text(schema, "description").unwrap_or(&format!("{name}.")),
            "",
        ));
        let derives = if default {
            "Debug, Clone, PartialEq, Default, Serialize, Deserialize"
        } else {
            "Debug, Clone, PartialEq, Serialize, Deserialize"
        };
        out.push(format!("#[derive({derives})]"));
        if deny {
            out.push("#[serde(deny_unknown_fields)]".to_string());
        }
        out.push(format!("pub struct {name} {{"));
        let mut fields = Vec::new();
        let mut kinds = BTreeMap::new();
        for (field, value) in schema
            .get("properties")
            .map_or(&[][..], json::Json::entries)
        {
            if field == "extra" {
                return Err(format!(
                    "{name}.extra collides with the field of unknown fields"
                ));
            }
            let identifier = identifier(field);
            let mut rust_type =
                self.type_of(Some(value), typed, &format!("{name}{}", pascal(field)), "")?;
            let array = text(value, "type") == Some("array");
            let mut attributes = Vec::new();
            if identifier != *field {
                attributes.push(format!("rename = \"{field}\""));
            }
            let is_required = required.contains(field);
            if is_required {
                if array {
                    // The agent writes an empty array as null: it reads as an empty one.
                    attributes.push("deserialize_with = \"wire::null_as_empty\"".to_string());
                } else if !typed
                    && (value.has("$ref")
                        || value.has("oneOf")
                        || text(value, "type") == Some("object"))
                {
                    // The agent writes a required nested object or map it has none of as null (a
                    // Go pointer or map without omitempty): an answer reads it as None.
                    rust_type = format!("Option<{rust_type}>");
                    attributes.push("deserialize_with = \"wire::nullable\"".to_string());
                }
            } else {
                rust_type = format!("Option<{rust_type}>");
                attributes.push("default".to_string());
                attributes.push("skip_serializing_if = \"Option::is_none\"".to_string());
                if array {
                    // Absent: None; sent as null: an empty array.
                    attributes.push("deserialize_with = \"wire::null_as_some_empty\"".to_string());
                }
            }
            let mut description = text(value, "description").map(str::to_string);
            let read_optional = READ_OPTIONAL_FIELDS
                .iter()
                .find(|(known, _)| known == field);
            if let Some((_, why)) = read_optional {
                if required_fields(schema).contains(field) && !typed {
                    let note = format!("Optional when read: {why}; None means not said.");
                    description = Some(match description {
                        Some(text) => format!("{text}\n\n{note}"),
                        None => note,
                    });
                }
            }
            if let Some(description) = description {
                out.extend(doc_lines(&description, "    "));
            }
            if !attributes.is_empty() {
                out.push(format!("    #[serde({})]", attributes.join(", ")));
            }
            out.push(format!("    pub {identifier}: {rust_type},"));
            fields.push(field.clone());
            kinds.insert(field.clone(), (identifier, rust_type));
        }
        if !deny {
            out.push("    /// The fields beyond this contract: an answer keeps those a newer agent adds.".to_string());
            out.push("    #[serde(flatten)]".to_string());
            out.push("    pub extra: Map<String, Value>,".to_string());
        }
        out.push("}".to_string());
        out.push(String::new());
        out.push(format!("impl {name} {{"));
        out.push(
            "    /// The JSON fields the contract gives this schema, in its order.".to_string(),
        );
        out.push(format!(
            "    pub const FIELDS: &'static [&'static str] = &[{}];",
            quoted_list(&fields)
        ));
        if let Some(branches) = schema.get("oneOf") {
            // "Exactly one of": the fields each option requires exclude each other.
            let mut groups = Vec::new();
            for option in branches.as_array().unwrap_or(&[]) {
                if option.entries().iter().any(|(key, _)| key != "required") {
                    return Err(format!("{name}: a oneOf option other than required fields"));
                }
                groups.push(required_list(option));
            }
            let names = groups
                .iter()
                .map(|group| group.join("+"))
                .collect::<Vec<_>>()
                .join(" or ");
            out.push(String::new());
            out.push(format!(
                "    /// Whether exactly one of {} is set, as the contract requires.",
                groups
                    .iter()
                    .map(|group| group
                        .iter()
                        .map(|field| format!("`{field}`"))
                        .collect::<Vec<_>>()
                        .join(" and "))
                    .collect::<Vec<_>>()
                    .join(" or ")
            ));
            out.push("    pub fn check_exactly_one(&self) -> Result<(), String> {".to_string());
            out.push("        let present = [".to_string());
            for group in &groups {
                let mut tests = Vec::new();
                for field in group {
                    let (identifier, rust_type) = kinds
                        .get(field)
                        .ok_or_else(|| format!("{name}.{field} is not a field"))?;
                    if rust_type.starts_with("Option<") {
                        tests.push(format!("self.{identifier}.is_some()"));
                    }
                }
                out.push(format!(
                    "            {},",
                    if tests.is_empty() {
                        "true".to_string()
                    } else {
                        tests.join(" && ")
                    }
                ));
            }
            out.push("        ];".to_string());
            out.push(
                "        if present.iter().filter(|present| **present).count() == 1 {".to_string(),
            );
            out.push("            Ok(())".to_string());
            out.push("        } else {".to_string());
            out.push(format!(
                "            Err(\"{name} takes exactly one of {names}\".to_string())"
            ));
            out.push("        }".to_string());
            out.push("    }".to_string());
        }
        if let Some(payload) = schema
            .get("properties")
            .and_then(|properties| properties.get("payload"))
        {
            if text(payload, "contentEncoding") == Some("base64") {
                let (identifier, rust_type) = &kinds["payload"];
                let source = if rust_type.starts_with("Option<") {
                    format!("self.{identifier}.as_deref().unwrap_or_default()")
                } else {
                    format!("&self.{identifier}")
                };
                out.push(String::new());
                out.push("    /// The payload, decoded from its base64.".to_string());
                out.push(
                    "    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {".to_string(),
                );
                out.push("        use base64::Engine as _;".to_string());
                out.push(format!(
                    "        base64::engine::general_purpose::STANDARD.decode({source})"
                ));
                out.push("    }".to_string());
            }
        }
        out.push("}".to_string());
        Ok(())
    }

    fn union_lines(
        &mut self,
        name: &str,
        branches: &[String],
        out: &mut Vec<String>,
    ) -> Result<(), String> {
        let listed = branches
            .iter()
            .map(|branch| format!("`{branch}`"))
            .collect::<Vec<_>>()
            .join(" or ");
        out.push(format!(
            "/// {listed}: the schema whose fields the value carries and that reads it."
        ));
        out.push("///".to_string());
        out.push("/// A value that carries a schema's fields but that no such schema reads is off the contract:".to_string());
        out.push("/// reading it fails with the first such schema's error. A map of the contract reads a value".to_string());
        out.push("/// that carries no schema's fields.".to_string());
        out.push("#[derive(Debug, Clone, PartialEq, Serialize)]".to_string());
        out.push("#[serde(untagged)]".to_string());
        out.push(format!("pub enum {name} {{"));
        for branch in branches {
            out.push(format!("    /// `{branch}`."));
            out.push(format!("    {branch}({branch}),"));
        }
        out.push("}".to_string());
        out.push(String::new());
        out.push(format!("impl<'de> Deserialize<'de> for {name} {{"));
        out.push(
            "    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {"
                .to_string(),
        );
        out.push("        use serde::de::Error as _;".to_string());
        out.push("        let value = Value::deserialize(deserializer)?;".to_string());
        out.push("        let mut failure: Option<serde_json::Error> = None;".to_string());
        let models: Vec<&String> = branches
            .iter()
            .filter(|branch| self.is_model(branch))
            .collect();
        let fallback: Vec<&String> = branches
            .iter()
            .filter(|branch| !self.is_model(branch))
            .collect();
        if fallback.len() > 1 {
            return Err(format!(
                "{name}: more than one branch is not a schema with fields"
            ));
        }
        for branch in &models {
            out.push(format!(
                "        if wire::declares(&value, {branch}::FIELDS) {{"
            ));
            out.push(format!(
                "            match {branch}::deserialize(&value) {{"
            ));
            out.push(format!(
                "                Ok(read) => return Ok(Self::{branch}(read)),"
            ));
            out.push("                Err(error) => {".to_string());
            out.push("                    failure.get_or_insert(error);".to_string());
            out.push("                }".to_string());
            out.push("            }".to_string());
            out.push("        }".to_string());
        }
        out.push("        if let Some(error) = failure {".to_string());
        out.push("            return Err(D::Error::custom(error));".to_string());
        out.push("        }".to_string());
        if let Some(branch) = fallback.first() {
            out.push(format!("        {branch}::deserialize(&value).map(Self::{branch}).map_err(D::Error::custom)"));
        } else {
            for branch in &models {
                out.push(format!(
                    "        if let Ok(read) = {branch}::deserialize(&value) {{"
                ));
                out.push(format!("            return Ok(Self::{branch}(read));"));
                out.push("        }".to_string());
            }
            out.push(format!(
                "        Err(D::Error::custom(\"the value is none of {}\"))",
                branches.join(" or ")
            ));
        }
        out.push("    }".to_string());
        out.push("}".to_string());
        Ok(())
    }

    fn operations_file(&mut self) -> Result<String, String> {
        let info = self.spec.get("info").ok_or("the contract has no info")?;
        let version = text(info, "version")
            .ok_or("the contract has no info.version")?
            .to_string();
        let local = info
            .get("x-beam-local-api-version")
            .map(json::Json::to_text)
            .ok_or("no x-beam-local-api-version")?;
        let mut out = vec![
            HEADER.to_string(),
            "//! The operations of the Beam Agent API, by `operationId`.".to_string(),
            String::new(),
            "/// The version of the contract this SDK was generated from.".to_string(),
            format!("pub const AGENT_API_CONTRACT_VERSION: &str = \"{version}\";"),
            "/// The local API version the client negotiates (`Beam-Local-API-Min` and `-Max`).".to_string(),
            format!("pub const AGENT_API_VERSION: u32 = {local};"),
            String::new(),
            "/// Whether an operation keeps its shape while the agent serves the local API version.".to_string(),
            "#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]".to_string(),
            "pub enum Stability {".to_string(),
            "    /// Kept while the agent serves the local API version.".to_string(),
            "    Stable,".to_string(),
            "    /// Served only while the agent's status lists the operation's capability; it may change".to_string(),
            "    /// in any release.".to_string(),
            "    Experimental,".to_string(),
            "}".to_string(),
            String::new(),
            "/// One operation of the contract.".to_string(),
            "#[derive(Debug, Clone, Copy, PartialEq, Eq)]".to_string(),
            "pub struct AgentApiOperation {".to_string(),
            "    /// The contract's `operationId`; the client's method is its snake case.".to_string(),
            "    pub operation_id: &'static str,".to_string(),
            "    /// The HTTP method.".to_string(),
            "    pub method: &'static str,".to_string(),
            "    /// The path, with its `{parameter}` segments.".to_string(),
            "    pub path: &'static str,".to_string(),
            "    pub stability: Stability,".to_string(),
            "    /// The capability the operation belongs to (`x-beam-capability`).".to_string(),
            "    pub capability: Option<&'static str>,".to_string(),
            "    /// The operation takes an `Idempotency-Key` header.".to_string(),
            "    pub idempotent: bool,".to_string(),
            "    /// The answer is an NDJSON stream of `response` lines.".to_string(),
            "    pub stream: bool,".to_string(),
            "    /// The success answer is 101 Switching Protocols: the connection becomes a byte stream.".to_string(),
            "    pub upgrade: bool,".to_string(),
            "    /// The media type of the success answer (sent as `Accept`).".to_string(),
            "    pub media: Option<&'static str>,".to_string(),
            "    /// The path parameters, in the path's order.".to_string(),
            "    pub path_params: &'static [&'static str],".to_string(),
            "    /// The query parameters.".to_string(),
            "    pub query: &'static [&'static str],".to_string(),
            "    /// The header parameters.".to_string(),
            "    pub headers: &'static [&'static str],".to_string(),
            "    /// The request body's type, or None when the operation takes none.".to_string(),
            "    pub body: Option<&'static str>,".to_string(),
            "    /// The body must be sent (`{}` when no field applies).".to_string(),
            "    pub body_required: bool,".to_string(),
            "    /// The answer's type: a schema, `binary` for raw bytes; with `unwrap`, that field's.".to_string(),
            "    pub response: Option<&'static str>,".to_string(),
            "    /// The answer's schema as the agent sends it.".to_string(),
            "    pub response_schema: Option<&'static str>,".to_string(),
            "    /// The one field of an answer envelope the client returns instead of the envelope.".to_string(),
            "    pub unwrap: Option<&'static str>,".to_string(),
            "    /// The NDJSON line the operation answers instead of `response` when asked (`stream`).".to_string(),
            "    pub stream_line: Option<&'static str>,".to_string(),
            "    /// The success statuses.".to_string(),
            "    pub status: &'static [u16],".to_string(),
            "}".to_string(),
            String::new(),
            "/// Every operation of the contract, sorted by `operation_id`.".to_string(),
            format!("pub static AGENT_API_OPERATIONS: [AgentApiOperation; {}] = [", self.operations.len()),
        ];
        let count = self.operations.len();
        for index in 0..count {
            let operation = &self.operations[index];
            let body = operation.body.clone();
            let response = operation.response.clone();
            let stream_line = operation.stream_line.clone();
            let binary = operation.binary;
            let body_type = match body {
                Some(schema) => Some(self.type_of(Some(&schema), false, "", "")?),
                None => None,
            };
            let response_type = if binary {
                Some("binary".to_string())
            } else {
                match response {
                    Some(schema) => Some(self.type_of(Some(&schema), false, "", "")?),
                    None => None,
                }
            };
            let line_type = match stream_line {
                Some(schema) => Some(self.type_of(Some(&schema), false, "", "")?),
                None => None,
            };
            let operation = &self.operations[index];
            out.push("    AgentApiOperation {".to_string());
            out.push(format!("        operation_id: \"{}\",", operation.id));
            out.push(format!("        method: \"{}\",", operation.method));
            out.push(format!("        path: \"{}\",", operation.path));
            out.push(format!(
                "        stability: Stability::{},",
                if operation.stability == "experimental" {
                    "Experimental"
                } else {
                    "Stable"
                }
            ));
            out.push(format!(
                "        capability: {},",
                option_text(operation.capability.as_deref())
            ));
            out.push(format!("        idempotent: {},", operation.idempotent));
            out.push(format!("        stream: {},", operation.stream));
            out.push(format!("        upgrade: {},", operation.upgrade));
            out.push(format!(
                "        media: {},",
                option_text(operation.media.as_deref())
            ));
            out.push(format!(
                "        path_params: &[{}],",
                quoted_list(&operation.path_params)
            ));
            let query: Vec<String> = operation
                .query
                .iter()
                .map(|(name, _, _)| name.clone())
                .collect();
            out.push(format!("        query: &[{}],", quoted_list(&query)));
            out.push(format!(
                "        headers: &[{}],",
                quoted_list(&operation.headers)
            ));
            out.push(format!(
                "        body: {},",
                option_text(body_type.as_deref())
            ));
            out.push(format!(
                "        body_required: {},",
                operation.body_required
            ));
            out.push(format!(
                "        response: {},",
                option_text(response_type.as_deref())
            ));
            out.push(format!(
                "        response_schema: {},",
                option_text(operation.response_schema.as_deref())
            ));
            out.push(format!(
                "        unwrap: {},",
                option_text(operation.unwrap.as_deref())
            ));
            out.push(format!(
                "        stream_line: {},",
                option_text(line_type.as_deref())
            ));
            out.push(format!(
                "        status: &[{}],",
                operation
                    .status
                    .iter()
                    .map(u16::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            out.push("    },".to_string());
        }
        out.push("];".to_string());
        out.push(String::new());
        out.push("/// The operation of an `operationId`.".to_string());
        out.push("pub fn agent_api_operation(operation_id: &str) -> Option<&'static AgentApiOperation> {".to_string());
        out.push("    AGENT_API_OPERATIONS".to_string());
        out.push(
            "        .binary_search_by(|operation| operation.operation_id.cmp(operation_id))"
                .to_string(),
        );
        out.push("        .ok()".to_string());
        out.push("        .map(|index| &AGENT_API_OPERATIONS[index])".to_string());
        out.push("}".to_string());
        Ok(out.join("\n") + "\n")
    }

    fn client_file(&mut self) -> Result<String, String> {
        let mut body = Vec::new();
        for index in 0..self.operations.len() {
            if HANDWRITTEN.contains(&self.operations[index].id.as_str()) {
                continue;
            }
            self.method_lines(index, &mut body)?;
        }
        let known: BTreeSet<&str> = self
            .operations
            .iter()
            .map(|operation| operation.id.as_str())
            .collect();
        for id in HANDWRITTEN.iter().chain(OPTIONAL_BODY.iter()) {
            if !known.contains(id) {
                return Err(format!("{id} is not an operation of the contract"));
            }
        }
        let text_body = body.join("\n");
        let mut out = vec![
            HEADER.to_string(),
            "//! The client methods of the operations whose arguments the contract alone describes: the".to_string(),
            "//! path parameters in the path's order, then the query parameters, then the body.".to_string(),
            "//! `client.rs` writes the others.".to_string(),
            String::new(),
            "#![allow(clippy::doc_lazy_continuation)]".to_string(),
            String::new(),
        ];
        let mut uses = Vec::new();
        if text_body.contains("BTreeMap<") {
            uses.push("use std::collections::BTreeMap;".to_string());
            uses.push(String::new());
        }
        if text_body.contains("Map<String, Value>") {
            uses.push("use serde_json::{Map, Value};".to_string());
            uses.push(String::new());
        }
        out.extend(uses);
        out.push("use super::models;".to_string());
        let stream = if text_body.contains("AgentStream<") {
            "AgentStream, "
        } else {
            ""
        };
        out.push(format!(
            "use crate::agent_api::{{AgentCall, {stream}BeamLocalAgentClient}};"
        ));
        out.push(String::new());
        out.push("impl BeamLocalAgentClient {".to_string());
        let mut text = out.join("\n");
        text.push_str(&text_body);
        text.push_str("\n}\n");
        Ok(text)
    }

    fn method_lines(&mut self, index: usize, out: &mut Vec<String>) -> Result<(), String> {
        let operation = &self.operations[index];
        let id = operation.id.clone();
        if operation.binary || operation.upgrade || operation.stream_line.is_some() {
            return Err(format!("{id}: its answer needs a method client.rs writes"));
        }
        let path_params = operation.path_params.clone();
        let query = operation.query.clone();
        let body = operation.body.clone();
        let response = operation.response.clone();
        let stream = operation.stream;
        let empty = operation.status.first() == Some(&204) && response.is_none();
        let summary = operation.summary.clone();
        let description = operation.description.clone();
        let method = operation.method.clone();
        let path = operation.path.clone();
        let stability = operation.stability.clone();
        let capability = operation.capability.clone();
        let idempotent = operation.idempotent;
        let mut arguments = vec!["&self".to_string()];
        let mut chain = vec![format!("self.operation(\"{id}\")")];
        for name in &path_params {
            arguments.push(format!("{}: &str", identifier(name)));
            chain.push(format!(".path(\"{name}\", {})", identifier(name)));
        }
        for (name, schema, required) in &query {
            let base = match text(schema, "type") {
                Some("integer") => "i64",
                Some("boolean") => "bool",
                Some("string") if !schema.has("enum") => "&str",
                _ => {
                    return Err(format!(
                        "{id}: query parameter {name} needs a method client.rs writes"
                    ))
                }
            };
            let rust_type = if *required {
                base.to_string()
            } else {
                format!("Option<{base}>")
            };
            arguments.push(format!("{}: {rust_type}", identifier(name)));
            chain.push(format!(".query(\"{name}\", {})", identifier(name)));
        }
        if let Some(schema) = &body {
            let rust_type = self.type_of(Some(schema), false, "", "models::")?;
            if OPTIONAL_BODY.contains(&id.as_str()) {
                if let Some(reference) = text(schema, "$ref") {
                    if !required_fields(schema_named(self.spec, &ref_name(reference)?)?).is_empty()
                    {
                        return Err(format!(
                            "{id}: an optional body whose schema requires fields"
                        ));
                    }
                }
                arguments.push(format!("body: Option<&{rust_type}>"));
                chain.push(".optional_body(body)".to_string());
            } else {
                arguments.push(format!("body: &{rust_type}"));
                chain.push(".body(body)".to_string());
                if let Some(reference) = text(schema, "$ref") {
                    if schema_named(self.spec, &ref_name(reference)?)?.has("oneOf") {
                        chain.push(".check(body.check_exactly_one())".to_string());
                    }
                }
            }
        } else if OPTIONAL_BODY.contains(&id.as_str()) {
            return Err(format!("{id} takes no body"));
        }
        let answer = if stream {
            let line = self.type_of(response.as_ref(), false, "", "models::")?;
            chain.push(".stream()".to_string());
            format!("AgentStream<{line}>")
        } else if empty {
            chain.push(".empty()".to_string());
            "()".to_string()
        } else {
            let answer = self.type_of(response.as_ref(), false, "", "models::")?;
            chain.push(".json()".to_string());
            answer
        };
        out.push(String::new());
        let mut docs = Vec::new();
        if let Some(summary) = &summary {
            docs.push(format!("{}.", summary.trim_end_matches('.')));
        }
        if let Some(description) = &description {
            if !docs.is_empty() {
                docs.push(String::new());
            }
            docs.push(description.clone());
        }
        if !docs.is_empty() {
            docs.push(String::new());
        }
        let mut note = format!("`{method} {path}` (`{id}`)");
        match (stability.as_str(), &capability) {
            ("experimental", Some(capability)) => {
                note.push_str(&format!(": experimental, served while the agent lists `{capability}`, which the client checks first"));
            }
            (_, Some(capability)) => note.push_str(&format!(": stable, capability `{capability}`")),
            _ => note.push_str(": stable"),
        }
        if idempotent {
            note.push_str(
                "; a change under an `Idempotency-Key` (fresh unless the call names one)",
            );
        }
        note.push('.');
        docs.push(note);
        out.extend(doc_lines(&docs.join("\n"), "    "));
        out.push(format!(
            "    pub fn {}({}) -> AgentCall<'_, {answer}> {{",
            snake(&id),
            arguments.join(", ")
        ));
        out.push(format!("        {}", chain[0]));
        for link in &chain[1..] {
            out.push(format!("            {link}"));
        }
        out.push("    }".to_string());
        Ok(())
    }

    fn schemas_file(&self) -> String {
        let mut names: Vec<String> = schemas(self.spec)
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        names.sort();
        let mut out = vec![
            HEADER.to_string(),
            "//! Every schema of the contract by name, as its Rust type: the conformance test compares".to_string(),
            "//! each type's JSON fields with the schema's, and reads a value of each schema into its type".to_string(),
            "//! and writes it back.".to_string(),
            String::new(),
            "use beam_network_sdk::agent_api::models;".to_string(),
            "use serde_json::Value;".to_string(),
            String::new(),
            "/// The schema names of the contract (its inline object schemas named), sorted.".to_string(),
            "pub const SCHEMAS: &[&str] = &[".to_string(),
        ];
        for name in &names {
            out.push(format!("    \"{name}\","));
        }
        out.push("];".to_string());
        out.push(String::new());
        out.push("/// `value` read as the Rust type of `schema` and written back; None for a name with no type.".to_string());
        out.push(
            "pub fn round_trip(schema: &str, value: Value) -> Option<Result<Value, String>> {"
                .to_string(),
        );
        out.push("    Some(match schema {".to_string());
        for name in &names {
            out.push(format!(
                "        \"{name}\" => through::<models::{name}>(value),"
            ));
        }
        out.push("        _ => return None,".to_string());
        out.push("    })".to_string());
        out.push("}".to_string());
        out.push(String::new());
        out.push(
            "/// The JSON fields of the Rust type of an object schema; None for another schema."
                .to_string(),
        );
        out.push("pub fn fields(schema: &str) -> Option<&'static [&'static str]> {".to_string());
        out.push("    Some(match schema {".to_string());
        for name in &names {
            if schema_named(self.spec, name).is_ok_and(has_properties) {
                out.push(format!("        \"{name}\" => models::{name}::FIELDS,"));
            }
        }
        out.push("        _ => return None,".to_string());
        out.push("    })".to_string());
        out.push("}".to_string());
        out.push(String::new());
        out.push("fn through<T: serde::de::DeserializeOwned + serde::Serialize>(value: Value) -> Result<Value, String> {".to_string());
        out.push(
            "    let read: T = serde_json::from_value(value).map_err(|error| error.to_string())?;"
                .to_string(),
        );
        out.push("    serde_json::to_value(read).map_err(|error| error.to_string())".to_string());
        out.push("}".to_string());
        out.join("\n") + "\n"
    }
}

fn enum_lines(name: &str, values: &[String], out: &mut Vec<String>) -> Result<(), String> {
    out.push(format!(
        "/// The values of `{name}`, as the contract lists them."
    ));
    out.push(
        "#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]".to_string(),
    );
    out.push(format!("pub enum {name} {{"));
    let mut variants = BTreeSet::new();
    let mut pairs = Vec::new();
    for value in values {
        let variant = variant_name(value);
        if !variants.insert(variant.clone()) {
            return Err(format!("{name}: two values make the variant {variant}"));
        }
        out.push(format!("    /// `{value}`."));
        out.push(format!("    #[serde(rename = \"{value}\")]"));
        out.push(format!("    {variant},"));
        pairs.push((variant, value.clone()));
    }
    out.push("}".to_string());
    out.push(String::new());
    out.push(format!("impl {name} {{"));
    out.push("    /// The value as the contract writes it.".to_string());
    out.push("    pub fn as_str(self) -> &'static str {".to_string());
    out.push("        match self {".to_string());
    for (variant, value) in pairs {
        out.push(format!("            Self::{variant} => \"{value}\","));
    }
    out.push("        }".to_string());
    out.push("    }".to_string());
    out.push("}".to_string());
    Ok(())
}

/// The variant of an enum value: its words (split on anything but letters and digits) in
/// Pascal case.
fn variant_name(value: &str) -> String {
    let mut out = String::new();
    for word in value.split(|character: char| !character.is_ascii_alphanumeric()) {
        let mut characters = word.chars();
        if let Some(first) = characters.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(characters);
        }
    }
    if out.starts_with(|character: char| character.is_ascii_digit()) || out.is_empty() {
        out.insert(0, 'V');
    }
    out
}

/// The Rust identifier of a JSON field: the name, or `name_` for a Rust keyword.
fn identifier(name: &str) -> String {
    if KEYWORDS.contains(&name) {
        format!("{name}_")
    } else {
        name.to_string()
    }
}

fn text<'a>(value: &'a json::Json, key: &str) -> Option<&'a str> {
    value.get(key).and_then(json::Json::as_str)
}

fn required_list(schema: &json::Json) -> Vec<String> {
    schema
        .get("required")
        .and_then(json::Json::as_array)
        .unwrap_or(&[])
        .iter()
        .filter_map(|value| value.as_str().map(str::to_string))
        .collect()
}

fn required_fields(schema: &json::Json) -> BTreeSet<String> {
    required_list(schema).into_iter().collect()
}

fn path_parameters(path: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut rest = path;
    while let Some(start) = rest.find('{') {
        let Some(end) = rest[start..].find('}') else {
            break;
        };
        names.push(rest[start + 1..start + end].to_string());
        rest = &rest[start + end + 1..];
    }
    names
}

fn quoted_list(values: &[String]) -> String {
    values
        .iter()
        .map(|value| format!("\"{value}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

fn option_text(value: Option<&str>) -> String {
    match value {
        Some(value) => format!(
            "Some(\"{}\")",
            value.replace('\\', "\\\\").replace('"', "\\\"")
        ),
        None => "None".to_string(),
    }
}

fn truncated(text: &str) -> String {
    text.chars().take(120).collect()
}

/// A description as doc comment lines: markdown link brackets and angle brackets outside code
/// spans escaped (rustdoc would read them as links and HTML), trailing spaces trimmed.
fn doc_lines(text: &str, indent: &str) -> Vec<String> {
    let mut escaped = String::new();
    let mut code = false;
    for character in text.trim().chars() {
        if character == '`' {
            code = !code;
            escaped.push(character);
            continue;
        }
        match character {
            '[' if !code => escaped.push_str("\\["),
            ']' if !code => escaped.push_str("\\]"),
            '<' if !code => escaped.push_str("&lt;"),
            '>' if !code => escaped.push_str("&gt;"),
            _ => escaped.push(character),
        }
    }
    escaped
        .split('\n')
        .map(|line| {
            let line = line.trim_end();
            if line.is_empty() {
                format!("{indent}///")
            } else {
                format!("{indent}/// {line}")
            }
        })
        .collect()
}

/// A JSON reader and writer that keeps the order of object members, as the contract writes
/// them: the generated types list their fields in the contract's order.
pub mod json {
    /// A JSON value; an object keeps its members in order, a number its text.
    #[derive(Clone, Debug, PartialEq)]
    pub enum Json {
        Null,
        Bool(bool),
        Number(String),
        String(String),
        Array(Vec<Json>),
        Object(Vec<(String, Json)>),
    }

    impl Json {
        /// The member `key` of an object.
        pub fn get(&self, key: &str) -> Option<&Json> {
            match self {
                Json::Object(entries) => entries
                    .iter()
                    .find(|(name, _)| name == key)
                    .map(|(_, value)| value),
                _ => None,
            }
        }

        /// The member `key` of an object, to change it.
        pub fn get_mut(&mut self, key: &str) -> Option<&mut Json> {
            match self {
                Json::Object(entries) => entries
                    .iter_mut()
                    .find(|(name, _)| name == key)
                    .map(|(_, value)| value),
                _ => None,
            }
        }

        /// Whether an object has the member `key`.
        pub fn has(&self, key: &str) -> bool {
            self.get(key).is_some()
        }

        /// The members of an object, in order; none for another value.
        pub fn entries(&self) -> &[(String, Json)] {
            match self {
                Json::Object(entries) => entries,
                _ => &[],
            }
        }

        pub fn as_str(&self) -> Option<&str> {
            match self {
                Json::String(text) => Some(text),
                _ => None,
            }
        }

        pub fn as_array(&self) -> Option<&[Json]> {
            match self {
                Json::Array(items) => Some(items),
                _ => None,
            }
        }

        /// The value as compact JSON text.
        pub fn to_text(&self) -> String {
            let mut out = String::new();
            self.write(&mut out);
            out
        }

        fn write(&self, out: &mut String) {
            match self {
                Json::Null => out.push_str("null"),
                Json::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
                Json::Number(number) => out.push_str(number),
                Json::String(text) => write_string(text, out),
                Json::Array(items) => {
                    out.push('[');
                    for (index, item) in items.iter().enumerate() {
                        if index > 0 {
                            out.push(',');
                        }
                        item.write(out);
                    }
                    out.push(']');
                }
                Json::Object(entries) => {
                    out.push('{');
                    for (index, (name, value)) in entries.iter().enumerate() {
                        if index > 0 {
                            out.push(',');
                        }
                        write_string(name, out);
                        out.push(':');
                        value.write(out);
                    }
                    out.push('}');
                }
            }
        }
    }

    fn write_string(text: &str, out: &mut String) {
        out.push('"');
        for character in text.chars() {
            match character {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                control if (control as u32) < 0x20 => {
                    out.push_str(&format!("\\u{:04x}", control as u32))
                }
                _ => out.push(character),
            }
        }
        out.push('"');
    }

    /// Reads JSON text.
    pub fn parse(text: &str) -> Result<Json, String> {
        let mut parser = Parser { text, at: 0 };
        let value = parser.value()?;
        parser.space();
        if parser.at != text.len() {
            return Err(parser.error("text after the value"));
        }
        Ok(value)
    }

    struct Parser<'a> {
        text: &'a str,
        at: usize,
    }

    impl Parser<'_> {
        fn peek(&self) -> Option<u8> {
            self.text.as_bytes().get(self.at).copied()
        }

        fn error(&self, what: &str) -> String {
            format!("invalid JSON at byte {}: {what}", self.at)
        }

        fn space(&mut self) {
            while matches!(self.peek(), Some(b' ' | b'\n' | b'\r' | b'\t')) {
                self.at += 1;
            }
        }

        fn expect(&mut self, byte: u8) -> Result<(), String> {
            if self.peek() == Some(byte) {
                self.at += 1;
                Ok(())
            } else {
                Err(self.error(&format!("expected {}", byte as char)))
            }
        }

        fn value(&mut self) -> Result<Json, String> {
            self.space();
            match self.peek() {
                Some(b'{') => self.object(),
                Some(b'[') => self.array(),
                Some(b'"') => Ok(Json::String(self.string()?)),
                Some(b't') => self.word("true", Json::Bool(true)),
                Some(b'f') => self.word("false", Json::Bool(false)),
                Some(b'n') => self.word("null", Json::Null),
                Some(b'-' | b'0'..=b'9') => {
                    let start = self.at;
                    while matches!(
                        self.peek(),
                        Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                    ) {
                        self.at += 1;
                    }
                    Ok(Json::Number(self.text[start..self.at].to_string()))
                }
                _ => Err(self.error("expected a value")),
            }
        }

        fn word(&mut self, word: &str, value: Json) -> Result<Json, String> {
            if self.text[self.at..].starts_with(word) {
                self.at += word.len();
                Ok(value)
            } else {
                Err(self.error(&format!("expected {word}")))
            }
        }

        fn object(&mut self) -> Result<Json, String> {
            self.expect(b'{')?;
            let mut entries = Vec::new();
            self.space();
            if self.peek() == Some(b'}') {
                self.at += 1;
                return Ok(Json::Object(entries));
            }
            loop {
                self.space();
                let name = self.string()?;
                self.space();
                self.expect(b':')?;
                let value = self.value()?;
                entries.push((name, value));
                self.space();
                match self.peek() {
                    Some(b',') => self.at += 1,
                    Some(b'}') => {
                        self.at += 1;
                        return Ok(Json::Object(entries));
                    }
                    _ => return Err(self.error("expected , or }")),
                }
            }
        }

        fn array(&mut self) -> Result<Json, String> {
            self.expect(b'[')?;
            let mut items = Vec::new();
            self.space();
            if self.peek() == Some(b']') {
                self.at += 1;
                return Ok(Json::Array(items));
            }
            loop {
                items.push(self.value()?);
                self.space();
                match self.peek() {
                    Some(b',') => self.at += 1,
                    Some(b']') => {
                        self.at += 1;
                        return Ok(Json::Array(items));
                    }
                    _ => return Err(self.error("expected , or ]")),
                }
            }
        }

        fn string(&mut self) -> Result<String, String> {
            self.expect(b'"')?;
            let mut out = String::new();
            loop {
                let start = self.at;
                while matches!(self.peek(), Some(byte) if byte != b'"' && byte != b'\\' && byte >= 0x20)
                {
                    self.at += 1;
                }
                out.push_str(&self.text[start..self.at]);
                match self.peek() {
                    Some(b'"') => {
                        self.at += 1;
                        return Ok(out);
                    }
                    Some(b'\\') => {
                        self.at += 1;
                        let escape = self
                            .peek()
                            .ok_or_else(|| self.error("an unfinished escape"))?;
                        self.at += 1;
                        match escape {
                            b'"' => out.push('"'),
                            b'\\' => out.push('\\'),
                            b'/' => out.push('/'),
                            b'b' => out.push('\u{8}'),
                            b'f' => out.push('\u{c}'),
                            b'n' => out.push('\n'),
                            b'r' => out.push('\r'),
                            b't' => out.push('\t'),
                            b'u' => {
                                let first = self.hex()?;
                                let code = if (0xd800..0xdc00).contains(&first) {
                                    if !self.text[self.at..].starts_with("\\u") {
                                        return Err(self.error("a lone surrogate"));
                                    }
                                    self.at += 2;
                                    let second = self.hex()?;
                                    0x10000
                                        + ((first - 0xd800) << 10)
                                        + (second.wrapping_sub(0xdc00) & 0x3ff)
                                } else {
                                    first
                                };
                                out.push(
                                    char::from_u32(code)
                                        .ok_or_else(|| self.error("an invalid escape"))?,
                                );
                            }
                            _ => return Err(self.error("an invalid escape")),
                        }
                    }
                    _ => return Err(self.error("an unfinished string")),
                }
            }
        }

        fn hex(&mut self) -> Result<u32, String> {
            let digits = self
                .text
                .get(self.at..self.at + 4)
                .ok_or_else(|| self.error("a short \\u escape"))?;
            let value =
                u32::from_str_radix(digits, 16).map_err(|_| self.error("an invalid \\u escape"))?;
            self.at += 4;
            Ok(value)
        }
    }
}
