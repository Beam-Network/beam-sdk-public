//! The contract as the tests read it: its schemas (inline object schemas named, as the
//! generator names them), a value of each schema, and where a value departs from its schema.

#![allow(dead_code)]

use std::sync::OnceLock;

use serde_json::{json, Map, Value};

pub const METHODS: [&str; 5] = ["get", "post", "put", "patch", "delete"];

/// The contract as it is written.
pub fn spec_text() -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../specs/agent-api/openapi.json"
    );
    std::fs::read_to_string(path).expect("the contract")
}

/// The contract, its inline object schemas named.
pub fn spec() -> &'static Value {
    static SPEC: OnceLock<Value> = OnceLock::new();
    SPEC.get_or_init(|| {
        let hoisted = crate::codegen::hoisted_spec(&spec_text()).expect("the contract reads");
        serde_json::from_str(&hoisted).expect("the hoisted contract is JSON")
    })
}

pub fn schemas() -> &'static Map<String, Value> {
    spec()["components"]["schemas"].as_object().unwrap()
}

pub fn schema(name: &str) -> &'static Value {
    schemas()
        .get(name)
        .unwrap_or_else(|| panic!("no schema {name}"))
}

fn named(reference: &str) -> &'static Value {
    schema(reference.trim_start_matches("#/components/schemas/"))
}

fn falsy(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Bool(flag) => !flag,
        Value::Number(number) => number.as_f64() == Some(0.0),
        Value::String(text) => text.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(object) => object.is_empty(),
    }
}

/// A value of `schema` with every field set, to check each one is passed through.
pub fn sample(schema: &Value) -> Value {
    sample_at(schema, 0).unwrap_or(Value::Null)
}

fn sample_at(schema: &Value, depth: usize) -> Option<Value> {
    if depth > 24 {
        return None;
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        return sample_at(named(reference), depth + 1);
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    let has_properties = properties.is_some_and(|properties| !properties.is_empty());
    if let Some(options) = schema.get("oneOf").and_then(Value::as_array) {
        if !has_properties {
            return sample_at(&options[0], depth + 1);
        }
    }
    if let Some(value) = schema.get("const") {
        return Some(value.clone());
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        return Some(values[0].clone());
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("string") => Some(json!(
            if schema.get("contentEncoding").and_then(Value::as_str) == Some("base64") {
                "AQ=="
            } else {
                "x"
            }
        )),
        Some("integer") | Some("number") => Some(json!(1)),
        Some("boolean") => Some(json!(true)),
        Some("array") => {
            let empty = json!({});
            let item = sample_at(schema.get("items").unwrap_or(&empty), depth + 1);
            Some(Value::Array(item.into_iter().collect()))
        }
        Some("object") => {
            if !has_properties {
                return Some(match schema.get("additionalProperties") {
                    Some(values) if values.is_object() => {
                        let item = sample_at(values, depth + 1)
                            .filter(|item| !falsy(item))
                            .unwrap_or(json!("x"));
                        json!({ "key": item })
                    }
                    _ => json!({}),
                });
            }
            // A oneOf next to properties names fields that exclude each other: fill the first
            // option's, and leave out the fields only the other options require.
            let options = schema
                .get("oneOf")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let required_of = |option: &Value| -> Vec<String> {
                option
                    .get("required")
                    .and_then(Value::as_array)
                    .map(|names| {
                        names
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default()
            };
            let mut excluded: Vec<String> = options.iter().skip(1).flat_map(required_of).collect();
            if let Some(first) = options.first() {
                let kept = required_of(first);
                excluded.retain(|name| !kept.contains(name));
            }
            let mut value = Map::new();
            for (name, field) in properties.unwrap() {
                if excluded.contains(name) {
                    continue;
                }
                if let Some(item) = sample_at(field, depth + 1) {
                    value.insert(name.clone(), item);
                }
            }
            Some(Value::Object(value))
        }
        _ => Some(json!("x")),
    }
}

/// A value of the schema `name` with every field set, then `fields`.
pub fn full(name: &str, fields: Value) -> Value {
    let mut value = sample(schema(name));
    if let (Value::Object(object), Value::Object(fields)) = (&mut value, fields) {
        for (key, item) in fields {
            object.insert(key, item);
        }
    }
    value
}

/// Where `value` departs from `schema`: unknown or missing fields, wrong types.
pub fn violations(value: &Value, schema: &Value, path: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        return violations(value, named(reference), path);
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    let has_properties = properties.is_some_and(|properties| !properties.is_empty());
    if let Some(options) = schema.get("oneOf").and_then(Value::as_array) {
        if !has_properties {
            if !options
                .iter()
                .any(|option| violations(value, option, path).is_empty())
            {
                out.push(format!("{path} matches no oneOf"));
            }
            return out;
        }
        if let Value::Object(object) = value {
            let matching = options
                .iter()
                .filter(|option| {
                    option
                        .get("required")
                        .and_then(Value::as_array)
                        .is_none_or(|names| {
                            names
                                .iter()
                                .filter_map(Value::as_str)
                                .all(|name| object.contains_key(name))
                        })
                })
                .count();
            if matching != 1 {
                out.push(format!(
                    "{path} matches {matching} oneOf options, not exactly one"
                ));
            }
        }
    }
    if let Some(constant) = schema.get("const") {
        if value != constant {
            out.push(format!("{path} is not {constant}"));
        }
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        if !values.contains(value) {
            out.push(format!("{path} is not one of {values:?}"));
        }
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("object") => {
            let Value::Object(object) = value else {
                out.push(format!("{path} is not an object"));
                return out;
            };
            for name in schema
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                if !object.contains_key(name) {
                    out.push(format!("{path}.{name} is required"));
                }
            }
            let extra = schema.get("additionalProperties");
            for (name, item) in object {
                if let Some(field) = properties.and_then(|properties| properties.get(name)) {
                    out.extend(violations(item, field, &format!("{path}.{name}")));
                } else if has_properties && extra.is_none_or(falsy) {
                    out.push(format!("{path}.{name} is not in the schema"));
                } else if let Some(extra) = extra.filter(|extra| extra.is_object()) {
                    out.extend(violations(item, extra, &format!("{path}.{name}")));
                }
            }
        }
        Some("array") => {
            let Value::Array(items) = value else {
                out.push(format!("{path} is not an array"));
                return out;
            };
            let empty = json!({});
            for (index, item) in items.iter().enumerate() {
                out.extend(violations(
                    item,
                    schema.get("items").unwrap_or(&empty),
                    &format!("{path}[{index}]"),
                ));
            }
        }
        Some("string") if !value.is_string() => out.push(format!("{path} is not a string")),
        Some("integer") if !(value.is_i64() || value.is_u64()) => {
            out.push(format!("{path} is not an integer"))
        }
        Some("number") if !value.is_number() => out.push(format!("{path} is not a number")),
        Some("boolean") if !value.is_boolean() => out.push(format!("{path} is not a boolean")),
        _ => {}
    }
    out
}

/// The path, method and operation object of an `operationId`.
pub fn operation_of(operation_id: &str) -> (String, String, &'static Value) {
    for (path, item) in spec()["paths"].as_object().unwrap() {
        for method in METHODS {
            if let Some(operation) = item.get(method) {
                if operation["operationId"] == operation_id {
                    return (path.clone(), method.to_string(), operation);
                }
            }
        }
    }
    panic!("no operation {operation_id}")
}

/// Every `operationId` of the contract.
pub fn operation_ids() -> Vec<String> {
    let mut ids = Vec::new();
    for item in spec()["paths"].as_object().unwrap().values() {
        for method in METHODS {
            if let Some(operation) = item.get(method) {
                ids.push(operation["operationId"].as_str().unwrap().to_string());
            }
        }
    }
    ids
}

fn resolve(value: &'static Value) -> &'static Value {
    match value.get("$ref").and_then(Value::as_str) {
        Some(reference) => {
            let mut node = spec();
            for part in reference.trim_start_matches("#/").split('/') {
                node = &node[part];
            }
            node
        }
        None => value,
    }
}

/// The schema of an operation's request body.
pub fn body_schema(operation_id: &str) -> Option<&'static Value> {
    let (_, _, operation) = operation_of(operation_id);
    let content = operation.get("requestBody")?.get("content")?.as_object()?;
    content.values().next()?.get("schema")
}

/// The schema of an operation's success answer.
pub fn answer_schema(operation_id: &str) -> Option<&'static Value> {
    let (_, _, operation) = operation_of(operation_id);
    for (code, answer) in operation["responses"].as_object().unwrap() {
        if code.starts_with('2') {
            let content = resolve(answer).get("content")?.as_object()?;
            return content.values().next()?.get("schema");
        }
    }
    None
}
