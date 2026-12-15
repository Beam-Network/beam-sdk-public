#!/usr/bin/env python3
"""Generates the Agent API models and operation table from the contract.

    python scripts/agent_api_codegen.py           write the files
    python scripts/agent_api_codegen.py --check   fail when the files are not what the contract gives

Reads specs/agent-api/openapi.json (the Beam Agent API, OpenAPI 3.1) and writes, under
beam_network_sdk/agent_api/:

- models.py: one pydantic model per schema, with the contract's JSON field names, types and
  required fields. A request schema that refuses unknown fields refuses them here too; an answer
  keeps the fields added after this contract. An array the agent sends as null reads as [].
- operations.py: one entry per operation (method, path, stability, capability, idempotency, query
  parameters, body and answer).

The output goes through ``ruff format``, so ruff must be installed (the dev extra has it).
"""

from __future__ import annotations

import json
import keyword
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

PACKAGE = Path(__file__).resolve().parent.parent
SPEC_PATH = PACKAGE.parent.parent / "specs" / "agent-api" / "openapi.json"
OUTPUT_DIR = PACKAGE / "beam_network_sdk" / "agent_api"
METHODS = ("get", "post", "put", "patch", "delete")
SCHEMA_PREFIX = "#/components/schemas/"
NDJSON = "application/x-ndjson"
HEADER = (
    "# Generated from specs/agent-api/openapi.json by scripts/agent_api_codegen.py. Do not edit:\n"
    "# run `python scripts/agent_api_codegen.py` after the contract changes.\n"
)
# Field names a model cannot use as attributes: Python keywords and pydantic's own names.
RESERVED = {"copy", "dict", "json", "schema", "construct", "validate"}
# Answer fields the contract requires that an agent of the same local API may still leave out:
# they came with a later lot, so an older agent's answer lacks them. Their models make them
# optional (None when absent: "not said", never False).
READ_OPTIONAL_FIELDS = {
    "content_verified": "agents before the Room platform's keeper (RP5b) do not send it",
}
# The keywords that constrain a schema's type; a schema with none of them takes any JSON value.
TYPE_KEYWORDS = {"$ref", "oneOf", "const", "enum", "type"}


def is_success(code: str) -> bool:
    """A success status: 2xx, and 101 for an operation whose connection becomes a byte stream."""
    return code.startswith("2") or code == "101"


def ref_name(ref: str) -> str:
    if not ref.startswith(SCHEMA_PREFIX):
        raise ValueError(f"unsupported $ref {ref}")
    return ref[len(SCHEMA_PREFIX) :]


def resolve(spec: dict[str, Any], value: dict[str, Any]) -> dict[str, Any]:
    """A parameter, response or header, its ``$ref`` followed."""
    ref = value.get("$ref")
    if not ref:
        return value
    _, _, kind, name = ref.split("/")
    resolved: dict[str, Any] = spec["components"][kind][name]
    return resolved


def references(spec: dict[str, Any], value: Any, found: set[str]) -> set[str]:
    """The schema names ``value`` reaches, through references."""
    if isinstance(value, dict):
        ref = value.get("$ref")
        if isinstance(ref, str):
            if ref.startswith(SCHEMA_PREFIX):
                name = ref_name(ref)
                if name not in found:
                    found.add(name)
                    references(spec, spec["components"]["schemas"][name], found)
            else:
                references(spec, resolve(spec, value), found)
        for item in value.values():
            references(spec, item, found)
    elif isinstance(value, list):
        for item in value:
            references(spec, item, found)
    return found


def request_only(spec: dict[str, Any]) -> set[str]:
    """The schemas only request bodies use: strict, and typed with their enums."""
    requests: set[str] = set()
    answers: set[str] = set()
    for item in spec["paths"].values():
        for method in METHODS:
            operation = item.get(method)
            if not operation:
                continue
            if "requestBody" in operation:
                references(spec, operation["requestBody"], requests)
            references(spec, operation["responses"], answers)
    return requests - answers


def type_of(schema: dict[str, Any] | None, typed_enums: bool = False, prefix: str = "") -> str:
    """The Python type of a JSON Schema; ``prefix`` qualifies schema names (``models.``)."""
    if not schema or not TYPE_KEYWORDS.intersection(schema):
        # No type keyword (``{}``, or only a description): any JSON value.
        return "Any"
    if "$ref" in schema:
        return prefix + ref_name(schema["$ref"])
    if "oneOf" in schema:
        return " | ".join(type_of(option, typed_enums, prefix) for option in schema["oneOf"])
    if "const" in schema:
        return f"Literal[{schema['const']!r}]"
    if "enum" in schema:
        if typed_enums:
            return f"Literal[{', '.join(repr(value) for value in schema['enum'])}]"
        return "str"
    kind = schema.get("type")
    if kind == "string":
        return "str"
    if kind == "integer":
        return "int"
    if kind == "number":
        return "float"
    if kind == "boolean":
        return "bool"
    if kind == "array":
        return f"list[{type_of(schema.get('items'), typed_enums, prefix)}]"
    if kind == "object":
        if schema.get("properties"):
            raise ValueError("inline object schemas are not supported; name them in components")
        values = schema.get("additionalProperties")
        item = type_of(values, typed_enums, prefix) if isinstance(values, dict) else "Any"
        return f"dict[str, {item}]"
    raise ValueError(f"unsupported schema {json.dumps(schema)[:120]}")


def attribute(name: str) -> str:
    """The attribute of a JSON field: the name itself, or ``name_`` for a reserved word."""
    if keyword.iskeyword(name) or name in RESERVED or name.startswith("model_"):
        return f"{name}_"
    return name


def docstring(text: str | None, indent: str) -> list[str]:
    if not text:
        return []
    body = text.strip().replace("\\", "\\\\").replace('"""', '\\"\\"\\"')
    if body.endswith('"'):
        body += " "
    lines = body.split("\n")
    if len(lines) == 1:
        return [f'{indent}"""{lines[0]}"""']
    return [
        f'{indent}"""{lines[0]}',
        *[f"{indent}{line}" if line else "" for line in lines[1:]],
        f'{indent}"""',
    ]


def models_file(spec: dict[str, Any]) -> str:
    schemas = spec["components"]["schemas"]
    strict = request_only(spec)
    info = spec["info"]
    out = [
        HEADER,
        f'"""The schemas of the Beam Agent API {info["version"]} (local API '
        f"{info['x-beam-local-api-version']}).",
        "",
        "Every request body, answer and stream line, with the contract's JSON field names (a field",
        "named after a Python keyword is an attribute with a trailing underscore, its JSON name the",
        "alias). Answers keep the fields added after this contract; requests refuse unknown fields,",
        "as the agent does. An array the agent sends as null reads as an empty list.",
        '"""',
        "",
        "from __future__ import annotations",
        "",
        "import base64",
        "from typing import Annotated, Any, Literal",
        "",
        "from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator",
        "",
        "",
        "def _list_or_empty(value: Any) -> Any:",
        "    return [] if value is None else value",
        "",
        "",
        "class AgentModel(BaseModel):",
        '    """A schema of the Agent API: an answer, keeping fields added after the contract."""',
        "",
        '    model_config = ConfigDict(extra="allow", populate_by_name=True)',
        "",
        "",
        "class AgentRequest(AgentModel):",
        '    """A request body of the Agent API: an unknown field is refused, as the agent does."""',
        "",
        '    model_config = ConfigDict(extra="forbid")',
        "",
    ]
    names = sorted(schemas)
    for name in names:
        schema = schemas[name]
        typed = name in strict
        out.append("")
        if not schema.get("properties"):
            out.append(f"{name} = {type_of(schema, typed)}")
            out.extend(docstring(schema.get("description"), ""))
            out.append("")
            continue
        base = (
            "AgentRequest"
            if typed and schema.get("additionalProperties") is False
            else "AgentModel"
        )
        out.append(f"class {name}({base}):")
        out.extend(docstring(schema.get("description"), "    ") or [f'    """{name}."""'])
        out.append("")
        required = set(schema.get("required", []))
        if not typed:
            required -= set(READ_OPTIONAL_FIELDS)
        for field, value in schema["properties"].items():
            kind = type_of(value, typed)
            array = value.get("type") == "array"
            if array and field in required:
                kind = f"Annotated[{kind}, BeforeValidator(_list_or_empty)]"
            elif array:
                # Absent: None; sent as null: [] (the agent writes an empty array as null).
                kind = f"Annotated[{kind} | None, BeforeValidator(_list_or_empty)]"
            name_ = attribute(field)
            alias = f'alias="{field}"' if name_ != field else ""
            if field in required:
                default = f" = Field({alias})" if alias else ""
                # The agent writes a required nested object or map it has none of as null (a Go
                # pointer or map without omitempty): an answer reads it as None.
                nullable = not typed and (
                    "$ref" in value or "oneOf" in value or value.get("type") == "object"
                )
                out.append(f"    {name_}: {kind}{' | None' if nullable else ''}{default}")
            else:
                default = f" = Field(default=None, {alias})" if alias else " = None"
                out.append(f"    {name_}: {kind}{'' if array else ' | None'}{default}")
            description = value.get("description")
            if field in READ_OPTIONAL_FIELDS and field in schema.get("required", []) and not typed:
                note = f"Optional when read: {READ_OPTIONAL_FIELDS[field]}; None means not said."
                description = f"{description}\n\n{note}" if description else note
            out.extend(docstring(description, "    "))
        branches = schema.get("oneOf")
        if branches:
            # "Exactly one of": the fields each option requires exclude each other.
            groups = [option["required"] for option in branches]
            if any(set(option) - {"required"} for option in branches):
                raise ValueError(f"{name}: a oneOf option other than required fields")
            out += [
                "",
                '    @model_validator(mode="after")',
                f"    def _exactly_one(self) -> {name}:",
                f"        groups = {groups!r}",
                "        present = [",
                "            group",
                "            for group in groups",
                "            if all(getattr(self, field) is not None for field in group)",
                "        ]",
                "        if len(present) != 1:",
                "            names = ' or '.join('+'.join(group) for group in groups)",
                f"            raise ValueError(f'{name} takes exactly one of {{names}}')",
                "        return self",
            ]
        payload = schema["properties"].get("payload")
        if payload and payload.get("contentEncoding") == "base64":
            out += [
                "",
                "    @property",
                "    def data(self) -> bytes:",
                '        """The payload, decoded."""',
                '        return base64.b64decode(self.payload or "")',
            ]
        out.append("")
    out.append("")
    classes = [name for name in names if schemas[name].get("properties")]
    out.append(f"for _model in ({', '.join(classes)}):")
    out.append("    _model.model_rebuild()")
    out.append("")
    out.append(f"__all__ = {['AgentModel', 'AgentRequest', *names]!r}")
    return "\n".join(out) + "\n"


def envelope_field(
    spec: dict[str, Any], schema: dict[str, Any] | None, stream: bool
) -> tuple[str, dict[str, Any]] | None:
    """The field of a one-field envelope the client returns instead of the envelope."""
    if stream or not schema or "$ref" not in schema:
        return None
    named = spec["components"]["schemas"][ref_name(schema["$ref"])]
    properties = list(named.get("properties", {}).items())
    if len(properties) != 1:
        return None
    field, value = properties[0]
    if field not in named.get("required", []):
        return None
    if "$ref" in value or "oneOf" in value or value.get("type") == "array":
        return field, value
    return None


def describe_operations(spec: dict[str, Any]) -> dict[str, dict[str, Any]]:
    operations: dict[str, dict[str, Any]] = {}
    for path, item in spec["paths"].items():
        for method in METHODS:
            operation = item.get(method)
            if not operation:
                continue
            parameters = [
                resolve(spec, value)
                for value in [*item.get("parameters", []), *operation.get("parameters", [])]
            ]
            success = [
                (code, resolve(spec, answer))
                for code, answer in operation["responses"].items()
                if is_success(code)
            ]
            content = success[0][1].get("content") or {}
            media, answer = next(iter(content.items()), (None, {}))
            schema = answer.get("schema")
            stream = media == NDJSON
            # An answer that is JSON by default and NDJSON when asked (``stream``): the line.
            lines = None if stream else (content.get(NDJSON) or {}).get("schema")
            envelope = envelope_field(spec, schema, stream)
            response = None
            response_type = None
            if media == "application/octet-stream":
                response = "binary"
            elif schema:
                response = type_of(envelope[1] if envelope else schema)
                response_type = type_of(envelope[1] if envelope else schema, prefix="models.")
            body = operation.get("requestBody")
            body_schema = next(iter((body or {}).get("content", {}).values()), {}).get("schema")
            response_schema = None
            if schema and "$ref" in schema:
                response_schema = ref_name(schema["$ref"])
            operations[operation["operationId"]] = {
                "method": method.upper(),
                "path": path,
                "stability": operation["x-beam-stability"],
                "capability": operation.get("x-beam-capability"),
                "idempotent": any(
                    value["in"] == "header" and value["name"] == "Idempotency-Key"
                    for value in parameters
                ),
                "stream": stream,
                "upgrade": any(code == "101" for code, _ in success),
                "media": media,
                "query": tuple(value["name"] for value in parameters if value["in"] == "query"),
                "headers": tuple(value["name"] for value in parameters if value["in"] == "header"),
                "body": type_of(body_schema) if body_schema else None,
                "body_required": bool(body and body.get("required")),
                "response": response,
                "response_schema": response_schema,
                "unwrap": envelope[0] if envelope else None,
                "stream_line": type_of(lines) if lines else None,
                "status": tuple(int(code) for code, _ in success),
                "_response_type": response_type,
                "_stream_line_type": type_of(lines, prefix="models.") if lines else None,
                "_body_type": type_of(body_schema, prefix="models.") if body_schema else None,
            }
    return operations


def operations_file(spec: dict[str, Any]) -> str:
    info = spec["info"]
    operations = describe_operations(spec)
    out = [
        HEADER,
        '"""The operations of the Beam Agent API, by ``operationId``."""',
        "",
        "from __future__ import annotations",
        "",
        "from dataclasses import dataclass",
        "from typing import Any",
        "",
        "from beam_network_sdk.agent_api import models",
        "",
        f'AGENT_API_CONTRACT_VERSION = "{info["version"]}"',
        '"""The version of the contract this SDK was generated from."""',
        f"AGENT_API_VERSION = {info['x-beam-local-api-version']}",
        '"""The local API version the client negotiates (``Beam-Local-API-Min`` and ``-Max``)."""',
        "",
        "",
        "@dataclass(frozen=True)",
        "class AgentApiOperation:",
        '    """One operation of the contract."""',
        "",
        "    method: str",
        "    path: str",
        "    stability: str",
        '    """``stable``, or ``experimental``: served only while the status lists ``capability``."""',
        "    capability: str | None",
        "    idempotent: bool",
        '    """The operation takes an ``Idempotency-Key`` header."""',
        "    stream: bool",
        '    """The answer is an NDJSON stream of ``response`` lines."""',
        "    upgrade: bool",
        '    """The success answer is 101 Switching Protocols: the connection becomes a byte stream."""',
        "    media: str | None",
        '    """The media type of the success answer (sent as ``Accept``)."""',
        "    query: tuple[str, ...]",
        "    headers: tuple[str, ...]",
        "    body: str | None",
        '    """The request body\'s schema, or None when the operation takes none."""',
        "    body_required: bool",
        '    """The body must be sent (``{}`` when no field applies)."""',
        "    response: str | None",
        '    """The answer\'s type: a schema, ``binary`` for raw bytes; with ``unwrap``, that field\'s."""',
        "    response_schema: str | None",
        '    """The answer\'s schema as the agent sends it."""',
        "    unwrap: str | None",
        '    """The one field of an answer envelope the client returns instead of the envelope."""',
        "    stream_line: str | None",
        '    """The NDJSON line the operation answers instead of ``response`` when asked (``stream``)."""',
        "    status: tuple[int, ...]",
        "",
        "",
        "AGENT_API_OPERATIONS: dict[str, AgentApiOperation] = {",
    ]
    for operation_id in sorted(operations):
        fields = ", ".join(
            f"{key}={value!r}"
            for key, value in operations[operation_id].items()
            if not key.startswith("_")
        )
        out.append(f'    "{operation_id}": AgentApiOperation({fields}),')
    out += [
        "}",
        "",
        "# The type each operation answers (a stream: its line), as the client returns it.",
        "AGENT_API_RESPONSE_TYPES: dict[str, Any] = {",
    ]
    for operation_id in sorted(operations):
        kind = operations[operation_id]["_response_type"]
        if kind:
            out.append(f'    "{operation_id}": {kind},')
    out += [
        "}",
        "",
        "# The line of each operation that answers an NDJSON stream when asked for one (``stream``).",
        "AGENT_API_STREAM_LINE_TYPES: dict[str, Any] = {",
    ]
    for operation_id in sorted(operations):
        kind = operations[operation_id]["_stream_line_type"]
        if kind:
            out.append(f'    "{operation_id}": {kind},')
    out += [
        "}",
        "",
        "# The request body type of each operation that takes one.",
        "AGENT_API_BODY_TYPES: dict[str, Any] = {",
    ]
    for operation_id in sorted(operations):
        kind = operations[operation_id]["_body_type"]
        if kind:
            out.append(f'    "{operation_id}": {kind},')
    out.append("}")
    return "\n".join(out) + "\n"


def ruff_format(text: str, name: str) -> str:
    result = subprocess.run(
        [sys.executable, "-m", "ruff", "format", "--stdin-filename", name, "-"],
        input=text,
        capture_output=True,
        text=True,
        cwd=PACKAGE,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"ruff format failed on {name}: {result.stderr}")
    return result.stdout


def generate(spec: dict[str, Any]) -> dict[str, str]:
    """The generated files, by name."""
    return {
        "models.py": ruff_format(models_file(spec), "models.py"),
        "operations.py": ruff_format(operations_file(spec), "operations.py"),
    }


def pascal(name: str) -> str:
    return re.sub(r"(^|[_-])([a-z0-9])", lambda match: match.group(2).upper(), name)


def name_inline_schemas(spec: dict[str, Any]) -> dict[str, Any]:
    """Names the contract's inline object schemas in ``components.schemas``.

    A property's object is ``<Schema><Property>``, an array property's item
    ``<Schema><Property>Item``, a success answer's object ``<OperationId>Response``: the names
    the TypeScript codegen gives them. The contract itself is not changed on disk.
    """
    schemas: dict[str, Any] = spec["components"]["schemas"]

    def hoist(schema: Any, name: str) -> Any:
        if not isinstance(schema, dict) or schema.get("type") != "object":
            return schema
        if not schema.get("properties"):
            return schema
        if name in schemas:
            raise ValueError(f"the inline schema {name} collides with a named schema")
        schemas[name] = schema
        return {"$ref": SCHEMA_PREFIX + name}

    for name in list(schemas):
        properties = schemas[name].get("properties") or {}
        for field, value in list(properties.items()):
            prop = name + pascal(field)
            if value.get("type") == "array":
                value["items"] = hoist(value.get("items"), prop + "Item")
            else:
                properties[field] = hoist(value, prop)
    for item in spec["paths"].values():
        for method in METHODS:
            operation = item.get(method)
            if not operation:
                continue
            for code, answer in operation["responses"].items():
                if not is_success(code):
                    continue
                for media in (answer.get("content") or {}).values():
                    media["schema"] = hoist(
                        media.get("schema"), pascal(operation["operationId"]) + "Response"
                    )
    return spec


def read_spec() -> dict[str, Any]:
    """The contract, with its inline object schemas named (``name_inline_schemas``)."""
    spec: dict[str, Any] = json.loads(SPEC_PATH.read_text(encoding="utf-8"))
    return name_inline_schemas(spec)


def main(argv: list[str]) -> int:
    check = "--check" in argv
    stale = 0
    for name, text in generate(read_spec()).items():
        target = OUTPUT_DIR / name
        current = target.read_text(encoding="utf-8") if target.exists() else None
        if current == text:
            continue
        if check:
            print(
                f"{target.relative_to(PACKAGE)} is stale: run python scripts/agent_api_codegen.py"
            )
            stale += 1
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
            print(f"wrote {target.relative_to(PACKAGE)}")
    return 1 if stale else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
