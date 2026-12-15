"""The Agent API client against its contract, specs/agent-api/openapi.json.

Like the agent's own spec test: every schema has a model with its fields and required fields,
every operation has a method, and each method sends what the contract documents (method, path,
query, headers, idempotency, body) and reads what it answers.
"""

from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any, get_args, get_origin
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ValidationError

from beam_network_sdk.agent_api import (
    AGENT_API_OPERATIONS,
    AGENT_API_VERSION,
    AgentAPIError,
    AgentCapabilityUnavailableError,
    AgentStream,
    BeamLocalAgentClient,
    ObjectDownload,
    RoomStream,
    models,
)
from beam_network_sdk.agent_api.client import is_model, snake
from beam_network_sdk.agent_api.operations import AGENT_API_RESPONSE_TYPES

SCRIPTS = Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS))
import agent_api_codegen  # noqa: E402

SPEC = agent_api_codegen.read_spec()
SCHEMAS: dict[str, Any] = SPEC["components"]["schemas"]
METHODS = ("get", "post", "put", "patch", "delete")
IDS = {
    "room_id": "btr_room_r",
    "channel_id": "btr_channel_c",
    "member_id": "btr_member_m",
    "invitation_id": "btr_invitation_i",
    # IDs a path must encode: a client that skips the encoding, or encodes twice, fails.
    "role_id": "role a+b?c",
    "grant_id": "btr_grant_g",
    "publication_id": "btr_pub_p",
    "transfer_id": "btr_transfer_t",
    "consumer": "triage",
    "token_id": "my token#1",
    "request_id": "req-1",
    # A method name and a state key travel as one segment, a / as %2F.
    "method": "embed/v1",
    "key": "notes/a b",
    "listener_id": "sl_1",
    "name": "db.main",
    "state": "notes",
    "lock": "leader",
    "backfill_id": "bf_1",
    "group": "search",
}
NDJSON = "application/x-ndjson"
SINCE = "2026-12-12T09:30:00Z"
ALL_CAPABILITIES = sorted(
    {op.capability for op in AGENT_API_OPERATIONS.values() if op.capability}
    | {"btr.webhook.host.exec"}
)

# The client's public methods that are not an operation of the contract.
HELPERS = {
    "aclose",
    "capabilities",
    "has_capability",
    "new_idempotency_key",
    "publish",
    "listen",
    "history",
    "history_pages",
    "connect_with_invitation",
    "request",
}

# The calls that set query parameters, and the query each sends.
QUERY_CALLS: dict[str, tuple[dict[str, Any], str]] = {
    "getChannelHistory": (
        {"since": "btr_pub_1", "since_seq": 7, "limit": 5},
        "since=btr_pub_1&since_seq=7&limit=5",
    ),
    "listWhisperHistory": (
        {"since": SINCE, "limit": 10},
        f"since={quote(SINCE, safe='')}&limit=10",
    ),
    "listenMessages": (
        {
            "retention": "receiver_local",
            "persistence_backend": "local-encrypted",
            "history": True,
            "since": SINCE,
            "since_seq": 7,
            "relay_id": "relay-a",
            "standby_relay_id": "relay-b",
            "replace_primary": True,
        },
        "retention=receiver_local&persistence_backend=local-encrypted&history=true"
        f"&since={quote(SINCE, safe='')}&since_seq=7&relay_id=relay-a&standby_relay_id=relay-b"
        "&replace_primary=true",
    ),
    "listenWhispers": (
        {
            "member_id": "btr_member_m",
            "history": True,
            "since": datetime.fromisoformat(SINCE.replace("Z", "+00:00")),
        },
        f"member_id=btr_member_m&history=true&since={quote(SINCE, safe='')}",
    ),
    "readEventInbox": (
        {
            "wait": 1,
            "limit": 5,
            "mentions": "me",
            "whispers": False,
            "rooms": ["btr_room_r", "btr_room_s"],
            "since": SINCE,
        },
        "consumer=triage&wait=1s&limit=5&mentions=me&whispers=false"
        f"&rooms=btr_room_r%2Cbtr_room_s&since={quote(SINCE, safe='')}",
    ),
    "streamEvents": (
        {"rooms": ["btr_room_r"], "types": ["message", "whisper"], "mentions": "me", "since": "e1"},
        "rooms=btr_room_r&types=message%2Cwhisper&mentions=me&since=e1",
    ),
    "readInboxObject": ({"range": "bytes=0-1"}, ""),
    "acceptRoomStream": ({"wait_seconds": 5}, "wait_seconds=5"),
    "roomCapabilities": ({"method": "embed/v1"}, "method=embed%2Fv1"),
    "incomingRequests": (
        {"methods": ["embed/v1", "rank"], "wait": 10, "max": 4, "stream": True},
        "method=embed%2Fv1%2Crank&wait=10&max=4&stream=true",
    ),
    "appMemberRoomCapabilities": ({"method": "embed/v1"}, "method=embed%2Fv1"),
    "appMemberIncomingRequests": (
        {"methods": ["embed/v1", "rank"], "wait": 10, "max": 4, "stream": True},
        "method=embed%2Fv1%2Crank&wait=10&max=4&stream=true",
    ),
    "deleteDatabaseConsent": ({"member_id": "btr_member_m"}, "member_id=btr_member_m"),
    "listStateKeys": (
        {"prefix": "notes/", "after": "notes/a", "limit": 50},
        "prefix=notes%2F&after=notes%2Fa&limit=50",
    ),
    "deleteStateKey": (
        {"if_version": 3, "op_id": "sop_1", "wait_ms": 500},
        "if_version=3&op_id=sop_1&wait_ms=500",
    ),
    "listDriveFiles": ({"prefix": "docs/"}, "prefix=docs%2F"),
    "deleteDriveFile": (
        {"path": "docs/a b.md", "base_version": 2},
        "path=docs%2Fa+b.md&base_version=2",
    ),
    "listDriveVersions": ({"path": "docs/a b.md"}, "path=docs%2Fa+b.md"),
}


class UpgradedStream:
    """The connection a recorded upgrade hands over: it ends at once."""

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return b""

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        return None

    async def aclose(self) -> None:
        return None

    def get_extra_info(self, info: str) -> Any:
        return None


def schema_named(ref: str) -> dict[str, Any]:
    return SCHEMAS[agent_api_codegen.ref_name(ref)]  # type: ignore[no-any-return]


def sample(schema: dict[str, Any], depth: int = 0) -> Any:
    """A value of ``schema`` with every field set, to check each one is passed through."""
    if depth > 24:
        return None
    if "$ref" in schema:
        return sample(schema_named(schema["$ref"]), depth + 1)
    if "oneOf" in schema and not schema.get("properties"):
        return sample(schema["oneOf"][0], depth + 1)
    if "const" in schema:
        return schema["const"]
    if "enum" in schema:
        return schema["enum"][0]
    kind = schema.get("type")
    if kind == "string":
        return "AQ==" if schema.get("contentEncoding") == "base64" else "x"
    if kind in ("integer", "number"):
        return 1
    if kind == "boolean":
        return True
    if kind == "array":
        item = sample(schema.get("items") or {}, depth + 1)
        return [] if item is None else [item]
    if kind == "object":
        if not schema.get("properties"):
            values = schema.get("additionalProperties")
            return {"key": sample(values, depth + 1) or "x"} if isinstance(values, dict) else {}
        # A oneOf next to properties names fields that exclude each other: fill the first
        # option's, and leave out the fields only the other options require.
        options = schema.get("oneOf", [])
        excluded = {name for option in options[1:] for name in option.get("required", [])}
        excluded -= set(options[0].get("required", [])) if options else set()
        value = {}
        for name, field in schema["properties"].items():
            if name in excluded:
                continue
            item = sample(field, depth + 1)
            if item is not None:
                value[name] = item
        return value
    return "x"


def violations(value: Any, schema: dict[str, Any], path: str = "$") -> list[str]:
    """Where ``value`` departs from ``schema``: unknown or missing fields, wrong types."""
    out: list[str] = []
    if "$ref" in schema:
        return violations(value, schema_named(schema["$ref"]), path)
    if "oneOf" in schema and not schema.get("properties"):
        if not any(not violations(value, option, path) for option in schema["oneOf"]):
            out.append(f"{path} matches no oneOf")
        return out
    if "oneOf" in schema and isinstance(value, dict):
        matching = [o for o in schema["oneOf"] if all(n in value for n in o.get("required", []))]
        if len(matching) != 1:
            out.append(f"{path} matches {len(matching)} oneOf options, not exactly one")
    if "const" in schema and value != schema["const"]:
        out.append(f"{path} is not {schema['const']!r}")
    if "enum" in schema and value not in schema["enum"]:
        out.append(f"{path} is not one of {schema['enum']}")
    kind = schema.get("type")
    if kind == "object":
        if not isinstance(value, dict):
            return [*out, f"{path} is not an object"]
        for name in schema.get("required", []):
            if name not in value:
                out.append(f"{path}.{name} is required")
        properties = schema.get("properties") or {}
        extra = schema.get("additionalProperties")
        for name, item in value.items():
            if name in properties:
                out += violations(item, properties[name], f"{path}.{name}")
            elif properties and not extra:
                out.append(f"{path}.{name} is not in the schema")
            elif isinstance(extra, dict):
                out += violations(item, extra, f"{path}.{name}")
    elif kind == "array":
        if not isinstance(value, list):
            return [*out, f"{path} is not an array"]
        for index, item in enumerate(value):
            out += violations(item, schema.get("items") or {}, f"{path}[{index}]")
    elif kind == "string" and not isinstance(value, str):
        out.append(f"{path} is not a string")
    elif kind == "integer" and (isinstance(value, bool) or not isinstance(value, int)):
        out.append(f"{path} is not an integer")
    elif kind == "number" and (isinstance(value, bool) or not isinstance(value, (int, float))):
        out.append(f"{path} is not a number")
    elif kind == "boolean" and not isinstance(value, bool):
        out.append(f"{path} is not a boolean")
    return out


def operation_of(operation_id: str) -> tuple[str, str, dict[str, Any]]:
    for path, item in SPEC["paths"].items():
        for method in METHODS:
            if item.get(method, {}).get("operationId") == operation_id:
                return path, method, item[method]
    raise KeyError(operation_id)


def body_schema(operation_id: str) -> dict[str, Any] | None:
    _, _, operation = operation_of(operation_id)
    content = (operation.get("requestBody") or {}).get("content")
    return next(iter(content.values()))["schema"] if content else None


def answer_schema(operation_id: str) -> dict[str, Any] | None:
    _, _, operation = operation_of(operation_id)
    for code, answer in operation["responses"].items():
        if code.startswith("2"):
            content = agent_api_codegen.resolve(SPEC, answer).get("content") or {}
            return next(iter(content.values()), {}).get("schema")
    return None


def operation_for(method: str, path: str) -> str:
    import re

    for operation_id, operation in AGENT_API_OPERATIONS.items():
        pattern = "^" + re.sub(r"\{[a-z_]+\}", "[^/]+", operation.path) + "$"
        if operation.method == method and re.match(pattern, path):
            return operation_id
    raise KeyError(f"{method} {path}")


def recording_client(
    capabilities: list[str] | None = None, client_name: str = "conformance/1.0.0"
) -> tuple[BeamLocalAgentClient, list[httpx.Request]]:
    """A client whose transport records each request and answers it with a full sample."""
    requests: list[httpx.Request] = []
    served = ALL_CAPABILITIES if capabilities is None else capabilities

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        path = request.url.raw_path.decode().split("?")[0]
        if path == "/v1/status":
            status = sample(SCHEMAS["Status"]) | {"capabilities": served}
            return httpx.Response(200, json=status)
        operation_id = operation_for(request.method, path)
        operation = AGENT_API_OPERATIONS[operation_id]
        if operation.stream or (
            operation.stream_line and request.headers["accept"].startswith(NDJSON)
        ):
            return httpx.Response(
                200,
                headers={"content-type": "application/x-ndjson", "beam-stream-ready": "true"},
                content=b"",
            )
        if operation.response == "binary":
            return httpx.Response(
                206, headers={"content-type": "application/octet-stream"}, content=b"\x01\x02"
            )
        if operation.upgrade:
            return httpx.Response(
                101,
                headers={"upgrade": "beam-room-stream/1", "beam-stream-id": "s1"},
                extensions={"network_stream": UpgradedStream()},
            )
        if operation.status[0] == 204:
            return httpx.Response(204)
        schema = answer_schema(operation_id)
        body = sample(schema) if schema else {}
        if operation.unwrap and operation.response and operation.response.startswith("list["):
            body = {
                operation.unwrap: None
            }  # the contract lets the agent send an empty array as null
        return httpx.Response(operation.status[0], json=body)

    client = BeamLocalAgentClient(transport=httpx.MockTransport(handle), client_name=client_name)
    return client, requests


async def call(client: BeamLocalAgentClient, operation_id: str, body: Any) -> Any:
    """One call of an operation: path IDs from IDS, the query of QUERY_CALLS, the body given."""
    path, _, _ = operation_of(operation_id)
    import re

    args: list[Any] = [IDS[name] for name in re.findall(r"\{([a-z_]+)\}", path)]
    if operation_id == "readEventInbox":
        args.append(IDS["consumer"])  # a query parameter, the method's first argument
    kwargs = dict(QUERY_CALLS.get(operation_id, ({}, ""))[0])
    method = getattr(client, snake(operation_id))
    if operation_id == "moveWebhookHost":
        args.append(body["host_member_id"])
    elif body is not None:
        args.append(body)
    result = await method(*args, **kwargs)
    if hasattr(result, "aclose") and hasattr(result, "__aiter__"):  # AgentStream, RoomStream
        await result.aclose()
    elif hasattr(result, "read"):
        await result.read()
    return result


class GeneratedCodeTests(unittest.TestCase):
    def test_generated_files_are_what_the_contract_gives(self) -> None:
        for name, text in agent_api_codegen.generate(SPEC).items():
            current = (agent_api_codegen.OUTPUT_DIR / name).read_text(encoding="utf-8")
            self.assertEqual(
                current, text, f"{name} is stale: run python scripts/agent_api_codegen.py"
            )
        self.assertEqual(AGENT_API_VERSION, SPEC["info"]["x-beam-local-api-version"])
        self.assertEqual(AGENT_API_VERSION, 14)

    def test_every_schema_has_a_model_with_its_fields_and_required_fields(self) -> None:
        strict = agent_api_codegen.request_only(SPEC)
        for name, schema in SCHEMAS.items():
            self.assertTrue(hasattr(models, name), f"schema {name} has no model")
            model = getattr(models, name)
            if not schema.get("properties"):
                continue
            self.assertTrue(issubclass(model, BaseModel), name)
            fields = {(field.alias or key): field for key, field in model.model_fields.items()}
            self.assertEqual(
                set(fields), set(schema["properties"]), f"{name} has the schema's fields"
            )
            required = set(schema.get("required", []))
            if name not in strict:
                # A field an older agent may leave out is optional when read.
                required -= set(agent_api_codegen.READ_OPTIONAL_FIELDS)
            for field_name, field in fields.items():
                self.assertEqual(
                    field.is_required(), field_name in required, f"{name}.{field_name}"
                )

    def test_a_request_refuses_unknown_fields_and_an_answer_keeps_them(self) -> None:
        with self.assertRaises(ValidationError):
            models.CreateRoomRequest.model_validate(
                sample(SCHEMAS["CreateRoomRequest"]) | {"bogus": 1}
            )
        status = models.Status.model_validate(sample(SCHEMAS["Status"]) | {"added_later": 1})
        self.assertEqual(status.model_extra, {"added_later": 1})

    def test_a_request_whose_fields_exclude_each_other_takes_exactly_one(self) -> None:
        models.PublishRequest(literal="hi")
        models.WhisperRequest(payload_base64="AQ==", content_type="application/octet-stream")
        for bad in ({"content_type": "text/plain"}, {"literal": "hi", "payload_base64": "AQ=="}):
            with self.assertRaises(ValidationError):
                models.PublishRequest.model_validate(bad)

    def test_every_operation_has_a_method_and_nothing_else_is_public_but_the_helpers(self) -> None:
        ids = [
            item[method]["operationId"]
            for item in SPEC["paths"].values()
            for method in METHODS
            if method in item
        ]
        self.assertEqual(len(ids), 161)
        self.assertEqual(set(ids), set(AGENT_API_OPERATIONS))
        public = {
            name
            for name in dir(BeamLocalAgentClient)
            if not name.startswith("_") and callable(getattr(BeamLocalAgentClient, name))
        }
        self.assertEqual(public - HELPERS, {snake(operation_id) for operation_id in ids})


class OperationTests(unittest.IsolatedAsyncioTestCase):
    async def test_each_operation_sends_what_the_contract_documents(self) -> None:
        for operation_id in sorted(AGENT_API_OPERATIONS):
            with self.subTest(operation_id):
                await self._check(operation_id)

    async def _check(self, operation_id: str) -> None:
        operation = AGENT_API_OPERATIONS[operation_id]
        path, method, _ = operation_of(operation_id)
        schema = body_schema(operation_id)
        body = sample(schema) if schema else None
        client, requests = recording_client()
        async with client:
            result = await call(client, operation_id, body)
        self._check_answer(operation_id, result)

        needs_status = operation.stability == "experimental" or (
            operation_id == "acceptHostedWebhook" and body and body.get("exec")
        )
        sent = (
            requests
            if operation_id == "getStatus"
            else [r for r in requests if r.url.path != "/v1/status"]
        )
        self.assertEqual(
            len(requests) - len(sent),
            1 if needs_status else 0,
            "reads the status first only when needed",
        )
        self.assertEqual(len(sent), 1)
        request = sent[0]

        self.assertEqual(request.method, method.upper())
        raw = request.url.raw_path.decode()
        target, _, query = raw.partition("?")
        expected = path
        for name, value in IDS.items():
            expected = expected.replace("{" + name + "}", quote(value, safe=""))
        self.assertEqual(target, expected)
        names = [pair.split("=")[0] for pair in query.split("&")] if query else []
        if operation_id in QUERY_CALLS and QUERY_CALLS[operation_id][1]:
            self.assertEqual(
                sorted(names), sorted(operation.query), "every documented query parameter"
            )
        self.assertEqual(query, QUERY_CALLS.get(operation_id, ({}, ""))[1], "the query values")

        headers = request.headers
        self.assertEqual(headers["beam-local-api-min"], "14")
        self.assertEqual(headers["beam-local-api-max"], "14")
        self.assertEqual(headers["beam-client"], "conformance/1.0.0")
        self.assertNotIn("beam-cli-version", headers, "Beam-CLI-Version is the Beam CLI's own")
        self.assertEqual(
            "idempotency-key" in headers, operation.idempotent, "Idempotency-Key where documented"
        )
        streamed = bool(operation.stream_line) and (
            (isinstance(body, dict) and body.get("stream") is True) or "stream=true" in query
        )
        media = NDJSON if streamed else operation.media or "application/json"
        if operation.upgrade:
            self.assertEqual(headers["connection"], "Upgrade")
            self.assertEqual(headers["upgrade"], "beam-room-stream/1")
        self.assertEqual(
            headers["accept"],
            media if media == "application/json" else f"{media}, application/json",
        )
        documented = {name.lower() for name in operation.headers}
        allowed = documented | {
            "accept",
            "content-type",
            "content-length",
            "host",
            "accept-encoding",
            "connection",
            "user-agent",
        }
        for name in headers:
            self.assertIn(name, allowed, f"header {name} is not documented for {operation_id}")

        if schema:
            self.assertEqual(headers["content-type"], "application/json")
            sent_body = json.loads(request.content)
            self.assertEqual(
                violations(sent_body, schema), [], "the body matches the request schema"
            )
            expected_body = body
            if operation_id == "moveWebhookHost":
                expected_body = {"host_member_id": body["host_member_id"]}
            self.assertEqual(sent_body, expected_body, "every field of the body is passed through")
        else:
            self.assertEqual(request.content, b"", f"{operation_id} takes no body")

    def _check_answer(self, operation_id: str, result: Any) -> None:
        """The method returns the operation's answer type (its one-field envelope unwrapped)."""
        operation = AGENT_API_OPERATIONS[operation_id]
        kind = AGENT_API_RESPONSE_TYPES.get(operation_id)
        if operation.stream or (operation.stream_line and isinstance(result, AgentStream)):
            self.assertIsInstance(result, AgentStream)
        elif operation.upgrade:
            self.assertIsInstance(result, RoomStream)
        elif operation.status[0] == 204:
            self.assertIsNone(result)
        elif operation.response == "binary":
            self.assertIsInstance(result, ObjectDownload)
        elif is_model(kind):
            self.assertIsInstance(result, kind, operation_id)
        elif get_origin(kind) is list:
            self.assertEqual(result, [], f"{operation_id}: a null array reads as []")
        elif kind is not None:
            branches = tuple(b if is_model(b) else dict for b in get_args(kind))
            self.assertIsInstance(result, branches or (dict,), operation_id)

    async def test_each_experimental_operation_is_refused_without_its_capability(self) -> None:
        experimental = [
            i for i, op in AGENT_API_OPERATIONS.items() if op.stability == "experimental"
        ]
        self.assertEqual(len(experimental), 103)
        for operation_id in experimental:
            with self.subTest(operation_id):
                client, requests = recording_client([])
                schema = body_schema(operation_id)
                async with client:
                    with self.assertRaises(AgentCapabilityUnavailableError) as caught:
                        await call(client, operation_id, sample(schema) if schema else None)
                self.assertEqual(
                    caught.exception.capability, AGENT_API_OPERATIONS[operation_id].capability
                )
                self.assertEqual(
                    [r.url.path for r in requests], ["/v1/status"], "only the status was read"
                )

    async def test_an_exec_accept_needs_the_exec_capability_and_a_url_accept_does_not(self) -> None:
        client, requests = recording_client(["btr.webhook.host"])
        async with client:
            with self.assertRaises(AgentCapabilityUnavailableError):
                await client.accept_hosted_webhook(
                    "btr_room_r", "btr_member_m", {"exec": {"command": ["bot"], "dir": "/srv/bot"}}
                )
            await client.accept_hosted_webhook(
                "btr_room_r", "btr_member_m", {"url": "https://hooks.example/bot", "secret": "s"}
            )
        self.assertEqual([r.url.path.split("/")[-1] for r in requests], ["status", "accept"])

    async def test_an_operation_whose_body_is_required_but_has_no_field_sends_an_empty_object(
        self,
    ) -> None:
        client, requests = recording_client()
        async with client:
            await client.close_channel("btr_room_r", "btr_channel_c")
            await client.revoke_grant("btr_room_r", "btr_channel_c", "btr_grant_g")
            await client.delete_role("btr_room_r", "role")
            await client.create_invitation("btr_room_r")
        for request in requests:
            self.assertEqual(request.content, b"{}", request.url.path)

    async def test_publish_and_whisper_send_a_request_of_the_contract(self) -> None:
        client, requests = recording_client()
        async with client:
            await client.publish("btr_room_r", "btr_channel_c", "hello")
            await client.publish(
                "btr_room_r", "btr_channel_c", b"\x01\x02\x03", retention="sender_local", hop=2
            )
            await client.whisper("btr_room_r", "btr_member_m", "psst")
            await client.whisper(
                "btr_room_r", "btr_member_m", b"\x04", content_type="application/cbor"
            )
        bodies = [json.loads(r.content) for r in requests]
        for body in bodies[:2]:
            self.assertEqual(violations(body, SCHEMAS["PublishRequest"]), [], body)
        for body in bodies[2:]:
            self.assertEqual(violations(body, SCHEMAS["WhisperRequest"]), [], body)
        self.assertEqual(
            bodies[0],
            {"literal": "hello", "content_type": "text/plain", "persistence": {"mode": "none"}},
        )
        self.assertEqual(
            bodies[1],
            {
                "payload_base64": "AQID",
                "content_type": "application/octet-stream",
                "persistence": {"mode": "sender_local", "backend_ref": "local-encrypted"},
                "hop": 2,
            },
        )
        self.assertEqual(bodies[3], {"payload_base64": "BA==", "content_type": "application/cbor"})

    def test_an_optional_array_sent_as_null_reads_as_empty_and_an_absent_one_as_none(self) -> None:
        result = sample(SCHEMAS["PublishResult"]) | {"delivered_member_ids": None}
        result.pop("receipts", None)
        read = models.PublishResult.model_validate(result)
        self.assertEqual(read.delivered_member_ids, [])
        self.assertIsNone(read.receipts)

    async def test_a_union_answer_is_the_schema_whose_fields_it_carries(self) -> None:
        storage = {"state": "uploading", "progress": 3}

        def handle(request: httpx.Request) -> httpx.Response:
            if "/btr_pub_s" in request.url.path:
                return httpx.Response(200, json={"status": storage})
            return httpx.Response(200, json={"status": sample(SCHEMAS["ObjectView"])})

        async with BeamLocalAgentClient(transport=httpx.MockTransport(handle)) as client:
            object_view = await client.get_object_status("btr_room_r", "btr_channel_c", "btr_pub_o")
            storage_status = await client.get_object_status(
                "btr_room_r", "btr_channel_c", "btr_pub_s"
            )
        self.assertIsInstance(object_view, models.ObjectView)
        self.assertEqual(storage_status, storage, "a Studio storage status stays a plain map")

    async def test_an_answer_off_its_union_or_without_its_envelope_field_is_refused(self) -> None:
        answers = {
            "/btr_pub_bad": {"status": {"publisher": "not an object"}},
            "/btr_pub_none": {"other": 1},
        }

        def handle(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/status") and "/objects/" not in request.url.path:
                status = sample(SCHEMAS["Status"]) | {"capabilities": ALL_CAPABILITIES}
                return httpx.Response(200, json=status)
            for marker, body in answers.items():
                if marker in request.url.path:
                    return httpx.Response(200, json=body)
            return httpx.Response(200, json={})

        async with BeamLocalAgentClient(transport=httpx.MockTransport(handle)) as client:
            for publication in ("btr_pub_bad", "btr_pub_none"):
                with self.subTest(publication), self.assertRaises(AgentAPIError):
                    await client.get_object_status("btr_room_r", "btr_channel_c", publication)
            with self.assertRaises(AgentAPIError, msg="a list envelope must be present"):
                await client.list_rooms()

    async def test_request_merges_headers_by_name_and_reads_a_key_given_as_a_header(
        self,
    ) -> None:
        seen: list[httpx.Request] = []

        def handle(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(200, json={})

        async with BeamLocalAgentClient(transport=httpx.MockTransport(handle)) as client:
            await client.request(
                "POST",
                "/v1/custom",
                headers={
                    "Accept": "text/plain",
                    "Beam-Local-API-Min": "1",
                    "Idempotency-Key": "hdr-1",
                    "X-Trace": "t1",
                },
            )
        headers = seen[0].headers
        self.assertEqual(headers.get_list("accept"), ["application/json"])
        self.assertEqual(headers.get_list("beam-local-api-min"), [str(AGENT_API_VERSION)])
        self.assertEqual(headers.get_list("idempotency-key"), ["hdr-1"])
        self.assertEqual(headers["x-trace"], "t1")

    async def test_answers_are_read_along_their_schemas(self) -> None:
        client, _ = recording_client()
        async with client:
            self.assertEqual(await client.list_rooms(), [], "a null array reads as []")
            room = await client.get_room("btr_room_r")
            self.assertIsInstance(room, models.RoomRecord)
            status = await client.get_object_status("btr_room_r", "btr_channel_c", "btr_pub_p")
            self.assertIsInstance(status, models.ObjectView, "the one-field envelope is unwrapped")
            page = await client.history("btr_room_r", "btr_channel_c")
            self.assertEqual(page.messages[0].data, b"\x01", "a message's payload decodes")


if __name__ == "__main__":
    unittest.main()
