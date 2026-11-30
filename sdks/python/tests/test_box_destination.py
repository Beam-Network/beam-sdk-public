"""Box as a destination: planning, the destination-session operations and the safety net.

Box is faked with ``httpx.MockTransport`` for the destination's async client and a patched
``httpx.get`` for the source's lookups, so no test reaches the network.
"""

from __future__ import annotations

import asyncio
import base64
import json
import math
import re
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import httpx
from pydantic import ValidationError
from test_functional_client import FakeTransferControl

from beam_network_sdk import (
    BeamSDK,
    BoxDestinationError,
    BoxProviderDestination,
    BoxProviderSource,
    DestinationSessionError,
    PreparedDestination,
    provider_signing,
)
from beam_network_sdk import _client as client_api
from beam_network_sdk import box as box_api
from beam_network_sdk import huggingface as hf_api
from beam_network_sdk._nats_control import TransferClientControl
from beam_network_sdk.destination_session import DESTINATION_SESSION_CAPABILITY
from beam_network_sdk.models import (
    HippiusProviderDestination,
    HuggingFaceProviderSource,
    PreparedHttpSource,
    R2ProviderSource,
)
from beam_network_sdk.provider_signing import (
    full_object_sha1_hex,
    prepare_provider_destination,
    source_trusted_sha1,
)

MIB = 1024 * 1024
USER_TOKEN = "box_user_token_secret"
SOURCE_TOKEN = "box_source_token_secret"
SHA1 = "85136c79cbf9fe36bb9d05d0639c70c265c18d37"
OTHER_SHA1 = "2fd4e1c67a2d28fced849ee1bb76e7391b93eb12"
EMPTY_SHA1 = "da39a3ee5e6b4b0d3255bfef95601890afd80709"
FOLDER = "500"
UPLOAD = "https://upload.box.com/api/2.0"

#: The fields BeamCore's ``box_session`` manifest schema accepts, copied from the contract so
#: the check does not depend on BeamCore code.
GROUP_FIELDS = {
    "kind",
    "multipart_group_id",
    "source_id",
    "destination_id",
    "file_id",
    "placeholder_created",
    "session_id",
    "upload_part_url",
    "list_parts_url",
    "commit_url",
    "abort_url",
    "status_url",
    "part_size",
    "expected_object_size",
    "trusted_sha1",
    "control_headers",
    "worker_credentials",
    "box_user_id",
}
SESSION_FIELDS = ("session_id", "list_parts_url", "commit_url", "abort_url", "status_url")


def assert_group_conforms(test: unittest.TestCase, group: dict[str, Any]) -> None:
    test.assertEqual(set(group), GROUP_FIELDS)
    test.assertEqual(group["kind"], "box_session")
    for name in ("multipart_group_id", "source_id", "destination_id", "file_id", "box_user_id"):
        test.assertIsInstance(group[name], str)
        test.assertTrue(group[name], name)
    test.assertIsInstance(group["placeholder_created"], bool)
    present = [name for name in SESSION_FIELDS if group[name] is not None]
    test.assertIn(len(present), (0, len(SESSION_FIELDS)), "session fields are all set or all null")
    for name in ("upload_part_url", *SESSION_FIELDS[1:]):
        if group[name] is not None:
            test.assertEqual(urlsplit(group[name]).scheme, "https", name)
    test.assertTrue(isinstance(group["part_size"], int) and group["part_size"] > 0)
    test.assertTrue(
        isinstance(group["expected_object_size"], int) and group["expected_object_size"] >= 1
    )
    test.assertTrue(
        group["trusted_sha1"] is None or re.fullmatch(r"[0-9a-fA-F]{40}", group["trusted_sha1"])
    )
    test.assertTrue(any(name.lower() == "authorization" for name in group["control_headers"]))
    test.assertTrue(1 <= len(group["worker_credentials"]) <= 16)
    for credential in group["worker_credentials"]:
        test.assertEqual(set(credential), {"credential_id", "headers", "expires_at"})
        test.assertTrue(1 <= len(credential["credential_id"]) <= 256)
        names = {name.lower() for name in credential["headers"]}
        test.assertIn("authorization", names)
        test.assertFalse(names & {"content-range", "content-md5", "content-type", "digest"})
        test.assertTrue(re.fullmatch(r".+T.+(Z|[+-]\d\d:\d\d)", credential["expires_at"]))
        datetime.fromisoformat(credential["expires_at"].replace("Z", "+00:00"))
    ids = [credential["credential_id"] for credential in group["worker_credentials"]]
    test.assertEqual(len(set(ids)), len(ids))


def bearer(headers: dict[str, str]) -> str:
    return headers["Authorization"].removeprefix("Bearer ")


def box_destination(**overrides: Any) -> BoxProviderDestination:
    async def token_provider() -> str:
        return USER_TOKEN

    fields: dict[str, Any] = {
        "folder_id": FOLDER,
        "token_provider": token_provider,
        "client_id": "app-client-id",
        "client_secret": "app-client-secret",
        **overrides,
    }
    return BoxProviderDestination(**fields)


class FakeBox:
    """api.box.com and upload.box.com: source files, destination folders with versions, OAuth."""

    def __init__(self, files: dict[str, dict[str, Any]]) -> None:
        self.requests: list[str] = []
        self.exchanges: list[dict[str, str]] = []
        self.minted: set[str] = set()
        self.revoked: set[str] = set()
        self.files: dict[str, dict[str, Any]] = {}
        self.folders: dict[str, dict[str, str]] = {}
        self.sessions: dict[str, dict[str, Any]] = {}
        self.serial = 1000
        for file_id, file in files.items():
            self.files[file_id] = {**file, "past": []}

    def next(self) -> str:
        self.serial += 1
        return str(self.serial)

    def add_file(self, folder_id: str, name: str, past: list[str] | None = None) -> str:
        file_id = self.next()
        self.files[file_id] = {
            "name": name,
            "size": 4,
            "sha1": OTHER_SHA1,
            "current": self.next(),
            "past": [{"id": item, "sha1": OTHER_SHA1, "size": 4} for item in past or []],
        }
        self.folders.setdefault(folder_id, {})[name] = file_id
        return file_id

    def folder_file(self, folder_id: str, name: str) -> str:
        return self.folders[folder_id][name]

    def session_of(self, file_id: str) -> dict[str, Any]:
        return [session for session in self.sessions.values() if session["file_id"] == file_id][-1]

    def commit(self, file_id: str, sha1: str, size: int) -> str:
        file = self.files[file_id]
        file["past"].append({"id": file["current"], "sha1": file["sha1"], "size": file["size"]})
        file["current"] = self.next()
        file["sha1"] = sha1
        file["size"] = size
        return str(file["current"])

    def live_tokens(self) -> set[str]:
        return self.minted - self.revoked

    def writes(self) -> list[str]:
        return [
            line
            for line in self.requests
            if line.split(" ")[0] in {"POST", "DELETE"} and "/oauth2/" not in line
        ]

    def user_calls(self) -> list[str]:
        return [
            line
            for line in self.requests
            if "/oauth2/" not in line and not re.search(r"files/12[3-6](\?|/content\?)", line)
        ]

    def source_get(self, url: str, **kwargs: Any) -> httpx.Response:
        """``httpx.get`` as the Box source calls it."""
        return self.handle(httpx.Request("GET", url, headers=kwargs.get("headers")))

    def handle(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        method = request.method
        self.requests.append(f"{method} {url.host}{url.raw_path.decode()}")
        authorization = request.headers.get("authorization")
        path = url.path

        if url.host == "api.box.com" and path.startswith("/oauth2/"):
            form = {key: values[0] for key, values in parse_qs(request.content.decode()).items()}
            assert authorization is None, "OAuth calls carry no bearer token"
            if path == "/oauth2/token":
                self.exchanges.append(form)
                token = f"box-minted-{self.next()}"
                self.minted.add(token)
                return httpx.Response(
                    200,
                    json={
                        "access_token": token,
                        "expires_in": 4000,
                        "token_type": "bearer",
                        "restricted_to": [],
                        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    },
                )
            assert (form["client_id"], form["client_secret"]) == (
                "app-client-id",
                "app-client-secret",
            )
            self.revoked.add(form["token"])
            return httpx.Response(200, json={})

        source = re.fullmatch(r"/2\.0/files/(\d+)(/content)?", path)
        if url.host == "api.box.com" and source and authorization == f"Bearer {SOURCE_TOKEN}":
            file = self.files[source.group(1)]
            if source.group(2):
                return httpx.Response(
                    302, headers={"Location": f"https://dl.boxcloud.com/d/{source.group(1)}"}
                )
            body = {
                "type": "file",
                "id": source.group(1),
                "name": file["name"],
                "size": file["size"],
                "etag": "1",
                "file_version": {"type": "file_version", "id": file["current"]},
            }
            if file.get("sha1"):
                body["sha1"] = file["sha1"]
            return httpx.Response(200, json=body)

        assert authorization == f"Bearer {USER_TOKEN}", f"{method} {path} carries the user token"
        if url.host == "api.box.com" and path == "/2.0/users/me":
            return httpx.Response(200, json={"type": "user", "id": "9001"})
        if url.host == "api.box.com" and path == "/2.0/files/content" and method == "OPTIONS":
            body = json.loads(request.content)
            existing = self.folders.get(body["parent"]["id"], {}).get(body["name"])
            if existing:
                return httpx.Response(
                    409,
                    json={
                        "type": "error",
                        "status": 409,
                        "code": "item_name_in_use",
                        "context_info": {"conflicts": {"type": "file", "id": existing}},
                    },
                )
            return httpx.Response(200, json={"upload_url": f"{UPLOAD}/files/content"})
        if url.host == "upload.box.com" and path == "/api/2.0/files/content" and method == "POST":
            attributes = json.loads(form_field(request, "attributes"))
            assert form_file_size(request) == 0
            if self.folders.get(attributes["parent"]["id"], {}).get(attributes["name"]):
                return httpx.Response(409, json={"code": "item_name_in_use"})
            file_id = self.add_file(attributes["parent"]["id"], attributes["name"])
            self.files[file_id].update(size=0, sha1=EMPTY_SHA1)
            return httpx.Response(
                201,
                json={
                    "total_count": 1,
                    "entries": [
                        {
                            "type": "file",
                            "id": file_id,
                            "file_version": {"id": self.files[file_id]["current"]},
                        }
                    ],
                },
            )
        version = re.fullmatch(r"/api/2\.0/files/(\d+)/content", path)
        if url.host == "upload.box.com" and version and method == "POST":
            self.commit(version.group(1), EMPTY_SHA1, form_file_size(request))
            return httpx.Response(201, json={"entries": [{"type": "file", "id": version.group(1)}]})
        sessions = re.fullmatch(r"/api/2\.0/files/(\d+)/upload_sessions", path)
        if url.host == "upload.box.com" and sessions and method == "POST":
            size = json.loads(request.content)["file_size"]
            session_id = f"S{self.next()}"
            base = f"{UPLOAD}/files/upload_sessions/{session_id}"
            self.sessions[session_id] = {
                "id": session_id,
                "file_id": sessions.group(1),
                "file_size": size,
                "aborted": False,
            }
            return httpx.Response(
                201,
                json={
                    "type": "upload_session",
                    "id": session_id,
                    "part_size": 8 * MIB,
                    "total_parts": math.ceil(size / (8 * MIB)),
                    "session_endpoints": {
                        "upload_part": base,
                        "commit": f"{base}/commit",
                        "abort": base,
                        "list_parts": f"{base}/parts",
                        "status": base,
                        "log_event": f"{base}/log",
                    },
                },
            )
        abort = re.fullmatch(r"/api/2\.0/files/upload_sessions/(S\d+)", path)
        if url.host == "upload.box.com" and abort and method == "DELETE":
            session = self.sessions.get(abort.group(1))
            if session is None or session["aborted"]:
                return httpx.Response(404, json={"code": "not_found"})
            session["aborted"] = True
            return httpx.Response(204)
        file_match = re.fullmatch(r"/2\.0/files/(\d+)(/versions)?", path)
        if url.host == "api.box.com" and file_match:
            file_id = file_match.group(1)
            if file_id not in self.files:
                return httpx.Response(404, json={"code": "not_found"})
            if method == "DELETE":
                del self.files[file_id]
                for names in self.folders.values():
                    for name in [name for name, item in names.items() if item == file_id]:
                        del names[name]
                return httpx.Response(204)
            file = self.files[file_id]
            if file_match.group(2):
                return httpx.Response(
                    200,
                    json={
                        "total_count": len(file["past"]),
                        "entries": [{"type": "file_version", **item} for item in file["past"]],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "type": "file",
                    "id": file_id,
                    "sha1": file["sha1"],
                    "size": file["size"],
                    "file_version": {"type": "file_version", "id": file["current"]},
                },
            )
        return httpx.Response(404, json={"code": "not_found"})


def form_field(request: httpx.Request, name: str) -> str:
    match = re.search(rf'name="{name}"\r\n\r\n(.*?)\r\n--'.encode(), request.content, re.DOTALL)
    assert match is not None
    return match.group(1).decode()


def form_file_size(request: httpx.Request) -> int:
    match = re.search(
        rb'name="file"; filename="[^"]*"\r\n(?:[^\r\n]+\r\n)*\r\n(.*?)\r\n--',
        request.content,
        re.DOTALL,
    )
    assert match is not None
    return len(match.group(1))


@contextmanager
def serve(box: FakeBox) -> Iterator[None]:
    def client() -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(box.handle), follow_redirects=False)

    with patch.object(box_api, "_async_client", client), patch("httpx.get", box.source_get):
        yield


class PlanningControl(FakeTransferControl):
    """Plans as BeamCore does: exactly ``provider_part_size``, final keys from the prefix."""

    def __init__(self) -> None:
        super().__init__()
        self.status = "running"
        self.destination_handlers: dict[str, Any] = {}
        self.stopped_destination_sessions: list[str] = []
        self.handler_registered_before_manifest = False

    def sent(self, message_type: str) -> list[dict[str, Any]]:
        return [call["payload"] for call in self.calls if call["message_type"] == message_type]

    async def request(
        self,
        message_type: str,
        payload: dict,
        transfer_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict:
        if message_type == "transfer.route_stream.manifest":
            self.handler_registered_before_manifest = (
                payload["transfer_id"] in self.destination_handlers
            )
        if message_type == "transfer.prepare":
            self.prepare_plan_descriptor = plan(payload)
        if message_type == "transfer.status":
            self.calls.append({"message_type": message_type, "payload": payload})
            return {
                "transfer_id": payload["transfer_id"],
                "status": self.status,
                "error_message": None,
                "source_bytes_total": 0,
                "delivery_bytes_total": 0,
                "delivery_bytes_completed": 0,
                "delivery_tasks_total": 0,
                "delivery_tasks_completed": 0,
                "destinations_total": 1,
                "destinations_completed": 0,
                "destination_progress": [],
            }
        return await super().request(message_type, payload, transfer_id, idempotency_key)

    async def serve_destination_session(self, transfer_id: str, handler: Any) -> None:
        self.destination_handlers[transfer_id] = handler

    def stop_destination_session(self, transfer_id: str) -> None:
        self.stopped_destination_sessions.append(transfer_id)


def plan(payload: dict[str, Any]) -> dict[str, Any]:
    chunk_size = payload["provider_part_size"]
    start = 0
    sources = []
    for source in payload["sources"]:
        count = max(1, math.ceil(source["size"] / chunk_size))
        sources.append(
            {
                **source,
                "metadata": source.get("metadata", {}),
                "global_chunk_start": start,
                "chunk_count": count,
            }
        )
        start += count
    prefix = payload["destinations"][0].get("logical_prefix") or ""
    return {
        "version": "compact-transfer-plan/v1",
        "plan_nonce": "boxplan",
        "chunk_size": chunk_size,
        "sources": sources,
        "destinations": [
            {
                **destination,
                "destination_index": index,
                "final_object_keys": {
                    source["source_id"]: prefix or source["filename"] for source in sources
                },
            }
            for index, destination in enumerate(payload["destinations"])
        ],
        "logical_chunk_count": start,
        "delivery_route_count": start * len(payload["destinations"]),
        "multipart_attempt_slots": 1,
        "formulas": {
            "source_offset": "source_chunk_index * chunk_size",
            "delivery_index": "chunk_index * destination_count + destination_index",
            "part_number": "source_chunk_index + 1",
            "route_generation_id": "initial-{chunk_index}-{destination_id}",
        },
    }


class FakeS3:
    """boto3's S3 client for one 50 MiB object, stored with or without a full-object SHA-1.

    Every presigned request's parameters are recorded in ``signed``.
    """

    def __init__(
        self,
        endpoint_url: str,
        checksum: str | None,
        version_id: str | None,
        signed: list[dict[str, Any]],
    ) -> None:
        self.endpoint_url = endpoint_url
        self.checksum = checksum
        self.version_id = version_id
        self.signed = signed

    def head_object(self, **params: Any) -> dict[str, Any]:
        head: dict[str, Any] = {"ContentLength": 50 * MIB, "ETag": '"etag-1"'}
        if self.version_id:
            head["VersionId"] = self.version_id
        if params.get("ChecksumMode") == "ENABLED" and self.checksum:
            head["ChecksumSHA1"] = base64.b64encode(bytes.fromhex(self.checksum)).decode()
            head["ChecksumType"] = "FULL_OBJECT"
        return head

    def generate_presigned_url(self, operation: str, **kwargs: Any) -> str:
        params = kwargs["Params"]
        self.signed.append({"operation": operation, **params, "ExpiresIn": kwargs["ExpiresIn"]})
        return f"{self.endpoint_url}/{params['Bucket']}/{params['Key']}?X-Amz-Signature=s"


@contextmanager
def s3_store(checksum: str | None, version_id: str | None = None) -> Iterator[list[dict[str, Any]]]:
    provider_signing._s3_client_cache.clear()
    signed: list[dict[str, Any]] = []
    try:
        with patch(
            "boto3.client",
            lambda _service, **kwargs: FakeS3(kwargs["endpoint_url"], checksum, version_id, signed),
        ):
            yield signed
    finally:
        provider_signing._s3_client_cache.clear()


def r2_source(**overrides: Any) -> R2ProviderSource:
    fields: dict[str, Any] = {
        "bucket": "bucket",
        "key": "video.mp4",
        "account_id": "acct",
        "access_key_id": "ak",
        "secret_access_key": "sk",
        **overrides,
    }
    return R2ProviderSource(**fields)


def source_file(size: int, name: str = "video.mp4", sha1: str | None = SHA1) -> dict[str, Any]:
    return {"name": name, "size": size, "sha1": sha1, "current": f"9{size}"}


def box_source(file_id: str) -> BoxProviderSource:
    return BoxProviderSource(file_id=file_id, token=SOURCE_TOKEN)


class BoxDestinationConfigTests(unittest.TestCase):
    def test_a_box_destination_needs_a_folder_a_token_provider_and_one_way_to_revoke(self) -> None:
        async def token_provider() -> str:
            return USER_TOKEN

        async def revoke(_token: str) -> None:
            return None

        with self.assertRaises(ValidationError):
            BoxProviderDestination(
                folder_id="../0", token_provider=token_provider, revoke_token=revoke
            )
        with self.assertRaisesRegex(ValidationError, "revoke_token or client_id"):
            BoxProviderDestination(folder_id=FOLDER, token_provider=token_provider)
        with self.assertRaisesRegex(ValidationError, "revoke_token or client_id"):
            BoxProviderDestination(
                folder_id=FOLDER,
                token_provider=token_provider,
                revoke_token=revoke,
                client_id="id",
                client_secret="secret",
            )
        with self.assertRaises(ValidationError):
            BoxProviderDestination(
                folder_id=FOLDER,
                token_provider=token_provider,
                revoke_token=revoke,
                worker_credentials=17,
            )
        with self.assertRaisesRegex(ValidationError, "not a valid Box file name"):
            BoxProviderDestination(
                folder_id=FOLDER,
                token_provider=token_provider,
                revoke_token=revoke,
                file_name="a/b.bin",
            )

        destination = box_destination(file_name="report.bin")
        self.assertNotIn("app-client-secret", repr(destination))
        self.assertIs(destination.model_copy(deep=True).token_provider, destination.token_provider)
        prepared = prepare_provider_destination(destination)
        self.assertEqual(
            prepared.model_dump(exclude_none=True),
            {
                "destination_id": "dst_0",
                "provider": "box",
                "mode": "object_chunks",
                "logical_prefix": "report.bin",
                "metadata": {"driver": "box", "folder_id": FOLDER},
            },
        )
        # BeamCore's dev report builds this descriptor directly.
        self.assertEqual(PreparedDestination(destination_id="d", provider="box").provider, "box")


class BoxDestinationTransferTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sdk = BeamSDK(api_key="b1m_box_dest", nats_url="nats://127.0.0.1:4222")
        self.control = PlanningControl()
        self.sdk._control = self.control  # type: ignore[assignment]
        self.sdk.transfers._control = self.control  # type: ignore[assignment]

    async def asyncTearDown(self) -> None:
        await self.sdk.transfers.close()

    async def create(
        self, file_ids: list[str], destination: BoxProviderDestination | None = None
    ) -> Any:
        return await self.sdk.transfers.create_transfer(
            sources=[box_source(file_id) for file_id in file_ids],
            destinations=[destination or box_destination()],
            distribute=False,
        )

    def handler(self, transfer_id: str, group: dict[str, Any]) -> Any:
        async def call(operation: str, args: dict[str, Any]) -> dict[str, Any]:
            handler = self.control.destination_handlers[transfer_id]
            return dict(await handler(group["multipart_group_id"], operation, args))

        return call

    async def test_a_session_sized_source_gets_a_placeholder_a_session_and_scoped_tokens(
        self,
    ) -> None:
        box = FakeBox({"123": source_file(50 * MIB)})
        with serve(box):
            prepared = await self.create(["123"], box_destination(worker_credentials=2))

        prepare = self.control.sent("transfer.prepare")[0]
        self.assertEqual(prepare["provider_part_size"], 8 * MIB)
        self.assertEqual(prepare["destinations"][0]["provider"], "box")
        (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
        assert_group_conforms(self, group)
        file_id = box.folder_file(FOLDER, "video.mp4")
        session = box.session_of(file_id)
        self.assertEqual(
            {
                key: value
                for key, value in group.items()
                if key not in {"control_headers", "worker_credentials"}
            },
            {
                "kind": "box_session",
                "multipart_group_id": f"{prepared.transfer_id}:dst_0:src_0:box_session",
                "source_id": "src_0",
                "destination_id": "dst_0",
                "file_id": file_id,
                "placeholder_created": True,
                "session_id": session["id"],
                "upload_part_url": f"{UPLOAD}/files/upload_sessions/{session['id']}",
                "list_parts_url": f"{UPLOAD}/files/upload_sessions/{session['id']}/parts",
                "commit_url": f"{UPLOAD}/files/upload_sessions/{session['id']}/commit",
                "abort_url": f"{UPLOAD}/files/upload_sessions/{session['id']}",
                "status_url": f"{UPLOAD}/files/upload_sessions/{session['id']}",
                "part_size": 8 * MIB,
                "expected_object_size": 50 * MIB,
                "trusted_sha1": SHA1,
                "box_user_id": "9001",
            },
        )
        self.assertEqual(session["file_size"], 50 * MIB)
        self.assertEqual(len(box.exchanges), 3)
        for exchange in box.exchanges:
            self.assertEqual(
                exchange,
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "subject_token": USER_TOKEN,
                    "subject_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "scope": "item_upload",
                    "resource": f"https://api.box.com/2.0/files/{file_id}",
                },
            )
        control = bearer(group["control_headers"])
        workers = [bearer(item["headers"]) for item in group["worker_credentials"]]
        self.assertEqual(len({control, *workers}), 3)

        batches = self.control.sent("transfer.route_stream.batch")
        routes = [route for batch in batches for route in batch["route_batch"]["routes"]]
        self.assertEqual(len(routes), 7)
        for route in routes:
            self.assertEqual(
                set(route),
                {
                    "source_ref",
                    "destination_id",
                    "delivery_index",
                    "dest_url",
                    "expires_at",
                    "multipart_group_id",
                },
            )
            self.assertEqual(route["dest_url"], group["upload_part_url"])
            self.assertEqual(route["multipart_group_id"], group["multipart_group_id"])
        everything = json.dumps([call["payload"] for call in self.control.calls], default=str)
        self.assertNotIn(USER_TOKEN, everything)
        self.assertNotIn(SOURCE_TOKEN, everything)
        route_traffic = json.dumps(batches)
        for token in (control, *workers):
            self.assertNotIn(token, route_traffic, "a minted token rode on a route")
        self.assertEqual(
            box.user_calls(),
            [
                "GET api.box.com/2.0/users/me?fields=id",
                "OPTIONS api.box.com/2.0/files/content",
                "POST upload.box.com/api/2.0/files/content",
                f"GET api.box.com/2.0/files/{file_id}?fields=file_version,sha1,size",
                f"GET api.box.com/2.0/files/{file_id}/versions?fields=sha1,size&limit=1000&offset=0",
                f"POST upload.box.com/api/2.0/files/{file_id}/upload_sessions",
            ],
        )
        self.assertTrue(self.control.handler_registered_before_manifest)

        # A re-signed route still targets the session and names the group, with no credential.
        with serve(box):
            recovered = await self.control.recovery_signers[prepared.transfer_id](  # type: ignore[operator]
                {
                    "transfer_id": prepared.transfer_id,
                    "route_generation_id": "recover-box",
                    "chunks": [
                        {
                            "source_id": "src_0",
                            "destination_id": "dst_0",
                            "chunk_index": 1,
                            "delivery_index": 1,
                            "source_offset": 8 * MIB,
                            "chunk_size": 8 * MIB,
                            "logical_attempt_index": 1,
                            "attempt_slot": 0,
                            "part_number": 2,
                            "route_generation_id": "recover-box",
                            "multipart_group_id": group["multipart_group_id"],
                            "final_object_key": "video.mp4",
                            "upload_id": "",
                        }
                    ],
                }
            )
        (route,) = recovered["chunk_routes"]
        self.assertEqual(route["dest_url"], group["upload_part_url"])
        self.assertEqual(
            route["metadata"],
            {"box_session_group_id": group["multipart_group_id"], "delivery_index": 1},
        )
        self.assertNotIn("dest_headers", route)
        self.assertNotIn("box-minted-", json.dumps(recovered))

    async def test_an_existing_file_of_that_name_receives_a_new_version(self) -> None:
        box = FakeBox({"123": source_file(50 * MIB)})
        existing = box.add_file(FOLDER, "video.mp4", past=["701", "702"])
        with serve(box):
            await self.create(["123"])
        (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
        self.assertEqual(group["file_id"], existing)
        self.assertFalse(group["placeholder_created"])
        self.assertNotIn("POST upload.box.com/api/2.0/files/content", box.requests)
        self.assertEqual(box.session_of(existing)["file_id"], existing)

    async def test_a_source_below_20_mib_is_one_form_upload(self) -> None:
        box = FakeBox({"123": source_file(3 * MIB)})
        with serve(box):
            await self.create(["123"], box_destination(file_name="renamed.bin"))
        self.assertEqual(
            self.control.sent("transfer.prepare")[0]["provider_part_size"],
            box_api.BOX_FORM_UPLOAD_MAX_BYTES,
        )
        (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
        assert_group_conforms(self, group)
        file_id = box.folder_file(FOLDER, "renamed.bin")
        for name in SESSION_FIELDS:
            self.assertIsNone(group[name], name)
        self.assertEqual(group["upload_part_url"], f"{UPLOAD}/files/{file_id}/content")
        self.assertEqual(group["part_size"], box_api.BOX_FORM_UPLOAD_MAX_BYTES)
        self.assertEqual(box.sessions, {})
        routes = [
            route
            for batch in self.control.sent("transfer.route_stream.batch")
            for route in batch["route_batch"]["routes"]
        ]
        self.assertEqual([route["dest_url"] for route in routes], [group["upload_part_url"]])

    async def test_plans_box_cannot_run_are_refused_before_anything_is_written(self) -> None:
        box = FakeBox(
            {
                "123": source_file(30 * MIB, "big.bin"),
                "124": source_file(MIB, "small.bin"),
                "125": source_file(30 * MIB, "plain.bin", sha1=None),
            }
        )
        with serve(box):
            with self.assertRaises(BoxDestinationError) as mixed:
                await self.create(["123", "124"])
            self.assertEqual(mixed.exception.code, "box_mixed_upload_kinds")
            self.assertIn("split them", str(mixed.exception))
            with self.assertRaises(BoxDestinationError) as digest:
                await self.create(["125"])
            self.assertEqual(digest.exception.code, "box_trusted_digest_required")
            with self.assertRaises(BoxDestinationError) as named:
                await self.create(["123", "124"], box_destination(file_name="one.bin"))
            self.assertEqual(named.exception.code, "box_file_name_requires_single_source")
            with self.assertRaises(BoxDestinationError) as alone:
                await self.sdk.transfers.create_transfer(
                    sources=[box_source("123")],
                    destinations=[box_destination(), box_destination(destination_id="second")],
                    distribute=False,
                )
            self.assertEqual(alone.exception.code, "box_destination_not_alone")
        self.assertEqual(box.writes(), [])
        self.assertEqual(self.control.sent("transfer.prepare"), [])

    async def test_without_a_trusted_sha1_a_session_proceeds_only_if_beamcore_can_digest(
        self,
    ) -> None:
        async def create(source: Any) -> FakeBox:
            box = FakeBox({})
            with serve(box):
                await self.sdk.transfers.create_transfer(
                    sources=[source], destinations=[box_destination()], distribute=False
                )
            return box

        # An R2 object stored without a SHA-1 checksum: BeamCore digests it through its
        # presigned URL.
        with s3_store(checksum=None):
            box = await create(r2_source())
        (prepared,) = self.control.sent("transfer.prepare")[-1]["sources"]
        self.assertEqual(
            prepared["url"],
            "https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=s",
        )
        (group,) = self.control.sent("transfer.route_stream.manifest")[-1]["groups"]
        assert_group_conforms(self, group)
        self.assertIsNone(group["trusted_sha1"])
        self.assertEqual(group["session_id"], box.session_of(group["file_id"])["id"])

        # A full-object SHA-1 checksum is still the trusted SHA-1.
        with s3_store(checksum=SHA1):
            await create(r2_source())
        (group,) = self.control.sent("transfer.route_stream.manifest")[-1]["groups"]
        self.assertEqual(group["trusted_sha1"], SHA1)

        # BeamCore cannot digest a Hugging Face download, which redirects, or a plain-HTTP
        # source: both are refused before any Box call.
        prepares = len(self.control.sent("transfer.prepare"))
        hugging_face = HuggingFaceProviderSource(repo_id="org/repo", path="video.mp4", token="hf")
        cdn = hf_api.HuggingFaceFileMetadata(
            url="https://cdn-lfs.hf.co/repos/ab/cd/video.mp4?X-Amz-Signature=s", size=50 * MIB
        )
        with (
            s3_store(checksum=None),
            patch.object(hf_api, "file_metadata", lambda _config: cdn),
        ):
            for source in (hugging_face, r2_source(endpoint_url="http://store.example")):
                refused = FakeBox({})
                with serve(refused), self.assertRaises(BoxDestinationError) as digest:
                    await self.sdk.transfers.create_transfer(
                        sources=[source], destinations=[box_destination()], distribute=False
                    )
                self.assertEqual(digest.exception.code, "box_trusted_digest_required")
                self.assertEqual(refused.requests, [])
        self.assertEqual(len(self.control.sent("transfer.prepare")), prepares)

    async def test_an_empty_source_is_written_directly_and_left_out(self) -> None:
        box = FakeBox(
            {"123": source_file(25 * MIB, "data.bin"), "124": source_file(0, "empty.txt")}
        )
        with serve(box):
            await self.create(["123", "124"])
            self.assertEqual(
                [
                    source["source_id"]
                    for source in self.control.sent("transfer.prepare")[0]["sources"]
                ],
                ["src_0"],
            )
            self.assertEqual(box.files[box.folder_file(FOLDER, "empty.txt")]["size"], 0)
            with self.assertRaises(BoxDestinationError) as empty:
                await self.create(["124"], box_destination(folder_id="501"))
            self.assertEqual(empty.exception.code, "box_nothing_to_transfer")
            with self.assertRaisesRegex(
                ValueError, "src_0 is empty; Beam cannot transfer an empty file"
            ):
                await self.sdk.transfers.create_transfer(
                    sources=[box_source("124")],
                    destinations=[HippiusProviderDestination(bucket="b", key="k", api_token="t")],
                    distribute=False,
                )

    async def test_control_operations_renew_revoke_restart_finalize_and_abandon(self) -> None:
        box = FakeBox({"123": source_file(50 * MIB)})
        revoked: list[str] = []

        async def revoke(token: str) -> None:
            revoked.append(token)
            box.revoked.add(token)

        with serve(box):
            prepared = await self.create(
                ["123"],
                box_destination(
                    worker_credentials=2, client_id=None, client_secret=None, revoke_token=revoke
                ),
            )
            (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
            call = self.handler(prepared.transfer_id, group)
            first, second = group["worker_credentials"]

            fresh = await call("renew_credentials", {})
            self.assertEqual(len(fresh["worker_credentials"]), 2)
            old_ids = {item["credential_id"] for item in group["worker_credentials"]}
            self.assertFalse(
                {item["credential_id"] for item in fresh["worker_credentials"]} & old_ids
            )
            self.assertNotEqual(bearer(fresh["control_headers"]), bearer(group["control_headers"]))
            replaced = await call("renew_credentials", {"credential_ids": [first["credential_id"]]})
            self.assertEqual(len(replaced["worker_credentials"]), 1)
            with self.assertRaises(DestinationSessionError) as unknown:
                await call("renew_credentials", {"credential_ids": ["nope"]})
            self.assertEqual(unknown.exception.code, "box_unknown_credential")

            revocation = await call(
                "revoke_credentials",
                {"credential_ids": [first["credential_id"], second["credential_id"], "nope"]},
            )
            self.assertEqual(
                revocation,
                {"revoked": [first["credential_id"], second["credential_id"]], "failed": ["nope"]},
            )
            self.assertEqual(
                sorted(revoked), sorted([bearer(first["headers"]), bearer(second["headers"])])
            )
            self.assertNotIn(bearer(group["control_headers"]), revoked)

            old_session = box.session_of(group["file_id"])
            restarted = await call("restart_session", {"reason": "part_preempted"})
            assert_group_conforms(self, restarted)
            self.assertEqual(restarted["multipart_group_id"], group["multipart_group_id"])
            self.assertNotEqual(restarted["session_id"], old_session["id"])
            self.assertTrue(old_session["aborted"])
            self.assertEqual(
                box.live_tokens(),
                {
                    bearer(restarted["control_headers"]),
                    *(bearer(item["headers"]) for item in restarted["worker_credentials"]),
                },
            )
            with self.assertRaises(DestinationSessionError) as reason:
                await call("restart_session", {"reason": "because"})
            self.assertEqual(reason.exception.code, "destination_session_invalid_request")
            digest_retry = await call("restart_session", {"reason": "content_digest_mismatch"})
            assert_group_conforms(self, digest_retry)
            self.assertNotEqual(digest_retry["session_id"], restarted["session_id"])

            committed = box.commit(group["file_id"], SHA1, 50 * MIB)
            finalized = await call(
                "finalize",
                {
                    "committed": {
                        "file_id": group["file_id"],
                        "version_id": committed,
                        "sha1": SHA1,
                        "size": 50 * MIB,
                    }
                },
            )
            self.assertEqual(
                finalized,
                {
                    "verified": True,
                    "current_version_id": committed,
                    "current_sha1": SHA1,
                    "unexpected_versions": [],
                },
            )
            self.assertEqual(box.live_tokens(), set())
            with self.assertRaises(DestinationSessionError) as closed:
                await call("renew_credentials", {})
            self.assertEqual(closed.exception.code, "destination_session_closed")
            abandoned = await call("abandon", {"reason": "transfer_failed"})
            self.assertEqual(abandoned, {"placeholder_deleted": False, "revoked": []})
            self.assertIn(group["file_id"], box.files, "a verified file is never deleted")

    async def test_a_replay_carries_no_group_and_describe_group_recovers_it(self) -> None:
        box = FakeBox({"123": source_file(50 * MIB)})
        fail_revocation = False

        async def revoke(token: str) -> None:
            if fail_revocation:
                raise RuntimeError("Box revocation is down")
            box.revoked.add(token)

        with serve(box):
            prepared = await self.create(
                ["123"],
                box_destination(
                    worker_credentials=2, client_id=None, client_secret=None, revoke_token=revoke
                ),
            )
            (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
            call = self.handler(prepared.transfer_id, group)
            exchanges = len(box.exchanges)

            # BeamCore lost the transfer's route stream: the SDK replays its routes, which name
            # the group and its session, without the group itself.
            generation = "55555555-5555-4555-8555-555555555555"
            await self.control.recovery_leases[prepared.transfer_id]["replay_routes"](generation)
            self.assertEqual(len(self.control.sent("transfer.route_stream.manifest")), 1)
            self.assertEqual(len(box.exchanges), exchanges, "a replay mints no token")
            replayed = [
                route
                for batch in self.control.sent("transfer.route_stream.batch")
                if batch["route_generation_id"] == generation
                for route in batch["route_batch"]["routes"]
            ]
            self.assertEqual(len(replayed), 7)
            for route in replayed:
                self.assertEqual(route["multipart_group_id"], group["multipart_group_id"])
                self.assertEqual(route["dest_url"], group["upload_part_url"])

            # BeamCore asks for the group: the same session with fresh tokens, every earlier
            # one revoked first.
            session = box.session_of(group["file_id"])
            earlier = box.live_tokens()
            fail_revocation = True
            with self.assertRaises(DestinationSessionError) as unrevoked:
                await call("describe_group", {})
            self.assertEqual(unrevoked.exception.code, "box_revocation_failed")
            self.assertEqual(len(box.exchanges), exchanges, "nothing is minted while a token lives")
            fail_revocation = False
            described = await call("describe_group", {})
            assert_group_conforms(self, described)
            unchanged = ("control_headers", "worker_credentials")
            self.assertEqual(
                {key: value for key, value in described.items() if key not in unchanged},
                {key: value for key, value in group.items() if key not in unchanged},
            )
            self.assertIs(box.session_of(group["file_id"]), session)
            self.assertFalse(session["aborted"], "describe_group never aborts the session")
            self.assertEqual(len(described["worker_credentials"]), 2)
            old_ids = {item["credential_id"] for item in group["worker_credentials"]}
            self.assertFalse(
                {item["credential_id"] for item in described["worker_credentials"]} & old_ids
            )
            fresh = {
                bearer(described["control_headers"]),
                *(bearer(item["headers"]) for item in described["worker_credentials"]),
            }
            self.assertEqual(box.live_tokens(), fresh, "every earlier token is revoked")
            self.assertFalse(earlier & fresh)

            with self.assertRaises(DestinationSessionError) as unknown:
                await self.control.destination_handlers[prepared.transfer_id](
                    "other", "describe_group", {}
                )
            self.assertEqual(unknown.exception.code, "destination_session_unknown_group")
            committed = box.commit(group["file_id"], SHA1, 50 * MIB)
            await call(
                "finalize",
                {
                    "committed": {
                        "file_id": group["file_id"],
                        "version_id": committed,
                        "sha1": SHA1,
                        "size": 50 * MIB,
                    }
                },
            )
            with self.assertRaises(DestinationSessionError) as closed:
                await call("describe_group", {})
            self.assertEqual(closed.exception.code, "destination_session_closed")
            await call("abandon", {"reason": "transfer_failed"})
            with self.assertRaises(DestinationSessionError) as abandoned:
                await call("describe_group", {})
            self.assertEqual(abandoned.exception.code, "destination_session_abandoned")

    async def test_sign_source_signs_one_whole_read_pinned_to_the_planned_version(self) -> None:
        box = FakeBox({})
        with s3_store(checksum=SHA1, version_id="version-1") as signed, serve(box):
            prepared = await self.sdk.transfers.create_transfer(
                sources=[r2_source()], destinations=[box_destination()], distribute=False
            )
            (group,) = self.control.sent("transfer.route_stream.manifest")[-1]["groups"]
            call = self.handler(prepared.transfer_id, group)
            requests = len(box.requests)
            signed.clear()

            signed_at = datetime.now(timezone.utc)
            grant = await call("sign_source", {"source_id": "src_0"})
            self.assertEqual(set(grant), {"source_id", "url", "headers", "expires_at"})
            self.assertEqual(grant["source_id"], "src_0")
            self.assertEqual(
                grant["url"],
                "https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=s",
            )
            self.assertEqual(
                grant["headers"], {"If-Match": '"etag-1"'}, "the planned ETag, never a Range"
            )
            self.assertEqual(
                signed,
                [
                    {
                        "operation": "get_object",
                        "Bucket": "bucket",
                        "Key": "video.mp4",
                        "IfMatch": '"etag-1"',
                        "VersionId": "version-1",
                        "ExpiresIn": 3601,
                    }
                ],
                "one GET of the whole object, pinned to the planned ETag and version, "
                "for an hour plus 50 MiB at 100 MB/s",
            )
            expires_at = datetime.fromisoformat(grant["expires_at"].replace("Z", "+00:00"))
            self.assertGreaterEqual(expires_at, signed_at + timedelta(seconds=3599))
            self.assertLessEqual(expires_at, datetime.now(timezone.utc) + timedelta(seconds=3601))
            self.assertEqual(len(box.requests), requests, "signing calls no Box API")

            for args in ({"source_id": "src_1"}, {}):
                with self.assertRaises(DestinationSessionError) as invalid:
                    await call("sign_source", args)
                self.assertEqual(invalid.exception.code, "destination_session_invalid_request")
            with self.assertRaises(DestinationSessionError) as unknown:
                await self.control.destination_handlers[prepared.transfer_id](
                    "other", "sign_source", {"source_id": "src_0"}
                )
            self.assertEqual(unknown.exception.code, "destination_session_unknown_group")
            committed = box.commit(group["file_id"], SHA1, 50 * MIB)
            await call(
                "finalize",
                {
                    "committed": {
                        "file_id": group["file_id"],
                        "version_id": committed,
                        "sha1": SHA1,
                        "size": 50 * MIB,
                    }
                },
            )
            with self.assertRaises(DestinationSessionError) as closed:
                await call("sign_source", {"source_id": "src_0"})
            self.assertEqual(closed.exception.code, "destination_session_closed")
            await call("abandon", {"reason": "transfer_failed"})
            with self.assertRaises(DestinationSessionError) as abandoned:
                await call("sign_source", {"source_id": "src_0"})
            self.assertEqual(abandoned.exception.code, "destination_session_abandoned")

    async def test_a_source_that_cannot_be_signed_fails_sign_source_without_its_url(self) -> None:
        secret = "https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=secret"

        def unsignable(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            raise RuntimeError(f"{secret} could not be signed")

        box = FakeBox({})
        with s3_store(checksum=SHA1), serve(box):
            prepared = await self.sdk.transfers.create_transfer(
                sources=[r2_source()], destinations=[box_destination()], distribute=False
            )
            (group,) = self.control.sent("transfer.route_stream.manifest")[-1]["groups"]
            with (
                patch.object(client_api, "sign_source_object", unsignable),
                self.assertRaises(BoxDestinationError) as failed,
            ):
                await self.handler(prepared.transfer_id, group)(
                    "sign_source", {"source_id": "src_0"}
                )
        self.assertEqual(failed.exception.code, "source_sign_failed")
        self.assertNotIn("http", str(failed.exception))

    async def test_the_post_check_accepts_a_later_version_with_the_committed_content(self) -> None:
        box = FakeBox({"123": source_file(50 * MIB)})
        with serve(box):
            prepared = await self.create(["123"])
            (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
            call = self.handler(prepared.transfer_id, group)
            # A late retry of the same upload writes a second version with identical content.
            box.commit(group["file_id"], SHA1, 50 * MIB)
            repeated = box.commit(group["file_id"], SHA1, 50 * MIB)
            finalized = await call(
                "finalize",
                {
                    "committed": {
                        "file_id": group["file_id"],
                        "version_id": repeated,
                        "sha1": SHA1,
                        "size": 50 * MIB,
                    }
                },
            )
            self.assertEqual(
                finalized,
                {
                    "verified": True,
                    "current_version_id": repeated,
                    "current_sha1": SHA1,
                    "unexpected_versions": [],
                },
            )

    async def test_the_post_check_flags_a_tampered_version_and_abandon_deletes_the_placeholder(
        self,
    ) -> None:
        box = FakeBox({"123": source_file(50 * MIB)})
        with serve(box):
            prepared = await self.create(["123"])
            (group,) = self.control.sent("transfer.route_stream.manifest")[0]["groups"]
            call = self.handler(prepared.transfer_id, group)
            committed = box.commit(group["file_id"], SHA1, 50 * MIB)
            extra = box.commit(group["file_id"], OTHER_SHA1, 50 * MIB)
            finalized = await call(
                "finalize",
                {
                    "committed": {
                        "file_id": group["file_id"],
                        "version_id": committed,
                        "sha1": SHA1,
                        "size": 50 * MIB,
                    }
                },
            )
            self.assertFalse(finalized["verified"])
            self.assertEqual(finalized["current_version_id"], extra)
            self.assertEqual(finalized["current_sha1"], OTHER_SHA1)
            self.assertEqual(finalized["unexpected_versions"], [extra])
            self.assertIn("is not the committed version", finalized["reason"])
            self.assertEqual(box.live_tokens(), set())

            abandoned = await call("abandon", {"reason": "destination_tampered"})
            self.assertTrue(abandoned["placeholder_deleted"])
            self.assertNotIn(group["file_id"], box.files)
            with self.assertRaises(DestinationSessionError) as gone:
                await call(
                    "finalize",
                    {
                        "committed": {
                            "file_id": group["file_id"],
                            "version_id": committed,
                            "sha1": SHA1,
                            "size": 1,
                        }
                    },
                )
            self.assertEqual(gone.exception.code, "destination_session_abandoned")
            handler = self.control.destination_handlers[prepared.transfer_id]
            with self.assertRaises(DestinationSessionError) as unknown:
                await handler("other", "abandon", {"reason": "x"})
            self.assertEqual(unknown.exception.code, "destination_session_unknown_group")
            with self.assertRaises(DestinationSessionError) as invalid:
                await call("finalize", {"committed": {"file_id": group["file_id"]}})
            self.assertEqual(invalid.exception.code, "destination_session_invalid_request")

    async def test_terminal_transfers_and_close_revoke_every_live_token(self) -> None:
        box = FakeBox(
            {
                "123": source_file(50 * MIB),
                "124": source_file(50 * MIB, "second.bin"),
                "125": source_file(50 * MIB, "third.bin"),
                "126": source_file(50 * MIB, "fourth.bin"),
            }
        )
        with serve(box):

            async def start(file_id: str) -> tuple[Any, dict[str, Any]]:
                self.control.status = "running"
                prepared = await self.create([file_id])
                group = self.control.sent("transfer.route_stream.manifest")[-1]["groups"][0]
                self.assertTrue(box.live_tokens())
                return prepared, group

            for file_id, outcome in (("123", "failed"), ("124", "cancelled")):
                prepared, group = await start(file_id)
                self.control.status = outcome
                await self.sdk.transfers.status(prepared.transfer_id)
                self.assertTrue(box.session_of(group["file_id"])["aborted"], outcome)
                self.assertNotIn(group["file_id"], box.files, outcome)
                self.assertEqual(box.live_tokens(), set(), outcome)
                self.assertIn(prepared.transfer_id, self.control.stopped_destination_sessions)

            prepared, group = await start("125")
            self.control.status = "completed"
            await self.sdk.transfers.status(prepared.transfer_id)
            self.assertEqual(box.live_tokens(), set())
            self.assertIn(group["file_id"], box.files, "a completed transfer's file is kept")

            prepared, _ = await start("126")
            await self.sdk.transfers.close()
            self.assertEqual(box.live_tokens(), set(), "closing revokes every live token")
            self.assertIn(prepared.transfer_id, self.control.stopped_destination_sessions)


class DestinationSessionResponderTests(unittest.IsolatedAsyncioTestCase):
    async def test_the_responder_checks_the_scope_exactly_and_advertises_its_capability(
        self,
    ) -> None:
        control = TransferClientControl(
            api_key="b1m_scope_key_123", nats_url="nats://127.0.0.1:4222", environment="dev"
        )
        subscriptions: list[dict[str, Any]] = []

        class Subscription:
            def __init__(self) -> None:
                self.unsubscribed = False

            async def unsubscribe(self) -> None:
                self.unsubscribed = True

        class FakeNats:
            is_closed = False

            async def subscribe(self, subject: str, cb: Any, **_kwargs: Any) -> Subscription:
                subscription = Subscription()
                subscriptions.append({"subject": subject, "cb": cb, "subscription": subscription})
                return subscription

            async def flush(self) -> None:
                return None

        hellos: list[tuple[str, dict[str, Any]]] = []

        async def connection(_control: TransferClientControl) -> FakeNats:
            return FakeNats()

        async def request(
            _control: TransferClientControl,
            message_type: str,
            payload: dict[str, Any],
            *_args: Any,
            **_kwargs: Any,
        ) -> dict:
            hellos.append((message_type, payload))
            return {"capabilities": [DESTINATION_SESSION_CAPABILITY]}

        transfer_id = "33333333-3333-4333-8333-333333333333"
        handled: list[tuple[str, str, dict[str, Any]]] = []

        async def handler(group_id: str, operation: str, args: dict[str, Any]) -> dict[str, Any]:
            handled.append((group_id, operation, args))
            if operation == "abandon":
                raise BoxDestinationError("box_session_required", "boom")
            return {"revoked": ["w-1"], "failed": []}

        with (
            patch.object(TransferClientControl, "_connection", connection),
            patch.object(TransferClientControl, "request", request),
        ):
            await control.serve_destination_session(transfer_id, handler)
        self.assertEqual(
            subscriptions[0]["subject"],
            f"beam.transfer.client.dev.sdk.b1m_scope_ke.transfer.{transfer_id}.destination_session",
        )
        self.assertEqual(
            hellos,
            [
                (
                    "runtime.hello",
                    {
                        "capabilities": [
                            "integrity-signing/v1",
                            "sdk-performance/v2",
                            DESTINATION_SESSION_CAPABILITY,
                        ]
                    },
                )
            ],
        )

        scope = {
            "schema_version": "transfer-client-control/v7",
            "capability": DESTINATION_SESSION_CAPABILITY,
            "request_id": "req-1",
            "transfer_id": transfer_id,
            "key_prefix": "b1m_scope_ke",
            "environment": "dev",
            "multipart_group_id": "group-1",
        }

        async def send(request_body: dict[str, Any]) -> dict[str, Any]:
            replies: list[bytes] = []

            class Message:
                data = json.dumps(request_body).encode()

                async def respond(self, data: bytes) -> None:
                    replies.append(data)

            await subscriptions[0]["cb"](Message())
            return dict(json.loads(replies[0]))

        ok = await send(
            {
                **scope,
                "producer": "transfer-runtime",
                "operation": "revoke_credentials",
                "args": {"credential_ids": ["w-1"]},
            }
        )
        self.assertEqual(
            ok,
            {
                "schema_version": "transfer-client-control/v7",
                "capability": DESTINATION_SESSION_CAPABILITY,
                "environment": "dev",
                "key_prefix": "b1m_scope_ke",
                "transfer_id": transfer_id,
                "request_id": "req-1",
                "multipart_group_id": "group-1",
                "operation": "revoke_credentials",
                "ok": True,
                "result": {"revoked": ["w-1"], "failed": []},
            },
        )
        self.assertEqual(handled, [("group-1", "revoke_credentials", {"credential_ids": ["w-1"]})])

        for mismatch in (
            {"key_prefix": "b1m_other_ke"},
            {"environment": "prod"},
            {"transfer_id": "44444444-4444-4444-8444-444444444444"},
            {"capability": "integrity-signing/v1"},
            {"schema_version": "transfer-client-control/v6"},
            {"producer": "sdk"},
            {"request_id": ""},
            {"operation": "commit"},
            {"args": []},
        ):
            reply = await send({**scope, "operation": "revoke_credentials", "args": {}, **mismatch})
            self.assertFalse(reply["ok"], mismatch)
            self.assertEqual(reply["error"]["code"], "destination_session_scope_mismatch")
            self.assertEqual(reply["transfer_id"], transfer_id)
        self.assertEqual(len(handled), 1, "a mismatched request never reaches the provider")

        failed = await send({**scope, "operation": "abandon", "args": {"reason": "x"}})
        self.assertEqual(
            failed["error"],
            {"code": "box_session_required", "message": "box_session_required: boom"},
        )
        control.stop_destination_session(transfer_id)
        await asyncio.sleep(0)
        self.assertTrue(subscriptions[0]["subscription"].unsubscribed)


class SourceDigestReadableTests(unittest.TestCase):
    def test_beamcore_digests_only_a_directly_readable_https_source(self) -> None:
        def readable(url: str, provider: str | None = None) -> bool:
            source = PreparedHttpSource(source_id="s", url=url, provider=provider, size=1)
            return box_api.source_digest_readable(source)

        r2 = "https://acct.r2.cloudflarestorage.com/bucket/video.mp4?X-Amz-Signature=s"
        self.assertTrue(readable(r2, "r2"))
        self.assertTrue(
            readable("https://bucket.s3.us-east-1.amazonaws.com/video.mp4?X-Amz-Signature=s", "s3")
        )
        self.assertTrue(readable("https://files.example.com/video.mp4"))
        self.assertFalse(readable(r2.replace("https:", "http:"), "r2"), "plain HTTP")
        hub = "https://huggingface.co/org/repo/resolve/main/model.bin"
        self.assertFalse(readable(hub, "huggingface"))
        self.assertFalse(readable("https://files.example.com/a", " HuggingFace "), "by label")
        self.assertFalse(readable("https://files.example.com/a", "Box"), "by label")
        self.assertFalse(readable(hub), "by URL host")
        self.assertFalse(readable("https://cdn-lfs.hf.co/repo/model.bin", "s3"), "by URL host")
        self.assertFalse(readable("https://dl.boxcloud.com./d/1", "r2"), "trailing dot")
        self.assertFalse(readable("https://api.box.com/2.0/files/1/content"), "by URL host")
        self.assertFalse(readable("not a url", "r2"))
        self.assertFalse(readable("https://[::1/video.mp4", "r2"), "unparseable")


class TrustedSha1Tests(unittest.TestCase):
    def test_box_version_sha1_s3_full_object_checksum_otherwise_none(self) -> None:
        encoded = base64.b64encode(bytes.fromhex(SHA1)).decode()
        self.assertEqual(full_object_sha1_hex(encoded, "FULL_OBJECT"), SHA1)
        self.assertEqual(full_object_sha1_hex(encoded, None), SHA1)
        self.assertIsNone(full_object_sha1_hex(f"{encoded}-3", None))
        self.assertIsNone(full_object_sha1_hex(encoded, "COMPOSITE"))
        self.assertIsNone(full_object_sha1_hex("bm90LWEtc2hhMQ==", "FULL_OBJECT"))

        prepared = PreparedHttpSource(
            source_id="s",
            url="https://x",
            size=10,
            metadata={"sha1": SHA1.upper(), "etag": '"etag-1"'},
        )
        self.assertEqual(source_trusted_sha1(box_source("1"), prepared), SHA1)
        self.assertIsNone(
            source_trusted_sha1(
                HippiusProviderDestination(bucket="b", key="k", api_token="t"),  # type: ignore[arg-type]
                prepared,
            )
        )

        heads: list[dict[str, Any]] = []
        checksum_type = {"value": "FULL_OBJECT"}

        class Client:
            def head_object(self, **params: Any) -> dict[str, Any]:
                heads.append(params)
                return {"ChecksumSHA1": encoded, "ChecksumType": checksum_type["value"]}

        from beam_network_sdk.models import S3ProviderSource

        s3 = S3ProviderSource(
            bucket="bucket", key="file.bin", access_key_id="ak", secret_access_key="sk"
        )
        self.assertEqual(
            source_trusted_sha1(s3, prepared, client_factory=lambda *_args, **_kwargs: Client()),
            SHA1,
        )
        self.assertEqual(
            heads[0],
            {
                "Bucket": "bucket",
                "Key": "file.bin",
                "ChecksumMode": "ENABLED",
                "IfMatch": '"etag-1"',
            },
        )
        checksum_type["value"] = "COMPOSITE"
        self.assertIsNone(
            source_trusted_sha1(s3, prepared, client_factory=lambda *_args, **_kwargs: Client())
        )


if __name__ == "__main__":
    unittest.main()
