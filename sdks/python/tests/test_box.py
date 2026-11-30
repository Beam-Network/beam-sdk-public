from __future__ import annotations

import json
import threading
import time
import unittest
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from pydantic import ValidationError
from test_functional_client import FakeTransferControl, fake_plan_descriptor

from beam_network_sdk import BeamSDK, BoxAPIError, BoxProviderSource, box_folder_sources
from beam_network_sdk import box as box_api
from beam_network_sdk.models import ChunkSigningPlanItem, HippiusProviderDestination
from beam_network_sdk.provider_signing import (
    prepare_provider_destination,
    prepare_provider_source,
    prepare_provider_source_for_plan,
    sign_source_read_range,
    source_chunk_grant,
)

TOKEN = "box_test_access_token"
TRANSFER_ID = "22222222-2222-4222-8222-222222222222"
SHA1 = "85136c79cbf9fe36bb9d05d0639c70c265c18d37"
FILE = {
    "type": "file",
    "id": "123",
    "etag": "3",
    "name": "video.mp4",
    "size": 2048,
    "sha1": SHA1,
    "file_version": {"type": "file_version", "id": "987", "sha1": SHA1},
}


class BoxConfigTests(unittest.TestCase):
    def test_a_box_source_needs_a_numeric_file_id_and_is_no_destination(self) -> None:
        with self.assertRaises(ValidationError):
            BoxProviderSource(file_id="../folders/0", token=TOKEN)
        source = BoxProviderSource(file_id="123", token=TOKEN)
        self.assertEqual(source.provider, "box")
        self.assertNotIn(TOKEN, repr(source))
        with self.assertRaisesRegex(TypeError, "a BoxProviderSource is a Box source"):
            prepare_provider_destination(source)  # type: ignore[arg-type]


class BoxSourceTests(unittest.TestCase):
    def test_file_source_resolves_to_the_download_url_pinned_to_its_version(self) -> None:
        with serve_box(files={"123": FILE}) as box:
            prepared = prepare_provider_source(
                BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api),
                index=0,
                expires_in=3600,
            )
            planned = prepare_provider_source_for_plan(
                BoxProviderSource(
                    file_id="123", token=TOKEN, api_base_url=box.api, path="renamed.mp4"
                )
            )

        self.assertEqual(
            box.requests[:2],
            [
                "GET /2.0/files/123?fields=name,size,sha1,etag,file_version",
                "GET /2.0/files/123/content?version=987",
            ],
        )
        self.assertEqual(box.authorizations[:2], [f"Bearer {TOKEN}"] * 2)
        self.assertEqual(prepared.provider, "box")
        self.assertEqual(prepared.url, "https://dl.boxcloud.com/d/1/123-987-1/download")
        self.assertEqual(prepared.size, 2048)
        self.assertEqual(prepared.filename, "video.mp4")
        self.assertIsNone(prepared.headers)
        self.assertEqual(
            prepared.metadata,
            {
                "driver": "box",
                "file_id": "123",
                "version_id": "987",
                "sha1": SHA1,
                "box_etag": "3",
                "name": "video.mp4",
            },
        )
        # The requested hour is capped by Box's own ~15 minute URL lifetime.
        assert prepared.expires_at is not None
        remaining = (
            datetime.fromisoformat(prepared.expires_at) - datetime.now(timezone.utc)
        ).total_seconds()
        self.assertLessEqual(remaining, box_api.BOX_DOWNLOAD_URL_TTL_SECONDS)
        self.assertGreater(remaining, 600)
        assert_no_credential(self, prepared.model_dump_json())

        self.assertIsNone(planned.url)
        self.assertEqual(planned.filename, "renamed.mp4")
        self.assertEqual(planned.metadata["version_id"], "987")
        assert_no_credential(self, planned.model_dump_json())

    def test_a_just_uploaded_file_is_retried_on_202(self) -> None:
        with serve_box(files={"123": FILE}, content={"123": [202, 202]}) as box:
            prepared = prepare_provider_source(
                BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)
            )
        self.assertEqual(prepared.url, "https://dl.boxcloud.com/d/1/123-987-1/download")
        self.assertEqual(sum("/content" in line for line in box.requests), 3)

        stuck = {"123": [202] * box_api.BOX_MAX_ATTEMPTS}
        with serve_box(files={"123": FILE}, content=stuck) as box:
            with self.assertRaises(BoxAPIError) as raised:
                prepare_provider_source(
                    BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)
                )
            # The failure was not cached: the next signer asks Box again.
            url, _headers, _expires = source_chunk_grant(
                chunk=chunk_at(0),
                source=BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api),
                expires_in=3600,
                version_id="987",
            )
        self.assertEqual(raised.exception.status_code, 202)
        self.assertIn(
            f"still not ready after {box_api.BOX_MAX_ATTEMPTS} attempts", str(raised.exception)
        )
        self.assertTrue(url.startswith("https://dl.boxcloud.com/"))
        self.assertEqual(len(content_calls(box)), box_api.BOX_MAX_ATTEMPTS + 1)

    def test_rate_limits_retry_and_an_expired_token_fails_clearly(self) -> None:
        with serve_box(files={"123": FILE}, metadata={"123": [429]}) as box:
            prepared = prepare_provider_source(
                BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)
            )
        self.assertEqual(prepared.size, 2048)
        self.assertEqual(sum(line.startswith("GET /2.0/files/123?") for line in box.requests), 2)

        with (
            serve_box(files={"123": FILE}, metadata={"123": [401]}) as box,
            self.assertRaises(BoxAPIError) as raised,
        ):
            prepare_provider_source(
                BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)
            )
        self.assertEqual(raised.exception.status_code, 401)
        self.assertEqual(raised.exception.code, "invalid_token")
        self.assertTrue(str(raised.exception).startswith("Box access token expired or invalid"))
        self.assertNotIn(TOKEN, str(raised.exception))

        with serve_box(files={}) as box, self.assertRaises(BoxAPIError) as raised:
            prepare_provider_source(
                BoxProviderSource(file_id="555", token=TOKEN, api_base_url=box.api)
            )
        self.assertEqual(
            str(raised.exception), "Box file 555 lookup failed status=404 code=not_found"
        )

    def test_a_folder_expands_recursively_into_one_source_per_file(self) -> None:
        files = {
            file_id: {**FILE, "id": file_id, "name": name, "file_version": {"id": version}}
            for file_id, name, version in (
                ("201", "a.bin", "301"),
                ("202", "b.bin", "302"),
                ("203", "c.bin", "303"),
            )
        }
        folders = {
            "0": [
                [
                    {"type": "file", "id": "201", "name": "a.bin", "size": 2048},
                    {"type": "folder", "id": "11", "name": "sub"},
                ],
                [
                    {"type": "file", "id": "204", "name": "empty.txt", "size": 0},
                    {"type": "web_link", "id": "205", "name": "link"},
                ],
            ],
            "11": [
                [
                    {"type": "file", "id": "202", "name": "b.bin", "size": 2048},
                    {"type": "folder", "id": "12", "name": "deeper"},
                ]
            ],
            "12": [[{"type": "file", "id": "203", "name": "c.bin", "size": 2048}]],
        }
        with serve_box(files=files, folders=folders) as box:
            sources = box_folder_sources(folder_id="0", token=TOKEN, api_base_url=box.api)
            listing_requests = list(box.requests)
            prepared = [
                prepare_provider_source(source, index=index) for index, source in enumerate(sources)
            ]

        self.assertEqual(
            [(source.file_id, source.path) for source in sources],
            [("201", "a.bin"), ("202", "sub/b.bin"), ("203", "sub/deeper/c.bin")],
        )
        self.assertTrue(all(source.token.get_secret_value() == TOKEN for source in sources))
        fields = "fields=id,type,name,size,sha1,etag,file_version"
        self.assertEqual(
            listing_requests,
            [
                f"GET /2.0/folders/0/items?usemarker=true&limit=1000&{fields}",
                f"GET /2.0/folders/0/items?usemarker=true&limit=1000&{fields}&marker=m1",
                f"GET /2.0/folders/11/items?usemarker=true&limit=1000&{fields}",
                f"GET /2.0/folders/12/items?usemarker=true&limit=1000&{fields}",
            ],
        )
        self.assertEqual(
            [source.filename for source in prepared], ["a.bin", "sub/b.bin", "sub/deeper/c.bin"]
        )
        self.assertEqual(
            [source.metadata["version_id"] for source in prepared], ["301", "302", "303"]
        )
        for source in prepared:
            assert_no_credential(self, source.model_dump_json())

    def test_chunk_grants_require_the_prepared_version_and_refuse_an_etag_pin(self) -> None:
        chunk = ChunkSigningPlanItem(
            chunk_index=0,
            source_id="src_0",
            source_chunk_index=0,
            source_offset=0,
            chunk_size=1024,
            source_url="https://unused.example/",
        )
        with serve_box(files={"123": FILE}) as box:
            source = BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)
            with self.assertRaisesRegex(ValueError, "require the prepared file version_id"):
                source_chunk_grant(chunk=chunk, source=source, expires_in=3600)
            with self.assertRaisesRegex(ValueError, "pin a file version, not an ETag"):
                source_chunk_grant(
                    chunk=chunk, source=source, expires_in=3600, if_match="3", version_id="987"
                )
            url, headers, expires_at = source_chunk_grant(
                chunk=chunk, source=source, expires_in=3600, version_id="987"
            )
            audit = sign_source_read_range(
                source, offset=10, length=20, expires_in=3600, version_id="987"
            )

        self.assertTrue(url.startswith("https://dl.boxcloud.com/"))
        self.assertEqual(headers, {"Range": "bytes=0-1023"})
        for expiry in (expires_at, audit["expires_at"]):
            remaining = (
                datetime.fromisoformat(expiry.replace("Z", "+00:00")) - datetime.now(timezone.utc)
            ).total_seconds()
            self.assertLessEqual(remaining, box_api.BOX_DOWNLOAD_URL_TTL_SECONDS)
        self.assertEqual(audit["headers"], {"Range": "bytes=10-29"})
        self.assertEqual(audit["url"], url)
        assert_no_credential(self, json.dumps([url, headers, audit]))
        self.assertEqual(content_calls(box), ["GET /2.0/files/123/content?version=987"])

    def test_a_files_chunks_share_one_link_until_it_nears_the_minimum_route_life(self) -> None:
        with serve_box(files={"123": FILE}) as box:
            source = BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)

            def sign(index: int) -> tuple[str, dict[str, str], str]:
                return source_chunk_grant(
                    chunk=chunk_at(index), source=source, expires_in=3600, version_id="987"
                )

            grants = [sign(index) for index in range(50)]
            self.assertEqual(len(content_calls(box)), 1)
            self.assertEqual({grant[0] for grant in grants}, {grants[0][0]})
            self.assertEqual(
                [grant[1]["Range"] for grant in grants[:2]], ["bytes=0-1023", "bytes=1024-2047"]
            )

            # The link was issued with 840 s of life. With 670 s left it is still served...
            reuse_window = (
                box_api.BOX_DOWNLOAD_URL_TTL_SECONDS - box_api.BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS
            )
            with clock_offset(reuse_window - 10):
                still_shared = sign(50)
            self.assertEqual(still_shared[0], grants[0][0])
            self.assertEqual(len(content_calls(box)), 1)
            # ...but with 650 s left the next chunk resolves a fresh link for the same version.
            with clock_offset(reuse_window + 10):
                renewed = sign(51)
        self.assertNotEqual(renewed[0], grants[0][0])
        self.assertEqual(content_calls(box), ["GET /2.0/files/123/content?version=987"] * 2)

    def test_concurrent_signers_share_one_resolution_and_tokens_never_share_a_link(self) -> None:
        with serve_box(files={"123": FILE}, content_delay=0.2) as box:
            first = BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)
            with ThreadPoolExecutor(max_workers=16) as pool:
                grants = list(
                    pool.map(
                        lambda index: source_chunk_grant(
                            chunk=chunk_at(index), source=first, expires_in=3600, version_id="987"
                        ),
                        range(16),
                    )
                )
            self.assertEqual(len(content_calls(box)), 1)
            self.assertEqual({grant[0] for grant in grants}, {grants[0][0]})

            other_token = f"{TOKEN}_other"
            second = BoxProviderSource(file_id="123", token=other_token, api_base_url=box.api)
            other = source_chunk_grant(
                chunk=chunk_at(0), source=second, expires_in=3600, version_id="987"
            )
        self.assertEqual(len(content_calls(box)), 2)
        self.assertNotEqual(other[0], grants[0][0])
        self.assertEqual(box.authorizations[-1], f"Bearer {other_token}")

    def test_the_link_cache_stays_bounded_evicting_the_oldest_link(self) -> None:
        with (
            serve_box(files={}) as box,
            patch.object(box_api, "_DOWNLOAD_CACHE_MAX_ENTRIES", 3),
        ):

            def sign(file_id: str) -> None:
                source_chunk_grant(
                    chunk=chunk_at(0),
                    source=BoxProviderSource(file_id=file_id, token=TOKEN, api_base_url=box.api),
                    expires_in=3600,
                    version_id="987",
                )

            for file_id in ("401", "402", "403", "404"):
                sign(file_id)
            self.assertEqual(len(content_calls(box)), 4)
            sign("402")
            self.assertEqual(len(content_calls(box)), 4, "a recent link is still cached")
            sign("401")
            self.assertEqual(len(content_calls(box)), 5, "the oldest link was evicted")


class BoxProviderTransferTests(unittest.IsolatedAsyncioTestCase):
    async def test_routes_carry_no_token_and_resigning_resolves_a_fresh_url(self) -> None:
        class EchoPlanControl(FakeTransferControl):
            """Plans the prepared Box source as BeamCore does: two 1 KiB chunks, metadata kept."""

            async def request(
                self,
                message_type: str,
                payload: dict,
                transfer_id: str | None = None,
                idempotency_key: str | None = None,
            ) -> dict:
                if message_type == "transfer.prepare":
                    source = payload["sources"][0]
                    descriptor = fake_plan_descriptor(
                        chunk_size=1024, final_object_key=f"box/{source['filename']}"
                    )
                    descriptor["sources"][0] = {**source, "global_chunk_start": 0, "chunk_count": 2}
                    descriptor["destinations"][0]["provider"] = "hippius"
                    descriptor["logical_chunk_count"] = 2
                    descriptor["delivery_route_count"] = 2
                    self.prepare_plan_descriptor = descriptor
                return await super().request(message_type, payload, transfer_id, idempotency_key)

        with serve_box(files={"123": FILE}) as box:
            sdk = BeamSDK(api_key="b1m_py", nats_url="nats://127.0.0.1:4222")
            control = EchoPlanControl()
            sdk._control = control  # type: ignore[assignment]
            sdk.transfers._control = control  # type: ignore[assignment]
            try:
                await sdk.transfers.prepare_provider_transfer(
                    sources=[BoxProviderSource(file_id="123", token=TOKEN, api_base_url=box.api)],
                    destinations=[
                        HippiusProviderDestination(
                            bucket="archive", key="box/", api_token="hippius", base_url=box.origin
                        )
                    ],
                    transfer_id=TRANSFER_ID,
                )
                # BeamCore asks for a re-sign once a route has less than its minimum life left.
                with clock_offset(box_api.BOX_DOWNLOAD_URL_TTL_SECONDS - 600 + 1):
                    reply = await control.recovery_signers[TRANSFER_ID](  # type: ignore[operator]
                        {
                            "transfer_id": TRANSFER_ID,
                            "route_generation_id": "recover-box",
                            "chunks": [
                                {
                                    "source_id": "src_0",
                                    "destination_id": "dst_0",
                                    "chunk_index": 1,
                                    "delivery_index": 1,
                                    "source_offset": 1024,
                                    "chunk_size": 1024,
                                    "logical_attempt_index": 1,
                                    "attempt_slot": 0,
                                    "part_number": 2,
                                    "route_generation_id": "recover-box",
                                    "multipart_group_id": "",
                                    "final_object_key": "box/video.mp4",
                                    "upload_id": "",
                                }
                            ],
                        }
                    )
            finally:
                await sdk.transfers.close()

        sent = [call for call in control.calls if call["message_type"].startswith("transfer.")]
        self.assertEqual(
            [call["message_type"] for call in sent],
            [
                "transfer.prepare",
                "transfer.route_stream.begin",
                "transfer.route_stream.batch",
                "transfer.route_stream.complete",
            ],
        )
        assert_no_credential(self, json.dumps([call["payload"] for call in sent], default=str))

        # Prepare resolved the link once; both chunk routes read it with their own Range.
        prepared_url = sent[0]["payload"]["sources"][0]["url"]
        source_chunks = sent[2]["payload"]["route_batch"]["source_chunks"]
        self.assertEqual([chunk["source_url"] for chunk in source_chunks], [prepared_url] * 2)
        # A Hippius route is a plain PUT: BeamCore refuses multipart metadata such as
        # part_number on it.
        for route in sent[2]["payload"]["route_batch"]["routes"]:
            self.assertNotIn("multipart_group_id", route)
            self.assertNotIn("part_number", route.get("metadata", {}))
        # Chunks are signed concurrently, so the batch order is not fixed.
        self.assertEqual(
            sorted(
                (chunk["headers"] for chunk in source_chunks),
                key=lambda headers: int(headers["Range"].split("=")[1].split("-")[0]),
            ),
            [{"Range": "bytes=0-1023"}, {"Range": "bytes=1024-2047"}],
        )

        recovered = json.loads(json.dumps(reply, default=lambda value: value.model_dump()))
        assert_no_credential(self, json.dumps(recovered))
        (route,) = recovered["chunk_routes"]
        self.assertEqual(route["headers"], {"Range": "bytes=1024-2047"})
        self.assertTrue(route["source_url"].startswith("https://dl.boxcloud.com/"))
        self.assertNotEqual(route["source_url"], prepared_url)
        # Every resolution, initial and recovered, asks for the version captured at prepare.
        self.assertEqual(content_calls(box), ["GET /2.0/files/123/content?version=987"] * 2)


def chunk_at(index: int) -> ChunkSigningPlanItem:
    return ChunkSigningPlanItem(
        chunk_index=index,
        source_id="src_0",
        source_chunk_index=index,
        source_offset=index * 1024,
        chunk_size=1024,
        source_url="https://unused.example/",
    )


def content_calls(box: _BoxServer) -> list[str]:
    return [line for line in box.requests if "/content" in line]


@contextmanager
def clock_offset(seconds: float) -> Iterator[None]:
    """Move the Box module's clock ``seconds`` ahead, as if that much time had passed."""
    with patch.object(
        box_api, "_utcnow", lambda: datetime.now(timezone.utc) + timedelta(seconds=seconds)
    ):
        yield


def assert_no_credential(test: unittest.TestCase, serialized: str) -> None:
    test.assertNotIn(TOKEN, serialized, "a Box token reached a prepared source or route")
    test.assertNotIn("authorization", serialized.lower())


class _BoxServer:
    """A local stand-in for api.box.com, plus the Hippius presign endpoint for transfer tests.

    ``metadata`` and ``content`` queue the statuses answered before the normal reply for a
    file; folders are lists of pages linked by ``m<n>`` markers.
    """

    def __init__(
        self,
        files: dict[str, dict[str, Any]],
        folders: dict[str, list[list[dict[str, Any]]]],
        metadata: dict[str, list[int]],
        content: dict[str, list[int]],
        content_delay: float,
    ) -> None:
        self.requests: list[str] = []
        self.authorizations: list[str | None] = []
        self.issued = 0
        state = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                parts = urlsplit(self.path)
                query = parse_qs(parts.query)
                segments = parts.path.strip("/").split("/")
                if parts.path.startswith("/api/objectstore/"):
                    key = query["key"][0]
                    return self._json(200, {"url": f"https://hippius.example/{key}"})
                state.requests.append(f"GET {self.path}")
                state.authorizations.append(self.headers.get("Authorization"))

                if segments[:2] == ["2.0", "files"] and segments[3:] == ["content"]:
                    time.sleep(content_delay)
                    queued = content.get(segments[2]) or []
                    if queued and queued.pop(0) == 202:
                        return self._empty(202, {"Retry-After": "0"})
                    state.issued += 1
                    version = query["version"][0]
                    location = f"https://dl.boxcloud.com/d/1/{segments[2]}-{version}-{state.issued}/download"
                    return self._empty(302, {"Location": location})
                if segments[:2] == ["2.0", "files"] and len(segments) == 3:
                    queued = metadata.get(segments[2]) or []
                    status = queued.pop(0) if queued else 200
                    if status == 429:
                        return self._empty(429, {"Retry-After": "0"})
                    if status == 401:
                        return self._empty(
                            401,
                            {"WWW-Authenticate": 'Bearer realm="Service", error="invalid_token"'},
                        )
                    if segments[2] not in files:
                        return self._json(
                            404, {"type": "error", "status": 404, "code": "not_found"}
                        )
                    return self._json(200, files[segments[2]])
                if segments[:2] == ["2.0", "folders"] and segments[3:] == ["items"]:
                    pages = folders[segments[2]]
                    index = int(query["marker"][0][1:]) if "marker" in query else 0
                    last = index == len(pages) - 1
                    next_marker = ("" if index % 2 else None) if last else f"m{index + 1}"
                    return self._json(200, {"entries": pages[index], "next_marker": next_marker})
                return self._json(404, {"type": "error", "status": 404, "code": "not_found"})

            def _json(self, status: int, payload: object) -> None:
                encoded = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def _empty(self, status: int, headers: dict[str, str]) -> None:
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *_args: object) -> None:
                return

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.origin = f"http://127.0.0.1:{self._server.server_address[1]}"
        self.api = f"{self.origin}/2.0"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> _BoxServer:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def serve_box(
    *,
    files: dict[str, dict[str, Any]],
    folders: dict[str, list[list[dict[str, Any]]]] | None = None,
    metadata: dict[str, list[int]] | None = None,
    content: dict[str, list[int]] | None = None,
    content_delay: float = 0.0,
) -> _BoxServer:
    return _BoxServer(files, folders or {}, metadata or {}, content or {}, content_delay)


if __name__ == "__main__":
    unittest.main()
