"""The Agent API client against a fake agent on a real Unix socket, and on a loopback TCP
listener with an app token: negotiation, errors, idempotency, streams, history, whispers, events,
inbox consumers, capabilities, timeouts and the app-token transport."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from collections.abc import Awaitable, Callable
from email.utils import formatdate
from typing import Any
from unittest import mock

from test_agent_api_conformance import SCHEMAS, sample

from beam_network_sdk.agent_api import (
    AgentAPIError,
    AgentCapabilityUnavailableError,
    AgentConflictError,
    AgentInsufficientCreditsError,
    AgentPermissionDeniedError,
    AgentStreamEndedError,
    AgentTimeoutError,
    AgentUnavailableError,
    AgentUnsupportedError,
    BeamLocalAgentClient,
    LocalAgentUnavailableError,
)

ROOM = "btr_room_abc"
CHANNEL = "btr_channel_chat"
MEMBER = "btr_member_ada"
TOKEN = "beam_app_secret_token_value"
EVERYTHING = [
    "btr.rooms",
    "btr.message.listen",
    "btr.message.history",
    "btr.message.whisper",
    "btr.message.metadata.v1",
    "btr.events.v1",
    "btr.inbox.v1",
    "btr.whisper.history",
    "btr.room.keep",
    "btr.webhook.host",
    "btr.webhook.host.exec",
    "local.api.tokens",
]


def full(schema: str, **fields: Any) -> dict[str, Any]:
    """An answer of ``schema`` with every field set, then ``fields``."""
    value: dict[str, Any] = sample(SCHEMAS[schema])
    return {**value, **fields}


def status(capabilities: list[str] | None = None) -> dict[str, Any]:
    return {
        "ready": True,
        "daemon_version": "1.9.0",
        "protocol_version": 14,
        "protocol_min_version": 4,
        "capabilities": EVERYTHING if capabilities is None else capabilities,
    }


PUBLISHER = {
    "member_id": "btr_member_grace",
    "display_name": "Grace",
    "kind": "agent",
    "role_ids": [],
    "is_room_owner": False,
}


def delivery(
    publication_id: str, text: str, schema: str = "MessageDelivery", **extra: Any
) -> dict[str, Any]:
    return {
        **full(schema),
        "publication_id": publication_id,
        "publisher_member_id": "btr_member_grace",
        "publisher_sequence": 1,
        "content_type": "text/plain",
        "payload": base64.b64encode(text.encode()).decode(),
        "text": text,
        "relay_id": "r1",
        "plan_version": 1,
        "received_at": "2026-12-12T09:30:00.123Z",
        "publisher": PUBLISHER,
        "mentions": [MEMBER],
        "mentions_me": True,
        **extra,
    }


class Request:
    def __init__(self, method: str, target: str, headers: dict[str, str], body: bytes):
        self.method = method
        self.target = target
        self.path, _, self.query = target.partition("?")
        self.headers = headers
        self.body = json.loads(body) if body else None


class Answer:
    """How the fake agent answers one request."""

    def __init__(self, writer: asyncio.StreamWriter, reader: asyncio.StreamReader | None = None):
        self._writer = writer
        self.reader = reader
        """The connection's reader: what the client sends after an upgrade."""

    async def reply(self, code: int, body: Any, headers: dict[str, str] | None = None) -> None:
        content = json.dumps(body).encode()
        await self.raw(code, content, {"content-type": "application/json", **(headers or {})})

    async def raw(self, code: int, content: bytes, headers: dict[str, str]) -> None:
        head = [f"HTTP/1.1 {code} X", f"content-length: {len(content)}", "connection: close"]
        head += [f"{name}: {value}" for name, value in headers.items()]
        self._writer.write(("\r\n".join(head) + "\r\n\r\n").encode() + content)
        await self._writer.drain()

    async def head(self, code: int, headers: dict[str, str]) -> None:
        """A head whose body runs until the connection closes (a stream)."""
        head = [f"HTTP/1.1 {code} X", "connection: close"]
        head += [f"{name}: {value}" for name, value in headers.items()]
        self._writer.write(("\r\n".join(head) + "\r\n\r\n").encode())
        await self._writer.drain()

    async def line(self, value: Any) -> None:
        self._writer.write(json.dumps(value).encode() + b"\n")
        await self._writer.drain()

    async def ndjson(self, lines: list[Any], headers: dict[str, str] | None = None) -> None:
        await self.head(
            200,
            {
                "content-type": "application/x-ndjson",
                "beam-stream-ready": "true",
                **(headers or {}),
            },
        )
        for value in lines:
            await self.line(value)

    def cut(self) -> None:
        """Closes the connection without an answer."""
        transport = self._writer.transport
        transport.abort()


Handler = Callable[[Request, Answer], Awaitable[bool | None]]


class FakeAgent:
    def __init__(self, handler: Handler):
        self.handler = handler
        self.requests: list[Request] = []
        self.directory = tempfile.mkdtemp(prefix="beam-agent-")
        self.socket_path = os.path.join(self.directory, "agent.sock")
        self.server: asyncio.AbstractServer | None = None
        self.port = 0
        self.tasks: set[asyncio.Task[None]] = set()

    async def start(self, tcp: bool = False) -> FakeAgent:
        if tcp:
            self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
            self.port = self.server.sockets[0].getsockname()[1]
        else:
            self.server = await asyncio.start_unix_server(self._serve, self.socket_path)
        return self

    async def stop(self) -> None:
        for task in list(self.tasks):
            task.cancel()
        if self.server:
            self.server.close()
        shutil.rmtree(self.directory, ignore_errors=True)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)  # type: ignore[arg-type]
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.decode().split("\r\n")
            method, target, _ = lines[0].split(" ", 2)
            headers = {}
            for line in lines[1:]:
                if line:
                    name, _, value = line.partition(":")
                    headers[name.strip().lower()] = value.strip()
            body = await reader.readexactly(int(headers.get("content-length", "0")))
            request = Request(method, target, headers, body)
            self.requests.append(request)
            answer = Answer(writer, reader)
            if await self.handler(request, answer) is False:
                if request.path == "/v1/status":
                    await answer.reply(200, status())
                else:
                    await answer.reply(404, {"error": {"code": "not_found", "message": "no route"}})
            writer.close()
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError):
            writer.close()
        finally:
            self.tasks.discard(task)  # type: ignore[arg-type]


@unittest.skipIf(sys.platform == "win32", "Unix sockets")
class AgentApiFunctionalTests(unittest.IsolatedAsyncioTestCase):
    async def agent(
        self, handler: Handler, *, tcp: bool = False, **options: Any
    ) -> tuple[FakeAgent, BeamLocalAgentClient]:
        agent = await FakeAgent(handler).start(tcp=tcp)
        if tcp:
            client = BeamLocalAgentClient(
                url=f"http://127.0.0.1:{agent.port}", app_token=TOKEN, **options
            )
        else:
            client = BeamLocalAgentClient(agent.socket_path, **options)
        self.addAsyncCleanup(agent.stop)
        self.addAsyncCleanup(client.aclose)
        return agent, client

    async def test_beam_client_names_the_application_and_a_bad_name_is_refused(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool:
            return False

        agent, client = await self.agent(handle, client_name="acme-notes/1.4.2")
        await client.get_status()
        headers = agent.requests[0].headers
        self.assertEqual(headers["beam-client"], "acme-notes/1.4.2")
        self.assertEqual(headers["beam-local-api-min"], "14")
        self.assertEqual(headers["beam-local-api-max"], "14")
        self.assertNotIn("beam-cli-version", headers)
        self.assertEqual(headers["host"], "beam-agent")
        with self.assertRaises(ValueError):
            BeamLocalAgentClient(agent.socket_path, client_name="no version")

    async def test_an_error_keeps_the_code_retryability_details_and_retry_after(self) -> None:
        later = formatdate(time.time() + 30, usegmt=True)

        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path.endswith("/publish"):
                await answer.reply(
                    503,
                    {
                        "error": {
                            "code": "channel_rekeying",
                            "message": "re-keying",
                            "retryable": True,
                            "details": {"phase": "rekeying"},
                        }
                    },
                    {"retry-after": "7"},
                )
            elif request.path.endswith(f"/whispers/{MEMBER}"):
                await answer.reply(
                    409,
                    {
                        "error": {
                            "code": "message_idempotency_conflict",
                            "message": "other",
                            "retryable": False,
                        }
                    },
                )
            elif request.path == f"/v1/rooms/{ROOM}":
                await answer.reply(
                    503,
                    {"error": {"code": "daemon_stopping", "message": "stopping"}},
                    {"retry-after": later},
                )
            elif request.path.endswith("/keep"):
                await answer.reply(
                    403,
                    {
                        "error": {
                            "code": "app_token_scope_denied",
                            "message": "no",
                            "details": {"required_scope": "rooms:write"},
                        }
                    },
                )
            else:
                return False
            return None

        _, client = await self.agent(handle)
        with self.assertRaises(AgentUnavailableError) as rekeying:
            await client.publish(ROOM, CHANNEL, "hi", idempotency_key="pub-1")
        error = rekeying.exception
        self.assertEqual(
            (error.code, error.retryable, error.retry_after), ("channel_rekeying", True, 7.0)
        )
        self.assertEqual(error.details, {"phase": "rekeying"})
        self.assertEqual(error.idempotency_key, "pub-1", "the key to send the same change again")
        with self.assertRaises(AgentConflictError) as conflict:
            await client.whisper(ROOM, MEMBER, "psst")
        self.assertFalse(conflict.exception.retryable)
        with self.assertRaises(AgentUnavailableError) as stopping:
            await client.get_room(ROOM)
        self.assertTrue(28 <= (stopping.exception.retry_after or 0) <= 31)
        self.assertIsNone(stopping.exception.idempotency_key, "a read carries no key")
        with self.assertRaises(AgentPermissionDeniedError) as denied:
            await client.get_room_keep(ROOM)
        self.assertEqual(denied.exception.required_scope, "rooms:write")

    async def test_a_change_carries_the_callers_key_or_a_fresh_one(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            await answer.reply(200, full("WhisperResult", publication_id="btr_pub_w"))

        agent, client = await self.agent(handle)
        await client.whisper(ROOM, MEMBER, "psst", idempotency_key="whisper-1")
        await client.whisper(ROOM, MEMBER, b"\x01\x02\x03")
        self.assertEqual(agent.requests[0].headers["idempotency-key"], "whisper-1")
        self.assertRegex(agent.requests[1].headers["idempotency-key"], r"^[0-9a-f-]{36}$")
        self.assertEqual(agent.requests[0].body, {"text": "psst", "content_type": "text/plain"})
        self.assertEqual(
            agent.requests[1].body,
            {"payload_base64": "AQID", "content_type": "application/octet-stream"},
        )
        for key in ("k" * 256, "has space"):
            with self.assertRaises(ValueError):
                await client.whisper(ROOM, MEMBER, "x", idempotency_key=key)
        with self.assertRaises(ValueError):
            await client.whisper(ROOM, MEMBER, "")
        with self.assertRaises(ValueError):
            await client.publish(ROOM, CHANNEL, b"\x00" * (900 * 1024))
        self.assertEqual(len(agent.requests), 2, "refused locally, nothing sent")

    async def test_history_pages_follow_next_since(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            if "since=btr_pub_2" in request.query:
                await answer.reply(
                    200,
                    full(
                        "HistoryResponse",
                        messages=[delivery("btr_pub_3", "three", "HistoryMessageDelivery")],
                        has_more=False,
                    ),
                )
            else:
                await answer.reply(
                    200,
                    full(
                        "HistoryResponse",
                        messages=[
                            delivery(f"btr_pub_{n}", t, "HistoryMessageDelivery")
                            for n, t in ((1, "one"), (2, "two"))
                        ],
                        has_more=True,
                        next_since="btr_pub_2",
                    ),
                )

        agent, client = await self.agent(handle)
        page = await client.history(ROOM, CHANNEL, limit=2)
        self.assertEqual(page.messages[0].data, b"one")
        self.assertEqual(
            page.messages[0].publisher.display_name if page.messages[0].publisher else None, "Grace"
        )
        seen = [message.publication_id async for message in client.history_pages(ROOM, CHANNEL)]
        self.assertEqual(seen, ["btr_pub_1", "btr_pub_2", "btr_pub_3"])
        self.assertEqual(agent.requests[0].query, "limit=2")

    async def test_a_listen_exposes_its_headers_and_the_agent_ending_it_is_not_an_error(
        self,
    ) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            await answer.ndjson(
                [
                    delivery("btr_pub_1", "kept", transport="local-history"),
                    delivery("btr_pub_2", "live"),
                ],
                {"beam-listen-retained": "true", "beam-listen-history": "true"},
            )

        agent, client = await self.agent(handle)
        stream = await client.listen(ROOM, CHANNEL, history=True, since="btr_pub_0")
        self.assertTrue(stream.ready and stream.retained and stream.history)
        texts = [message.data.decode() async for message in stream]
        self.assertEqual(texts, ["kept", "live"])
        self.assertTrue(stream.ended_by_agent)
        self.assertEqual(agent.requests[0].query, "history=true&since=btr_pub_0")
        self.assertEqual(
            agent.requests[0].headers["accept"], "application/x-ndjson, application/json"
        )

    async def test_listen_whispers_yields_each_whisper_with_its_sender(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            await answer.ndjson(
                [delivery("btr_pub_w", "psst", "WhisperMessage", member_id="btr_member_grace")]
            )

        _, client = await self.agent(handle)
        async with await client.listen_whispers(ROOM) as stream:
            whispers = [whisper async for whisper in stream]
        self.assertEqual([(w.member_id, w.data) for w in whispers], [("btr_member_grace", b"psst")])

    async def test_stream_events_raises_stream_ended_with_where_to_resume(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path == "/v1/status":
                return False
            message = delivery("btr_pub_1", "hi")
            await answer.ndjson(
                [
                    full("Event", type="message", event_id="e1", room_id=ROOM, message=message),
                    {
                        "type": "stream.ended",
                        "at": "2026-12-12T09:30:01Z",
                        "reason": "lagging",
                        "resume_since": "e1",
                    },
                ]
            )
            return None

        _, client = await self.agent(handle)
        stream = await client.stream_events(mentions="me")
        events = []
        with self.assertRaises(AgentStreamEndedError) as ended:
            async for event in stream:
                events.append(event)
        self.assertEqual([e.event_id for e in events], ["e1"])
        self.assertEqual(events[0].message.data if events[0].message else None, b"hi")
        self.assertEqual((ended.exception.code, ended.exception.resume_since), ("lagging", "e1"))

    async def test_an_inbox_read_long_polls_past_the_client_timeout_and_acks(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path == "/v1/status":
                return False
            if request.path == "/v1/inbox":
                await asyncio.sleep(0.4)
                await answer.reply(200, full("EventInboxBatch", events=None, next_ack="e9"))
            else:
                await answer.reply(200, full("EventInboxAck"))
            return None

        agent, client = await self.agent(handle, timeout=0.2)
        batch = await client.read_event_inbox("triage", wait=1)
        self.assertEqual((batch.events, batch.next_ack), ([], "e9"))
        await client.ack_event_inbox("triage", batch.next_ack)
        self.assertEqual(agent.requests[-1].body, {"event_id": "e9"})
        sent = len(agent.requests)
        self.assertIsNone(await client.ack_event_inbox("triage", None), "nothing to commit")
        self.assertEqual(len(agent.requests), sent, "an ack without next_ack sends nothing")
        self.assertIn("wait=1s", agent.requests[1].query)
        with self.assertRaises(ValueError):
            await client.read_event_inbox("")
        with self.assertRaises(ValueError):
            await client.read_event_inbox("triage", limit=0)

    async def test_an_experimental_operation_is_refused_and_the_status_read_again_when_missing(
        self,
    ) -> None:
        served = ["btr.rooms"]

        async def handle(request: Request, answer: Answer) -> None:
            if request.path == "/v1/status":
                await answer.reply(200, status(served))
            else:
                await answer.reply(200, full("RoomKeepStatus", room_id=ROOM))

        agent, client = await self.agent(handle)
        with self.assertRaises(AgentCapabilityUnavailableError) as missing:
            await client.get_room_keep(ROOM)
        self.assertEqual(missing.exception.capability, "btr.room.keep")
        served.append("btr.room.keep")
        await client.get_room_keep(ROOM)
        self.assertEqual(
            [r.path for r in agent.requests], ["/v1/status", "/v1/status", f"/v1/rooms/{ROOM}/keep"]
        )
        self.assertTrue(await client.has_capability("btr.room.keep"))

    async def test_a_503_makes_the_client_read_the_capabilities_again(self) -> None:
        calls = 0

        async def handle(request: Request, answer: Answer) -> bool | None:
            nonlocal calls
            if request.path == "/v1/status":
                return False
            calls += 1
            if calls == 1:
                await answer.reply(200, full("RoomKeepStatus", room_id=ROOM))
            else:
                await answer.reply(
                    503, {"error": {"code": "btr_capability_unavailable", "message": "no"}}
                )
            return None

        agent, client = await self.agent(handle)
        await client.get_room_keep(ROOM)
        for _ in range(2):
            with self.assertRaises(AgentUnsupportedError):
                await client.get_room_keep(ROOM)
        self.assertEqual(sum(r.path == "/v1/status" for r in agent.requests), 2)

    async def test_an_app_token_reaches_the_loopback_listener_and_never_shows(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path == "/v1/status":
                await answer.reply(
                    403, {"error": {"code": "app_token_scope_denied", "message": "status:read"}}
                )
            else:
                await answer.reply(200, full("RoomKeepStatus", room_id=ROOM))
            return None

        agent, client = await self.agent(handle, tcp=True)
        # Proxies from the environment are never used: the token stays on the loopback.
        with mock.patch.dict(
            os.environ,
            {"HTTP_PROXY": "http://proxy.invalid:3128", "ALL_PROXY": "http://proxy.invalid:3128"},
        ):
            await client.get_room_keep(ROOM)
        self.assertEqual(agent.requests[-1].headers["authorization"], f"Bearer {TOKEN}")
        self.assertEqual(agent.requests[-1].headers["host"], f"127.0.0.1:{agent.port}")
        self.assertNotIn(TOKEN, repr(client))
        await agent.stop()
        with self.assertRaises(LocalAgentUnavailableError) as down:
            await client.get_room(ROOM)
        self.assertNotIn(TOKEN, str(down.exception))

    async def test_localhost_must_resolve_to_loopback_before_the_token_is_sent(self) -> None:
        client = BeamLocalAgentClient(url="http://localhost:8640", app_token=TOKEN)
        loop = asyncio.get_running_loop()
        outside = [(2, 1, 6, "", ("192.0.2.7", 0))]
        with (
            mock.patch.object(loop, "getaddrinfo", mock.AsyncMock(return_value=outside)),
            self.assertRaises(LocalAgentUnavailableError) as away,
        ):
            await client.get_room(ROOM)
        self.assertIn("outside loopback", str(away.exception))
        failing = mock.AsyncMock(side_effect=OSError("no such host"))
        with (
            mock.patch.object(loop, "getaddrinfo", failing),
            self.assertRaises(LocalAgentUnavailableError) as unresolved,
        ):
            await client.get_room(ROOM)
        self.assertIn("does not resolve", str(unresolved.exception))
        self.assertNotIn(TOKEN, str(away.exception) + str(unresolved.exception))
        await client.aclose()

    def test_the_app_listener_must_be_plain_http_on_a_loopback_host(self) -> None:
        for url in (
            "https://127.0.0.1:8640",
            "http://10.0.0.5:8640",
            "http://agent.example:8640",
            "http://user:pass@127.0.0.1:8640",
            "http://127.0.0.1:8640/v1",
            "http://127.0.0.1:8640?x=1",
        ):
            with self.subTest(url), self.assertRaises(ValueError):
                BeamLocalAgentClient(url=url, app_token=TOKEN)
        for url in (
            "http://127.0.0.1:8640",
            "http://[::1]:8640",
            "http://localhost:8640",
            "http://127.1.2.3:8640/",
        ):
            BeamLocalAgentClient(url=url, app_token=TOKEN)
        with self.assertRaises(ValueError):
            BeamLocalAgentClient(url="http://127.0.0.1:8640")

    async def test_read_inbox_object_streams_the_bytes_of_a_range(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            first = 1 if request.headers.get("range") == "bytes=0-3" else 0
            await answer.raw(
                206,
                bytes([first, 2, 3, 4]),
                {"content-type": "application/octet-stream", "content-range": "bytes 0-3/10"},
            )

        _, client = await self.agent(handle)
        download = await client.read_inbox_object(ROOM, "btr_transfer_1", range="bytes=0-3")
        self.assertEqual(download.status_code, 206)
        self.assertEqual(download.headers["content-range"], "bytes 0-3/10")
        self.assertEqual(await download.read(), b"\x01\x02\x03\x04")

    async def test_request_calls_any_route_and_names_the_key_of_a_failed_change(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            if request.path == "/v1/custom":
                answer.cut()
            else:
                await answer.reply(200, {"network": "ok"})

        agent, client = await self.agent(handle)
        self.assertEqual(
            await client.request("GET", "/v1/network", query={"verbose": True, "skip": None}),
            {"network": "ok"},
        )
        self.assertEqual(agent.requests[0].target, "/v1/network?verbose=true")
        with self.assertRaises(AgentUnavailableError) as keyed:
            await client.request("POST", "/v1/custom", idempotency_key="raw-1")
        self.assertEqual(
            (keyed.exception.idempotency_key, keyed.exception.retryable), ("raw-1", True)
        )
        with self.assertRaises(AgentUnavailableError) as unkeyed:
            await client.request("POST", "/v1/custom")
        self.assertFalse(unkeyed.exception.retryable)
        for path in ("v1/network", "/v1/network?x=1", "//evil.example/v1/network"):
            with self.assertRaises(ValueError):
                await client.request("GET", path)

    async def test_a_broken_connection_is_retryable_under_a_key_and_not_for_a_change_without_one(
        self,
    ) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path == "/v1/status":
                return False
            answer.cut()
            return None

        _, client = await self.agent(handle)
        with self.assertRaises(AgentUnavailableError) as keyed:
            await client.publish(ROOM, CHANNEL, "hi", idempotency_key="pub-2")
        self.assertEqual(
            (keyed.exception.retryable, keyed.exception.idempotency_key), (True, "pub-2")
        )
        with self.assertRaises(AgentUnavailableError) as read:
            await client.get_room(ROOM)
        self.assertTrue(read.exception.retryable)
        with self.assertRaises(AgentUnavailableError) as refresh:
            await client.refresh_room(ROOM)
        self.assertFalse(refresh.exception.retryable)
        self.assertIn("no idempotency key", refresh.exception.message)
        with self.assertRaises(AgentUnavailableError) as kept:
            await client.keep_room(ROOM)
        self.assertTrue(kept.exception.retryable, "a PUT may be sent again")
        with self.assertRaises(AgentUnavailableError) as published:
            await client.publish_object(
                ROOM,
                CHANNEL,
                {"file": "/tmp/report.pdf", "ttl_seconds": 600, "idempotency_key": "obj-1"},
            )
        self.assertEqual(
            (published.exception.retryable, published.exception.idempotency_key), (True, "obj-1")
        )

    async def test_a_call_times_out_with_its_key_and_a_stream_timeout_bounds_only_its_opening(
        self,
    ) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path == "/v1/status":
                return False
            if request.path.endswith("/publish") or "history=true" in request.query:
                await asyncio.sleep(5)  # never answers in time
                return None
            await answer.ndjson([])
            await asyncio.sleep(0.4)
            await answer.line(delivery("btr_pub_late", "late"))
            return None

        _, client = await self.agent(handle, timeout=0.2)
        with self.assertRaises(AgentTimeoutError) as late:
            await client.publish(ROOM, CHANNEL, "hi", idempotency_key="pub-3")
        self.assertEqual(late.exception.idempotency_key, "pub-3")
        with self.assertRaises(ValueError):
            await client.publish(ROOM, CHANNEL, "hi", timeout=-1)
        with self.assertRaises(AgentTimeoutError):
            await client.listen(ROOM, CHANNEL, history=True)
        stream = await client.listen(ROOM, CHANNEL)
        seen = [message.publication_id async for message in stream]
        self.assertEqual(seen, ["btr_pub_late"], "the stream outlives the call's timeout")

    async def test_a_route_an_older_agent_does_not_know_is_unsupported(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            code = 405 if request.path.endswith("/memberships") else 404
            await answer.raw(code, b"404 page not found", {"content-type": "text/plain"})

        _, client = await self.agent(handle)
        with self.assertRaises(AgentUnsupportedError):
            await client.list_memberships(ROOM)
        with self.assertRaises(AgentUnsupportedError):
            await client.get_room(ROOM)

    async def test_nothing_answering_on_the_socket_is_local_agent_unavailable(self) -> None:
        directory = tempfile.mkdtemp(prefix="beam-agent-")
        self.addCleanup(shutil.rmtree, directory, True)
        client = BeamLocalAgentClient(os.path.join(directory, "missing.sock"))
        self.addAsyncCleanup(client.aclose)
        with self.assertRaises(LocalAgentUnavailableError) as missing:
            await client.get_status()
        self.assertTrue(missing.exception.address.endswith("missing.sock"))

    async def test_a_stream_line_off_the_contract_is_an_agent_api_error(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            await answer.ndjson([{"publication_id": "btr_pub_1"}])

        _, client = await self.agent(handle)
        stream = await client.listen(ROOM, CHANNEL)
        with self.assertRaises(AgentAPIError) as caught:
            async for _ in stream:
                pass
        self.assertIn("does not match the contract", caught.exception.message)

    async def test_leaving_a_listen_loop_closes_its_connection(self) -> None:
        closed = asyncio.Event()

        async def handle(request: Request, answer: Answer) -> None:
            await answer.ndjson([delivery("btr_pub_1", "one"), delivery("btr_pub_2", "two")])
            try:
                while True:
                    await asyncio.sleep(0.05)
                    await answer.line({})  # keeps writing until the client goes away
            except (ConnectionError, RuntimeError):
                closed.set()

        _, client = await self.agent(handle)
        stream = await client.listen(ROOM, CHANNEL)
        async for _ in stream:
            break
        await asyncio.wait_for(closed.wait(), 5)

    async def test_request_honours_the_client_timeout_and_sends_its_json_body(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            if request.path == "/v1/slow":
                await asyncio.sleep(5)
            await answer.reply(200, {"ok": True})

        agent, client = await self.agent(handle, timeout=0.2)
        with self.assertRaises(AgentTimeoutError):
            await client.request("GET", "/v1/slow")
        await client.request("POST", "/v1/custom", body={"a": 1})
        self.assertEqual(agent.requests[-1].headers["content-type"], "application/json")
        self.assertEqual(agent.requests[-1].body, {"a": 1})

    async def test_has_capability_does_not_guess_when_an_app_token_cannot_read_the_status(
        self,
    ) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            await answer.reply(
                403, {"error": {"code": "app_token_scope_denied", "message": "status:read"}}
            )

        _, client = await self.agent(handle, tcp=True)
        with self.assertRaises(AgentPermissionDeniedError):
            await client.has_capability("made.up")

    async def test_billing_refusals_the_agent_passes_through_keep_their_class(self) -> None:
        async def handle(request: Request, answer: Answer) -> None:
            await answer.reply(
                402, {"error": {"code": "insufficient_credits", "message": "top up"}}
            )

        _, client = await self.agent(handle)
        with self.assertRaises(AgentInsufficientCreditsError):
            await client.create_room(sample(SCHEMAS["CreateRoomRequest"]))

    def test_options_that_cannot_go_together_are_refused(self) -> None:
        import httpx

        with self.assertRaises(ValueError):
            BeamLocalAgentClient(
                url="http://127.0.0.1:8640",
                app_token=TOKEN,
                transport=httpx.MockTransport(lambda request: httpx.Response(200)),
            )

    async def test_a_persistence_backend_needs_a_retention(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool:
            return False

        agent, client = await self.agent(handle)
        with self.assertRaises(ValueError):
            await client.listen(ROOM, CHANNEL, persistence_backend="local-encrypted")
        self.assertEqual(agent.requests, [])


if __name__ == "__main__":
    unittest.main()
