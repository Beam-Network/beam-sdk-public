"""The Room platform operations of the Agent API client against a fake agent on a real Unix
socket: room streams over an HTTP upgrade, RPC (JSON and NDJSON answers), shared state keys and
long waits, envelope v2 publishing and message provenance."""

from __future__ import annotations

import asyncio
import sys
import unittest
from typing import Any

from test_agent_api_functional import Answer, FakeAgent, Handler, Request, full, status

from beam_network_sdk.agent_api import (
    AgentStream,
    BeamLocalAgentClient,
    RoomStream,
    is_unverified_content,
    message_provenance,
)

ROOM = "btr_room_abc"
CHANNEL = "btr_channel_chat"
CAPABILITIES = [
    "btr.rooms",
    "btr.message.listen",
    "room-streams/v1",
    "btr.room.rpc",
    "btr.room.state",
]


async def answer_status(request: Request, answer: Answer) -> bool:
    if request.path != "/v1/status":
        return False
    await answer.reply(200, status(CAPABILITIES))
    return True


@unittest.skipIf(sys.platform == "win32", "Unix sockets")
class RoomPlatformTests(unittest.IsolatedAsyncioTestCase):
    async def agent(
        self, handler: Handler, **options: Any
    ) -> tuple[FakeAgent, BeamLocalAgentClient]:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if await answer_status(request, answer):
                return None
            return await handler(request, answer)

        agent = await FakeAgent(handle).start()
        client = BeamLocalAgentClient(agent.socket_path, **options)
        self.addAsyncCleanup(agent.stop)
        self.addAsyncCleanup(client.aclose)
        return agent, client

    async def test_open_room_stream_hands_over_the_connection_both_ways(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path != f"/v1/rooms/{ROOM}/streams":
                return False
            assert answer.reader is not None
            head = [
                "HTTP/1.1 101 Switching Protocols",
                "connection: Upgrade",
                "upgrade: beam-room-stream/1",
                "beam-stream-id: 7",
                "beam-stream-member: btr_member_grace",
                "beam-stream-channel: btr_channel_s",
                "beam-stream-lane: sync/v1",
                "beam-stream-carrier: peer-stream/v1",
            ]
            answer._writer.write(("\r\n".join(head) + "\r\n\r\nhello ").encode())
            # Echo the stream upper-cased until the client ends it, then end it too.
            while chunk := await answer.reader.read(1024):
                answer._writer.write(chunk.upper())
            await answer._writer.drain()
            return None

        agent, client = await self.agent(handle, timeout=0.05)
        stream = await client.open_room_stream(
            ROOM, {"member_id": "btr_member_grace", "lane": "sync/v1"}
        )
        self.assertIsInstance(stream, RoomStream)
        self.assertEqual(
            (stream.stream_id, stream.member_id, stream.channel_id, stream.lane, stream.carrier),
            ("7", "btr_member_grace", "btr_channel_s", "sync/v1", "peer-stream/v1"),
        )
        request = agent.requests[-1]
        self.assertEqual(request.headers["connection"], "Upgrade")
        self.assertEqual(request.headers["upgrade"], "beam-room-stream/1")
        self.assertEqual(request.body, {"member_id": "btr_member_grace", "lane": "sync/v1"})
        # The timeout bounded the wait for the switch, not the stream's life.
        await asyncio.sleep(0.08)
        async with stream:
            await stream.write(b"abc")
            await stream.close_write()
            received = b"".join([chunk async for chunk in stream])
        self.assertEqual(received, b"hello ABC")

    async def test_accept_room_stream_is_none_when_nothing_came_and_the_wait_extends_the_timeout(
        self,
    ) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            await asyncio.sleep(0.12)
            await answer.raw(204, b"", {})
            return None

        agent, client = await self.agent(handle, timeout=0.06)
        self.assertIsNone(await client.accept_room_stream(ROOM, "sl_1", wait_seconds=1))
        self.assertEqual(agent.requests[-1].query, "wait_seconds=1")
        with self.assertRaises(ValueError):
            await client.accept_room_stream(ROOM, "sl_1", wait_seconds=-1)

    async def test_call_method_answers_its_result_or_a_stream_of_its_events(self) -> None:
        def event(kind: str, **extra: Any) -> dict[str, Any]:
            return {"type": kind, "request_id": "req-1", **extra}

        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path != f"/v1/rooms/{ROOM}/requests":
                return False
            if request.body.get("stream"):
                assert request.headers["accept"] == "application/x-ndjson, application/json"
                await answer.ndjson(
                    [event("accepted"), event("part", seq=1), event("final", payload={"n": 2})]
                )
                return None
            assert request.headers["accept"] == "application/json"
            await asyncio.sleep(0.12)
            await answer.reply(
                200,
                full(
                    "CallResult",
                    request_id="req-1",
                    parts=None,
                    final=event("final", payload={"n": 2}),
                ),
            )
            return None

        _, client = await self.agent(handle, timeout=0.06)
        # The call's deadline (timeout_ms) comes on top of the client's timeout.
        result = await client.call_method(
            ROOM, {"method": "embed/v1", "target_member_id": "m", "timeout_ms": 500}
        )
        self.assertEqual(result.parts, [])
        assert result.final is not None
        self.assertEqual(result.final.payload, {"n": 2})
        stream = await client.call_method(
            ROOM, {"method": "embed/v1", "target_member_id": "m"}, stream=True
        )
        self.assertIsInstance(stream, AgentStream)
        async with stream:
            self.assertEqual([event.type async for event in stream], ["accepted", "part", "final"])

    async def test_incoming_requests_stream_and_are_answered_with_their_claim(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path == f"/v1/rooms/{ROOM}/requests/incoming":
                assert "stream=true" in request.query
                incoming = {
                    "room_id": ROOM,
                    "request_id": "req-3",
                    "caller_member_id": "btr_member_grace",
                    "method": "rank",
                    "deadline": "2026-12-13T10:00:00Z",
                    "received_at": "2026-12-13T09:59:00Z",
                    "payload": [3, 1, 2],
                    "claim_token": "ct_1",
                }
                await answer.ndjson(
                    [
                        {"type": "request", "request": incoming},
                        {"type": "cancel", "request_id": "r0"},
                    ]
                )
                return None
            if request.path == f"/v1/rooms/{ROOM}/requests/req-3/respond":
                assert request.body == {
                    "type": "final",
                    "payload": [1, 2, 3],
                    "claim_token": "ct_1",
                }
                await answer.reply(200, full("RespondResult", ended=True))
                return None
            return False

        _, client = await self.agent(handle)
        stream = await client.incoming_requests(ROOM, methods="rank", stream=True)
        async with stream:
            async for event in stream:
                if event.type != "request" or event.request is None:
                    continue
                done = await client.respond_request(
                    ROOM,
                    event.request.request_id,
                    {
                        "type": "final",
                        "payload": sorted(event.request.payload),
                        "claim_token": event.request.claim_token,
                    },
                )
                self.assertTrue(done.ended)

    async def test_a_state_key_is_one_segment_and_a_write_waits_past_the_timeout(self) -> None:
        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.target != f"/v1/rooms/{ROOM}/states/notes/keys/docs%2Fa%20b":
                return False
            if request.method == "PUT":
                assert request.body == {"value": {"title": "A"}, "if_absent": True, "wait_ms": 400}
                await asyncio.sleep(0.12)
                await answer.reply(200, full("StateWriteResult", outcome="applied"))
            else:
                await answer.reply(200, full("StateEntryResult"))
            return None

        _, client = await self.agent(handle, timeout=0.06)
        write = await client.set_state_key(
            ROOM, "notes", "docs/a b", {"value": {"title": "A"}, "if_absent": True, "wait_ms": 400}
        )
        self.assertEqual(write.outcome, "applied")
        read = await client.get_state_key(ROOM, "notes", "docs/a b")
        self.assertIsNotNone(read)
        with self.assertRaises(ValueError):
            await client.get_state_key(ROOM, "notes", "..")
        with self.assertRaises(ValueError):
            await client.get_state(ROOM, "a/b")

    async def test_publish_sends_envelope_v2_and_provenance_reads_the_keeper(self) -> None:
        def delivery(publication_id: str, **extra: Any) -> dict[str, Any]:
            value = full("MessageDelivery", publication_id=publication_id, payload="aGk=")
            for name in ("content_verified", "source", "envelope_version", "mentions_source"):
                value.pop(name, None)
            return {**value, **extra}

        sent: list[Any] = []

        async def handle(request: Request, answer: Answer) -> bool | None:
            if request.path.endswith("/publish"):
                sent.append(request.body)
                await answer.reply(200, full("PublishResult", channel_seq=12))
                return None
            if request.path.endswith("/listen"):
                await answer.ndjson(
                    [
                        # An agent before the keeper leaves content_verified out.
                        delivery("btr_pub_1"),
                        delivery("btr_pub_2", content_verified=True, envelope_version=2),
                        delivery(
                            "btr_pub_3",
                            content_verified=False,
                            source={"kind": "keeper", "member_id": "btr_member_keeper"},
                        ),
                    ]
                )
                return None
            return False

        _, client = await self.agent(handle)
        result = await client.publish(
            ROOM,
            CHANNEL,
            "@grace done",
            kind="task.done",
            schema_ref="acme/task@1",
            reply_to="btr_pub_1",
            thread_root="btr_pub_0",
            mentions=["grace"],
            correlation_id="c-1",
            relates_to={"type": "reaction", "publication_id": "btr_pub_1", "key": "+1"},
            envelope="v2",
        )
        self.assertEqual(result.channel_seq, 12)
        self.assertEqual(
            sent[0],
            {
                "literal": "@grace done",
                "content_type": "text/plain",
                "persistence": {"mode": "none"},
                "kind": "task.done",
                "schema_ref": "acme/task@1",
                "reply_to_publication_id": "btr_pub_1",
                "thread_root_publication_id": "btr_pub_0",
                "mentions": ["grace"],
                "correlation_id": "c-1",
                "relates_to": {"type": "reaction", "publication_id": "btr_pub_1", "key": "+1"},
                "envelope": "v2",
            },
        )
        stream = await client.listen(ROOM, CHANNEL)
        async with stream:
            seen = [
                (message_provenance(message), is_unverified_content(message))
                async for message in stream
            ]
        self.assertEqual(
            [
                (p.verified, p.keeper_member_id, p.envelope_version, unverified)
                for p, unverified in seen
            ],
            [
                (None, None, 1, False),
                (True, None, 2, False),
                (False, "btr_member_keeper", 1, True),
            ],
        )
