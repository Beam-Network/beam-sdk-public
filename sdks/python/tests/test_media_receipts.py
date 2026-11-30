"""Delivery receipts of server participants (docs/media-delivery.md 8.1, 8.5 and 11.7, S68)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import unittest
from types import SimpleNamespace
from typing import Any
from unittest import mock

import httpx

try:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PrivateKey,
        Ed25519PublicKey,
    )

    from beam_network_sdk.media import receipts as module
    from beam_network_sdk.media._encoding import b64url, decode_b64url
    from beam_network_sdk.media._shapes import valid_server_event
    from beam_network_sdk.media.token import TokenClaims, mint_token
except ImportError:
    module = None  # type: ignore[assignment]

try:
    from aiortc import RTCConfiguration, RTCPeerConnection, RTCSessionDescription
    from aiortc.mediastreams import AudioStreamTrack

    from beam_network_sdk.media import participant as participant_module
    from beam_network_sdk.media._aiortc_sframe import meter_connection
    from beam_network_sdk.media.directory import MediaRequestError
    from beam_network_sdk.media.participant import (
        AudioOptions,
        Participant,
        ParticipantConfig,
        ParticipantError,
    )

    AIORTC = True
except ImportError:
    AIORTC = False

SESSION = "msn_test0000000000000000000000"
CONNECTION = "c_5Wq0mYb1kT3xZ8aR"


def viewer_token(nonce: str = "n0nce-participant-01") -> str:
    now = int(time.time())
    claims = TokenClaims(
        aud="beam-media",
        kid="test-key",
        project="mprj_test0000000000000000000000",
        session=SESSION,
        role="publish",
        identity="bot-1",
        iat=now,
        exp=now + 3600,
        nonce=nonce,
    )
    return mint_token(claims, Ed25519PrivateKey.generate())


def grant(key: str, nonce: str = "n0nce-participant-01", session: str = SESSION) -> str:
    payload = {
        "kid": "rgk-1",
        "session": session,
        "nonce": nonce,
        "identity": "bot-1",
        "role": "publish",
        "kind": "human",
        "iat": 1,
        "exp": 2,
        "key": key,
    }
    encoded = b64url(json.dumps(payload, separators=(",", ":")).encode())
    return f"brg1.{encoded}.{b64url(bytes(64))}"


def payload_of(receipt: str) -> dict[str, Any]:
    raw = decode_b64url(receipt.split(".")[1])
    assert raw is not None
    return dict(json.loads(raw))


@unittest.skipIf(module is None, "install beam-network-sdk[media]")
class ReceiptTest(unittest.TestCase):
    def test_grant_of_a_join(self) -> None:
        key = module.ReceiptKey()

        def join(value: Any, interval: int = 20_000) -> dict[str, Any]:
            return {"session_id": SESSION, "receipts": {"grant": value, "interval_ms": interval}}

        found = key.grant_of(join(grant(key.public)))
        assert found is not None
        self.assertEqual((found.nonce, found.interval), ("n0nce-participant-01", 20.0))
        self.assertIsNone(key.grant_of({"session_id": SESSION}))
        for value in (grant("other"), grant(key.public, session="msn_other"), "brg1.x", None, 3):
            self.assertIsNone(key.grant_of(join(value)), value)
        # Only with the token it names: a renewed token needs a new join.
        self.assertIs(module.grant_for_token(found, viewer_token()), found)
        self.assertIsNone(module.grant_for_token(found, viewer_token("n0nce-participant-02")))
        self.assertIsNone(module.grant_for_token(found, "bmt1.token"))
        url = module.with_receipt_grant("https://n.test/v1/rtc/s/whep?a=1", found)
        self.assertEqual(httpx.URL(url).params["receipt_grant"], found.value)
        self.assertEqual(httpx.URL(url).params["a"], "1")
        self.assertEqual(
            module.with_receipt_grant("https://n.test/whep", None), "https://n.test/whep"
        )

    def test_a_receipt_is_signed_by_the_key_joined_with(self) -> None:
        key = module.ReceiptKey()
        receipt = module.Receipt(SESSION, "sfu-1", CONNECTION, "n0nce-participant-01", 1, 20, 30)
        signed = key.sign(receipt)
        body, _, signature = signed.rpartition(".")
        public, raw = decode_b64url(key.public), decode_b64url(signature)
        assert public is not None and raw is not None
        Ed25519PublicKey.from_public_bytes(public).verify(raw, body.encode())
        with self.assertRaises(ValueError):
            module.Receipt(
                SESSION, "SFU", CONNECTION, "n0nce-participant-01", 1, 0, 0
            ).signing_input()

    def test_the_clock_leaves_holes_out(self) -> None:
        now = [0.0]
        clock = module.ConnectedClock(lambda: now[0])
        self.assertEqual(clock.total_ms(), 0)
        clock.set(True)
        now[0] = 20.0
        clock.set(False)
        now[0] = 31.5
        clock.set(True)
        now[0] = 50.0
        self.assertEqual(clock.total_ms(), 38_500)

    def test_media_bytes_of_rtp_packets(self) -> None:
        # The rtp_packets of the media-usage-definitions-v1 vectors.
        payload = "0102030405060708090a0b0c0d0e0f10"
        head = "0000010000000100000001"
        for packet, expected in (
            ("80" + head + payload[:32], 28),
            ("82" + head + "0000000200000003" + payload, 36),
            ("90" + head + "bede000110aa0000" + payload, 36),
            ("a0" + head + payload + "00000004", 28),
            ("a0" + head + "00" * 15 + "10", 0),  # padding only
            ("40" + head + payload, 0),
            ("80" + head, 0),
        ):
            self.assertEqual(module.rtp_media_bytes(bytes.fromhex(packet)), expected, packet)

    def test_a_packet_counts_once(self) -> None:
        counter = module.MediaByteCounter()

        def packet(sequence: int, ssrc: int = 1) -> bytes:
            return (
                b"\x80\x60"
                + (sequence & 0xFFFF).to_bytes(2, "big")
                + bytes(4)
                + ssrc.to_bytes(4, "big")
                + b"x" * 8
            )

        for sequence in (1, 2, 2, 3, 1):
            counter.add(packet(sequence), False)
        counter.add(packet(1, ssrc=2), False)
        counter.add(packet(9), True)  # RTX
        self.assertEqual(counter.total, 80)

    def test_httpx_never_logs_a_grant(self) -> None:
        lines: list[str] = []
        handler = logging.Handler()
        handler.emit = lambda record: lines.append(record.getMessage())  # type: ignore[method-assign]
        logger = logging.getLogger("httpx")
        level = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        try:
            client = httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(201)))
            client.post("https://n.test/v1/rtc/s/whep?receipt_grant=brg1.secret.secret&a=1")
        finally:
            logger.removeHandler(handler)
            logger.setLevel(level)
        self.assertEqual(len(lines), 1)
        self.assertNotIn("secret", lines[0])
        self.assertIn("a=1", lines[0])

    def test_receipt_close_reasons_are_valid_events(self) -> None:
        for reason in ("receipt_missing", "receipt_mismatch"):
            event = {"type": "connection_closed", "seq": 2, "ts_ms": 1, "reason": reason}
            self.assertTrue(valid_server_event(event))


@unittest.skipUnless(AIORTC, "aiortc is not installed")
class ParticipantReceiptsTest(unittest.TestCase):
    def participant(self, **config: Any) -> Any:
        return Participant(
            ParticipantConfig(
                directory_url=config.pop("directory_url", "https://directory.test"),
                token="bmt1.token",
                send_beacons=False,
                **config,
            )
        )

    def test_join_again_without_the_key_on_an_older_directory(self) -> None:
        bodies: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content)
            bodies.append(body)
            if "receipt_key" in body:
                return httpx.Response(
                    400, json={"error": "unknown_field", "detail": None, "field": "receipt_key"}
                )
            return httpx.Response(
                200, json={"schema_version": "media-join/v1", "session_id": SESSION}
            )

        async def run() -> None:
            for _ in range(2):
                participant = self.participant(directory_url="https://old-directory.test")
                await participant._http.aclose()
                participant._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
                _, response = await participant._join_directory(0)
                self.assertIsNone(participant._receipt_key.grant_of(response))
                await participant._http.aclose()

        asyncio.run(run())
        self.assertEqual(["receipt_key" in body for body in bodies], [True, False, False])

    def receipts(
        self, participant: Any, counter: Any = None, inbound: bool = True
    ) -> tuple[Any, Any, list[str]]:
        sent: list[str] = []
        key = participant._receipt_key
        found = key.grant_of(
            {"session_id": SESSION, "receipts": {"grant": grant(key.public), "interval_ms": 20_000}}
        )
        clock = module.ConnectedClock(lambda: participant_module.time.monotonic())
        receipts = participant_module._ConnectionReceipts(
            participant,
            found,
            {"node_id": "sfu-1", "url": "https://sfu.test/v1/rtc/s/whep"},
            CONNECTION,
            "https://sfu.test/v1/rtc/s/whep/r_1",
            "bmt1.token",
            clock,
            counter or module.MediaByteCounter(),
            inbound,
        )

        async def send(_node: Any, _resource: Any, _token: str, receipt: str) -> None:
            sent.append(receipt)

        participant._send_receipt = send
        return receipts, clock, sent

    def test_cumulative_totals_one_per_5_s(self) -> None:
        async def run() -> None:
            now = [1_000.0]
            with mock.patch.object(
                participant_module, "time", SimpleNamespace(monotonic=lambda: now[0])
            ):
                participant = self.participant()
                counter = module.MediaByteCounter()
                receipts, clock, sent = self.receipts(participant, counter)
                clock.set(True)
                now[0] += 3
                await receipts.sign()
                self.assertEqual(sent, [])
                for seconds, size in (
                    (20, 100),
                    (40, 250),
                    (150, 900),
                ):  # the last one late: frozen
                    now[0] = 1_000.0 + seconds
                    counter.total = size
                    await receipts.sign()
                self.assertEqual(
                    [
                        (item["sequence"], item["connected_ms"], item["media_bytes"])
                        for item in map(payload_of, sent)
                    ],
                    [(1, 20_000, 100), (2, 40_000, 250), (3, 150_000, 900)],
                )
                self.assertEqual(payload_of(sent[0])["connection"], CONNECTION)
                self.assertEqual(participant._receipt_counters, {"accepted": 3, "failed": 0})
                await participant._http.aclose()

        asyncio.run(run())

    def test_failures_are_swallowed_counted_and_bounded(self) -> None:
        async def run() -> None:
            now = [1_000.0]
            with mock.patch.object(
                participant_module, "time", SimpleNamespace(monotonic=lambda: now[0])
            ):
                participant = self.participant()
                receipts, clock, _ = self.receipts(participant)
                clock.set(True)
                failure: list[BaseException] = [ParticipantError("slow", "rate_limited")]

                async def fail(*_: Any) -> None:
                    raise failure[0]

                participant._send_receipt = fail
                now[0] += 20
                await receipts.sign()
                self.assertFalse(receipts.stopped)

                async def hang(*_: Any) -> None:
                    await asyncio.sleep(60)

                participant._send_receipt = hang
                now[0] += 20
                started = asyncio.get_running_loop().time()
                await receipts.finish()
                self.assertLess(asyncio.get_running_loop().time() - started, 2)
                participant._send_receipt = fail
                failure[0] = MediaRequestError(404, "receipt_unbound")
                now[0] += 20
                await receipts.sign()
                self.assertTrue(receipts.stopped)
                self.assertEqual(participant._receipt_counters, {"accepted": 0, "failed": 2})
                await participant._http.aclose()

        asyncio.run(run())

    def test_receipts_go_to_the_channel_of_the_node_else_to_the_resource(self) -> None:
        async def run() -> None:
            posts: list[httpx.Request] = []

            def handler(request: httpx.Request) -> httpx.Response:
                posts.append(request)
                return httpx.Response(204)

            participant = self.participant()
            await participant._http.aclose()
            participant._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            node = {"node_id": "sfu-1", "url": "https://sfu.test/v1/rtc/s/whip"}
            resource = "https://sfu.test/v1/rtc/s/whip/r_1"
            await participant._send_receipt(node, resource, "bmt1.t", "bmr1.x")
            self.assertEqual(str(posts[0].url), f"{resource}/receipt")
            self.assertEqual(posts[0].headers["authorization"], "Bearer bmt1.t")
            self.assertEqual(json.loads(posts[0].content), {"receipt": "bmr1.x"})
            commands: list[dict[str, Any]] = []

            async def command(value: dict[str, Any], **_: Any) -> dict[str, Any]:
                commands.append(value)
                return {}

            participant._command = command
            participant._sub = SimpleNamespace(
                channel=SimpleNamespace(readyState="open"),
                node={"node_id": "sfu-1", "url": "https://sfu.test/v1/rtc/s/whep"},
            )
            await participant._send_receipt(node, resource, "bmt1.t", "bmr1.y")
            self.assertEqual(commands, [{"type": "receipt", "receipt": "bmr1.y"}])
            # The node re-placed under its id is another host: its channel does not know the connection.
            participant._sub.node["url"] = "https://other.test/v1/rtc/s/whep"
            await participant._send_receipt(node, resource, "bmt1.t", "bmr1.z")
            self.assertEqual((len(commands), len(posts)), (1, 2))
            participant._sub = None
            await participant._http.aclose()

        asyncio.run(run())

    def test_nothing_before_the_connection_and_again_after_a_refusal(self) -> None:
        async def run() -> None:
            now = [1_000.0]
            with mock.patch.object(
                participant_module, "time", SimpleNamespace(monotonic=lambda: now[0])
            ):
                participant = self.participant()
                receipts, clock, sent = self.receipts(participant)
                now[0] += 40
                await receipts.sign()
                self.assertEqual(sent, [])
                clock.set(True)
                calls: list[str] = []
                for code in (
                    "receipt_connection",
                    "receipt_invalid",
                    "timeout",
                    "receipt_connection",
                ):

                    async def fail(*args: Any, code: str = code) -> None:
                        calls.append(args[3])
                        raise ParticipantError("refused", code)

                    participant._send_receipt = fail
                    now[0] += 20
                    await receipts.sign()
                self.assertEqual([payload_of(item)["sequence"] for item in calls], [1, 2, 3, 4])
                self.assertFalse(receipts.stopped)
                await participant._http.aclose()

        asyncio.run(run())

    def test_time_with_media_arriving_is_connected(self) -> None:
        async def run() -> None:
            for inbound, expected in ((True, 15_000), (False, 12_000)):
                now = [1_000.0]
                with mock.patch.object(
                    participant_module, "time", SimpleNamespace(monotonic=lambda: now[0])
                ):
                    participant = self.participant()
                    counter = module.MediaByteCounter()
                    receipts, clock, sent = self.receipts(participant, counter, inbound)
                    clock.set(True)
                    now[0], counter.total = 1_010.0, 1_000
                    await receipts.sign()
                    now[0] = 1_012.0
                    clock.set(False)
                    now[0], counter.total = 1_015.0, 2_000  # consent withheld, media arrives
                    await receipts.sign()
                    now[0] = 1_020.0  # nothing arrives: a hole
                    await receipts.sign()
                    self.assertEqual(
                        [payload_of(item)["connected_ms"] for item in sent], [expected]
                    )
                    await participant._http.aclose()

        asyncio.run(run())

    def test_connection_closed_names_the_connection(self) -> None:
        async def run() -> None:
            participant = self.participant()
            reconnects: list[tuple[str, bool]] = []
            participant._trigger_reconnect = lambda reason, failed=True: reconnects.append(
                (reason, failed)
            )
            recovered: list[tuple[str, bool]] = []

            class _Publication:
                closed = False

                def __init__(self, name: str, connection: str) -> None:
                    self.name = name
                    self._receipts = SimpleNamespace(connection=connection)

                async def _recover(self, refused: bool = False) -> None:
                    recovered.append((self.name, refused))

            participant._publications = [
                _Publication("refused", "c_aaaaaaaaaaaaaaaaaa"),
                _Publication("fine", "c_bbbbbbbbbbbbbbbbbb"),
            ]
            sub = SimpleNamespace(receipts=SimpleNamespace(connection=CONNECTION))

            def closed(seq: int, connection: str | None) -> None:
                event = {"type": "connection_closed", "seq": seq, "ts_ms": 1}
                event["reason"] = "receipt_missing"
                if connection is not None:
                    event["connection_id"] = connection
                self.assertTrue(valid_server_event(event))
                participant._handle_event(sub, json.dumps(event))

            closed(2, "c_aaaaaaaaaaaaaaaaaa")
            closed(3, "c_replaced_since_000")  # not a connection of this participant any more
            await asyncio.sleep(0)
            self.assertEqual((recovered, reconnects), ([("refused", True)], []))
            closed(4, CONNECTION)
            closed(5, None)
            await asyncio.sleep(0)
            self.assertEqual(reconnects, [("receipt_missing", False)] * 2)
            self.assertEqual(len(recovered), 1)
            # Without receipts of the event connection, an id that names no publication is its own.
            sub.receipts = None
            closed(6, "c_replaced_since_000")
            closed(7, "c_aaaaaaaaaaaaaaaaaa")
            await asyncio.sleep(0)
            self.assertEqual((len(reconnects), len(recovered)), (3, 2))
            self.assertFalse(
                valid_server_event(
                    {
                        "type": "connection_closed",
                        "seq": 6,
                        "ts_ms": 1,
                        "reason": "replaced",
                        "connection_id": "x",
                    }
                )
            )
            await participant._http.aclose()

        asyncio.run(run())

    def test_a_refused_publication_is_not_a_failed_node(self) -> None:
        async def run(refused: bool) -> list[str]:
            participant = self.participant()
            publication = participant_module.Publication(participant, None, None)
            publication._node_id, publication._epoch = "sfu-1", 3
            joins: list[bool] = []

            async def connect(rejoin: bool = False) -> None:
                joins.append(rejoin)

            publication._connect = connect
            await publication._recover(refused=refused)
            self.assertEqual(joins, [True])
            await participant._http.aclose()
            return list(participant._excluded.request()[0])

        self.assertEqual(asyncio.run(run(True)), [])
        self.assertEqual(asyncio.run(run(False)), ["sfu-1"])

    def test_without_auto_reconnect_only_the_publication_fails(self) -> None:
        async def run() -> None:
            participant = self.participant(auto_reconnect=False)
            publication = participant_module.Publication(participant, None, None)
            failures: list[Any] = []
            participant.on("publication_failed", lambda *args: failures.append(args))
            await publication._recover(refused=True)
            self.assertEqual(len(failures), 1)
            self.assertFalse(participant.closed)
            await participant._http.aclose()

        asyncio.run(run())

    def test_media_bytes_agree_with_the_node_to_the_byte(self) -> None:
        """aiortc on both ends: the WHEP connection signs what the node sent, the WHIP one what the
        node received; neither POST without a bound grant signs anything."""

        async def run() -> None:
            participant = self.participant(audio_slots=1, video_slots=0)
            participant._token = token = viewer_token()
            key = participant._receipt_key
            join: dict[str, Any] = {
                "session_id": SESSION,
                "role": "publish",
                "topology_epoch": 1,
                "rtc": {"publish": [{"node_id": "sfu-1", "url": "https://sfu.test/v1/rtc/s/whip"}]},
                "receipts": {"grant": grant(key.public), "interval_ms": 20_000},
            }
            participant._join = join

            async def source() -> str:
                return token

            participant._token_source = source
            nodes: list[tuple[str, Any, Any, Any]] = []
            urls: list[str] = []

            async def ice(_url: str, _token: str) -> list[Any]:
                return []

            async def post_sdp(
                url: str, _token: str, offer: str, _headers: dict[str, str]
            ) -> tuple[str, str, str]:
                urls.append(url)
                node = RTCPeerConnection(RTCConfiguration(iceServers=[]))
                sent, received = module.MediaByteCounter(), module.MediaByteCounter()
                await node.setRemoteDescription(RTCSessionDescription(sdp=offer, type="offer"))
                if "/whep" in url:
                    node.addTrack(AudioStreamTrack())
                await node.setLocalDescription(await node.createAnswer())
                meter_connection(node, received.add, sent.add)
                nodes.append((url, node, sent, received))
                return node.localDescription.sdp, f"{url.split('?')[0]}/r_1", CONNECTION

            participant._ice, participant._post_sdp = ice, post_sdp
            sub = participant_module._Subscriber(
                participant, {"node_id": "sfu-1", "url": "https://sfu.test/v1/rtc/s/whep"}, token
            )
            sub.grant = key.grant_of(join)
            await sub.open()
            publication = await participant.publish(audio=AudioOptions())
            for _ in range(100):
                await asyncio.sleep(0.1)
                if sub.receipts._counter.total > 0 and nodes[1][3].total > 2_000:
                    break
            self.assertIn("receipt_grant=brg1.", urls[0])
            self.assertIn("receipt_grant=brg1.", urls[1])
            self.assertGreater(sub.receipts._clock.total_ms(), 0)
            whep, whip = sub.receipts._counter, publication._receipts._counter
            # Stop the media, then compare: what was on its way has arrived.
            for sender in [*nodes[0][1].getSenders(), *publication._pc.getSenders()]:
                with contextlib.suppress(Exception):
                    sender.replaceTrack(None)
            await asyncio.sleep(0.5)
            self.assertGreater(whep.total, 0)
            self.assertEqual(whep.total, nodes[0][2].total)
            self.assertGreater(whip.total, 2_000)
            self.assertEqual(whip.total, nodes[1][3].total)
            await publication.close()
            await sub.close(delete=False)
            for _, node, _, _ in nodes:
                await node.close()
            await participant._http.aclose()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
