"""QoE beacons of server participants (docs/media-delivery.md 9.7): what a connected participant
received, also when it only publishes or everyone is silent."""

from __future__ import annotations

import asyncio
import contextlib
import re
import unittest
from types import SimpleNamespace
from typing import Any
from unittest import mock

try:
    from aiortc import RTCConfiguration, RTCDtlsTransport, RTCPeerConnection
    from aiortc.mediastreams import AudioStreamTrack, VideoStreamTrack
    from aiortc.rtp import HeaderExtensionsMap, RtpPacket

    from beam_network_sdk.media import participant as module
    from beam_network_sdk.media.participant import Participant, ParticipantConfig
    from beam_network_sdk.media.receipts import MediaByteCounter

    AVAILABLE = True
except ImportError:
    AVAILABLE = False


class _Subscriber:
    def __init__(self, pc: Any) -> None:
        self.pc = pc
        self.node = {"node_id": "sfu-1"}


class _Pc:
    connectionState = "connected"
    received = 0
    lost = 0

    async def getStats(self) -> dict[str, Any]:
        stats = SimpleNamespace(
            type="inbound-rtp", packetsReceived=self.received, packetsLost=self.lost, jitter=0
        )
        return {"inbound": stats}


@unittest.skipUnless(AVAILABLE, "aiortc is not installed")
class BeaconTest(unittest.TestCase):
    async def _beacons(
        self, pc: Any, received: int, count: int, before: Any = None
    ) -> list[dict[str, Any]]:
        """The beacons of `count` turns of one interval; `before` prepares each turn (from 1)."""
        participant = Participant(ParticipantConfig(directory_url="https://d.invalid", token="t"))
        participant._join = {
            "session_id": "msn_1",
            "beacon": {"url": "https://core.invalid/b", "interval_ms": 10_000},
        }
        participant._sub = _Subscriber(pc)  # type: ignore[assignment]
        sent: list[dict[str, Any]] = []
        turns = 0
        now = 1_000.0

        async def sleep(seconds: float) -> None:
            nonlocal turns, now
            turns += 1
            now += seconds
            participant._counters["bytes_received"] += received
            if turns > count:
                participant.closed = True
                raise asyncio.CancelledError
            if before is not None:
                before(turns, participant)

        async def send(_url: str, _token: str, beacon: dict[str, Any], _http: Any) -> None:
            sent.append(beacon)

        with (
            mock.patch.object(module.asyncio, "sleep", sleep),
            mock.patch.object(module, "time", SimpleNamespace(time=lambda: now)),
            mock.patch.object(module, "send_beacon", send),
            contextlib.suppress(asyncio.CancelledError),
        ):
            await participant._beacon_loop()
        return sent

    def test_publish_only_participant_is_connected(self) -> None:
        beacons = asyncio.run(self._beacons(_Pc(), 0, 2))
        self.assertEqual(len(beacons), 2)
        for beacon in beacons:
            self.assertEqual(beacon["bytes_received"], 0)
            self.assertEqual(beacon["media_ms"], 10_000)
            self.assertEqual(beacon["period_end_ms"] - beacon["period_start_ms"], 10_000)

    def test_received_bytes_are_deltas(self) -> None:
        beacons = asyncio.run(self._beacons(_Pc(), 5_000, 3))
        self.assertEqual([beacon["bytes_received"] for beacon in beacons], [5_000] * 3)

    def test_no_beacon_while_disconnected(self) -> None:
        pc = _Pc()
        pc.connectionState = "connecting"
        self.assertEqual(asyncio.run(self._beacons(pc, 5_000, 2)), [])

    def test_an_ice_restart_keeps_the_packet_statistics(self) -> None:
        pc = _Pc()

        def before(turn: int, _: Any) -> None:
            pc.connectionState = "disconnected" if turn in (2, 3) else "connected"
            pc.received, pc.lost = {1: (1_000, 500), 4: (2_000, 500)}.get(turn, (1_000, 500))

        beacons = asyncio.run(self._beacons(pc, 5_000, 4, before))
        self.assertEqual([beacon["packet_loss_ppm"] for beacon in beacons], [333_333, 0])
        self.assertEqual([beacon["bytes_received"] for beacon in beacons], [5_000, 15_000])
        # The time it was down is not connected time.
        self.assertEqual([beacon["media_ms"] for beacon in beacons], [10_000, 10_000])

    def test_time_without_a_receive_connection_is_not_reported(self) -> None:
        first, second = _Pc(), _Pc()

        def before(turn: int, participant: Any) -> None:
            if turn in (2, 3, 4, 5):
                participant._sub = None
            elif turn == 6:
                participant._sub = _Subscriber(second)

        beacons = asyncio.run(self._beacons(first, 0, 6, before))
        self.assertEqual([beacon["media_ms"] for beacon in beacons], [10_000, 10_000])


@unittest.skipUnless(AVAILABLE, "aiortc is not installed")
class ReceivedBytesTest(unittest.TestCase):
    """aiortc's inbound-rtp statistics carry no bytes: the SDK counts the packets of its slots."""

    def test_slots_count_the_rtp_they_receive(self) -> None:
        async def run() -> None:
            sent: list[bytes] = []
            handle = RTCDtlsTransport._handle_rtp_data

            async def handle_rtp_data(transport: Any, data: bytes, arrival_time_ms: int) -> None:
                sent.append(data)
                await handle(transport, data, arrival_time_ms)

            participant = Participant(
                ParticipantConfig(directory_url="https://d.invalid", token="t")
            )
            sub = module._Subscriber(participant, {"node_id": "sfu-1", "url": ""}, "t")
            sub.pc = RTCPeerConnection(RTCConfiguration(iceServers=[]))
            receiver = [sub.add_slot(kind) for kind in ("audio", "video")][1].receiver
            node = RTCPeerConnection(RTCConfiguration(iceServers=[]))
            with mock.patch.object(RTCDtlsTransport, "_handle_rtp_data", handle_rtp_data):
                await sub.pc.setLocalDescription(await sub.pc.createOffer())
                await node.setRemoteDescription(sub.pc.localDescription)
                node.addTrack(AudioStreamTrack())
                node.addTrack(VideoStreamTrack())
                await node.setLocalDescription(await node.createAnswer())
                await sub.pc.setRemoteDescription(node.localDescription)
                sub.meter(MediaByteCounter())
                for _ in range(100):  # until both tracks flow
                    await asyncio.sleep(0.2)
                    if len(sent) > 50 and len({data[1] & 0x7F for data in sent}) > 1:
                        break
                stats = list((await sub.pc.getStats()).values())
                await node.close()
            sdp = node.localDescription.sdp
            rtx = {int(value) for value in re.findall(r"a=rtpmap:(\d+) rtx/", sdp)}
            media = [data for data in sent if data[1] & 0x7F not in rtx]
            kinds = {data[1] & 0x7F for data in media}
            self.assertEqual(len(kinds), 2, "audio and video were received")
            counted = participant._counters["bytes_received"]
            self.assertEqual(counted, sum(_media_bytes(data) for data in media))
            self.assertFalse(
                any(hasattr(item, "bytesReceived") for item in stats if item.type == "inbound-rtp"),
                "aiortc now reports bytes: meter_connection can go",
            )
            # A retransmission is not media, with RTX or with the same sequence number.
            packet = RtpPacket(payload_type=min(rtx), payload=b"x" * 100, ssrc=1)
            transport = receiver.transport
            await transport._handle_rtp_data(packet.serialize(HeaderExtensionsMap()), 0)
            await transport._handle_rtp_data(media[-1], 0)
            self.assertEqual(participant._counters["bytes_received"], counted)
            await sub.pc.close()

        asyncio.run(run())


def _media_bytes(data: bytes) -> int:
    """An RTP packet's bytes without its padding, from its wire format."""
    return len(data) - (data[-1] if data[0] & 0x20 else 0)


if __name__ == "__main__":
    unittest.main()
