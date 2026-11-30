"""WHEP answers carry the node's ICE candidates in the first bundled media section only.
"""

from __future__ import annotations

import asyncio
import unittest

from beam_network_sdk.media._sdp import spread_bundle_candidates

NODE_LIKE = "\r\n".join(
    [
        "v=0",
        "o=- 1 2 IN IP4 0.0.0.0",
        "s=-",
        "t=0 0",
        "a=group:BUNDLE 0 1 2",
        "m=audio 9 UDP/TLS/RTP/SAVPF 111",
        "a=mid:0",
        "a=ice-ufrag:u",
        "a=ice-pwd:p",
        "a=candidate:1 1 udp 2130706431 203.0.113.5 3478 typ host",
        "a=candidate:2 1 udp 1694498815 198.51.100.7 3478 typ srflx raddr 0.0.0.0 rport 0",
        "a=end-of-candidates",
        "m=audio 9 UDP/TLS/RTP/SAVPF 111",
        "a=mid:1",
        "a=ice-ufrag:u",
        "a=ice-pwd:p",
        "m=application 9 UDP/DTLS/SCTP webrtc-datachannel",
        "a=mid:2",
        "a=ice-ufrag:u",
        "a=ice-pwd:p",
        "",
    ]
)


def _sections(sdp: str) -> list[list[str]]:
    sections: list[list[str]] = []
    for line in sdp.splitlines():
        if line.startswith("m="):
            sections.append([])
        elif sections:
            sections[-1].append(line)
    return sections


def _candidates(section: list[str]) -> list[str]:
    return [line for line in section if line.startswith("a=candidate:")]


def without_candidates(sdp: str) -> str:
    return "\r\n".join(
        line
        for line in sdp.split("\r\n")
        if not line.startswith("a=candidate:") and line != "a=end-of-candidates"
    )


def strip_to_first_section(sdp: str) -> str:
    """Shape an aiortc answer like the node's: candidates in the first media section only."""
    out: list[str] = []
    index = -1
    for line in sdp.split("\r\n"):
        if line.startswith("m="):
            index += 1
        if index > 0 and (line.startswith("a=candidate:") or line == "a=end-of-candidates"):
            continue
        out.append(line)
    return "\r\n".join(out)


class SpreadBundleCandidatesTest(unittest.TestCase):
    def test_copies_the_first_sections_candidates_into_every_bundled_section(self) -> None:
        spread = spread_bundle_candidates(NODE_LIKE)
        sections = _sections(spread)
        self.assertEqual(len(sections), 3)
        first = _candidates(sections[0])
        self.assertEqual(len(first), 2)
        for section in sections:
            self.assertEqual(_candidates(section), first)
            self.assertIn("a=end-of-candidates", section)
        self.assertTrue(spread.endswith("\r\n"))
        self.assertNotIn("\r\n\r\n", spread)

    def test_leaves_other_answers_unchanged(self) -> None:
        unbundled = NODE_LIKE.replace("a=group:BUNDLE 0 1 2\r\n", "")
        self.assertEqual(spread_bundle_candidates(unbundled), unbundled)
        already = spread_bundle_candidates(NODE_LIKE)
        self.assertEqual(spread_bundle_candidates(already), already)
        lf = NODE_LIKE.replace("\r\n", "\n")
        self.assertEqual(
            spread_bundle_candidates(lf), spread_bundle_candidates(NODE_LIKE).replace("\r\n", "\n")
        )
        # A section outside the group keeps its own (absent) candidates.
        partial = NODE_LIKE.replace("a=group:BUNDLE 0 1 2", "a=group:BUNDLE 0 1")
        self.assertEqual(_candidates(_sections(spread_bundle_candidates(partial))[2]), [])


class WhepConnectsWithManySlotsTest(unittest.TestCase):
    """End to end on loopback: the participant's real WHEP offer (N audio slots and the event
    channel), answered by an aiortc peer whose answer is cut down to the node's shape."""

    def connect(self, slots: int) -> str:
        try:
            from aiortc import RTCConfiguration, RTCPeerConnection, RTCSessionDescription

            from beam_network_sdk.media.participant import (
                Participant,
                ParticipantConfig,
                _Subscriber,
            )
        except ImportError:  # aiortc is optional (media-rtc extra)
            self.skipTest("aiortc not installed")

        async def run() -> str:
            participant = Participant(
                ParticipantConfig(
                    directory_url="https://directory.test",
                    token="bmt1.token",
                    audio_slots=slots,
                    video_slots=0,
                    send_beacons=False,
                )
            )
            node = RTCPeerConnection(RTCConfiguration(iceServers=[]))

            async def ice(_url: str, _token: str) -> list[object]:
                return []

            async def post_sdp(
                _url: str, _token: str, offer: str, _headers: dict[str, str]
            ) -> tuple[str, str | None, str | None]:
                # The node never starts checks towards the participant (like an ICE-lite SFU
                # behind its public address): it gets the offer without the participant's
                # candidates, so only the participant's own checks can connect.
                await node.setRemoteDescription(
                    RTCSessionDescription(sdp=without_candidates(offer), type="offer")
                )
                await node.setLocalDescription(await node.createAnswer())
                answer = strip_to_first_section(node.localDescription.sdp)
                sections = _sections(answer)
                self.assertEqual(len(sections), slots + 1)
                self.assertTrue(_candidates(sections[0]))
                self.assertFalse(any(_candidates(section) for section in sections[1:]))
                return answer, None, None

            participant._ice = ice  # type: ignore[method-assign]
            participant._post_sdp = post_sdp  # type: ignore[method-assign]
            sub = _Subscriber(
                participant, {"url": "https://sfu.test/whep", "node_id": "sfu-1"}, "t"
            )
            try:
                await sub.open()
                assert sub.pc is not None
                for _ in range(100):
                    if sub.pc.connectionState in ("connected", "failed"):
                        break
                    await asyncio.sleep(0.1)
                return sub.pc.connectionState
            finally:
                await sub.close(delete=False)
                await node.close()
                await participant._http.aclose()

        return asyncio.run(run())

    def test_one_audio_slot(self) -> None:
        self.assertEqual(self.connect(1), "connected")

    def test_eight_audio_slots(self) -> None:
        self.assertEqual(self.connect(8), "connected")

    def test_thirty_two_audio_slots(self) -> None:
        self.assertEqual(self.connect(32), "connected")


if __name__ == "__main__":
    unittest.main()
