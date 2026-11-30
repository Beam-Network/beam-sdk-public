"""Directory exclusions of server participants name failed placements (docs/media-delivery.md 8.6, S56).
"""

from __future__ import annotations

import asyncio
import json
import unittest

import httpx

from beam_network_sdk.media._exclusions import EXCLUSION_SECONDS, NodeExclusions
from beam_network_sdk.media.directory import MediaRequestError, join


class NodeExclusionsTest(unittest.TestCase):
    def test_exclusion_lasts_until_a_newer_epoch(self) -> None:
        exclusions = NodeExclusions()
        exclusions.add("sfu-1", 3)
        self.assertEqual(exclusions.request(), (["sfu-1"], 3))
        exclusions.observe(3)
        self.assertEqual(exclusions.request(), (["sfu-1"], 3))
        exclusions.observe(5)  # the node was re-placed: a join answered a newer epoch
        self.assertEqual(exclusions.request(), ([], None))

    def test_newest_epoch_only_and_expiry(self) -> None:
        now = [100.0]
        exclusions = NodeExclusions(clock=lambda: now[0])
        exclusions.add("relay-a", 4)
        exclusions.add("relay-b", 3)  # failed in an older view: that placement is gone already
        self.assertEqual(exclusions.request(), (["relay-a"], 4))
        exclusions.add("relay-c", 6)
        self.assertEqual(exclusions.request(), (["relay-c"], 6))
        now[0] += EXCLUSION_SECONDS + 1
        self.assertEqual(exclusions.request(), ([], None))


class JoinBodyTest(unittest.TestCase):
    def test_join_sends_exclude_epoch_with_exclusions(self) -> None:
        bodies: list[dict[str, object]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            bodies.append(json.loads(request.content))
            return httpx.Response(
                503, json={"error": "topology_pending", "detail": None, "retry_after_ms": 1000}
            )

        async def run() -> None:
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
                for exclude, epoch in ((["sfu-1"], 3), ([], 3)):
                    with self.assertRaises(MediaRequestError):
                        await join(
                            "https://directory.test",
                            "bmt1.token",
                            transport="rtc",
                            exclude_node_ids=exclude,
                            exclude_epoch=epoch,
                            http=http,
                        )

        asyncio.run(run())
        self.assertEqual(bodies[0]["exclude_node_ids"], ["sfu-1"])
        self.assertEqual(bodies[0]["exclude_epoch"], 3)
        self.assertNotIn("exclude_epoch", bodies[1])


class ParticipantRejoinTest(unittest.TestCase):
    def test_rejoin_excludes_the_failed_placement_only(self) -> None:
        try:
            from beam_network_sdk.media.participant import Participant, ParticipantConfig
        except ImportError:  # aiortc is optional (media-rtc extra)
            self.skipTest("aiortc not installed")
        bodies: list[dict[str, object]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            bodies.append(json.loads(request.content))
            return httpx.Response(
                503, json={"error": "topology_pending", "detail": None, "retry_after_ms": 1000}
            )

        async def run() -> None:
            participant = Participant(
                ParticipantConfig(
                    directory_url="https://directory.test", token="bmt1.token", join_max_wait=0
                )
            )
            await participant._http.aclose()
            participant._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            # The subscriber of the join at epoch 3 failed: the reconnect excludes sfu-1 with that epoch.
            participant._exclude("sfu-1", 3)
            with self.assertRaises(MediaRequestError):
                await participant._connect()
            # A join answered epoch 5 (Core re-placed the node): the exclusion is dropped.
            participant._excluded.observe(5)
            with self.assertRaises(MediaRequestError):
                await participant._connect()
            await participant._http.aclose()

        asyncio.run(run())
        self.assertEqual(bodies[0]["exclude_node_ids"], ["sfu-1"])
        self.assertEqual(bodies[0]["exclude_epoch"], 3)
        self.assertNotIn("exclude_node_ids", bodies[1])
        self.assertNotIn("exclude_epoch", bodies[1])


if __name__ == "__main__":
    unittest.main()


class FailedPublishExclusionTest(unittest.TestCase):
    def test_a_node_the_event_connection_still_uses_is_not_excluded(self) -> None:
        try:
            from beam_network_sdk.media.participant import event_connection_serves
        except ImportError:  # aiortc is optional (media-rtc extra, Python 3.11+)
            self.skipTest("aiortc not installed")

        self.assertTrue(event_connection_serves("sfu-1", 5, True, "sfu-1", 5))
        self.assertFalse(event_connection_serves("sfu-1", 5, False, "sfu-1", 5))  # the node is gone
        self.assertFalse(
            event_connection_serves("relay-1", 5, True, "sfu-1", 5)
        )  # events on a relay
        self.assertFalse(
            event_connection_serves("sfu-1", 5, True, "sfu-1", 3)
        )  # an older placement
