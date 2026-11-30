"""A join waits out ``503 topology_pending`` (docs/media-delivery.md 8.2, 8.3).
"""

from __future__ import annotations

import asyncio
import json
import unittest
from unittest import mock

import httpx

from beam_network_sdk.media.directory import JOIN_WAIT_CODES, MediaRequestError, join_retry_delay


class JoinRetryDelayTest(unittest.TestCase):
    def test_retry_after_is_a_floor_and_backoff_is_capped(self) -> None:
        self.assertEqual(join_retry_delay(0, None, rand=lambda: 0.0), 0.5)
        self.assertEqual(join_retry_delay(1, None, rand=lambda: 0.0), 1.0)
        self.assertEqual(join_retry_delay(0, 1500, rand=lambda: 0.0), 1.5)  # server delay wins
        self.assertEqual(join_retry_delay(3, 1500, rand=lambda: 0.0), 4.0)  # never shortened
        self.assertEqual(join_retry_delay(20, None, rand=lambda: 0.0), 10.0)
        self.assertAlmostEqual(join_retry_delay(0, 2000, rand=lambda: 1.0), 2.4)  # 20 % jitter
        self.assertIn("topology_pending", JOIN_WAIT_CODES)


class ParticipantJoinWaitTest(unittest.TestCase):
    def setUp(self) -> None:
        try:
            from beam_network_sdk.media import participant
        except ImportError:  # aiortc is optional (media-rtc extra)
            self.skipTest("aiortc not installed")
        self.module = participant

    def run_join(
        self, answers: list[httpx.Response], max_wait: float
    ) -> tuple[BaseException | None, int, list[int | None]]:
        participant_module = self.module
        calls: list[dict[str, object]] = []
        delays: list[int | None] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(json.loads(request.content))
            return answers[min(len(calls), len(answers)) - 1]

        def fast_delay(attempt: int, retry_after_ms: int | None) -> float:
            delays.append(retry_after_ms)
            return 0.01

        async def run() -> BaseException | None:
            participant = participant_module.Participant(
                participant_module.ParticipantConfig(
                    directory_url="https://directory.test",
                    token="bmt1.token",
                    join_max_wait=max_wait,
                    send_beacons=False,
                )
            )
            await participant._http.aclose()
            participant._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            try:
                await participant._connect()
            except BaseException as error:  # noqa: BLE001
                return error
            finally:
                await participant._http.aclose()
            return None

        with mock.patch.object(participant_module, "join_retry_delay", fast_delay):
            error = asyncio.run(run())
        return error, len(calls), delays

    def test_first_joiner_waits_for_the_topology(self) -> None:
        pending = httpx.Response(
            503,
            json={"error": "topology_pending", "detail": None, "retry_after_ms": 1200},
            headers={"Retry-After": "2"},
        )
        # The directory has endpoints on the third ask; this response has none, so the
        # participant stops right after the join with its own error, not the directory's.
        ready = httpx.Response(
            200,
            json={"schema_version": "media-join/v1", "session_id": "msn_test", "rtc": None},
        )
        error, calls, delays = self.run_join([pending, pending, ready], max_wait=30)
        self.assertEqual(calls, 3)
        self.assertEqual(delays, [1200, 1200])  # the server's retry_after_ms reached the delay
        self.assertIsInstance(error, self.module.ParticipantError)
        self.assertIn("no WebRTC endpoint", str(error))

    def test_gives_up_at_the_deadline(self) -> None:
        pending = httpx.Response(
            503, json={"error": "topology_pending", "detail": None, "retry_after_ms": 1000}
        )
        error, calls, _ = self.run_join([pending], max_wait=0)
        self.assertEqual(calls, 1)
        self.assertIsInstance(error, MediaRequestError)
        assert isinstance(error, MediaRequestError)
        self.assertEqual(error.code, "topology_pending")
        error, calls, _ = self.run_join([pending], max_wait=0.2)
        self.assertGreater(calls, 1)
        self.assertLess(calls, 100)
        self.assertEqual(getattr(error, "code", None), "topology_pending")

    def test_publish_rejoin_waits_too(self) -> None:
        participant_module = self.module
        calls: list[int] = []
        ready = {
            "schema_version": "media-join/v1",
            "session_id": "msn_test",
            "role": "publish",
            "topology_epoch": 4,
            "rtc": {"publish": [{"node_id": "sfu-1", "url": "https://sfu.test/whip"}]},
        }

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(1)
            if len(calls) <= 2:
                return httpx.Response(
                    503, json={"error": "topology_pending", "detail": None, "retry_after_ms": 50}
                )
            return httpx.Response(200, json=ready)

        async def run() -> tuple[dict[str, object], str, int, object]:
            participant = participant_module.Participant(
                participant_module.ParticipantConfig(
                    directory_url="https://directory.test", token="bmt1.token", send_beacons=False
                )
            )
            await participant._http.aclose()
            participant._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            try:
                return await participant._publish_target(rejoin=True)
            finally:
                await participant._http.aclose()

        with mock.patch.object(participant_module, "join_retry_delay", lambda *_: 0.01):
            endpoint, token, epoch, _ = asyncio.run(run())
        self.assertEqual(
            (endpoint["node_id"], token, epoch, len(calls)), ("sfu-1", "bmt1.token", 4, 3)
        )

    def test_other_refusals_are_not_retried(self) -> None:
        ended = httpx.Response(410, json={"error": "session_ended", "detail": None})
        error, calls, delays = self.run_join([ended], max_wait=30)
        self.assertEqual((calls, delays), (1, []))
        self.assertEqual(getattr(error, "code", None), "session_ended")


if __name__ == "__main__":
    unittest.main()
