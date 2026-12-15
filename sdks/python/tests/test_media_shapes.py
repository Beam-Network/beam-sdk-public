"""Shape checks of beam.events.v1 server messages (docs/media-delivery.md 8.4, S54)."""

from __future__ import annotations

import copy
import json
import unittest

from beam_network_sdk.media._shapes import valid_server_event

LIVE = {
    "track_id": "t_3",
    "participant_id": "p_7",
    "kind": "audio",
    "source": "microphone",
    "codec": "opus",
    "muted": False,
    "layers": [],
}
DETACHED = {
    "track_id": "t_4",
    "participant_id": "p_8",
    "kind": "video",
    "source": "camera",
    "codec": "vp8",
    "muted": False,
    "layers": [{"rid": "f", "spatial": 2, "width": 1280, "height": 720, "max_bitrate_bps": 0}],
    "state": "detached",
    "grace_until_ms": 1798761630000,
}
WELCOME = {
    "type": "welcome",
    "seq": 1,
    "ts_ms": 1798761600000,
    "participant_id": "p_9",
    "identity": "user-43",
    "role": "subscribe",
    "session_id": "msn_test0000000000000000000000",
    "node_id": "sfu-1",
    "topology_epoch": 3,
    "participants": [],
    "tracks": [LIVE, DETACHED],
    "listeners": 0,
    "snapshot_complete": True,
}


class MediaShapeTests(unittest.TestCase):
    def test_welcome_with_detached_track(self) -> None:
        self.assertTrue(valid_server_event(WELCOME))

    def test_detached_track_needs_its_grace_end(self) -> None:
        welcome = copy.deepcopy(WELCOME)
        del welcome["tracks"][1]["grace_until_ms"]
        self.assertFalse(valid_server_event(welcome))
        welcome = copy.deepcopy(WELCOME)
        welcome["tracks"][0]["grace_until_ms"] = 1
        self.assertFalse(valid_server_event(welcome))
        welcome = copy.deepcopy(WELCOME)
        welcome["tracks"][0]["paused"] = True
        self.assertFalse(valid_server_event(welcome))

    def test_track_state(self) -> None:
        detached = {
            "type": "track_state",
            "seq": 14,
            "ts_ms": 1,
            "track_id": "t_4",
            "participant_id": "p_8",
            "state": "detached",
            "grace_until_ms": 1798761630000,
        }
        self.assertTrue(valid_server_event(detached))
        self.assertTrue(valid_server_event({**detached, "state": "live", "grace_until_ms": None}))
        self.assertFalse(valid_server_event({**detached, "state": "paused"}))
        self.assertFalse(valid_server_event({**detached, "grace_until_ms": None}))
        self.assertFalse(valid_server_event({**detached, "state": "live"}))


class BotShapeTests(unittest.TestCase):
    """S63-S65: participant kind and activities, the music source, participant.updated."""

    BOT = {
        "participant_id": "p_8",
        "identity": "bot-notes",
        "name": "Notes",
        "role": "subscribe",
        "meta": None,
        "joined_at_ms": 1798761602000,
        "kind": "bot",
        "activities": ["recording", "transcribing"],
    }

    def updated(self, participant: dict) -> dict:
        return {"type": "participant_updated", "seq": 17, "ts_ms": 1, "participant": participant}

    def test_bot_participant_and_music_track(self) -> None:
        welcome = copy.deepcopy(WELCOME)
        welcome["participants"] = [self.BOT]
        welcome["tracks"] = [{**LIVE, "source": "music"}]
        self.assertTrue(valid_server_event(welcome))
        self.assertTrue(valid_server_event(self.updated({**self.BOT, "activities": ["assisting"]})))
        human = {k: v for k, v in self.BOT.items() if k not in ("kind", "activities")}
        self.assertTrue(valid_server_event(self.updated(human)), "a participant from before S63")
        self.assertTrue(valid_server_event(self.updated({**human, "kind": "human"})))

    def test_participant_kind_and_activities_refused(self) -> None:
        for change in (
            {"kind": "agent"},
            {"activities": []},
            {"activities": ["singing"]},
            {"activities": ["recording", "recording"]},
            {"activities": ["recording", "transcribing", "translating", "assisting", "x"]},
            {"activities": None},
        ):
            self.assertFalse(valid_server_event(self.updated({**self.BOT, **change})), change)

    def test_participant_updated_webhook(self) -> None:
        from beam_network_sdk.media._shapes import WEBHOOK_DATA

        data = {
            "session_id": "msn_test0000000000000000000000",
            "participant_id": "p_8",
            "identity": "bot-notes",
            "role": "subscribe",
            "kind": "bot",
            "activities": [],
        }
        self.assertTrue(WEBHOOK_DATA["participant.updated"](data))
        self.assertFalse(WEBHOOK_DATA["participant.updated"]({**data, "activities": ["singing"]}))
        self.assertFalse(
            WEBHOOK_DATA["participant.updated"]({k: v for k, v in data.items() if k != "kind"})
        )
        joined = {
            "session_id": "msn_test0000000000000000000000",
            "participant_id": "p_8",
            "identity": "bot-notes",
            "role": "subscribe",
            "node_id": "sfu-1",
        }
        self.assertTrue(WEBHOOK_DATA["participant.joined"](joined))
        self.assertTrue(WEBHOOK_DATA["participant.joined"]({**joined, "kind": "bot"}))
        self.assertFalse(WEBHOOK_DATA["participant.joined"]({**joined, "kind": "agent"}))

    def test_session_ended_webhook_reasons(self) -> None:
        from beam_network_sdk.media.webhook import WebhookError, sign_webhook, verify_media_webhook

        secret = "whsec_mGwJ96AVFwQHM8xyYs4SE79k6NYKyesqfiCOT7XkmmM="
        event_id = "evt_01hz8k3m4n5p6q7r8s9t0v1w2z"
        now = 1798761600

        def deliver(reason: str) -> bytes:
            body = json.dumps(
                {
                    "id": event_id,
                    "type": "session.ended",
                    "created_at": "2027-01-01T00:00:00Z",
                    "project_id": "mprj_test0000000000000000000000",
                    "data": {
                        "session_id": "msn_test0000000000000000000000",
                        "ended_at": "2027-01-01T00:00:00Z",
                        "reason": reason,
                    },
                }
            ).encode("utf-8")
            headers = {
                "webhook-id": event_id,
                "webhook-timestamp": str(now),
                "webhook-signature": sign_webhook(secret, event_id, now, body),
            }
            return verify_media_webhook(secret, headers, body, now).data["reason"]

        for reason in ("deleted", "idle", "project_deleted", "credits_exhausted"):
            with self.subTest(reason=reason):
                self.assertEqual(deliver(reason), reason)
        with self.assertRaises(WebhookError) as refused:
            deliver("expired")
        self.assertEqual(refused.exception.code, "body")

    def test_recording_deleted_webhook(self) -> None:
        from beam_network_sdk.media.webhook import WebhookError, sign_webhook, verify_media_webhook

        secret = "whsec_mGwJ96AVFwQHM8xyYs4SE79k6NYKyesqfiCOT7XkmmM="
        event_id = "evt_01hz8k3m4n5p6q7r8s9t0v1w2z"
        now = 1798761600
        deleted = {
            "session_id": "msn_test0000000000000000000000",
            "recording_id": "mrec_test0000000000000000000000",
        }

        def deliver(event_type: str, data: dict[str, object]) -> dict[str, object]:
            body = json.dumps(
                {
                    "id": event_id,
                    "type": event_type,
                    "created_at": "2027-01-01T00:00:00Z",
                    "project_id": "mprj_test0000000000000000000000",
                    "data": data,
                }
            ).encode("utf-8")
            headers = {
                "webhook-id": event_id,
                "webhook-timestamp": str(now),
                "webhook-signature": sign_webhook(secret, event_id, now, body),
            }
            event = verify_media_webhook(secret, headers, body, now)
            self.assertEqual(event.type, event_type)
            return event.data

        self.assertEqual(deliver("recording.deleted", deleted), deleted)
        for event_type, data in (
            ("recording.deleted", {**deleted, "reason": "purged"}),
            ("recording.purged", deleted),
        ):
            with self.subTest(event_type=event_type, data=data):
                with self.assertRaises(WebhookError) as refused:
                    deliver(event_type, data)
                self.assertEqual(refused.exception.code, "body")


class TrackStateTests(unittest.TestCase):
    def test_participant_applies_track_state(self) -> None:
        try:
            from beam_network_sdk.media.participant import Participant, _State
        except ImportError as error:  # aiortc is part of the media extra
            self.skipTest(f"media participant unavailable: {error}")
        participant = Participant.__new__(Participant)
        participant._handlers = {}
        participant._state = _State()
        participant._state.tracks["t_4"] = copy.deepcopy(
            {k: v for k, v in DETACHED.items() if k not in ("state", "grace_until_ms")}
        )
        seen: list[dict] = []
        participant.on("track_state", lambda _owner, track: seen.append(dict(track)))
        event = {
            "type": "track_state",
            "seq": 1,
            "ts_ms": 1,
            "track_id": "t_4",
            "participant_id": "p_8",
        }
        participant._handle_event(
            None, json.dumps({**event, "state": "detached", "grace_until_ms": 1798761630000})
        )
        self.assertEqual(participant._state.tracks["t_4"]["grace_until_ms"], 1798761630000)
        participant._handle_event(
            None, json.dumps({**event, "seq": 2, "state": "live", "grace_until_ms": 5})
        )
        self.assertEqual(
            participant._state.tracks["t_4"]["state"], "detached", "an invalid event is dropped"
        )
        participant._handle_event(
            None, json.dumps({**event, "seq": 3, "state": "live", "grace_until_ms": None})
        )
        self.assertNotIn("state", participant._state.tracks["t_4"])
        self.assertNotIn("grace_until_ms", participant._state.tracks["t_4"])
        self.assertEqual([track.get("state") for track in seen], ["detached", None])


if __name__ == "__main__":
    unittest.main()
