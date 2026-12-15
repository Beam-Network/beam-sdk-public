"""Strict shape checks of the JSON messages a Python participant or backend receives
(docs/media-delivery.md 8.4 and 9.6): every listed field present with its type, optional fields
(marked as such in the contract) absent or of their type, no other field."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

Check = Callable[[Any], bool]


def string(value: Any) -> bool:
    return isinstance(value, str)


def integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def boolean(value: Any) -> bool:
    return isinstance(value, bool)


def nullable(check: Check) -> Check:
    return lambda value: value is None or check(value)


def one_of(*values: str) -> Check:
    return lambda value: value in values


def list_of(check: Check) -> Check:
    return lambda value: isinstance(value, list) and all(check(item) for item in value)


def obj(fields: dict[str, Check], optional: dict[str, Check] | None = None) -> Check:
    extra = optional or {}

    def check(value: Any) -> bool:
        return (
            isinstance(value, dict)
            and set(fields) <= set(value) <= set(fields) | set(extra)
            and all(test(value[key]) for key, test in fields.items())
            and all(test(value[key]) for key, test in extra.items() if key in value)
        )

    return check


def _detached_has_grace(check: Check) -> Check:
    # A detached track has grace_until_ms, any other none (S54).
    return lambda value: (
        check(value) and (value.get("state") == "detached") == ("grace_until_ms" in value)
    )


def activities(minimum: int) -> Check:
    # S65: unique values of the four activities, at most four (minimum 1 where an empty set is
    # written as an absent field).
    known = ("recording", "transcribing", "translating", "assisting")
    return lambda value: (
        isinstance(value, list)
        and minimum <= len(value) <= 4
        and all(isinstance(item, str) and item in known for item in value)
        and len(set(value)) == len(value)
    )


ROLE = one_of("subscribe", "publish", "admin")
# S64: music is an audio source like custom.
SOURCE = one_of("microphone", "camera", "screen", "screen_audio", "custom", "music")
# S63: absent = human; writers put only "bot".
PARTICIPANT_KIND = one_of("human", "bot")
PARTICIPANT = obj(
    {
        "participant_id": string,
        "identity": string,
        "name": nullable(string),
        "role": ROLE,
        "meta": nullable(string),
        "joined_at_ms": integer,
    },
    # S63, S65: written only for a bot and only when the participant has activities.
    optional={"kind": PARTICIPANT_KIND, "activities": activities(1)},
)
TRACK_STATE = one_of("live", "detached")
TRACK = _detached_has_grace(
    obj(
        {
            "track_id": string,
            "participant_id": string,
            "kind": one_of("audio", "video"),
            "source": SOURCE,
            "codec": one_of("opus", "vp8", "vp9", "h264", "h265", "av1"),
            "muted": boolean,
            "layers": list_of(
                obj(
                    {
                        "rid": string,
                        "spatial": integer,
                        "width": integer,
                        "height": integer,
                        "max_bitrate_bps": integer,
                    }
                )
            ),
        },
        # S54: a track whose publisher reconnects within the node's grace (8.6).
        optional={"state": TRACK_STATE, "grace_until_ms": integer},
    )
)
LEFT_REASON = one_of("left", "kicked", "timeout", "token_revoked", "token_expired", "moved")

_HEADER = {"type": string, "seq": integer, "ts_ms": integer}
SERVER_EVENTS: dict[str, dict[str, Check]] = {
    "welcome": {
        "participant_id": string,
        "identity": string,
        "role": ROLE,
        "session_id": string,
        "node_id": string,
        "topology_epoch": integer,
        "participants": list_of(PARTICIPANT),
        "tracks": list_of(TRACK),
        "listeners": integer,
        "snapshot_complete": boolean,
    },
    "snapshot": {
        "participants": list_of(PARTICIPANT),
        "tracks": list_of(TRACK),
        "complete": boolean,
    },
    "listener_count": {"listeners": integer},
    "participant_joined": {"participant": PARTICIPANT},
    "participant_left": {"participant_id": string, "reason": LEFT_REASON},
    "participant_updated": {"participant": PARTICIPANT},
    "track_published": {"track": TRACK},
    "track_unpublished": {"track_id": string, "participant_id": string},
    "track_muted": {"track_id": string, "participant_id": string, "muted": boolean},
    "track_state": {
        "track_id": string,
        "participant_id": string,
        "state": TRACK_STATE,
        "grace_until_ms": nullable(integer),
    },
    "active_speakers": {
        "speakers": list_of(
            obj({"participant_id": string, "track_id": string, "level_dbov": integer})
        ),
        "dominant_id": nullable(string),
    },
    "slot_assigned": {"mid": string, "track_id": string, "participant_id": string},
    "slot_released": {"mid": string},
    "layer_changed": {
        "track_id": string,
        "participant_id": string,
        "layer": obj({"spatial": integer, "temporal": integer}),
        "reason": one_of("bandwidth", "request", "publisher"),
    },
    "migrate": {"reason": one_of("drain", "epoch", "rebalance"), "after_ms": integer},
    "kicked": {"reason": string},
    "connection_closed": {
        # The receipt reasons (S68) reach receipt-bound connections only.
        "reason": one_of(
            "replaced", "kicked", "token_revoked", "draining", "receipt_missing", "receipt_mismatch"
        )
    },
    "answer": {"id": string, "sdp": string},
    "ack": {"id": string},
    "error": {"id": nullable(string), "code": string, "detail": nullable(string)},
}


_CONNECTION_ID = re.compile(r"^c_[A-Za-z0-9_-]{16,40}\Z")
# The usage connection a connection_closed ends (S68); absent: the channel's own.
_OPTIONAL: dict[str, dict[str, Check]] = {
    "connection_closed": {
        "connection_id": lambda value: isinstance(value, str) and bool(_CONNECTION_ID.match(value))
    }
}


def valid_server_event(event: Any) -> bool:
    """Whether a beam.events.v1 server message matches its type's shape exactly."""
    if not isinstance(event, dict):
        return False
    fields = SERVER_EVENTS.get(event.get("type"))  # type: ignore[arg-type]
    if fields is None or not obj({**_HEADER, **fields}, _OPTIONAL.get(event["type"]))(event):
        return False
    if event["type"] == "track_state":
        # S54: grace_until_ms is set exactly when the track is detached.
        return bool((event["state"] == "detached") == (event["grace_until_ms"] is not None))
    return True


_STREAM_KEY = nullable(string)
WEBHOOK_DATA: dict[str, Check] = {
    "session.started": obj(
        {
            "session_id": string,
            "delivery_profile": one_of("interactive", "stage", "broadcast", "vod"),
            "started_at": string,
        }
    ),
    "session.ended": obj(
        {
            "session_id": string,
            "ended_at": string,
            "reason": one_of("deleted", "idle", "project_deleted", "credits_exhausted"),
        }
    ),
    "participant.joined": obj(
        {
            "session_id": string,
            "participant_id": string,
            "identity": string,
            "role": ROLE,
            "node_id": string,
        },
        # S63: written only for a bot.
        optional={"kind": PARTICIPANT_KIND},
    ),
    "participant.left": obj(
        {"session_id": string, "participant_id": string, "identity": string, "reason": LEFT_REASON}
    ),
    # S65: a role or activities change; every field present, the whole activity set.
    "participant.updated": obj(
        {
            "session_id": string,
            "participant_id": string,
            "identity": string,
            "role": ROLE,
            "kind": PARTICIPANT_KIND,
            "activities": activities(0),
        }
    ),
    "track.published": obj(
        {
            "session_id": string,
            "participant_id": string,
            "identity": string,
            "track_id": string,
            "kind": one_of("audio", "video"),
            "source": SOURCE,
        }
    ),
    "track.unpublished": obj({"session_id": string, "participant_id": string, "track_id": string}),
    "ingest.connected": obj(
        {
            "session_id": string,
            "stream_key_id": _STREAM_KEY,
            "protocol": one_of("whip", "rtmp", "rtmps", "srt"),
            "node_id": string,
        }
    ),
    "ingest.disconnected": obj(
        {
            "session_id": string,
            "stream_key_id": _STREAM_KEY,
            "reason": one_of("ended", "revoked", "timeout", "replaced", "source_incompatible"),
        }
    ),
    "recording.started": obj({"session_id": string, "recording_id": string}),
    "recording.ready": obj(
        {"session_id": string, "recording_id": string, "duration_ms": integer, "bytes": integer}
    ),
    "recording.failed": obj({"session_id": string, "recording_id": string, "reason": string}),
    "recording.deleted": obj({"session_id": string, "recording_id": string}),
}
