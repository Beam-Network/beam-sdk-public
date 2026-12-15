"""Synthetic audio and a fake participant for the media bot kit tests."""

from __future__ import annotations

from typing import Any

import numpy as np


def tone(ms: int, rate: int = 16_000, level: float = 0.2, frequency: float = 220.0) -> bytes:
    count = rate * ms // 1000
    wave = level * np.sin(2 * np.pi * frequency * np.arange(count) / rate)
    return (wave * 32767).astype("<i2").tobytes()


def quiet(ms: int, rate: int = 16_000) -> bytes:
    return b"\x00\x00" * (rate * ms // 1000)


def chunks(pcm: bytes, rate: int = 16_000, ms: int = 20) -> list[bytes]:
    size = rate * ms // 1000 * 2
    return [pcm[offset : offset + size] for offset in range(0, len(pcm), size)]


class FakePublisher:
    def __init__(self) -> None:
        self.packets: list[tuple[bytes, int]] = []
        self.levels: list[int | None] = []

    def write_opus(self, frame: bytes, duration_ms: int = 20, *, level: int | None = None) -> None:
        self.packets.append((frame, duration_ms))
        self.levels.append(level)


class FakePublication:
    def __init__(self, audio: FakePublisher) -> None:
        self.audio = audio


class FakeConfig:
    directory_url = "https://directory.example"
    key_provider = None


class FakeParticipant:
    """The parts of Participant the kit uses."""

    def __init__(self, role: str = "publish", participant_id: str = "p_bot") -> None:
        self.handlers: dict[str, list[Any]] = {}
        self.members: list[dict[str, Any]] = []
        self.me = {"participant_id": participant_id, "identity": "bot", "role": role}
        self.subscribed_all: Any = None
        self.subscribed: dict[str, Any] = {}
        self.publisher = FakePublisher()
        self.published: list[Any] = []
        self.activities: list[list[str]] = []
        self.forbid_restricted = False
        self.rate_limit_next = 0
        self.muted: list[tuple[str, str | None]] = []
        self.kicked: list[tuple[str, str | None]] = []
        self.config = FakeConfig()
        self.session_id = "msn_test"
        self.closed = False
        self.tracks: list[dict[str, Any]] = []
        self.listeners = 0

    def on(self, event: str, handler: Any) -> Any:
        self.handlers.setdefault(event, []).append(handler)
        return handler

    def emit(self, event: str, *args: Any) -> list[Any]:
        return [handler(*args) for handler in self.handlers.get(event, [])]

    def subscribe_all(self, filter: Any = None) -> None:
        self.subscribed_all = filter

    def subscribe_identity(self, identity: str, filter: Any = None) -> None:
        self.subscribed[identity] = filter

    @property
    def participants(self) -> list[dict[str, Any]]:
        return [self.me, *self.members]

    @property
    def self_participant(self) -> dict[str, Any]:
        return dict(self.me)

    def participant_by_identity(self, identity: str) -> dict[str, Any] | None:
        return next((m for m in self.participants if m.get("identity") == identity), None)

    async def publish(self, **kwargs: Any) -> FakePublication:
        self.published.append(kwargs)
        return FakePublication(self.publisher)

    async def set_activities(self, activities: list[str]) -> None:
        import asyncio

        from beam_network_sdk.media.participant import ParticipantError

        await asyncio.sleep(0)  # a round trip: concurrent callers interleave here
        if self.rate_limit_next > 0:
            self.rate_limit_next -= 1
            raise ParticipantError("too soon", "rate_limited")
        if self.forbid_restricted and {"recording", "transcribing"} & set(activities):
            raise ParticipantError("not a bot", "forbidden")
        self.activities.append(list(activities))

    async def mute_participant(self, participant_id: str, track_id: str | None = None) -> None:
        self.muted.append((participant_id, track_id))

    async def kick(self, participant_id: str, reason: str | None = None) -> None:
        self.kicked.append((participant_id, reason))

    async def close(self) -> None:
        self.closed = True
