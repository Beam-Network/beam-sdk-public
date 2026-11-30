"""consent: tell the call what the bot does with its media (D-B3/S65) and mark it as a bot
(D-B1/S63).

- ``Activities``: the bot's ``activities`` (``recording``, ``transcribing``, ``translating``,
  ``assisting``), sent with the event-channel command ``set_activities`` whenever one starts or
  stops (the list replaces the set), and sent again after a reconnect. Apps show them as a
  consent badge. Only ``bot`` participants may set ``recording`` or ``transcribing`` (the SFU
  answers ``forbidden`` otherwise).
- ``bot_token_source``: when the kit mints the bot's own token with the project key, the token
  carries ``kind: "bot"``. A token from elsewhere (static, token URL) is the issuer's to mark.

    activities = Activities(bot.participant)
    async with activities.active("transcribing"):
        ...  # the badge shows while the block runs
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

from beam_network_sdk.media.participant import (
    ACTIVITIES,
    Participant,
    ParticipantError,
    TokenSource,
)
from beam_network_sdk.media.token import MediaTokenSigner

logger = logging.getLogger("beam_network_sdk.media.bot.consent")

# Participant kinds (S63).
BOT_KIND = "bot"
HUMAN_KIND = "human"
#: The leave reason when recording or transcribing is refused (the Go kit's LeaveConsentRefused).
LEAVE_CONSENT_REFUSED = "consent_refused"
#: S65: a ``set_activities`` sooner than this after the last accepted one is ``rate_limited``.
SET_ACTIVITIES_MIN_INTERVAL_MS = 1_000

__all__ = [
    "ACTIVITIES",
    "BOT_KIND",
    "HUMAN_KIND",
    "LEAVE_CONSENT_REFUSED",
    "SET_ACTIVITIES_MIN_INTERVAL_MS",
    "Activities",
    "ActivityRefused",
    "bot_token_source",
]


class ActivityRefused(ParticipantError):
    """The SFU refused ``recording``/``transcribing`` (``forbidden``): the token is not
    ``kind: "bot"``. The bot must not record or transcribe without the badge."""


class Activities:
    """The bot's announced activities; changes are sent in order, one at a time.

    Fail closed: a ``forbidden`` answer for ``recording``/``transcribing`` (the token is not
    ``kind: "bot"``) calls ``on_refused`` (give it ``lambda: bot.stop(LEAVE_CONSENT_REFUSED)``:
    the bot leaves with reason ``consent_refused``, as in the Go kit) and raises
    ``ActivityRefused``; never record or transcribe without the badge. With
    ``allow_forbidden=True`` those two are dropped instead, the rest is announced and
    ``refused`` lists them: only for an app that shows the consent another way."""

    def __init__(
        self,
        participant: Participant,
        *,
        allow_forbidden: bool = False,
        on_refused: Callable[[], Any] | None = None,
    ) -> None:
        self.participant = participant
        self.allow_forbidden = allow_forbidden
        self.on_refused = on_refused
        self._active: list[str] = []
        self._lock = asyncio.Lock()
        self._retry: asyncio.Task[None] | None = None
        self.refused: set[str] = set()
        participant.on("connected", self._reconnected)

    @property
    def current(self) -> list[str]:
        return list(self._active)

    async def set(self, activities: Sequence[str]) -> list[str]:
        """Replace the set; returns what the SFU accepted."""
        async with self._lock:
            return await self._apply(list(activities))

    async def _apply(self, activities: list[str]) -> list[str]:
        values = list(dict.fromkeys(activities))
        unknown = [value for value in values if value not in ACTIVITIES]
        if unknown:
            raise ValueError(f"unknown activities {unknown} (one of {ACTIVITIES})")
        try:
            await self.participant.set_activities(values)
        except ParticipantError as error:
            if error.code == "rate_limited":
                # S65: at most one change per second; the node kept the old set. The latest set
                # is sent again once the interval has passed (later changes replace it).
                self._active = values
                self._schedule_retry()
                return list(values)
            restricted = {"recording", "transcribing"} & set(values)
            if error.code != "forbidden" or not restricted:
                raise
            if not self.allow_forbidden:
                self.refused |= restricted
                if self.on_refused is not None:
                    self.on_refused()
                raise ActivityRefused(
                    f"activities {sorted(restricted)} refused: the token is not kind bot",
                    "forbidden",
                ) from error
            self.refused |= restricted
            logger.warning(
                "activities %s refused (the token is not kind bot); continuing without them",
                sorted(restricted),
            )
            values = [value for value in values if value not in restricted]
            await self.participant.set_activities(values)
        self._active = values
        return list(values)

    def _schedule_retry(self) -> None:
        if self._retry is not None and not self._retry.done():
            return
        self._retry = asyncio.ensure_future(self._resend())

    async def _resend(self) -> None:
        await asyncio.sleep(SET_ACTIVITIES_MIN_INTERVAL_MS / 1000)
        self._retry = None
        try:
            async with self._lock:
                await self._apply(list(self._active))
        except ParticipantError as error:
            logger.warning("activities not resent: %s", error)

    async def declare(self, activities: Sequence[str]) -> bool:
        """``set`` for the bot's start: False (after ``on_refused``) when the badge was refused,
        so the bot does not go on."""
        try:
            await self.set(activities)
        except ActivityRefused:
            return False
        return True

    async def start(self, activity: str) -> None:
        async with self._lock:  # the new set is computed from the current one under the lock
            if activity not in self._active:
                await self._apply([*self._active, activity])

    async def stop(self, activity: str) -> None:
        async with self._lock:
            if activity in self._active:
                await self._apply([value for value in self._active if value != activity])

    async def clear(self) -> None:
        await self.set([])

    @contextlib.asynccontextmanager
    async def active(self, activity: str) -> AsyncIterator[None]:
        """Announce ``activity`` for the duration of the block."""
        await self.start(activity)
        try:
            yield
        finally:
            with contextlib.suppress(ParticipantError):
                await self.stop(activity)

    async def _reconnected(self, _me: dict[str, object]) -> None:
        # Activities are node state: every new event channel gets the set again.
        if self._active:
            try:
                await self.set(self._active)
            except ParticipantError as error:
                logger.warning("activities not restored after reconnect: %s", error)


def bot_token_source(
    signer: MediaTokenSigner,
    *,
    session: str,
    identity: str,
    name: str | None = None,
    role: str = "publish",
    tracks: Sequence[str] | None = None,
    ttl_seconds: int = 900,
    renew_before_s: int = 60,
    kind: str | None = BOT_KIND,
) -> TokenSource:
    """A TokenSource minting the bot's own tokens with ``kind: "bot"`` (None leaves the claim
    out: a human token), renewed ``renew_before_s`` before they expire."""
    cache: dict[str, float | str] = {}

    async def minted() -> str:
        if not cache or float(cache["exp"]) - time.time() < renew_before_s:
            token = signer.mint(
                session=session,
                role=role,
                identity=identity,
                name=name,
                tracks=list(tracks) if tracks else None,
                ttl_seconds=ttl_seconds,
                kind=kind,
            )
            cache.update(token=token.token, exp=float(token.claims.exp))
        return str(cache["token"])

    return minted
