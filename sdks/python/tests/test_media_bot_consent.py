"""consent brick: kind "bot" tokens (S63) and activities (S65)."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import asyncio
import unittest
from unittest import mock

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from media_bot_fakes import FakeParticipant

from beam_network_sdk.media.bot.consent import (
    LEAVE_CONSENT_REFUSED,
    Activities,
    ActivityRefused,
    bot_token_source,
)
from beam_network_sdk.media.participant import Participant, ParticipantConfig, ParticipantError
from beam_network_sdk.media.token import (
    MediaTokenSigner,
    TokenClaims,
    TokenError,
    TokenKey,
    mint_token,
    parse_token_unverified,
    public_key_of,
    verify_token,
)

SEED = bytes(range(32))


def signer() -> MediaTokenSigner:
    return MediaTokenSigner(project_id="mprj_test", key_id="test-k1", private_key=SEED)


class TokenKindTest(unittest.IsolatedAsyncioTestCase):
    async def test_minted_bot_token_carries_kind_bot(self) -> None:
        source = bot_token_source(
            signer(), session="msn_test", identity="dj", name="DJ", tracks=["music"]
        )
        token = await source()
        self.assertEqual(await source(), token)  # cached until close to expiry
        claims = parse_token_unverified(token)
        self.assertEqual(claims.kind, "bot")
        self.assertEqual(claims.tracks, ("music",))
        key = TokenKey("test-k1", public_key_of(Ed25519PrivateKey.from_private_bytes(SEED)))
        verified = verify_token(
            token, audience="beam-media", project="mprj_test", session="msn_test", keys=[key]
        )
        self.assertEqual(verified.kind, "bot")

    def test_kind_is_optional_and_checked(self) -> None:
        plain = signer().mint(session="msn_test", role="publish", identity="ann")
        self.assertIsNone(plain.claims.kind)
        self.assertNotIn('"kind"', parse_token_unverified(plain.token).to_dict().__repr__())
        bad = TokenClaims(
            aud="beam-media",
            kid="test-k1",
            project="mprj_test",
            session="msn_test",
            role="publish",
            identity="x",
            iat=1,
            exp=100,
            nonce="n0nce-n0nce-n0nce",
            kind="robot",
        )
        with self.assertRaises(TokenError):
            mint_token(bad, Ed25519PrivateKey.from_private_bytes(SEED))


class ActivitiesTest(unittest.IsolatedAsyncioTestCase):
    async def test_start_stop_replace_the_set(self) -> None:
        participant = FakeParticipant()
        activities = Activities(participant)  # type: ignore[arg-type]
        await activities.start("transcribing")
        await activities.start("assisting")
        await activities.start("assisting")
        await activities.stop("transcribing")
        self.assertEqual(
            participant.activities, [["transcribing"], ["transcribing", "assisting"], ["assisting"]]
        )
        async with activities.active("recording"):
            self.assertEqual(activities.current, ["assisting", "recording"])
        self.assertEqual(activities.current, ["assisting"])
        with self.assertRaises(ValueError):
            await activities.start("dancing")

    async def test_forbidden_fails_closed(self) -> None:
        participant = FakeParticipant()
        participant.forbid_restricted = True
        stopped: list[str] = []
        activities = Activities(
            participant, on_refused=lambda: stopped.append(LEAVE_CONSENT_REFUSED)
        )  # type: ignore[arg-type]
        with self.assertRaises(ActivityRefused):
            await activities.set(["transcribing", "assisting"])
        self.assertEqual(stopped, ["consent_refused"])
        self.assertEqual(activities.current, [])
        self.assertFalse(await activities.declare(["recording"]))

    async def test_allow_forbidden_continues_without_the_badge(self) -> None:
        participant = FakeParticipant()
        participant.forbid_restricted = True
        activities = Activities(participant, allow_forbidden=True)  # type: ignore[arg-type]
        self.assertEqual(await activities.set(["transcribing", "assisting"]), ["assisting"])
        self.assertEqual(activities.refused, {"transcribing"})

    async def test_rate_limited_set_is_sent_again_after_the_interval(self) -> None:
        participant = FakeParticipant()
        activities = Activities(participant)  # type: ignore[arg-type]
        participant.rate_limit_next = 2
        with mock.patch("beam_network_sdk.media.bot.consent.SET_ACTIVITIES_MIN_INTERVAL_MS", 20):
            await activities.start("assisting")
            self.assertEqual(participant.activities, [])  # refused, the node kept the old set
            await activities.start("transcribing")  # a later change joins the pending set
            await asyncio.sleep(0.08)
        self.assertEqual(participant.activities[-1], ["assisting", "transcribing"])

    async def test_concurrent_starts_keep_every_activity(self) -> None:
        participant = FakeParticipant()
        activities = Activities(participant)  # type: ignore[arg-type]
        await asyncio.gather(
            activities.start("assisting"),
            activities.start("transcribing"),
            activities.start("translating"),
        )
        self.assertEqual(sorted(activities.current), ["assisting", "transcribing", "translating"])
        self.assertEqual(
            sorted(participant.activities[-1]), ["assisting", "transcribing", "translating"]
        )

    async def test_set_again_after_reconnect(self) -> None:
        participant = FakeParticipant()
        activities = Activities(participant)  # type: ignore[arg-type]
        await activities.start("translating")
        for result in participant.emit("connected", {}):
            await result
        self.assertEqual(participant.activities[-1], ["translating"])

    async def test_participant_validates_activities(self) -> None:
        participant = Participant(
            ParticipantConfig(directory_url="https://d.example", token="bmt1.x")
        )
        try:
            with self.assertRaises(ParticipantError) as invalid:
                await participant.set_activities(["recording", "dancing"])
            self.assertEqual(invalid.exception.code, "invalid_command")
            with self.assertRaises(ParticipantError) as offline:
                await participant.set_activities(["recording"])
            self.assertEqual(str(offline.exception), "not connected")
        finally:
            await participant._http.aclose()


if __name__ == "__main__":
    unittest.main()
