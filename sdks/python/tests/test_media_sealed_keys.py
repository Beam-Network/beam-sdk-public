"""Sealed key documents (beam-media-sealed-keys/v1): vectors shared with the Go kit
(sdks/go/media/testdata/sealed-keys-v1.json), the provider and the bot kit's settings."""

from __future__ import annotations

import asyncio
import base64
import json
import pathlib
import unittest

import httpx

from beam_network_sdk.media import KeyDocumentError
from beam_network_sdk.media.sealed import (
    SEALED_KEYS_SCHEMA,
    SealedKeyProvider,
    open_sealed_keys,
    parse_seal_key,
    seal_keys,
    seal_public_key,
)

VECTORS = json.loads(
    (pathlib.Path(__file__).parent / "vectors" / "sealed-keys-v1.json").read_text()
)
GO_VECTORS = pathlib.Path(__file__).parents[2] / "go" / "media" / "testdata" / "sealed-keys-v1.json"
SESSION = "msn_test0000000000000000000000"


async def _token() -> str:
    return "tok"


class VectorsTest(unittest.TestCase):
    def test_same_vectors_as_go(self) -> None:
        if GO_VECTORS.exists():
            self.assertEqual(json.loads(GO_VECTORS.read_text()), VECTORS)

    def test_cases(self) -> None:
        key = parse_seal_key(VECTORS["seal_key"])
        public = seal_public_key(key)
        self.assertEqual(public, base64.urlsafe_b64decode(VECTORS["public_key"] + "="))
        for case in VECTORS["cases"]:
            sealed = seal_keys(
                public,
                VECTORS["session_id"],
                case["epochs"]["current_epoch"],
                case["epochs"]["keys"],
                sealed_at_ms=case["epochs"]["sealed_at_ms"],
                ephemeral=bytes.fromhex(case["ephemeral"]),
            )
            self.assertEqual(sealed, case["document"]["sealed"], case["name"])
            opened = open_sealed_keys(
                case["document"], key, VECTORS["session_id"], now=case["now_ms"] / 1000
            )
            self.assertEqual(dict(opened), case["keys"], case["name"])

    def test_refused(self) -> None:
        self.assertTrue(VECTORS["refused"])
        for case in VECTORS["refused"]:
            with self.assertRaises(KeyDocumentError, msg=case["name"]):
                open_sealed_keys(
                    case["document"],
                    parse_seal_key(case["seal_key"]),
                    case["session_id"],
                    now=case["now_ms"] / 1000,
                )

    def test_seal_key_format(self) -> None:
        for bad in [
            "",
            "AAAA",
            "*" * 43,
            VECTORS["seal_key"] + "=",
            VECTORS["seal_key"][:-1] + "B",
        ]:
            with self.assertRaises(ValueError, msg=bad):
                parse_seal_key(bad)

    def test_fresh_ephemeral_each_time(self) -> None:
        public = seal_public_key(bytes([3] * 32))
        keys = [{"epoch": 2, "base_key": "00112233445566778899aabbccddeeff"}]
        self.assertNotEqual(
            seal_keys(public, "msn_a", 2, keys), seal_keys(public, "msn_a", 2, keys)
        )


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_waits_then_opens(self) -> None:
        key = bytes([7] + [0] * 31)
        sealed = seal_keys(
            seal_public_key(key),
            SESSION,
            4,
            [
                {"epoch": 4, "base_key": "00112233445566778899aabbccddeeff"},
                {"epoch": 3, "base_key": "ffeeddccbbaa99887766554433221100"},
            ],
        )
        calls = 0

        def handle(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            body = json.loads(request.content)
            if request.headers["authorization"] != "Bearer tok" or body != {
                "session_id": SESSION,
                "known_epoch": None,
                "sealed": True,
            }:
                return httpx.Response(401)
            calls += 1
            if calls == 1:
                return httpx.Response(409, json={"error": {"code": "keys_pending"}})
            if calls == 2:
                return httpx.Response(429, json={"error": {"code": "rate_limited"}})
            return httpx.Response(
                200,
                json={
                    "schema_version": SEALED_KEYS_SCHEMA,
                    "session_id": SESSION,
                    "sender_index": 0,
                    "sender_slot": 9,
                    "refresh_after_ms": 2000,
                    "sealed": sealed,
                },
            )

        transport = httpx.MockTransport(handle)
        provider = SealedKeyProvider("https://app.example/keys", _token, key, transport=transport)
        document = await provider.fetch_keys(SESSION, None)
        self.assertEqual(calls, 3)
        self.assertEqual((document["current_epoch"], document["sender_slot"]), (4, 9))
        # Not bytes(32): X25519 clears the low bits, so that would be the same key.
        other_key = bytes([0] * 5 + [1] + [0] * 26)
        other = SealedKeyProvider(
            "https://app.example/keys", _token, other_key, transport=transport
        )
        with self.assertRaises(KeyDocumentError):
            await other.fetch_keys(SESSION, None)

    async def test_gives_up_and_other_refusals(self) -> None:
        pending = httpx.MockTransport(
            lambda _: httpx.Response(409, json={"error": {"code": "keys_pending"}})
        )
        provider = SealedKeyProvider(
            "https://app.example/keys", _token, bytes(32), wait=1.2, transport=pending
        )
        with self.assertRaisesRegex(KeyDocumentError, "nobody sealed"):
            await asyncio.wait_for(provider.fetch_keys(SESSION, None), 10)
        refusing = httpx.MockTransport(
            lambda _: httpx.Response(409, json={"error": {"code": "keys_in_browsers"}})
        )
        provider = SealedKeyProvider(
            "https://app.example/keys", _token, bytes(32), transport=refusing
        )
        with self.assertRaisesRegex(KeyDocumentError, "409"):
            await provider.fetch_keys(SESSION, None)
        with self.assertRaises(ValueError):
            SealedKeyProvider("https://app.example/keys", _token, bytes(31))


if __name__ == "__main__":
    unittest.main()
