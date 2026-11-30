from __future__ import annotations

import base64
import contextlib
import io
import json
import time
import unittest
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import msgpack

from beam_network_sdk import (
    ApiKeyInvalidError,
    BeamAPIError,
    BillingAccountNotLinkedError,
    InsufficientCreditsError,
    PermissionRequiredError,
)
from beam_network_sdk._nats_control import TransferClientControl
from beam_network_sdk.cli import main, refusal_text


def _auth_token() -> str:
    claims = {
        "token_type": "beam-sdk-auth",
        "client_id": "00000000-0000-4000-8000-000000000001",
        "exp": int(time.time()) + 3600,
    }
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


class FakeNatsConnection:
    def __init__(self, responses: list[dict[str, Any]]) -> None:
        self.responses = responses
        self.requests = 0

    async def request(self, subject: str, data: bytes, *, timeout: float) -> SimpleNamespace:
        if subject.endswith(".resolve"):
            return SimpleNamespace(data=json.dumps({"ok": True, "token": _auth_token()}).encode())
        self.requests += 1
        reply = self.responses[min(self.requests, len(self.responses)) - 1]
        return SimpleNamespace(data=msgpack.packb(reply, use_bin_type=True))


def _patched_connection(fake: FakeNatsConnection) -> Any:
    async def connection(_control: TransferClientControl) -> FakeNatsConnection:
        return fake

    return patch.object(TransferClientControl, "_connection", connection)


class LifecycleRefusalTests(unittest.IsolatedAsyncioTestCase):
    async def _refusal(self, status: int, error: dict[str, Any]) -> BeamAPIError:
        control = TransferClientControl(api_key="b1m_fake", nats_url="nats://localhost:4222")
        fake = FakeNatsConnection([{"ok": False, "status": status, "error": error}])
        with _patched_connection(fake), self.assertRaises(BeamAPIError) as raised:
            await control.request("transfer.create", {"transfer_id": "transfer-1"})
        self.assertEqual(fake.requests, 1)
        return raised.exception

    async def test_insufficient_credits_carries_the_amounts_and_reason(self) -> None:
        error = await self._refusal(
            402,
            {
                "code": "insufficient_credits",
                "message": "transfer needs an estimated 3.5 credits; the organization has 1.25",
                "detail": {
                    "credits_required": 3.5,
                    "credits_available": 1.25,
                    "reason": "pool_exhausted",
                },
            },
        )
        self.assertIsInstance(error, InsufficientCreditsError)
        assert isinstance(error, InsufficientCreditsError)
        self.assertEqual(error.status_code, 402)
        self.assertEqual(error.code, "insufficient_credits")
        self.assertEqual(
            error.detail, "transfer needs an estimated 3.5 credits; the organization has 1.25"
        )
        self.assertEqual(error.credits_required, 3.5)
        self.assertEqual(error.credits_available, 1.25)
        self.assertEqual(error.reason, "pool_exhausted")

    async def test_insufficient_credits_keeps_unknown_amounts_empty(self) -> None:
        error = await self._refusal(
            402,
            {
                "code": "insufficient_credits",
                "message": "organization credit balance is exhausted",
                "detail": {"credits_required": None, "credits_available": None},
            },
        )
        assert isinstance(error, InsufficientCreditsError)
        self.assertIsNone(error.credits_required)
        self.assertIsNone(error.credits_available)
        self.assertIsNone(error.reason)

    async def test_billing_key_and_permission_refusals_are_typed(self) -> None:
        unlinked = await self._refusal(
            402,
            {
                "code": "billing_account_not_linked",
                "message": "this API key is not linked to a billing account",
            },
        )
        self.assertIsInstance(unlinked, BillingAccountNotLinkedError)
        self.assertEqual(unlinked.status_code, 402)
        for status in (401, 403):
            invalid = await self._refusal(
                status, {"code": "api_key_invalid", "message": "API key is expired"}
            )
            self.assertIsInstance(invalid, ApiKeyInvalidError)
            self.assertEqual(invalid.status_code, status)
            self.assertEqual(invalid.detail, "API key is expired")
        permission = await self._refusal(
            403,
            {
                "code": "permission_required",
                "message": "API key lacks transfers:create",
                "detail": {"permission": "transfers:create"},
            },
        )
        assert isinstance(permission, PermissionRequiredError)
        self.assertEqual(permission.permission, "transfers:create")
        other = await self._refusal(409, {"code": "route_generation_mismatch", "message": "stale"})
        self.assertIs(type(other), BeamAPIError)
        self.assertEqual(other.detail, "stale")

    async def test_credits_low_warnings_are_logged_once_per_distinct_message(self) -> None:
        def ok(remaining: float) -> dict[str, Any]:
            return {
                "ok": True,
                "status": 200,
                "payload": {"success": True},
                "warnings": [
                    {
                        "code": "credits_low",
                        "message": f"Credit balance is low: {remaining:g} credits remaining.",
                        "detail": {"remaining": remaining, "low_threshold": 5},
                    }
                ],
            }

        control = TransferClientControl(api_key="b1m_fake", nats_url="nats://localhost:4222")
        fake = FakeNatsConnection([ok(4.5), ok(4.5), ok(3)])
        with (
            _patched_connection(fake),
            self.assertLogs("beam_network_sdk.warnings", level="WARNING") as logs,
        ):
            for _ in range(3):
                self.assertEqual(
                    await control.request("transfer.status", {"transfer_id": "transfer-1"}),
                    {"success": True},
                )
        self.assertEqual(
            [record.getMessage() for record in logs.records],
            [
                "credits_low: Credit balance is low: 4.5 credits remaining.",
                "credits_low: Credit balance is low: 3 credits remaining.",
            ],
        )


class CliRefusalTests(unittest.TestCase):
    def test_refusal_text_names_the_code_and_amounts(self) -> None:
        self.assertEqual(
            refusal_text(
                InsufficientCreditsError(
                    402, "needs more", credits_required=3.5, credits_available=1.25
                )
            ),
            "insufficient_credits: needs 3.5 credits, 1.25 available",
        )
        self.assertEqual(
            refusal_text(
                InsufficientCreditsError(
                    402,
                    "key limit reached",
                    credits_required=2.0,
                    credits_available=0.0,
                    reason="key_cap_exhausted",
                )
            ),
            "insufficient_credits: needs 2 credits, 0 available (key_cap_exhausted)",
        )
        self.assertEqual(
            refusal_text(InsufficientCreditsError(402, "exhausted", credits_available=-0.5)),
            "insufficient_credits: -0.5 credits available",
        )
        self.assertEqual(
            refusal_text(InsufficientCreditsError(402, "organization credit balance is exhausted")),
            "insufficient_credits: organization credit balance is exhausted",
        )
        self.assertEqual(
            refusal_text(BillingAccountNotLinkedError(402, "not linked")),
            "billing_account_not_linked: not linked",
        )
        self.assertEqual(
            refusal_text(ApiKeyInvalidError(401, "API key is expired")),
            "api_key_invalid: API key is expired",
        )
        self.assertEqual(
            refusal_text(PermissionRequiredError(403, "denied", permission="transfers:create")),
            "permission_required: the API key lacks transfers:create",
        )
        self.assertIsNone(refusal_text(BeamAPIError(409, "conflict")))

    def test_create_command_exits_non_zero_with_the_amounts(self) -> None:
        fake = FakeNatsConnection(
            [
                {
                    "ok": False,
                    "status": 402,
                    "error": {
                        "code": "insufficient_credits",
                        "message": "transfer needs an estimated 3.5 credits; the organization has 1.25",
                        "detail": {"credits_required": 3.5, "credits_available": 1.25},
                    },
                }
            ]
        )
        argv = [
            "beam-send",
            "create",
            "--api-key",
            "b1m_cli_credit_test",
            "--server",
            "nats://127.0.0.1:4222",
            "--source",
            '{"type": "http", "url": "https://source.example/file.bin"}',
            "--destination",
            '{"type": "http", "url": "https://dest.example/file.bin"}',
            "--total-size",
            "1024",
        ]
        stderr = io.StringIO()
        with (
            _patched_connection(fake),
            patch("sys.argv", argv),
            contextlib.redirect_stderr(stderr),
            self.assertRaises(SystemExit) as exited,
        ):
            main()
        self.assertEqual(exited.exception.code, 1)
        self.assertIn(
            "Error: insufficient_credits: needs 3.5 credits, 1.25 available", stderr.getvalue()
        )


if __name__ == "__main__":
    unittest.main()
