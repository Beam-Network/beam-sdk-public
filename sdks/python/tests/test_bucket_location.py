from __future__ import annotations

import re
import threading
import time
import unittest
from typing import Any
from unittest.mock import patch

import httpx
from test_functional_client import FakeTransferControl

from beam_network_sdk import _client as client_module
from beam_network_sdk.models import (
    BoxProviderSource,
    HippiusProviderSource,
    HuggingFaceProviderSource,
    PreparedHttpSource,
    R2ProviderDestination,
    R2ProviderSource,
    S3CompatibleProviderDestination,
    S3CompatibleProviderSource,
    S3ProviderSource,
)
from beam_network_sdk.provider_signing import BucketLocations

R2_ENDPOINT = "https://example-account.r2.cloudflarestorage.com"


def location_body(value: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"{value}</LocationConstraint>"
    )


class FakeLocationHttp:
    def __init__(self, respond: Any = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.lock = threading.Lock()
        self.respond = respond or (lambda _url: httpx.Response(200, text=location_body("ENAM")))

    def __call__(self, url: str, *, headers: dict[str, str], timeout: float) -> httpx.Response:
        with self.lock:
            self.calls.append(
                {
                    "url": httpx.URL(url),
                    "headers": headers,
                    "timeout": timeout,
                    "at": time.monotonic(),
                }
            )
        return self.respond(httpx.URL(url))


def r2_source(bucket: str = "media", **overrides: Any) -> R2ProviderSource:
    values: dict[str, Any] = {
        "bucket": bucket,
        "key": "input.bin",
        "access_key_id": "ak",
        "secret_access_key": "sk",
        "endpoint_url": R2_ENDPOINT,
        **overrides,
    }
    return R2ProviderSource(**values)


def compatible_destination(provider: str, endpoint: str, bucket: str = "archive"):
    return S3CompatibleProviderDestination(
        provider=provider,
        bucket=bucket,
        key="out/",
        access_key_id="ak",
        secret_access_key="sk",
        endpoint_url=endpoint,
    )


class BucketLocationLookupTests(unittest.TestCase):
    def lookup(self, http: FakeLocationHttp, *configs: Any) -> list[str | None]:
        locations = BucketLocations()
        with patch("httpx.get", http):
            results = []
            for config in configs:
                lookup = locations.lookup(config)
                results.append(None if lookup is None else lookup.result(timeout=10))
            return results

    def test_an_r2_bucket_is_asked_with_a_signed_get_bucket_location(self) -> None:
        http = FakeLocationHttp()
        self.assertEqual(self.lookup(http, r2_source()), ["ENAM"])
        self.assertEqual(len(http.calls), 1)
        call = http.calls[0]
        self.assertEqual(call["url"].host, "example-account.r2.cloudflarestorage.com")
        self.assertEqual(call["url"].path, "/media")
        self.assertEqual(call["url"].query, b"location")
        self.assertEqual(call["timeout"], 3.0)
        self.assertRegex(
            call["headers"]["Authorization"],
            r"^AWS4-HMAC-SHA256 Credential=ak/\d{8}/auto/s3/aws4_request, "
            r"SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=[0-9a-f]{64}$",
        )
        self.assertTrue(re.fullmatch(r"\d{8}T\d{6}Z", call["headers"]["X-Amz-Date"]))

    def test_r2_jurisdiction_and_account_endpoints_are_asked(self) -> None:
        http = FakeLocationHttp(lambda _url: httpx.Response(200, text=location_body(" WEUR ")))
        results = self.lookup(
            http,
            r2_source(endpoint_url="https://example-account.eu.r2.cloudflarestorage.com"),
            R2ProviderDestination(
                bucket="media",
                key="out/",
                access_key_id="ak",
                secret_access_key="sk",
                account_id="other-account",
            ),
        )
        self.assertEqual(results, ["WEUR", "WEUR"])
        self.assertEqual(
            [call["url"].host for call in http.calls],
            [
                "example-account.eu.r2.cloudflarestorage.com",
                "other-account.r2.cloudflarestorage.com",
            ],
        )

    def test_google_cloud_storage_endpoints_are_asked(self) -> None:
        http = FakeLocationHttp(lambda _url: httpx.Response(200, text=location_body("US-EAST1")))
        configs = [
            S3CompatibleProviderSource(
                provider="gcs-hmac",
                bucket="media",
                key="input.bin",
                access_key_id="ak",
                secret_access_key="sk",
                endpoint_url=endpoint,
            )
            for endpoint in (
                "https://storage.googleapis.com",
                "https://media.storage.googleapis.com",
            )
        ]
        self.assertEqual(self.lookup(http, *configs), ["US-EAST1", "US-EAST1"])
        self.assertEqual(
            [call["url"].host for call in http.calls],
            ["storage.googleapis.com", "media.storage.googleapis.com"],
        )
        self.assertIn("/us-east-1/s3/aws4_request", http.calls[0]["headers"]["Authorization"])

    def test_the_endpoint_host_decides_not_the_provider_id(self) -> None:
        http = FakeLocationHttp()
        asked = [
            compatible_destination(provider, R2_ENDPOINT, bucket=f"media-{provider}")
            for provider in ("minio", "custom-s3", "s3-compatible")
        ]
        unasked = [
            r2_source(endpoint_url="https://r2.example.test"),
            r2_source(endpoint_url=f"{R2_ENDPOINT}.example.test"),
            S3ProviderSource(
                bucket="media", key="input.bin", access_key_id="ak", secret_access_key="sk"
            ),
            S3ProviderSource(
                bucket="media",
                key="input.bin",
                access_key_id="ak",
                secret_access_key="sk",
                endpoint_url="https://s3.us-west-2.amazonaws.com",
            ),
            compatible_destination("minio", "http://127.0.0.1:9000"),
            HippiusProviderSource(bucket="media", key="input.bin", api_token="token"),
            HuggingFaceProviderSource(repo_id="org/model", path="weights.bin", token="token"),
            BoxProviderSource(file_id="123", token="token"),
        ]
        self.assertEqual(self.lookup(http, *asked, *unasked), ["ENAM"] * 3 + [None] * len(unasked))
        self.assertEqual(len(http.calls), 3)

    def test_a_declared_storage_location_is_never_looked_up(self) -> None:
        http = FakeLocationHttp()
        self.assertEqual(self.lookup(http, r2_source(storage_location="weur")), [None])
        self.assertEqual(http.calls, [])

    def test_each_endpoint_and_bucket_is_asked_once_per_client(self) -> None:
        failing = {"/missing"}
        http = FakeLocationHttp(
            lambda url: (
                httpx.Response(500, text="<Error/>")
                if url.path in failing
                else httpx.Response(200, text=location_body("ENAM"))
            )
        )
        locations = BucketLocations()
        with patch("httpx.get", http):
            first = locations.lookup(r2_source())
            second = locations.lookup(
                R2ProviderDestination(
                    bucket="media",
                    key="out/",
                    access_key_id="ak",
                    secret_access_key="sk",
                    endpoint_url=R2_ENDPOINT,
                )
            )
            self.assertIs(first, second)
            assert first is not None
            self.assertEqual(first.result(timeout=10), "ENAM")
            missing = locations.lookup(r2_source("missing"))
            assert missing is not None
            self.assertIsNone(missing.result(timeout=10))
            failing.clear()
            again = locations.lookup(r2_source("missing"))
            assert again is not None
            self.assertIsNone(again.result(timeout=10))
            self.assertEqual(len(http.calls), 2)
            fresh = BucketLocations().lookup(r2_source("missing"))
            assert fresh is not None
            self.assertEqual(fresh.result(timeout=10), "ENAM")

    def test_errors_refusals_and_malformed_answers_leave_the_location_out(self) -> None:
        def refuse(_url: httpx.URL) -> httpx.Response:
            raise httpx.ConnectError("connection refused")

        answers = [
            lambda _url: httpx.Response(403, text=location_body("ENAM")),
            lambda _url: httpx.Response(301, text=location_body("ENAM")),
            lambda _url: httpx.Response(200, text="<LocationConstraint/>"),
            lambda _url: httpx.Response(200, text=location_body("")),
            lambda _url: httpx.Response(200, text=location_body("not a location")),
            lambda _url: httpx.Response(200, text="<html>gateway</html>"),
            refuse,
        ]
        for index, answer in enumerate(answers):
            with self.subTest(answer=index):
                self.assertEqual(self.lookup(FakeLocationHttp(answer), r2_source()), [None])

    def test_a_lookup_that_does_not_answer_within_3_seconds_leaves_the_location_out(self) -> None:
        release = threading.Event()

        def hang(_url: httpx.URL) -> httpx.Response:
            release.wait(10)
            return httpx.Response(200, text=location_body("ENAM"))

        locations = BucketLocations()
        with patch("httpx.get", FakeLocationHttp(hang)):
            started = time.monotonic()
            lookup = locations.lookup(r2_source())
            assert lookup is not None
            self.assertIsNone(lookup.result(timeout=10))
            elapsed = time.monotonic() - started
            release.set()
        self.assertGreaterEqual(elapsed, 2.9)
        self.assertLess(elapsed, 4.0)
        time.sleep(0.05)
        self.assertIsNone(lookup.result())


class ProviderTransferBucketLocationTests(unittest.IsolatedAsyncioTestCase):
    def sdk(self) -> tuple[client_module.BeamSDK, FakeTransferControl]:
        sdk = client_module.BeamSDK(api_key="b1m_py", nats_url="nats://127.0.0.1:4222")
        control = FakeTransferControl()
        sdk._control = control  # type: ignore[assignment]
        sdk.transfers._control = control  # type: ignore[assignment]
        return sdk, control

    async def asyncTearDown(self) -> None:
        for sdk in getattr(self, "sdks", []):
            await sdk.transfers.close()

    def delayed_heads(self, events: list[tuple[str, float]]) -> Any:
        def prepare_source(source: Any, *, index: int, **_kwargs: Any) -> PreparedHttpSource:
            events.append(("head-start", time.monotonic()))
            time.sleep(0.5)
            events.append(("head-end", time.monotonic()))
            return PreparedHttpSource(
                source_id=f"src_{index}",
                url="https://source.example/file.bin",
                size=4096,
                metadata={"bucket": source.bucket},
            )

        return patch.object(client_module, "prepare_provider_source", prepare_source)

    async def test_provider_transfers_add_bucket_location_while_discovering_sources(self) -> None:
        events: list[tuple[str, float]] = []

        def respond(url: httpx.URL) -> httpx.Response:
            time.sleep(0.5)
            value = "NAM4" if url.host == "storage.googleapis.com" else "ENAM"
            return httpx.Response(200, text=location_body(value))

        http = FakeLocationHttp(respond)
        sdk, control = self.sdk()
        self.sdks = [sdk]
        control.fail_once_at = "transfer.prepare"
        destinations = [
            compatible_destination("minio", R2_ENDPOINT),
            compatible_destination("custom-s3", "https://storage.googleapis.com"),
            R2ProviderDestination(
                bucket="declared",
                key="out/",
                access_key_id="ak",
                secret_access_key="sk",
                endpoint_url=R2_ENDPOINT,
                storage_location="weur",
            ),
        ]
        with self.delayed_heads(events), patch("httpx.get", http):
            started = time.monotonic()
            with self.assertRaises(ConnectionError):
                await sdk.transfers.create_transfer(
                    sources=[r2_source()], destinations=destinations
                )
            elapsed = time.monotonic() - started
            head_end = next(at for name, at in events if name == "head-end")
            self.assertLess(elapsed, 0.9)
            self.assertEqual(len(http.calls), 3)
            self.assertTrue(all(call["at"] < head_end for call in http.calls))
            payload = next(
                call["payload"]
                for call in control.calls
                if call["message_type"] == "transfer.prepare"
            )
            self.assertEqual(payload["sources"][0]["metadata"]["bucket_location"], "ENAM")
            self.assertEqual(
                [item["metadata"].get("bucket_location") for item in payload["destinations"]],
                ["ENAM", "NAM4", None],
            )
            self.assertEqual(payload["destinations"][2]["metadata"]["storage_location"], "weur")

            control.fail_once_at = "transfer.prepare"
            with self.assertRaises(ConnectionError):
                await sdk.transfers.create_transfer(
                    sources=[r2_source()], destinations=destinations
                )
            self.assertEqual(len(http.calls), 3)
            prepares = [
                call["payload"]
                for call in control.calls
                if call["message_type"] == "transfer.prepare"
            ]
            self.assertEqual(prepares[1]["sources"][0]["metadata"]["bucket_location"], "ENAM")

    async def test_planned_provider_transfers_carry_bucket_location(self) -> None:
        events: list[tuple[str, float]] = []
        http = FakeLocationHttp()
        sdk, control = self.sdk()
        self.sdks = [sdk]
        control.fail_once_at = "transfer.plan"
        with (
            self.delayed_heads(events),
            patch("httpx.get", http),
            self.assertRaises(ConnectionError),
        ):
            await sdk.transfers.plan_provider_transfer(
                sources=[r2_source()],
                destinations=[compatible_destination("minio", "http://127.0.0.1:9000")],
            )
        payload = next(
            call["payload"] for call in control.calls if call["message_type"] == "transfer.plan"
        )
        self.assertEqual(payload["sources"][0]["metadata"]["bucket_location"], "ENAM")
        self.assertNotIn("bucket_location", payload["destinations"][0]["metadata"])
        self.assertEqual(len(http.calls), 1)


if __name__ == "__main__":
    unittest.main()
