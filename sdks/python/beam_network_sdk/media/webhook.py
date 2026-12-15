"""Media webhook verification (docs/media-delivery.md 9.6): Standard Webhooks, symmetric v1."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from beam_network_sdk.media._encoding import b64std, decode_b64std
from beam_network_sdk.media._shapes import WEBHOOK_DATA

WEBHOOK_SECRET_PREFIX = "whsec_"
WEBHOOK_TOLERANCE_SECONDS = 300
WEBHOOK_EVENT_TYPES = (
    "session.started",
    "session.ended",
    "participant.joined",
    "participant.left",
    "participant.updated",
    "track.published",
    "track.unpublished",
    "ingest.connected",
    "ingest.disconnected",
    "recording.started",
    "recording.ready",
    "recording.failed",
    "recording.deleted",
)
_TIMESTAMP = re.compile(r"^(0|[1-9][0-9]{0,15})\Z")


class WebhookError(Exception):
    """A refused delivery: ``secret``, ``timestamp``, ``signature``, ``headers`` or ``body``."""

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(f"webhook {code}: {detail}" if detail else f"webhook {code}")
        self.code = code


def _webhook_key(secret: str) -> bytes:
    if not secret.startswith(WEBHOOK_SECRET_PREFIX):
        raise WebhookError("secret")
    key = decode_b64std(secret[len(WEBHOOK_SECRET_PREFIX) :])
    if key is None or not 24 <= len(key) <= 64:
        raise WebhookError("secret")
    return key


def sign_webhook(secret: str, message_id: str, timestamp: int, body: bytes) -> str:
    """The webhook-signature value of one secret: ``v1,<base64 HMAC-SHA256(id.timestamp.body)>``."""
    mac = hmac.new(
        _webhook_key(secret), f"{message_id}.{timestamp}.".encode() + body, hashlib.sha256
    ).digest()
    return "v1," + b64std(mac)


def verify_webhook(
    secret: str,
    message_id: str,
    timestamp_header: str,
    signature_header: str,
    body: bytes,
    now: int | None = None,
) -> None:
    """Check the three Standard Webhooks headers against one secret at ``now`` (unix seconds)."""
    if now is None:
        now = int(time.time())
    if not _TIMESTAMP.match(timestamp_header):
        raise WebhookError("timestamp")
    timestamp = int(timestamp_header)
    if timestamp < now - WEBHOOK_TOLERANCE_SECONDS or timestamp > now + WEBHOOK_TOLERANCE_SECONDS:
        raise WebhookError("timestamp")
    expected = sign_webhook(secret, message_id, timestamp, body).encode()
    for candidate in signature_header.split():
        if hmac.compare_digest(candidate.encode(), expected):
            return
    raise WebhookError("signature")


@dataclass(frozen=True)
class MediaWebhookEvent:
    """A verified delivery; deduplicate by ``id`` (delivery is at least once)."""

    id: str
    type: str
    created_at: str
    project_id: str
    data: dict[str, Any]


def _header(headers: Mapping[str, str], name: str) -> str | None:
    for key, value in headers.items():
        if key.lower() == name:
            return value
    return None


def verify_media_webhook(
    secrets: str | Sequence[str], headers: Mapping[str, str], body: bytes, now: int | None = None
) -> MediaWebhookEvent:
    """Verify one delivery against the endpoint secret(s) and decode its body (spec 9.6)."""
    message_id = _header(headers, "webhook-id")
    timestamp = _header(headers, "webhook-timestamp")
    signature = _header(headers, "webhook-signature")
    if not message_id or not timestamp or not signature:
        raise WebhookError("headers")
    candidates = [secrets] if isinstance(secrets, str) else list(secrets)
    if not candidates:
        raise WebhookError("secret")
    failure: WebhookError | None = None
    for secret in candidates:
        try:
            verify_webhook(secret, message_id, timestamp, signature, body, now)
            failure = None
            break
        except WebhookError as error:
            if error.code == "timestamp":
                raise
            failure = error
    if failure is not None:
        raise failure
    try:
        value = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise WebhookError("body", "not UTF-8 JSON") from None
    if not isinstance(value, dict) or set(value) != {
        "id",
        "type",
        "created_at",
        "project_id",
        "data",
    }:
        raise WebhookError("body", "not a webhook body")
    if (
        value["id"] != message_id
        or value["type"] not in WEBHOOK_EVENT_TYPES
        or not isinstance(value["data"], dict)
    ):
        raise WebhookError("body", "id, type or data")
    if not isinstance(value["created_at"], str) or not isinstance(value["project_id"], str):
        raise WebhookError("body", "created_at or project_id")
    if not WEBHOOK_DATA[value["type"]](value["data"]):
        raise WebhookError("body", f"data of {value['type']} does not match spec 9.6")
    return MediaWebhookEvent(
        id=value["id"],
        type=value["type"],
        created_at=str(value["created_at"]),
        project_id=str(value["project_id"]),
        data=value["data"],
    )
