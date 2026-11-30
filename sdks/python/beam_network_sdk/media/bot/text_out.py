"""text_out: what a bot writes.

- ``Transcript``: entries per speaker with stream timestamps (ms since the bot's audio clock
  started); JSON lines, plain text, per-speaker views.
- ``Captions``: live caption events (partial and final) to local handlers and, optionally, to
  the customer's endpoint.
- ``summarize``: a summary of a transcript with a chat model.
- ``Delivery``: events to the customer's backend (``BEAM_BOT_DELIVERY_URL``): a POST signed
  like Media API webhooks (Standard Webhooks: ``webhook-id``, ``webhook-timestamp``,
  ``webhook-signature: v1,<base64 HMAC-SHA256>`` with the ``whsec_`` secret
  ``BEAM_BOT_DELIVERY_SECRET``), retried on network errors, 408, 429 and 5xx.

Event types and bodies are shared with the Go kit (``docs/media-bots.md``): ``bot.caption``,
``bot.transcript``, ``bot.summary``, ``bot.recording``; body ``{"id", "type", "created_at",
"session_id", "bot", "data"}``. They are not Media API webhooks: the bot's secret signs them.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import os
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx

from beam_network_sdk.media._encoding import b64url
from beam_network_sdk.media.webhook import sign_webhook

logger = logging.getLogger("beam_network_sdk.media.bot.text_out")

__all__ = [
    "EVENT_CAPTION",
    "EVENT_RECORDING",
    "EVENT_SUMMARY",
    "EVENT_TRANSCRIPT",
    "CaptionEvent",
    "Captions",
    "Delivery",
    "DeliveryError",
    "Transcript",
    "TranscriptEntry",
    "delivery_from_settings",
    "summarize",
]

EVENT_CAPTION = "bot.caption"
EVENT_TRANSCRIPT = "bot.transcript"
EVENT_SUMMARY = "bot.summary"
EVENT_RECORDING = "bot.recording"


@dataclass
class TranscriptEntry:
    """One utterance: ``{participant_id, identity, name, start_ms, end_ms, text, language?,
    translation?}`` as in the Go kit; ``kind`` (``speech`` by default, ``answer`` for the bot's
    own words) is written only when it is not ``speech``."""

    identity: str
    text: str
    start_ms: int
    end_ms: int
    name: str | None = None
    participant_id: str = ""
    language: str | None = None
    translation: str | None = None
    kind: str = "speech"

    def to_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {
            "participant_id": self.participant_id,
            "identity": self.identity,
            "name": self.name,
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "text": self.text,
        }
        if self.language:
            value["language"] = self.language
        if self.translation:
            value["translation"] = self.translation
        if self.kind != "speech":
            value["kind"] = self.kind
        return value


class Transcript:
    """The words of a session in order of start time."""

    def __init__(self) -> None:
        self._entries: list[TranscriptEntry] = []

    def add(
        self,
        identity: str,
        text: str,
        start_ms: int,
        end_ms: int,
        *,
        name: str | None = None,
        participant_id: str = "",
        language: str | None = None,
        translation: str | None = None,
        kind: str = "speech",
    ) -> TranscriptEntry:
        entry = TranscriptEntry(
            identity,
            text.strip(),
            start_ms,
            end_ms,
            name,
            participant_id,
            language,
            translation,
            kind,
        )
        index = len(self._entries)
        while index > 0 and self._entries[index - 1].start_ms > start_ms:
            index -= 1
        self._entries.insert(index, entry)
        return entry

    def add_utterance(self, utterance: Any, text: str, **extra: Any) -> TranscriptEntry:
        """An entry from a segmentation ``Utterance`` and its text."""
        member = utterance.participant or {}
        return self.add(
            utterance.identity,
            text,
            utterance.start_ms,
            utterance.end_ms,
            name=member.get("name"),
            participant_id=str(member.get("participant_id", "")),
            **extra,
        )

    @property
    def entries(self) -> list[TranscriptEntry]:
        return list(self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def by_speaker(self) -> dict[str, list[TranscriptEntry]]:
        out: dict[str, list[TranscriptEntry]] = {}
        for entry in self._entries:
            out.setdefault(entry.identity, []).append(entry)
        return out

    def text(self, kinds: Sequence[str] = ("speech", "answer")) -> str:
        """``[mm:ss] name: words`` lines, for people and models."""
        lines = []
        for entry in self._entries:
            if entry.kind in kinds:
                seconds = max(0, entry.start_ms) // 1000
                lines.append(
                    f"[{seconds // 60:02d}:{seconds % 60:02d}] {entry.name or entry.identity}: {entry.text}"
                )
        return "\n".join(lines)

    def to_jsonl(self) -> str:
        return "".join(
            json.dumps(entry.to_dict(), ensure_ascii=False, separators=(",", ":")) + "\n"
            for entry in self._entries
        )

    def to_list(self) -> list[dict[str, Any]]:
        return [entry.to_dict() for entry in self._entries]


@dataclass
class CaptionEvent:
    """``{participant_id, identity, name, start_ms, end_ms, text, final, language?}``."""

    identity: str
    text: str
    start_ms: int
    end_ms: int
    final: bool
    name: str | None = None
    participant_id: str = ""
    language: str | None = None

    def to_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {
            "participant_id": self.participant_id,
            "identity": self.identity,
            "name": self.name,
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "text": self.text,
            "final": self.final,
        }
        if self.language:
            value["language"] = self.language
        return value


CaptionHandler = Callable[[CaptionEvent], Any]


class Captions:
    """Live captions: partial captions replace each other until the final one of an utterance.
    Handlers get every event; ``delivery`` (optional) gets ``bot.caption`` events (finals only,
    unless ``send_partials``)."""

    def __init__(self, delivery: Delivery | None = None, *, send_partials: bool = False) -> None:
        self._handlers: list[CaptionHandler] = []
        self._tasks: set[asyncio.Task[Any]] = set()
        self.delivery, self.send_partials = delivery, send_partials

    def on_caption(self, handler: CaptionHandler) -> CaptionHandler:
        self._handlers.append(handler)
        return handler

    def emit(self, event: CaptionEvent) -> None:
        for handler in self._handlers:
            try:
                result = handler(event)
                if inspect.isawaitable(result):
                    task = asyncio.ensure_future(result)
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
            except Exception:  # noqa: BLE001
                logger.exception("caption handler failed")
        if self.delivery is not None and (event.final or self.send_partials):
            self.delivery.post(EVENT_CAPTION, event.to_dict())


async def summarize(
    chat: Any,
    transcript: Transcript,
    *,
    instructions: str = (
        "Summarise this conversation for the participants: the main points, decisions and "
        "action items with their owners. Be brief, use the language of the conversation."
    ),
    max_chars: int = 60_000,
) -> str:
    """A summary of ``transcript`` with a chat model (``ai.ChatModel``); the oldest lines are
    left out when the text is longer than ``max_chars``."""
    text = transcript.text()
    if not text.strip():
        return ""
    if len(text) > max_chars:
        text = text[-max_chars:].split("\n", 1)[-1]
    reply = await chat.complete(
        [{"role": "system", "content": instructions}, {"role": "user", "content": text}]
    )
    return str(reply.text)


class DeliveryError(Exception):
    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


def _event_id() -> str:
    return "evt_" + b64url(os.urandom(15))


class Delivery:
    """Signed events to ``url`` (Standard Webhooks HMAC with ``secret``, ``whsec_…``).

    ``send`` awaits the delivery (raises DeliveryError after the last retry); ``post`` queues it
    in the background, in order, at most ``max_queued`` waiting (the oldest is dropped).
    Retries: ``retry_delays`` seconds between attempts on network errors, 408, 429 and 5xx;
    other statuses fail at once."""

    def __init__(
        self,
        url: str,
        secret: str,
        *,
        bot: str = "bot",
        session_id: str = "",
        retry_delays: Sequence[float] = (2.0, 10.0, 60.0),
        timeout: float = 10.0,
        max_queued: int = 1000,
        client: httpx.AsyncClient | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        sign_webhook(secret, "check", 0, b"")  # refuses a malformed secret now, not at delivery
        self.url, self._secret = url, secret
        self.bot, self.session_id = bot, session_id
        self.retry_delays = tuple(retry_delays)
        self.max_queued = max_queued
        self._client = client or httpx.AsyncClient(timeout=timeout)
        self._clock = clock
        self._queue: asyncio.Queue[tuple[str, dict[str, Any], str]] | None = None
        self._worker: asyncio.Task[None] | None = None
        self.delivered = 0
        self.failed = 0
        self.dropped = 0

    def body(self, event_id: str, event_type: str, data: dict[str, Any]) -> bytes:
        created = datetime.fromtimestamp(self._clock(), tz=timezone.utc)
        value = {
            "id": event_id,
            "type": event_type,
            "created_at": created.isoformat().replace("+00:00", "Z"),
            "session_id": self.session_id,
            "bot": self.bot,
            "data": data,
        }
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()

    def headers(self, event_id: str, body: bytes) -> dict[str, str]:
        timestamp = int(self._clock())
        return {
            "content-type": "application/json",
            "webhook-id": event_id,
            "webhook-timestamp": str(timestamp),
            "webhook-signature": sign_webhook(self._secret, event_id, timestamp, body),
        }

    async def send(self, event_type: str, data: dict[str, Any], event_id: str | None = None) -> str:
        event_id = event_id or _event_id()
        body = self.body(event_id, event_type, data)
        attempts = len(self.retry_delays) + 1
        status: int | None = None
        for attempt in range(attempts):
            status = None
            try:
                # Signed at each attempt: the timestamp must stay within the receiver's window.
                response = await self._client.post(
                    self.url, content=body, headers=self.headers(event_id, body)
                )
                status = response.status_code
                if 200 <= status < 300:
                    self.delivered += 1
                    return event_id
                if status < 500 and status not in (408, 429):
                    break
            except httpx.HTTPError as error:
                logger.warning("delivery %s attempt %d failed: %s", event_id, attempt + 1, error)
            if attempt < attempts - 1:
                await asyncio.sleep(self.retry_delays[attempt])
        self.failed += 1
        raise DeliveryError(f"delivery {event_type} {event_id} failed", status)

    def post(self, event_type: str, data: dict[str, Any]) -> str:
        """Queue a delivery in the background; returns its id."""
        if self._queue is None:
            self._queue = asyncio.Queue()
            self._worker = asyncio.ensure_future(self._run())
        if self._queue.qsize() >= self.max_queued:
            self._queue.get_nowait()
            self._queue.task_done()
            self.dropped += 1
            logger.warning("delivery queue full: the oldest event was dropped")
        event_id = _event_id()
        self._queue.put_nowait((event_type, data, event_id))
        return event_id

    async def _run(self) -> None:
        assert self._queue is not None
        while True:
            event_type, data, event_id = await self._queue.get()
            try:
                await self.send(event_type, data, event_id)
            except DeliveryError as error:
                logger.warning("%s", error)
            finally:
                self._queue.task_done()

    async def flush(self, timeout: float = 30.0) -> None:
        """Wait for the background deliveries (at most ``timeout`` seconds)."""
        if self._queue is not None:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._queue.join(), timeout)

    async def aclose(self) -> None:
        await self.flush()
        if self._worker is not None:
            self._worker.cancel()
        await self._client.aclose()


def delivery_from_settings(settings: Any, *, session_id: str = "") -> Delivery | None:
    """``BEAM_BOT_DELIVERY_URL`` with the secret ``BEAM_BOT_DELIVERY_SECRET``; None without a
    URL. A URL without a secret is refused (deliveries are always signed)."""
    url = settings.get("delivery_url")
    if not url:
        return None
    secret = settings.secret("delivery_secret")
    if not secret:
        raise SystemExit("BEAM_BOT_DELIVERY_URL needs the secret BEAM_BOT_DELIVERY_SECRET")
    return Delivery(
        url, secret, bot=settings.get("identity", "bot") or "bot", session_id=session_id
    )
