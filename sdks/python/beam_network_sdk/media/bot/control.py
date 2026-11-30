"""control (D-B5): commands from the customer's backend to the bot, and moderation helpers.

There is no participant-to-participant message: the customer's backend (which knows its users
and their rights) tells the bot what to do. The wire protocol is shared with the Go kit and
written down in ``docs/media-bots.md`` of the SDK repository:

- **push**: ``POST /commands`` on the bot (``BEAM_BOT_CONTROL_ADDR``), body
  ``{"id": "cmd_…", "command": "play", "args": {…}}`` with ``webhook-id`` = the body's id;
- **poll** (bots behind NAT, ``BEAM_BOT_CONTROL_POLL_URL``): the bot POSTs
  ``{"bot", "session_id", "results"}`` and the backend answers ``{"commands": [...]}`` (or 204).

Both directions are signed like Media API webhooks (Standard Webhooks, symmetric v1): headers
``webhook-id``, ``webhook-timestamp`` (unix seconds, 300 s tolerance) and
``webhook-signature: v1,<base64 HMAC-SHA256(key, "<id>.<timestamp>.<raw body>")>`` with the
decoded ``whsec_…`` secret (``BEAM_BOT_CONTROL_SECRET``; during a rotation several, each one
verifies and the bot signs with all of them).

Answers are ``{"id", "ok": true, "result"}`` or ``{"id", "ok": false, "error": {"code",
"message"}}``. A repeated id gets the first answer, also while the first run is in progress;
ids are remembered for ``REMEMBER_SECONDS`` (twice the signature tolerance), failures included.

``Moderator`` mutes and kicks through the event channel; both need an ``admin`` token: the
bot's own when it joined as admin, else a second, receive-nothing connection with
``admin_token`` (the kit mints it for the identity ``<identity>-admin``, which then shows in
the session's participant list).
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeVar

import httpx

from beam_network_sdk.media._encoding import b64url
from beam_network_sdk.media.bot._http import HttpServer, Request, Response
from beam_network_sdk.media.participant import (
    Participant,
    ParticipantConfig,
    ParticipantError,
    TokenSource,
)
from beam_network_sdk.media.webhook import (
    WEBHOOK_TOLERANCE_SECONDS,
    WebhookError,
    sign_webhook,
    verify_webhook,
)

logger = logging.getLogger("beam_network_sdk.media.bot.control")

__all__ = [
    "BUILTIN_COMMANDS",
    "REMEMBER_SECONDS",
    "Command",
    "CommandError",
    "CommandPoller",
    "CommandRouter",
    "ControlServer",
    "Moderator",
    "register_leave",
    "register_player",
    "register_say",
    "sign_command",
    "signed_headers",
    "verify_command",
    "verify_signed",
]

BUILTIN_COMMANDS = (
    "play",
    "pause",
    "resume",
    "skip",
    "volume",
    "status",
    "say",
    "leave",
    "mute_participant",
    "kick",
)
#: How long answered command ids are remembered: twice the signature tolerance, so a delivery
#: replayed within its validity always meets its first answer.
REMEMBER_SECONDS = 2 * WEBHOOK_TOLERANCE_SECONDS
MAX_ID_LENGTH = 128


class CommandError(Exception):
    """A refused or failed command: ``code`` (``signature_invalid``, ``invalid_command``,
    ``invalid_args``, ``unknown_command``, ``forbidden``, ``not_found``, ``command_failed``,
    ``in_progress``), ``message`` and the HTTP ``status`` of the push answer."""

    def __init__(self, code: str, message: str = "", status: int = 422) -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code, self.message, self.status = code, message, status

    def to_dict(self) -> dict[str, str]:
        return {"code": self.code, "message": self.message}


@dataclass
class Command:
    id: str
    name: str
    args: dict[str, Any] = field(default_factory=dict)
    received_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "command": self.name, "args": self.args}

    def bind(self, allowed: Iterable[str], required: Iterable[str] = ()) -> dict[str, Any]:
        """The arguments, refusing unknown and missing names (``invalid_args``)."""
        unknown = set(self.args) - set(allowed)
        if unknown:
            raise CommandError("invalid_args", f"unknown arguments {sorted(unknown)}", 400)
        missing = [name for name in required if self.args.get(name) in (None, "")]
        if missing:
            raise CommandError("invalid_args", f"missing arguments {missing}", 400)
        return self.args


def _header(headers: Mapping[str, str], name: str) -> str | None:
    for key, value in headers.items():
        if key.lower() == name:
            return value
    return None


def _secrets(secrets: str | Sequence[str]) -> list[str]:
    return [secrets] if isinstance(secrets, str) else [secret for secret in secrets if secret]


def signed_headers(
    secrets: str | Sequence[str],
    body: bytes,
    message_id: str | None = None,
    now: int | None = None,
) -> dict[str, str]:
    """The three Standard Webhooks headers for ``body``, one ``v1,`` signature per secret."""
    message_id = message_id or "msg_" + b64url(os.urandom(15))
    timestamp = int(time.time()) if now is None else now
    signatures = [sign_webhook(secret, message_id, timestamp, body) for secret in _secrets(secrets)]
    if not signatures:
        raise CommandError("signature_invalid", "no secret configured", 500)
    return {
        "content-type": "application/json",
        "webhook-id": message_id,
        "webhook-timestamp": str(timestamp),
        "webhook-signature": " ".join(signatures),
    }


def verify_signed(
    secrets: str | Sequence[str], headers: Mapping[str, str], body: bytes, now: int | None = None
) -> str:
    """Check a signed request or answer against the secret(s); returns its ``webhook-id``.
    Every failure is ``signature_invalid`` (401) with the reason in ``message``."""
    message_id = _header(headers, "webhook-id")
    timestamp = _header(headers, "webhook-timestamp")
    signature = _header(headers, "webhook-signature")
    if not message_id or not timestamp or not signature:
        raise CommandError("signature_invalid", "headers", 401)
    candidates = _secrets(secrets)
    if not candidates:
        raise CommandError("signature_invalid", "no secret configured", 401)
    failure: WebhookError | None = None
    for secret in candidates:
        try:
            verify_webhook(secret, message_id, timestamp, signature, body, now)
            return message_id
        except WebhookError as error:
            if error.code == "timestamp":
                raise CommandError("signature_invalid", "timestamp", 401) from None
            failure = error
    raise CommandError("signature_invalid", failure.code if failure else "signature", 401)


def _command_from(value: Any, received_at: float) -> Command:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("id"), str)
        or not 1 <= len(value["id"]) <= MAX_ID_LENGTH
    ):
        raise CommandError("invalid_command", "body is {id, command, args}", 400)
    name, args = value.get("command"), value.get("args", {})
    if not isinstance(name, str) or not name or len(name) > 64:
        raise CommandError("invalid_command", "command", 400)
    if args is None:
        args = {}
    if not isinstance(args, dict):
        raise CommandError("invalid_command", "args is an object", 400)
    return Command(value["id"], name, args, received_at)


def verify_command(
    secrets: str | Sequence[str], headers: Mapping[str, str], body: bytes, now: int | None = None
) -> Command:
    """Verify one pushed command and decode it; its ``id`` must be the ``webhook-id``."""
    message_id = verify_signed(secrets, headers, body, now)
    try:
        value = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise CommandError("invalid_command", "not UTF-8 JSON", 400) from None
    command = _command_from(value, time.time())
    if command.id != message_id:
        raise CommandError("invalid_command", "the body id is not the webhook-id header", 400)
    return command


def sign_command(
    secrets: str | Sequence[str],
    name: str,
    args: dict[str, Any] | None = None,
    *,
    command_id: str | None = None,
    now: int | None = None,
) -> tuple[dict[str, str], bytes]:
    """Headers and body of a command, as the customer's backend sends it (tests, tools)."""
    command_id = command_id or "cmd_" + b64url(os.urandom(15))
    body = json.dumps(
        {"id": command_id, "command": name, "args": args or {}}, separators=(",", ":")
    ).encode()
    return signed_headers(secrets, body, command_id, now), body


def answer_of(
    command_id: str, result: Any = None, error: CommandError | None = None
) -> dict[str, Any]:
    if error is not None:
        return {"id": command_id, "ok": False, "error": error.to_dict()}
    return {"id": command_id, "ok": True, "result": result}


CommandHandler = Callable[[Command], Any]
_Handler = TypeVar("_Handler", bound=CommandHandler)


@dataclass
class _Seen:
    at: float
    future: asyncio.Future[tuple[dict[str, Any], int]]


class CommandRouter:
    """Dispatches commands to handlers by name, once per id."""

    def __init__(
        self,
        *,
        remember_seconds: float = REMEMBER_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._handlers: dict[str, CommandHandler] = {}
        self._seen: dict[str, _Seen] = {}
        self.remember_seconds = remember_seconds
        self._clock = clock

    def register(self, name: str, handler: CommandHandler) -> None:
        self._handlers[name] = handler

    def command(self, name: str) -> Callable[[_Handler], _Handler]:
        """Decorator form of ``register``."""

        def decorate(handler: _Handler) -> _Handler:
            self.register(name, handler)
            return handler

        return decorate

    @property
    def names(self) -> list[str]:
        return sorted(self._handlers)

    def seen(self, command_id: str) -> bool:
        return command_id in self._seen

    def _expire(self, now: float) -> None:
        for key in [
            key for key, seen in self._seen.items() if now - seen.at > self.remember_seconds
        ]:
            if self._seen[key].future.done():
                del self._seen[key]

    async def dispatch(self, command: Command) -> dict[str, Any]:
        """Run the command once and return its answer ``{id, ok, result | error}``. A repeated
        id waits for the first run and gets the same answer."""
        answer, _status = await self.run(command)
        return answer

    async def run(self, command: Command) -> tuple[dict[str, Any], int]:
        """``dispatch`` with the HTTP status of the answer."""
        now = self._clock()
        self._expire(now)
        seen = self._seen.get(command.id)
        if seen is not None:
            return await asyncio.shield(seen.future)
        future: asyncio.Future[tuple[dict[str, Any], int]] = (
            asyncio.get_running_loop().create_future()
        )
        self._seen[command.id] = _Seen(now, future)
        try:
            outcome = await self._call(command)
        except BaseException:
            # Cancelled (the bot stops): the id is forgotten so a later delivery runs it.
            del self._seen[command.id]
            future.cancel()
            raise
        future.set_result(outcome)
        return outcome

    async def _call(self, command: Command) -> tuple[dict[str, Any], int]:
        handler = self._handlers.get(command.name)
        if handler is None:
            error = CommandError("unknown_command", command.name, 404)
            return answer_of(command.id, error=error), error.status
        try:
            result = handler(command)
            if inspect.isawaitable(result):
                result = await result
        except CommandError as error:
            return answer_of(command.id, error=error), error.status
        except ParticipantError as error:
            failure = (
                CommandError("forbidden", str(error), 403)
                if error.code == "forbidden"
                else CommandError("command_failed", str(error))
            )
            return answer_of(command.id, error=failure), failure.status
        except (KeyError, TypeError, ValueError) as error:
            invalid = CommandError("invalid_args", str(error), 400)
            return answer_of(command.id, error=invalid), invalid.status
        except Exception as error:  # noqa: BLE001 - the backend gets the failure
            logger.exception("command %s failed", command.name)
            failed = CommandError("command_failed", str(error))
            return answer_of(command.id, error=failed), failed.status
        return answer_of(command.id, result), 200

    def moderation(self, moderator: Moderator) -> None:
        """Register ``mute_participant`` ``{participant, track_id?}`` and ``kick``
        ``{participant, reason?}`` (``participant``: a participant id or an identity)."""

        async def mute(command: Command) -> dict[str, Any]:
            args = command.bind(("participant", "track_id"), ("participant",))
            await moderator.mute(str(args["participant"]), args.get("track_id"))
            return {"muted": True}

        async def kick(command: Command) -> dict[str, Any]:
            args = command.bind(("participant", "reason"), ("participant",))
            await moderator.kick(str(args["participant"]), args.get("reason"))
            return {"kicked": True}

        self.register("mute_participant", mute)
        self.register("kick", kick)


class ControlServer:
    """``POST <path>`` (default ``/commands``) on an HttpServer: verify, dispatch, answer
    (200, or the error's status: 401 signature, 400 command or arguments, 404 unknown
    command, 403 forbidden, 422 failed)."""

    def __init__(
        self,
        server: HttpServer,
        router: CommandRouter,
        secrets: str | Sequence[str],
        *,
        path: str = "/commands",
    ) -> None:
        self.router = router
        self.secrets = _secrets(secrets)
        if not self.secrets:
            raise ValueError("a control secret is required (BEAM_BOT_CONTROL_SECRET)")
        for secret in self.secrets:
            sign_webhook(secret, "check", 0, b"")  # a malformed secret fails at start
        server.route("POST", path, self.handle)

    async def handle(self, request: Request) -> Response:
        try:
            command = verify_command(self.secrets, request.headers, request.body)
        except CommandError as error:
            if error.status == 401:
                logger.warning("command refused: %s", error.message)
            return Response(error.status, answer_of("", error=error))
        answer, status = await self.router.run(command)
        return Response(status, answer)


class CommandPoller:
    """Polling mode for bots behind NAT: POST ``{"bot", "session_id", "results"}`` to ``url``,
    signed with every active secret (``results``: answers of the previous commands). The
    backend answers ``204`` (nothing) or ``200`` signed with one of the secrets, body
    ``{"commands": [{id, command, args}, …]}``; an answer whose signature fails is ignored.
    Results stay queued until a poll is answered 2xx. ``interval_s`` is the pause between empty
    polls (the backend may hold a request open up to 25 s: long polling)."""

    def __init__(
        self,
        url: str,
        router: CommandRouter,
        secrets: str | Sequence[str],
        *,
        bot: str = "bot",
        session_id: str = "",
        interval_s: float = 2.0,
        timeout: float = 35.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.url, self.router = url, router
        self.secrets = _secrets(secrets)
        if not self.secrets:
            raise ValueError("a control secret is required (BEAM_BOT_CONTROL_SECRET)")
        self.bot, self.session_id = bot, session_id
        self.interval_s = interval_s
        self._client = client or httpx.AsyncClient(timeout=timeout)
        self._results: list[dict[str, Any]] = []
        self._task: asyncio.Task[None] | None = None
        self.polls = 0

    async def poll_once(self) -> int:
        """One poll; returns how many commands ran. Raises httpx errors (results kept)."""
        results, self._results = self._results, []
        body = json.dumps(
            {"bot": self.bot, "session_id": self.session_id, "results": results},
            separators=(",", ":"),
        ).encode()
        headers = signed_headers(self.secrets, body, "poll_" + b64url(os.urandom(12)))
        try:
            response = await self._client.post(self.url, content=body, headers=headers)
            self.polls += 1
            if response.status_code == 204:
                return 0
            response.raise_for_status()
        except BaseException:
            self._results = results + self._results  # not acknowledged: sent again
            raise
        try:
            verify_signed(self.secrets, response.headers, response.content)
            value = json.loads(response.content.decode("utf-8"))
        except (CommandError, UnicodeDecodeError, ValueError) as error:
            logger.warning("poll answer refused: %s", error)
            return 0
        commands = value.get("commands") if isinstance(value, dict) else None
        if not isinstance(commands, list):
            return 0
        for item in commands:
            try:
                command = _command_from(item, time.time())
            except CommandError as error:
                item_id = item.get("id") if isinstance(item, dict) else None
                self._results.append(answer_of(str(item_id or ""), error=error))
                continue
            self._results.append(await self.router.dispatch(command))
        return len(commands)

    async def run(self) -> None:
        backoff = self.interval_s
        while True:
            try:
                ran = await self.poll_once()
                backoff = self.interval_s
                if ran:
                    continue
                await asyncio.sleep(self.interval_s)
            except (httpx.HTTPError, OSError) as error:
                logger.warning("command poll failed: %s", error)
                backoff = min(max(backoff * 2, 1.0), 30.0)
                await asyncio.sleep(backoff)

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.ensure_future(self.run())

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        await self._client.aclose()


# ---- built-in commands ----


def _status_of(player: Any) -> dict[str, Any]:
    return dict(player.status())


def register_player(router: CommandRouter, player: Any, *, policy: Any) -> None:
    """``play``, ``pause``, ``resume``, ``skip``, ``volume`` and ``status`` for an
    ``audio_out.Player``; ``policy`` (``sources.LocationPolicy``) decides what ``play`` may open.

        play   {"url": http(s) | HLS | rtmp(s), "title"?, "now"?, "seek_seconds"?}
               or {"file": "<path below the policy's file root>"}
        pause  {"paused"?: true}   resume {}   skip {}   volume {"volume": 0-2}   status {}
    """
    from beam_network_sdk.media.bot.sources import LocationRefused, MediaSource

    async def play(command: Command) -> dict[str, Any]:
        args = command.bind(("url", "file", "title", "now", "seek_seconds"))
        url, file = args.get("url"), args.get("file")
        if bool(url) == bool(file):
            raise CommandError("invalid_args", "play takes url or file", 400)
        try:
            location = await policy.remote(str(url)) if url else policy.file(str(file))
        except LocationRefused as error:
            raise CommandError(
                error.code, str(error), 403 if error.code == "forbidden" else 400
            ) from None
        seek = float(args.get("seek_seconds") or 0)
        if seek < 0:
            raise CommandError("invalid_args", "seek_seconds is positive", 400)
        title = args.get("title")
        source = MediaSource(
            location, start_s=seek, title=str(title) if title else None, policy=policy
        )
        if args.get("now"):
            player.play_now(source, title=source.title, item_id=command.id)
        else:
            player.enqueue(source, title=source.title, item_id=command.id)
        return _status_of(player)

    def pause(command: Command) -> dict[str, Any]:
        args = command.bind(("paused",))
        if args.get("paused") is False:
            player.resume()
        else:
            player.pause()
        return _status_of(player)

    def resume(command: Command) -> dict[str, Any]:
        command.bind(())
        player.resume()
        return _status_of(player)

    def skip(command: Command) -> dict[str, Any]:
        command.bind(())
        player.skip()
        return _status_of(player)

    def volume(command: Command) -> dict[str, Any]:
        args = command.bind(("volume",), ("volume",))
        value = args["volume"]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 2:
            raise CommandError("invalid_args", "volume is 0 to 2 (1 unchanged)", 400)
        player.volume = float(value)
        return _status_of(player)

    def status(command: Command) -> dict[str, Any]:
        command.bind(())
        return _status_of(player)

    for name, handler in (
        ("play", play),
        ("pause", pause),
        ("resume", resume),
        ("skip", skip),
        ("volume", volume),
        ("status", status),
    ):
        router.register(name, handler)


def register_say(router: CommandRouter, say: Callable[[str], Awaitable[Any]]) -> None:
    """``say {"text"}`` (1-4,000 characters): ``say(text)`` speaks it (queued, not awaited to
    the end); the answer is ``{"queued": true}``."""
    tasks: set[asyncio.Task[Any]] = set()

    def handler(command: Command) -> dict[str, Any]:
        args = command.bind(("text",), ("text",))
        text = args["text"]
        if not isinstance(text, str) or not text.strip() or len(text) > 4000:
            raise CommandError("invalid_args", "text is 1-4000 characters", 400)
        task = asyncio.ensure_future(say(text))
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        return {"queued": True}

    router.register("say", handler)


def register_leave(router: CommandRouter, leave: Callable[[], Any]) -> None:
    """``leave {}``: answers ``{"leaving": true}``, then ``leave()`` (once the answer is out)."""

    def handler(command: Command) -> dict[str, Any]:
        command.bind(())
        asyncio.get_running_loop().call_later(0.1, leave)
        return {"leaving": True}

    router.register("leave", handler)


# ---- moderation ----


class Moderator:
    """Mute and kick participants (event-channel commands of role ``admin``).

    ``participant`` is the bot; when its role is not ``admin``, ``admin_token`` (a TokenSource
    of an admin token for the same session) opens a second, receive-nothing connection on first
    use. Targets are identities or participant ids."""

    def __init__(
        self,
        participant: Participant,
        *,
        admin_token: TokenSource | None = None,
        connect: Callable[[ParticipantConfig], Awaitable[Participant]] = Participant.connect,
    ) -> None:
        self.participant = participant
        self._admin_token = admin_token
        self._connect = connect
        self._admin: Participant | None = None
        self._lock = asyncio.Lock()

    async def _admin_participant(self) -> Participant:
        if self.participant.self_participant.get("role") == "admin":
            return self.participant
        if self._admin_token is None:
            raise CommandError(
                "forbidden", "moderation needs an admin token (BEAM_BOT_ADMIN_TOKEN)", 403
            )
        async with self._lock:
            if self._admin is None or self._admin.closed:
                base = self.participant.config
                self._admin = await self._connect(
                    ParticipantConfig(
                        directory_url=base.directory_url,
                        token=self._admin_token,
                        key_provider=base.key_provider,
                        audio_slots=0,
                        video_slots=0,
                        decode_audio=False,
                        decode_video=False,
                        send_beacons=False,
                    )
                )
            return self._admin

    def _resolve(self, admin: Participant, target: str) -> str:
        member = admin.participant_by_identity(target) or self.participant.participant_by_identity(
            target
        )
        if member is not None:
            return str(member["participant_id"])
        known = {str(item.get("participant_id")) for item in admin.participants}
        if target in known:
            return target
        raise CommandError("not_found", f"no participant {target!r}", 404)

    async def mute(self, target: str, track_id: str | None = None) -> None:
        admin = await self._admin_participant()
        await admin.mute_participant(self._resolve(admin, target), track_id)

    async def kick(self, target: str, reason: str | None = None) -> None:
        admin = await self._admin_participant()
        await admin.kick(self._resolve(admin, target), reason)

    async def close(self) -> None:
        if self._admin is not None:
            await self._admin.close()
