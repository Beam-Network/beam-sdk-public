"""runtime: settings and secrets from the environment (or a Beam action request), the bot's
token source and key provider, the ``Bot`` lifecycle (start, ready, leave when alone, maximum
duration, graceful stop on SIGTERM), the health endpoint, structured logs and the Beam action
adapter.

    async def main(settings: Settings) -> tuple[dict[str, bytes], dict[str, Any]]:
        async with Bot(settings) as bot:
            ...                       # assemble the other bricks on bot.participant
            reason = await bot.wait() # session ended, kicked, alone, max duration, SIGTERM
        return {}, {"stopped": reason}

    run(main)

Settings are environment variables, or the same settings in a Beam action's ``config``
(camelCase); secrets come from the environment or the action request's ``secrets`` only (see
``SETTINGS`` and ``SECRETS``).
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import os
import signal
import ssl
import sys
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from typing import Any

import httpx

from beam_network_sdk.media import (
    CustomerKeyProvider,
    MediaTokenSigner,
    SealedKeyProvider,
    TokenError,
    parse_seal_key,
    parse_token_unverified,
)
from beam_network_sdk.media.bot._http import HttpServer, Request, Response
from beam_network_sdk.media.bot.audio_in import (
    MAX_RECEIVE_SLOTS,
    Listen,
    audio_slots,
    parse_listen,
)
from beam_network_sdk.media.bot.consent import BOT_KIND, HUMAN_KIND, bot_token_source
from beam_network_sdk.media.bot.control import (
    CommandPoller,
    CommandRouter,
    ControlServer,
    Moderator,
    register_leave,
)
from beam_network_sdk.media.participant import Participant, ParticipantConfig, TokenSource

logger = logging.getLogger("beam_network_sdk.media.bot")

__all__ = [
    "SECRETS",
    "SETTINGS",
    "Bot",
    "Settings",
    "configure_logging",
    "from_action_request",
    "from_environment",
    "participant_config",
    "run",
    "token_source",
]

# setting -> (environment variable, action config key); the names are shared with the Go kit
# (docs/media-bots.md), the faster-whisper and music ones are this kit's.
SETTINGS: dict[str, tuple[str, str]] = {
    "directory_url": ("BEAM_MEDIA_DIRECTORY_URL", "directoryUrl"),
    "token": ("BEAM_MEDIA_TOKEN", "token"),
    "token_url": ("BEAM_BOT_TOKEN_URL", "tokenUrl"),
    "project_id": ("BEAM_MEDIA_PROJECT_ID", "projectId"),
    "key_id": ("BEAM_MEDIA_KEY_ID", "keyId"),
    "session_id": ("BEAM_MEDIA_SESSION_ID", "sessionId"),
    "audience": ("BEAM_MEDIA_TOKEN_AUDIENCE", "audience"),
    "identity": ("BEAM_BOT_IDENTITY", "identity"),
    "name": ("BEAM_BOT_NAME", "name"),
    "role": ("BEAM_BOT_ROLE", "role"),
    "kind": ("BEAM_BOT_KIND", "kind"),
    "key_url": ("BEAM_MEDIA_KEY_URL", "keyUrl"),
    "listen": ("BEAM_BOT_LISTEN", "listen"),
    "max_seconds": ("BEAM_BOT_MAX_SECONDS", "maxSeconds"),
    "alone_seconds": ("BEAM_BOT_ALONE_SECONDS", "aloneSeconds"),
    "health_addr": ("BEAM_BOT_HEALTH_ADDR", "healthAddr"),
    "log_format": ("BEAM_BOT_LOG_FORMAT", "logFormat"),
    "log_level": ("BEAM_BOT_LOG_LEVEL", "logLevel"),
    "control_addr": ("BEAM_BOT_CONTROL_ADDR", "controlAddr"),
    "control_tls_cert": ("BEAM_BOT_CONTROL_TLS_CERT", "controlTlsCert"),
    "control_tls_key": ("BEAM_BOT_CONTROL_TLS_KEY", "controlTlsKey"),
    "control_poll_url": ("BEAM_BOT_CONTROL_POLL_URL", "controlPollUrl"),
    "control_poll_seconds": ("BEAM_BOT_CONTROL_POLL_SECONDS", "controlPollSeconds"),
    "delivery_url": ("BEAM_BOT_DELIVERY_URL", "deliveryUrl"),
    "language": ("BEAM_BOT_LANGUAGE", "language"),
    "target_language": ("BEAM_BOT_TARGET_LANGUAGE", "targetLanguage"),
    "stt": ("BEAM_BOT_STT", "stt"),
    "stt_url": ("BEAM_BOT_STT_URL", "sttUrl"),
    "stt_model": ("BEAM_BOT_STT_MODEL", "sttModel"),
    "stt_device": ("BEAM_BOT_STT_DEVICE", "sttDevice"),
    "inference_url": ("BEAM_INFERENCE_URL", "inferenceUrl"),
    "llm_url": ("BEAM_BOT_LLM_URL", "llmUrl"),
    "llm_model": ("BEAM_BOT_LLM_MODEL", "llmModel"),
    "prompt": ("BEAM_BOT_PROMPT", "prompt"),
    "tts_url": ("BEAM_BOT_TTS_URL", "ttsUrl"),
    "tts_model": ("BEAM_BOT_TTS_MODEL", "ttsModel"),
    "tts_voice": ("BEAM_BOT_TTS_VOICE", "ttsVoice"),
    "tts_sample_rate": ("BEAM_BOT_TTS_SAMPLE_RATE", "ttsSampleRate"),
    "answer": ("BEAM_BOT_ANSWER", "answer"),
    "wake_words": ("BEAM_BOT_WAKE_WORDS", "wakeWords"),
    "summary": ("BEAM_BOT_SUMMARY", "summary"),
    "source_allow_hosts": ("BEAM_BOT_SOURCE_ALLOW_HOSTS", "sourceAllowHosts"),
    "source_deny_hosts": ("BEAM_BOT_SOURCE_DENY_HOSTS", "sourceDenyHosts"),
    "source_allow_private": ("BEAM_BOT_SOURCE_ALLOW_PRIVATE", "sourceAllowPrivate"),
    "music_url": ("BEAM_MUSIC_URL", "musicUrl"),
    "music_dir": ("BEAM_MUSIC_DIR", "musicDir"),
    "music_bitrate": ("BEAM_MUSIC_BITRATE", "musicBitrate"),
    "music_volume": ("BEAM_MUSIC_VOLUME", "musicVolume"),
    "music_source": ("BEAM_MUSIC_SOURCE", "musicSource"),
}
SECRETS: dict[str, str] = {
    "signing_key": "BEAM_MEDIA_SIGNING_KEY",
    "token_url_auth": "BEAM_BOT_TOKEN_URL_AUTH",
    "admin_token": "BEAM_BOT_ADMIN_TOKEN",
    "control_secret": "BEAM_BOT_CONTROL_SECRET",
    "delivery_secret": "BEAM_BOT_DELIVERY_SECRET",
    "stt_api_key": "BEAM_BOT_STT_API_KEY",
    "llm_api_key": "BEAM_BOT_LLM_API_KEY",
    "inference_api_key": "BEAM_INFERENCE_API_KEY",
    "seal_key": "BEAM_MEDIA_SEAL_KEY",
    "tts_api_key": "BEAM_BOT_TTS_API_KEY",
}


@dataclass
class Settings:
    values: dict[str, str] = field(default_factory=dict)
    secrets: dict[str, str] = field(default_factory=dict)

    def get(self, name: str, default: str | None = None) -> str | None:
        value = self.values.get(name)
        return value if value not in (None, "") else default

    def require(self, name: str) -> str:
        value = self.get(name)
        if value is None:
            env, key = SETTINGS.get(name, (name.upper(), name))
            raise SystemExit(f"missing setting: {env} (action config {key})")
        return value

    def secret(self, name: str) -> str | None:
        return self.secrets.get(name) or None

    def secret_list(self, name: str) -> list[str]:
        """A secret holding several values (rotation), separated by spaces or commas."""
        value = self.secret(name) or ""
        return [item for item in value.replace(",", " ").split() if item]

    def number(self, name: str, default: float) -> float:
        value = self.get(name)
        return float(value) if value is not None else default

    def flag(self, name: str, default: bool = False) -> bool:
        value = self.get(name)
        if value is None:
            return default
        return value.strip().lower() in ("1", "true", "yes", "on")

    def items(self, name: str) -> list[str]:
        value = self.get(name)
        return [item.strip() for item in value.split(",") if item.strip()] if value else []

    @property
    def listen(self) -> Listen:
        return parse_listen(self.get("listen"))


def from_environment(environ: dict[str, str] | None = None) -> Settings:
    env = os.environ if environ is None else environ
    return Settings(
        values={name: env[var] for name, (var, _) in SETTINGS.items() if env.get(var)},
        secrets={name: env[var] for name, var in SECRETS.items() if env.get(var)},
    )


def from_action_request(request: dict[str, Any], environ: dict[str, str] | None = None) -> Settings:
    """Config keys of the request (camelCase) over the environment; secrets from ``secrets`` or
    the environment, never from config."""
    settings = from_environment(environ)
    raw_config = request.get("config")
    config: dict[str, Any] = raw_config if isinstance(raw_config, dict) else {}
    for name, (_, key) in SETTINGS.items():
        if config.get(key) not in (None, ""):
            settings.values[name] = str(config[key])
    raw_secrets = request.get("secrets")
    secrets: dict[str, Any] = raw_secrets if isinstance(raw_secrets, dict) else {}
    for name, var in SECRETS.items():
        if secrets.get(var):
            settings.secrets[name] = str(secrets[var])
    return settings


# ---- token and participant ----


def token_source(
    settings: Settings, *, role: str = "publish", tracks: list[str] | None = None
) -> TokenSource:
    """In order: ``BEAM_MEDIA_TOKEN``; ``BEAM_BOT_TOKEN_URL`` (POST ``{identity, kind}``, your
    backend answers ``{"token"}``); the project's signing key (``BEAM_MEDIA_SIGNING_KEY`` with
    project, key id and session), minting ``kind: "bot"`` tokens (consent brick)."""
    static = settings.get("token")
    if static:

        async def fixed() -> str:
            return static

        return fixed
    url = settings.get("token_url")
    if url:
        auth = settings.secret("token_url_auth")

        cache: dict[str, Any] = {}

        async def from_backend() -> str:
            # Cached until a minute before it expires: one request per token, not per call.
            if cache and cache["exp"] - time.time() > 60:
                return str(cache["token"])
            headers = {"Authorization": auth} if auth else {}
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.post(
                    url,
                    headers=headers,
                    json={
                        "identity": settings.get("identity"),
                        "kind": minted_kind(settings) or HUMAN_KIND,
                        "role": role,
                    },
                )
                response.raise_for_status()
                token = str(response.json()["token"])
            try:
                exp = float(parse_token_unverified(token).exp)
            except TokenError:
                exp = 0.0
            cache.update(token=token, exp=exp)
            return token

        return from_backend
    key = settings.secret("signing_key")
    if not key:
        raise SystemExit(
            "no token: set BEAM_MEDIA_TOKEN, BEAM_BOT_TOKEN_URL or BEAM_MEDIA_SIGNING_KEY"
        )
    signer = MediaTokenSigner(
        project_id=settings.require("project_id"),
        key_id=settings.require("key_id"),
        private_key=key,
        audience=settings.get("audience", "beam-media") or "beam-media",
    )
    return bot_token_source(
        signer,
        session=settings.require("session_id"),
        identity=settings.get("identity", "bot") or "bot",
        name=settings.get("name"),
        role=role,
        tracks=tracks,
        kind=minted_kind(settings),
    )


def minted_kind(settings: Settings) -> str | None:
    """``BEAM_BOT_KIND`` (default ``bot``): the ``kind`` claim of the tokens the kit mints;
    ``human`` leaves the claim out, for nodes that predate S63."""
    kind = (settings.get("kind", BOT_KIND) or BOT_KIND).strip().lower()
    if kind not in (BOT_KIND, HUMAN_KIND):
        raise SystemExit("BEAM_BOT_KIND is bot or human")
    return BOT_KIND if kind == BOT_KIND else None


def admin_token_source(settings: Settings) -> TokenSource | None:
    """``BEAM_BOT_ADMIN_TOKEN``, else an ``admin`` token minted with the signing key (identity
    ``<identity>-admin``), else None."""
    token = settings.secret("admin_token")
    if token:

        async def fixed() -> str:
            return token

        return fixed
    key = settings.secret("signing_key")
    if not key or not settings.get("project_id") or not settings.get("key_id"):
        return None
    signer = MediaTokenSigner(
        project_id=settings.require("project_id"),
        key_id=settings.require("key_id"),
        private_key=key,
        audience=settings.get("audience", "beam-media") or "beam-media",
    )
    return bot_token_source(
        signer,
        session=settings.require("session_id"),
        identity=(settings.get("identity", "bot") or "bot") + "-admin",
        name=settings.get("name"),
        role="admin",
        kind=minted_kind(settings),
    )


def participant_config(
    settings: Settings, tokens: TokenSource | None = None, **overrides: Any
) -> ParticipantConfig:
    tokens = tokens or token_source(settings)
    key_url, seal_key = settings.get("key_url"), settings.secret("seal_key")
    key_provider: CustomerKeyProvider | SealedKeyProvider | None = None
    if key_url and seal_key:
        # Keys sealed for this bot, which the key URL's server cannot read.
        try:
            key = parse_seal_key(seal_key)
        except ValueError as error:
            raise ValueError(f"BEAM_MEDIA_SEAL_KEY: {error}") from None
        key_provider = SealedKeyProvider(key_url, tokens, key)
    elif key_url:
        key_provider = CustomerKeyProvider(key_url, tokens)
    elif seal_key:
        raise ValueError("BEAM_MEDIA_SEAL_KEY needs BEAM_MEDIA_KEY_URL")
    config = ParticipantConfig(
        directory_url=settings.require("directory_url"),
        token=tokens,
        key_provider=key_provider,
    )
    for name, value in overrides.items():
        setattr(config, name, value)
    return config


def token_kind(token: str) -> str:
    """The ``kind`` claim of a token (S63), ``human`` when absent or unreadable."""
    try:
        return parse_token_unverified(token).kind or HUMAN_KIND
    except TokenError:
        return HUMAN_KIND


# ---- logs ----


class _JsonFormatter(logging.Formatter):
    _SKIP = set(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {"message", "asctime"}

    def format(self, record: logging.LogRecord) -> str:
        value: dict[str, Any] = {
            "ts": round(record.created, 3),
            "level": record.levelname.lower(),
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key, item in record.__dict__.items():
            if key not in self._SKIP and not key.startswith("_"):
                value[key] = (
                    item if isinstance(item, (str, int, float, bool, type(None))) else str(item)
                )
        if record.exc_info:
            value["error"] = self.formatException(record.exc_info)
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def configure_logging(settings: Settings | None = None, level: int = logging.INFO) -> None:
    """Structured logs: one JSON object per line on stderr (``BEAM_BOT_LOG_FORMAT=json``, the
    default) or plain text (``text``)."""
    fmt = (settings.get("log_format", "json") if settings else "json") or "json"
    handler = logging.StreamHandler(sys.stderr)
    if fmt == "text":
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    else:
        handler.setFormatter(_JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    name = (settings.get("log_level") if settings else None) or ""
    root.setLevel(getattr(logging, name.upper(), level) if name else level)


# ---- the bot ----


StopHandler = Callable[[], Any]

#: Why a bot stops (``Bot.wait()``), as in the Go kit.
LEAVE_COMMAND = "command"
LEAVE_ALONE = "alone"
LEAVE_MAX_DURATION = "max_duration"
LEAVE_SIGNAL = "signal"
LEAVE_DISCONNECTED = "disconnected"


def _address(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    return host or "127.0.0.1", int(port or 0)


class Bot:
    """A bot's connection and lifecycle.

    ``listen`` sizes the audio receive slots (D-B4: 32 for everyone, minus ``video_slots``: the
    SFU's 32 slots per connection count audio and video together); ``receive_audio=False`` asks
    none (a bot that only plays). ``video_slots`` (default 0) adds video receive slots. ``alone_seconds`` (``BEAM_BOT_ALONE_SECONDS``, 0 =
    never, the default) leaves once no other human has been there for that long: announced
    participants that are not ``kind: "bot"``, plus the subscribe-only listeners the node counts
    (``listener_count``; they are never announced). ``max_seconds`` (``BEAM_BOT_MAX_SECONDS``)
    bounds the stay. SIGTERM and SIGINT stop it gracefully. ``BEAM_BOT_HEALTH_ADDR``
    (``host:port``) serves ``GET /healthz``; ``serve_commands`` serves the control brick on
    ``BEAM_BOT_CONTROL_ADDR`` and/or polls ``BEAM_BOT_CONTROL_POLL_URL``."""

    def __init__(
        self,
        settings: Settings,
        *,
        listen: Listen | None = None,
        receive_audio: bool = True,
        video_slots: int = 0,
        role: str | None = None,
        tracks: list[str] | None = None,
        max_seconds: float | None = None,
        alone_seconds: float | None = None,
        handle_signals: bool = True,
        connect: Callable[[ParticipantConfig], Awaitable[Participant]] = Participant.connect,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.listen = parse_listen(listen) if listen is not None else settings.listen
        self.receive_audio = receive_audio
        self.video_slots = min(MAX_RECEIVE_SLOTS, max(0, video_slots))
        self.role = role or settings.get("role", "publish") or "publish"
        self.tracks = tracks
        self.max_seconds = (
            max_seconds if max_seconds is not None else settings.number("max_seconds", 0)
        )
        self.alone_seconds = (
            alone_seconds if alone_seconds is not None else settings.number("alone_seconds", 0)
        )
        self.handle_signals = handle_signals
        self._connect = connect
        self._clock = clock
        self._participant: Participant | None = None
        self.ready = asyncio.Event()
        self._stopped = asyncio.Event()
        self.stop_reason: str | None = None
        self.state = "starting"
        self._on_stop: list[StopHandler] = []
        self._tasks: list[asyncio.Task[Any]] = []
        self.http: HttpServer | None = None
        self.control_http: HttpServer | None = None
        self.started_at = 0.0
        self._alone_since: float | None = None
        self.listeners = 0
        #: The kind of the bot's token (S63): ``bot`` or ``human``, known after ``start``.
        self.kind = HUMAN_KIND
        self._pollers: list[CommandPoller] = []
        self._moderator: Moderator | None = None

    # -- lifecycle --

    @property
    def participant(self) -> Participant:
        if self._participant is None:
            raise RuntimeError("the bot is not started")
        return self._participant

    async def start(self) -> Bot:
        tokens = token_source(self.settings, role=self.role, tracks=self.tracks)
        self.kind = token_kind(await tokens())  # the source caches it: connect reuses it
        config = participant_config(
            self.settings,
            tokens,
            audio_slots=(
                audio_slots(self.listen, self.kind, self.video_slots) if self.receive_audio else 0
            ),
            video_slots=self.video_slots,
            decode_video=self.video_slots > 0,
        )
        self.started_at = self._clock()
        self._participant = await self._connect(config)
        self._participant.on("disconnected", lambda _error: self.stop(LEAVE_DISCONNECTED))
        self._participant.on("listener_count", self._listener_count)
        await self._start_health()
        self._tasks.append(asyncio.ensure_future(self._watch()))
        if self.handle_signals:
            self._install_signals()
        self.state = "ready"
        self.ready.set()
        logger.info(
            "bot ready",
            extra={"session_id": self._participant.session_id, "listen": str(self.listen)},
        )
        return self

    def _listener_count(self, listeners: int) -> None:
        self.listeners = int(listeners)

    def _install_signals(self) -> None:
        loop = asyncio.get_running_loop()
        for number in (signal.SIGTERM, signal.SIGINT):
            with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                loop.add_signal_handler(number, self.stop, LEAVE_SIGNAL)

    async def _start_health(self) -> None:
        address = self.settings.get("health_addr")
        if not address:
            return
        host, port = _address(address)
        self.http = HttpServer(host, port)

        async def health(_request: Request) -> Response:
            state = self.health()
            return Response(200 if state["state"] == "ready" else 503, state)

        self.http.route("GET", "/healthz", health)
        await self.http.start()

    def health(self) -> dict[str, Any]:
        """``{state, uptime_ms, participants, reason?}``: no session or participant ids (the
        endpoint may be reachable by more than the operator)."""
        participant = self._participant
        body: dict[str, Any] = {
            "state": self.state,
            "uptime_ms": int((self._clock() - self.started_at) * 1000) if self.started_at else 0,
            "participants": len(participant.participants) if participant else 0,
        }
        if self.stop_reason:
            body["reason"] = self.stop_reason
        return body

    def others(self) -> list[dict[str, Any]]:
        """The other announced participants that are not bots (S63 ``kind``)."""
        if self._participant is None:
            return []
        me = self._participant.self_participant.get("participant_id")
        return [
            member
            for member in self._participant.participants
            if member.get("participant_id") != me and member.get("kind", "human") != BOT_KIND
        ]

    def humans_present(self) -> int:
        """Other humans: announced non-bot participants plus subscribe-only listeners. The bot
        is itself a listener when its role is ``subscribe`` and its token is not ``kind: "bot"``
        (a bot is always announced, S63)."""
        listeners = self.listeners
        if (
            self._participant is not None
            and self._participant.self_participant.get("role") == "subscribe"
            and self.kind != BOT_KIND
        ):
            listeners = max(0, listeners - 1)
        return len(self.others()) + listeners

    def check(self) -> str | None:
        """One watchdog step: the stop reason due now, if any (alone too long, max duration)."""
        now = self._clock()
        if self.max_seconds > 0 and now - self.started_at >= self.max_seconds:
            return LEAVE_MAX_DURATION
        if self.alone_seconds > 0:
            if self.humans_present():
                self._alone_since = None
            elif self._alone_since is None:
                self._alone_since = now
            elif now - self._alone_since >= self.alone_seconds:
                return LEAVE_ALONE
        return None

    async def _watch(self) -> None:
        while not self._stopped.is_set():
            reason = self.check()
            if reason is not None:
                self.stop(reason)
                return
            await asyncio.sleep(1.0)

    def stop(self, reason: str = LEAVE_COMMAND) -> None:
        """Ask the bot to stop; ``wait`` returns ``reason`` (the first one wins)."""
        if not self._stopped.is_set():
            self.stop_reason = reason
            self.state = "leaving"
            logger.info("bot leaving", extra={"reason": reason})
            self._stopped.set()

    def on_stop(self, handler: StopHandler) -> StopHandler:
        """Cleanup run by ``close`` (last registered first), before the participant leaves."""
        self._on_stop.append(handler)
        return handler

    async def wait(self) -> str:
        """Wait until the bot stops; returns the reason."""
        await self._stopped.wait()
        return self.stop_reason or LEAVE_COMMAND

    async def close(self) -> None:
        self.stop(self.stop_reason or LEAVE_COMMAND)
        for handler in reversed(self._on_stop):
            try:
                result = handler()
                if inspect.isawaitable(result):
                    await asyncio.wait_for(result, timeout=10.0)
            except Exception:  # noqa: BLE001 - cleanup goes on
                logger.exception("stop handler failed")
        for poller in self._pollers:
            await poller.close()
        if self._moderator is not None:
            await self._moderator.close()
        for task in self._tasks:
            task.cancel()
        if self._participant is not None:
            await self._participant.close()
        for server in (self.control_http, self.http):
            if server is not None:
                await server.close()
        self.state = "stopped"

    async def __aenter__(self) -> Bot:
        return await self.start()

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    # -- commands --

    def moderator(self) -> Moderator:
        """Mute and kick; when the bot's own token is not ``admin``, a second connection with
        ``BEAM_BOT_ADMIN_TOKEN`` (else an admin token minted with the signing key for the
        identity ``<identity>-admin``, visible in the session)."""
        if self._moderator is None:
            self._moderator = Moderator(
                self.participant, admin_token=admin_token_source(self.settings)
            )
        return self._moderator

    async def serve_commands(self, router: CommandRouter) -> list[str]:
        """Wire ``router`` (control brick) to ``POST /commands`` on ``BEAM_BOT_CONTROL_ADDR``
        (HTTPS with ``BEAM_BOT_CONTROL_TLS_CERT``/``_KEY``, else plain HTTP for a TLS proxy in
        front) and to the poll URL ``BEAM_BOT_CONTROL_POLL_URL``, both checked with
        ``BEAM_BOT_CONTROL_SECRET``. Adds ``leave`` and the moderation commands when absent.
        Returns the modes started (``push``, ``poll``)."""
        secrets = self.settings.secret_list("control_secret")
        if "leave" not in router.names:
            register_leave(router, lambda: self.stop(LEAVE_COMMAND))
        if "kick" not in router.names:
            router.moderation(self.moderator())
        address, poll_url = self.settings.get("control_addr"), self.settings.get("control_poll_url")
        if not secrets:
            if address or poll_url:
                raise SystemExit("commands need the secret BEAM_BOT_CONTROL_SECRET")
            return []
        modes: list[str] = []
        if address:
            host, port = _address(address)
            tls: ssl.SSLContext | None = None
            cert, key = self.settings.get("control_tls_cert"), self.settings.get("control_tls_key")
            if cert and key:
                tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
                tls.load_cert_chain(cert, key)
            else:
                logger.warning("control endpoint without TLS: put a TLS-terminating proxy in front")
            self.control_http = HttpServer(host, port, tls=tls)
            ControlServer(self.control_http, router, secrets)
            await self.control_http.start()
            modes.append("push")
        if poll_url:
            poller = CommandPoller(
                poll_url,
                router,
                secrets,
                bot=self.settings.get("identity", "bot") or "bot",
                session_id=self.participant.session_id,
                interval_s=self.settings.number("control_poll_seconds", 2.0),
            )
            poller.start()
            self._pollers.append(poller)
            modes.append("poll")
        return modes


# ---- process entry point and Beam action adapter ----

WORKSPACE = os.environ.get("BEAM_ACTION_WORKSPACE", "/workspace")
EXIT_RETRYABLE = 75
_RETRYABLE = ("topology_pending", "no_capacity", "network_error", "rate_limited")

# settings -> (outputs by port, result payload)
Main = Callable[[Settings], Coroutine[Any, Any, tuple[dict[str, bytes], dict[str, Any]]]]


def request_path() -> str:
    return os.environ.get("BEAM_ACTION_REQUEST", os.path.join(WORKSPACE, "request.json"))


def _write_result(value: dict[str, Any]) -> None:
    path = os.environ.get("BEAM_ACTION_RESULT", os.path.join(WORKSPACE, "result.json"))
    with open(path + ".tmp", "w", encoding="utf-8") as handle:
        json.dump(value, handle, sort_keys=True, separators=(",", ":"))
    os.replace(path + ".tmp", path)


def run(main: Main) -> None:
    """Run a bot: as a Beam action (task lifetime) when ``/workspace/request.json`` exists,
    writing outputs to ``/workspace/outputs/<port>`` and ``/workspace/result.json`` (``{ok,
    result}`` or ``{ok: false, error: {retryable, code, message}}``; exit 75 when a retry may
    succeed), else a plain run configured from the environment."""
    if not os.path.exists(request_path()):
        settings = from_environment()
        configure_logging(settings)
        asyncio.run(main(settings))
        return
    with open(request_path(), encoding="utf-8") as source:
        request = json.load(source)
    settings = from_action_request(request)
    configure_logging(settings)
    loop = asyncio.new_event_loop()
    try:
        outputs, result = loop.run_until_complete(main(settings))
        for port, data in outputs.items():
            path = os.path.join(WORKSPACE, "outputs", port)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as output:
                output.write(data)
        _write_result({"ok": True, "result": result})
    except asyncio.CancelledError:
        _write_result(
            {"ok": False, "error": {"retryable": True, "code": "cancelled", "message": "cancelled"}}
        )
        sys.exit(EXIT_RETRYABLE)
    except SystemExit as error:
        _write_result(
            {
                "ok": False,
                "error": {"retryable": False, "code": "config_invalid", "message": str(error)},
            }
        )
        sys.exit(1)
    except Exception as error:  # noqa: BLE001 - every failure must reach result.json
        code = getattr(error, "code", None)
        retryable = code in _RETRYABLE
        _write_result(
            {
                "ok": False,
                "error": {
                    "retryable": retryable,
                    "code": code or "internal_error",
                    "message": repr(error),
                },
            }
        )
        sys.exit(EXIT_RETRYABLE if retryable else 1)
    finally:
        loop.close()
