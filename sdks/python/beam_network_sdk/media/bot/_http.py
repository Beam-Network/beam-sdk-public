"""A small HTTP/1.1 server on asyncio streams for the bot's health and command endpoints (no
framework dependency). One request per connection, bodies up to ``max_body`` bytes, optional
TLS (``ssl.SSLContext``); put it behind your TLS terminator otherwise."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import ssl
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlsplit

logger = logging.getLogger("beam_network_sdk.media.bot.http")

_REASONS = {
    200: "OK",
    202: "Accepted",
    204: "No Content",
    400: "Bad Request",
    401: "Unauthorized",
    404: "Not Found",
    405: "Method Not Allowed",
    409: "Conflict",
    413: "Payload Too Large",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


@dataclass
class Request:
    method: str
    path: str
    query: dict[str, list[str]]
    headers: dict[str, str]
    body: bytes


@dataclass
class Response:
    status: int = 200
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)

    def encode(self) -> bytes:
        if self.body is None:
            payload = b""
        elif isinstance(self.body, bytes):
            payload = self.body
        else:
            payload = json.dumps(self.body, separators=(",", ":")).encode()
            self.headers.setdefault("content-type", "application/json")
        head = [f"HTTP/1.1 {self.status} {_REASONS.get(self.status, 'Status')}"]
        head += [f"{name}: {value}" for name, value in self.headers.items()]
        head += [f"content-length: {len(payload)}", "connection: close", "", ""]
        return "\r\n".join(head).encode() + payload


Handler = Callable[[Request], Awaitable[Response]]


class HttpServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        tls: ssl.SSLContext | None = None,
        max_body: int = 65_536,
        max_connections: int = 64,
        max_line: int = 8_192,
    ) -> None:
        self.host, self.port, self.tls, self.max_body = host, port, tls, max_body
        self.max_connections, self.max_line = max_connections, max_line
        self._active = 0
        self._routes: dict[tuple[str, str], Handler] = {}
        self._server: asyncio.base_events.Server | None = None

    def route(self, method: str, path: str, handler: Handler) -> None:
        self._routes[(method.upper(), path)] = handler

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._serve, self.host, self.port, ssl=self.tls, limit=self.max_line
        )
        sockets: list[Any] = list(self._server.sockets or [])
        if sockets:
            self.port = int(sockets[0].getsockname()[1])
        logger.info("bot http on %s:%d", self.host, self.port)

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()

    async def _read(self, reader: asyncio.StreamReader) -> Request | Response:
        line = (await reader.readline()).decode("latin-1").strip()
        parts = line.split(" ")
        if len(parts) != 3:
            return Response(400, {"error": "bad_request"})
        method, target, _ = parts
        headers: dict[str, str] = {}
        for count in range(101):
            raw = (await reader.readline()).decode("latin-1")
            if raw in ("\r\n", "\n", ""):
                break
            if count == 100:
                return Response(431, {"error": "header_too_large"})
            name, _, value = raw.partition(":")
            headers[name.strip().lower()] = value.strip()
        try:
            length = int(headers.get("content-length", "0"))
        except ValueError:
            return Response(400, {"error": "bad_request"})
        if length > self.max_body or length < 0:
            return Response(413, {"error": "too_large"})
        body = await reader.readexactly(length) if length else b""
        split = urlsplit(target)
        return Request(method.upper(), split.path, parse_qs(split.query), headers, body)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._active >= self.max_connections:
            writer.write(Response(503, {"error": "busy"}).encode())
            with contextlib.suppress(Exception):
                await writer.drain()
            writer.close()
            return
        self._active += 1
        try:
            await self._exchange(reader, writer)
        finally:
            self._active -= 1

    async def _exchange(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                parsed = await asyncio.wait_for(self._read(reader), timeout=10.0)
            except (ValueError, asyncio.LimitOverrunError):
                parsed = Response(431, {"error": "header_too_large"})
            if isinstance(parsed, Response):
                response = parsed
            else:
                handler = self._routes.get((parsed.method, parsed.path))
                if handler is None:
                    known = any(path == parsed.path for _, path in self._routes)
                    response = Response(405 if known else 404, {"error": "not_found"})
                else:
                    try:
                        response = await handler(parsed)
                    except Exception:  # noqa: BLE001 - one failing request must not stop the bot
                        logger.exception("http handler %s %s failed", parsed.method, parsed.path)
                        response = Response(500, {"error": "internal_error"})
            writer.write(response.encode())
            await writer.drain()
        except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
