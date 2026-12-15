"""The NDJSON streams of the Agent API: message and whisper listens, and the event stream."""

from __future__ import annotations

import json
import socket
from collections.abc import AsyncIterator, Callable
from types import TracebackType
from typing import Any, Generic, TypeVar

import httpx

from beam_network_sdk.agent_api.errors import AgentAPIError, AgentUnavailableError

T = TypeVar("T")

MAX_LINE_BYTES = 32 * 1024 * 1024
"""The longest stream line read (a message carries at most 1 MiB, base64)."""


class AgentStream(Generic[T]):
    """One NDJSON stream of the agent, iterated with ``async for``.

    - ``ready``: the agent registered the subscription before answering (``Beam-Stream-Ready``).
    - ``retained``: the listen shares the agent's one subscription of the channel
      (``Beam-Listen-Retained``).
    - ``history``: kept messages come first, then live ones, without gap or duplicate
      (``Beam-Listen-History``).
    - ``ended_by_agent``: the agent ended the stream without an error (it fell behind, the member
      lost access, the agent stopped): open it again to go on.

    Stop it with :meth:`aclose`, or open it with ``async with``: until then its connection (and
    the agent's subscription) stays open. Leaving an ``async for`` loop early closes it too, once
    asyncio collects the loop's iterator. A connection that breaks raises a retryable
    :class:`AgentUnavailableError`; a line that does not match the contract an
    :class:`AgentAPIError`. The agent sends no heartbeat: put no read timeout on a stream.
    """

    def __init__(self, response: httpx.Response, parse: Callable[[dict[str, Any]], T]):
        self._response = response
        self._parse = parse
        self._chunks: AsyncIterator[bytes] = response.aiter_bytes()
        self._pending: list[bytes] = []  # the start of the next line
        self._pending_size = 0
        self._lines: list[bytes] = []  # complete lines not yielded yet
        self._closed = False  # the connection is closed (its end was read, or stopped)
        self._stopped = False  # the stream was stopped: nothing more is yielded
        self._ended_by_agent = False
        self.headers = response.headers
        self.ready = response.headers.get("beam-stream-ready") == "true"
        self.retained = response.headers.get("beam-listen-retained") == "true"
        self.history = response.headers.get("beam-listen-history") == "true"

    @property
    def ended_by_agent(self) -> bool:
        return self._ended_by_agent

    def __aiter__(self) -> AsyncIterator[T]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[T]:
        # An async generator: when a loop left early drops it, asyncio closes it, and the
        # stream with it.
        try:
            while True:
                try:
                    item = await self.__anext__()
                except StopAsyncIteration:
                    return
                yield item
        finally:
            await self.aclose()

    async def __anext__(self) -> T:
        while True:
            if self._stopped:
                raise StopAsyncIteration
            line = await self._next_line()
            if line is None:
                raise StopAsyncIteration
            if not line.strip():
                continue
            try:
                value = json.loads(line)
            except ValueError:
                await self.aclose()
                raise AgentAPIError(
                    200, "The local agent sent a stream line that is not JSON."
                ) from None
            if not isinstance(value, dict):
                await self.aclose()
                raise AgentAPIError(
                    200, "The local agent sent a stream line that is not an object."
                )
            try:
                return self._parse(value)
            except ValueError as error:
                await self.aclose()
                raise AgentAPIError(
                    200,
                    f"The local agent sent a stream line that does not match the contract: {error}",
                ) from error
            except BaseException:
                await self.aclose()
                raise

    async def _next_line(self) -> bytes | None:
        while not self._lines:
            if self._closed:
                return None
            try:
                chunk = await self._chunks.__anext__()
            except StopAsyncIteration:
                self._ended_by_agent = True
                self._closed = True
                await self._response.aclose()
                rest = b"".join(self._pending)
                self._pending, self._pending_size = [], 0
                if rest.strip():
                    self._lines.append(rest.rstrip(b"\r"))
                continue
            except (httpx.ReadError, httpx.RemoteProtocolError) as error:
                if self._stopped:
                    return None
                await self.aclose()
                raise AgentUnavailableError(
                    0,
                    "The connection to the local Beam agent broke during the stream.",
                    retryable=True,
                ) from error
            except httpx.StreamClosed:
                return None
            if not self._split(chunk):
                await self.aclose()
                raise AgentAPIError(200, "The local agent sent a stream line over 32 MiB.")
        return self._lines.pop(0)

    def _split(self, chunk: bytes) -> bool:
        """Cuts a chunk into lines; False when the line it continues grows past the limit."""
        start = 0
        while (end := chunk.find(b"\n", start)) >= 0:
            self._pending.append(chunk[start:end])
            self._lines.append(b"".join(self._pending).rstrip(b"\r"))
            self._pending, self._pending_size = [], 0
            start = end + 1
        if start < len(chunk):
            self._pending.append(chunk[start:])
            self._pending_size += len(chunk) - start
        return self._pending_size <= MAX_LINE_BYTES

    async def aclose(self) -> None:
        """Stops the stream and closes its connection."""
        self._stopped = True
        if self._closed:
            return
        self._closed = True
        await self._response.aclose()

    async def __aenter__(self) -> AgentStream[T]:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class RoomStream:
    """A room stream or a port connection: the agent's connection, switched to the stream's
    bytes (``beam-room-stream/1``).

    - :meth:`read` returns the next bytes, ``b""`` once the other side ended the stream;
      ``async for chunk in stream`` reads until then.
    - :meth:`write` sends bytes; :meth:`close_write` sends end of stream (the other side reads
      its end) and keeps reading.
    - :meth:`aclose` (or leaving ``async with``) cuts the stream.

    ``stream_id``, ``member_id`` (the other member), ``channel_id`` (the stream channel whose MLS
    group keys the link), ``lane`` and ``carrier`` (``peer-stream/v1`` or ``relay-stream/v1``)
    come from the agent's answer.
    """

    def __init__(self, response: httpx.Response):
        self._response = response
        self._stream = response.extensions["network_stream"]
        self._closed = False
        self.headers = response.headers
        self.stream_id = response.headers.get("beam-stream-id")
        self.member_id = response.headers.get("beam-stream-member")
        self.channel_id = response.headers.get("beam-stream-channel")
        self.lane = response.headers.get("beam-stream-lane")
        self.carrier = response.headers.get("beam-stream-carrier")

    async def read(self, max_bytes: int = 65536) -> bytes:
        """The next bytes of the stream, at most ``max_bytes``; ``b""`` at its end."""
        if self._closed:
            return b""
        try:
            data: bytes = await self._stream.read(max_bytes)
        except Exception as error:  # httpcore's read errors, whatever its version
            if self._closed:
                return b""
            raise AgentUnavailableError(
                0, "The connection to the local Beam agent broke during the stream.", retryable=True
            ) from error
        return data

    async def write(self, data: bytes | bytearray | memoryview) -> None:
        """Sends bytes on the stream."""
        if self._closed:
            raise AgentUnavailableError(0, "The stream is closed.", retryable=False)
        try:
            await self._stream.write(bytes(data))
        except Exception as error:
            raise AgentUnavailableError(
                0, "The connection to the local Beam agent broke during the stream.", retryable=True
            ) from error

    async def close_write(self) -> None:
        """Sends end of stream: the other side reads its end; this side keeps reading."""
        raw = self._stream.get_extra_info("socket")
        if raw is None:
            raise NotImplementedError("This transport cannot half-close the stream.")
        raw.shutdown(socket.SHUT_WR)

    async def aclose(self) -> None:
        """Cuts the stream."""
        if self._closed:
            return
        self._closed = True
        try:
            await self._stream.aclose()
        finally:
            await self._response.aclose()

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._chunks()

    async def _chunks(self) -> AsyncIterator[bytes]:
        while True:
            chunk = await self.read()
            if not chunk:
                return
            yield chunk

    async def __aenter__(self) -> RoomStream:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()
