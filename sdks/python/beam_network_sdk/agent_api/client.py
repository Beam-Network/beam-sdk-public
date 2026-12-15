"""The client of the Beam Agent API: the local Beam agent's versioned HTTP API.

It reaches the agent over its Unix socket (``~/.beam/agent.sock``, or ``BEAM_AGENT_SOCKET``), or
with an app token over the agent's loopback app listener. Every operation of the contract
(``specs/agent-api/openapi.json``) has one method, named after its ``operationId`` in snake case.
"""

from __future__ import annotations

import asyncio
import base64
import ipaddress
import json
import math
import os
import re
import socket
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from types import GenericAlias, TracebackType, UnionType
from typing import Any, Literal, TypeVar, Union, get_args, get_origin, overload
from urllib.parse import quote, urlencode, urlsplit

import httpx
from pydantic import BaseModel, TypeAdapter

from beam_network_sdk.agent_api import models
from beam_network_sdk.agent_api.errors import (
    AgentAPIError,
    AgentCapabilityUnavailableError,
    AgentPermissionDeniedError,
    AgentStreamEndedError,
    AgentTimeoutError,
    AgentUnavailableError,
    LocalAgentUnavailableError,
    agent_error,
    retry_after_seconds,
)
from beam_network_sdk.agent_api.operations import (
    AGENT_API_BODY_TYPES,
    AGENT_API_OPERATIONS,
    AGENT_API_RESPONSE_TYPES,
    AGENT_API_VERSION,
    AgentApiOperation,
)
from beam_network_sdk.agent_api.stream import AgentStream, RoomStream

T = TypeVar("T")

AGENT_SOCKET_ENV = "BEAM_AGENT_SOCKET"
DEFAULT_TIMEOUT = 120.0
"""Seconds a call waits for the agent's answer by default."""
MAX_ANSWER_BYTES = 64 << 20
MAX_REQUEST_BYTES = 1 << 20
MAX_IDEMPOTENCY_KEY_BYTES = 255
_CLIENT_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}/[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$")
_SOCKET_HOST = "http://beam-agent"
NDJSON = "application/x-ndjson"
ROOM_STREAM_PROTOCOL = "beam-room-stream/1"
"""The protocol a room stream or a port connection switches to (``Upgrade``)."""
RPC_DEFAULT_TIMEOUT = 30.0
"""A call's own deadline when ``timeout_ms`` is left out, in seconds."""
STATE_DEFAULT_WAIT = 30.0
"""How long a state write waits for its outcome when ``wait_ms`` is left out, in seconds."""

Body = BaseModel | Mapping[str, Any]
Since = str | datetime


def default_socket_path() -> str:
    """The agent socket the Beam CLI uses: ``BEAM_AGENT_SOCKET``, or ``~/.beam/agent.sock``."""
    configured = os.environ.get(AGENT_SOCKET_ENV, "").strip()
    return configured or str(Path.home() / ".beam" / "agent.sock")


def snake(operation_id: str) -> str:
    """The method name of an operation: its ``operationId`` in snake case."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", operation_id).lower()


class ObjectDownload:
    """An object of the agent's inbox being downloaded: read it with :meth:`read` or
    :meth:`aiter_bytes`, or stop with :meth:`aclose` (or ``async with``). Until then its
    connection stays open."""

    def __init__(self, response: httpx.Response):
        self._response = response
        self.status_code = response.status_code
        self.headers = response.headers

    async def aiter_bytes(self) -> AsyncIterator[bytes]:
        try:
            async for chunk in self._response.aiter_bytes():
                yield chunk
        except (httpx.ReadError, httpx.RemoteProtocolError) as error:
            raise AgentUnavailableError(
                0,
                "The connection to the local Beam agent broke during the download.",
                retryable=True,
            ) from error
        finally:
            await self._response.aclose()

    async def read(self) -> bytes:
        return b"".join([chunk async for chunk in self.aiter_bytes()])

    async def aclose(self) -> None:
        await self._response.aclose()

    async def __aenter__(self) -> ObjectDownload:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class BeamLocalAgentClient:
    """The client of the local Beam agent's Agent API (local API 14).

    - ``socket_path``: the agent's socket (default ``BEAM_AGENT_SOCKET``, else
      ``~/.beam/agent.sock``).
    - ``url`` and ``app_token``: the agent's loopback app listener (``http://127.0.0.1:8640``) and
      an app token, instead of the socket. Only plain ``http`` on a loopback host is accepted:
      the token never leaves the machine.
    - ``client_name``: ``name/version`` sent as ``Beam-Client``, for the agent's logs.
    - ``timeout``: seconds a call waits for its answer (default 120; None: no limit). A stream's
      or download's timeout bounds only the wait for it to open.
    - ``transport``: an httpx transport to use instead (tests, another socket kind).

    Use it as ``async with BeamLocalAgentClient() as agent:``, or call :meth:`aclose`.
    Windows named pipes are not supported yet: on Windows, use the app listener.
    """

    def __init__(
        self,
        socket_path: str | os.PathLike[str] | None = None,
        *,
        url: str | None = None,
        app_token: str | None = None,
        client_name: str | None = None,
        timeout: float | None = DEFAULT_TIMEOUT,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        if client_name is not None and not _CLIENT_NAME.match(client_name):
            raise ValueError("client_name is name/version, such as acme-notes/1.4.2.")
        self._client_name = client_name
        self._timeout = _checked_timeout(timeout) if timeout is not None else None
        self._capabilities: set[str] | Literal["unreadable"] | None = None
        self._app_token: str | None = None
        self.socket_path: str | None = None
        self.url: str | None = None
        if url is not None or app_token is not None:
            if url is None or app_token is None:
                raise ValueError("The app listener needs both url and app_token.")
            if socket_path is not None:
                raise ValueError("Give socket_path, or url and app_token, not both.")
            if transport is not None:
                raise ValueError(
                    "An app token goes only to the loopback listener: give no transport."
                )
            self.url = loopback_url(url)
            self._app_token = _checked_token(app_token)
            base = self.url
            transport = httpx.AsyncHTTPTransport(retries=0, limits=_LIMITS)
        else:
            self.socket_path = os.fspath(socket_path) if socket_path else default_socket_path()
            base = _SOCKET_HOST
            if transport is None:
                if sys.platform == "win32":
                    raise NotImplementedError(
                        "The Python client does not reach the agent's named pipe yet: on "
                        "Windows, use the app listener (url and app_token)."
                    )
                transport = httpx.AsyncHTTPTransport(
                    uds=self.socket_path, retries=0, limits=_LIMITS
                )
        self._address = self.url or self.socket_path or ""
        self._http = httpx.AsyncClient(
            base_url=base,
            transport=transport,
            follow_redirects=False,
            trust_env=False,
            timeout=None,
        )

    def __repr__(self) -> str:
        return f"BeamLocalAgentClient({self._address!r})"

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> BeamLocalAgentClient:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()

    @staticmethod
    def new_idempotency_key() -> str:
        """A fresh ``Idempotency-Key``: keep it with a change to send the same change again."""
        return str(uuid.uuid4())

    # ------------------------------------------------------------------------------------------
    # Status and capabilities
    # ------------------------------------------------------------------------------------------

    async def get_status(self, *, timeout: float | None = None) -> models.Status:
        """The agent's readiness, versions and the capabilities it serves now."""
        status: models.Status = await self._call("getStatus", timeout=timeout)
        self._capabilities = set(status.capabilities or [])
        return status

    async def capabilities(
        self, *, refresh: bool = False, timeout: float | None = None
    ) -> list[str]:
        """The capabilities the agent serves, read once (``refresh`` reads them again)."""
        if refresh or not isinstance(self._capabilities, set):
            await self.get_status(timeout=timeout)
        return sorted(self._capabilities) if isinstance(self._capabilities, set) else []

    async def has_capability(self, capability: str, *, timeout: float | None = None) -> bool:
        """Whether the agent serves ``capability`` (read once). An app token without
        ``status:read`` raises :class:`AgentPermissionDeniedError`."""
        return capability in await self.capabilities(timeout=timeout)

    # ------------------------------------------------------------------------------------------
    # Rooms
    # ------------------------------------------------------------------------------------------

    async def list_rooms(self, *, timeout: float | None = None) -> list[models.RoomRecord]:
        return await self._call("listRooms", timeout=timeout)  # type: ignore[no-any-return]

    async def create_room(
        self, body: Body, *, idempotency_key: str | None = None, timeout: float | None = None
    ) -> models.RoomRecord:
        return await self._call(  # type: ignore[no-any-return]
            "createRoom", body=body, idempotency_key=idempotency_key, timeout=timeout
        )

    async def get_room(self, room_id: str, *, timeout: float | None = None) -> models.RoomRecord:
        return await self._call("getRoom", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def join_room(
        self,
        room_id: str,
        invitation: str | Body,
        *,
        lease_ttl_seconds: int | None = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.RoomRecord:
        """Joins a room with an invitation token (or the contract's ``JoinRoomRequest``)."""
        body: dict[str, Any] = (
            {"invitation_token": invitation}
            if isinstance(invitation, str)
            else _dumped("joinRoom", invitation)
        )
        if lease_ttl_seconds is not None:
            body["lease_ttl_seconds"] = lease_ttl_seconds
        return await self._call(  # type: ignore[no-any-return]
            "joinRoom",
            path=_ids(room_id=room_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def leave_room(
        self, room_id: str, *, idempotency_key: str | None = None, timeout: float | None = None
    ) -> models.RoomRecord:
        return await self._call(  # type: ignore[no-any-return]
            "leaveRoom",
            path=_ids(room_id=room_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def close_room(
        self, room_id: str, *, idempotency_key: str | None = None, timeout: float | None = None
    ) -> models.RoomRecord:
        return await self._call(  # type: ignore[no-any-return]
            "closeRoom",
            path=_ids(room_id=room_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def refresh_room(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.RoomRecord:
        return await self._call("refreshRoom", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def connect_with_invitation(
        self,
        coordinator_url: str,
        room_id: str,
        invitation_token: str,
        *,
        lease_ttl_seconds: int | None = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Enrolls this agent with a coordinator and joins a room with an invitation.

        This route is outside the Agent API contract (agent enrollment is internal to the agent
        and its CLI): it carries no compatibility promise and may change with any agent release.
        """
        body: dict[str, Any] = {
            "coordinator_url": coordinator_url,
            "room_id": room_id,
            "invitation_token": invitation_token,
        }
        if lease_ttl_seconds is not None:
            body["lease_ttl_seconds"] = lease_ttl_seconds
        return await self.request(
            "POST",
            "/v1/agent-connection/room-invitation",
            body=body,
            idempotency_key=idempotency_key or self.new_idempotency_key(),
            timeout=timeout,
        )

    async def get_room_keep(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.RoomKeepStatus:
        """Whether this agent keeps the room's messages and whispers. Experimental."""
        return await self._call("getRoomKeep", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def keep_room(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.RoomKeepStatus:
        return await self._call("keepRoom", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def unkeep_room(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.RoomKeepRelease:
        return await self._call("unkeepRoom", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    # ------------------------------------------------------------------------------------------
    # Members, roles, invitations
    # ------------------------------------------------------------------------------------------

    async def list_memberships(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.Membership]:
        return await self._call("listMemberships", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def remove_membership(
        self,
        room_id: str,
        member_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.Membership:
        return await self._call(  # type: ignore[no-any-return]
            "removeMembership",
            path=_ids(room_id=room_id, member_id=member_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def list_roles(self, room_id: str, *, timeout: float | None = None) -> models.RoleList:
        return await self._call("listRoles", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def create_role(
        self,
        room_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.RoleResult:
        return await self._call(  # type: ignore[no-any-return]
            "createRole",
            path=_ids(room_id=room_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def delete_role(
        self,
        room_id: str,
        role_id: str,
        body: Body | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.RoleResult:
        return await self._call(  # type: ignore[no-any-return]
            "deleteRole",
            path=_ids(room_id=room_id, role_id=role_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def assign_role(
        self,
        room_id: str,
        role_id: str,
        member_id: str,
        body: Body | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.MemberRoleResult:
        return await self._call(  # type: ignore[no-any-return]
            "assignRole",
            path=_ids(room_id=room_id, role_id=role_id, member_id=member_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def revoke_role(
        self,
        room_id: str,
        role_id: str,
        member_id: str,
        body: Body | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.MemberRoleResult:
        return await self._call(  # type: ignore[no-any-return]
            "revokeRole",
            path=_ids(room_id=room_id, role_id=role_id, member_id=member_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def create_invitation(
        self,
        room_id: str,
        body: Body | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.InvitationCreated:
        return await self._call(  # type: ignore[no-any-return]
            "createInvitation",
            path=_ids(room_id=room_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def list_invitations(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.Invitation]:
        return await self._call("listInvitations", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def get_invitation(
        self, room_id: str, invitation_id: str, *, timeout: float | None = None
    ) -> models.Invitation:
        return await self._call(  # type: ignore[no-any-return]
            "getInvitation",
            path=_ids(room_id=room_id, invitation_id=invitation_id),
            timeout=timeout,
        )

    async def revoke_invitation(
        self,
        room_id: str,
        invitation_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.Invitation:
        return await self._call(  # type: ignore[no-any-return]
            "revokeInvitation",
            path=_ids(room_id=room_id, invitation_id=invitation_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # Channels and grants
    # ------------------------------------------------------------------------------------------

    async def list_channels(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.ChannelList:
        return await self._call("listChannels", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def create_channel(
        self,
        room_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.ChannelResult:
        return await self._call(  # type: ignore[no-any-return]
            "createChannel",
            path=_ids(room_id=room_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get_channel(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.ChannelDetail:
        return await self._call(  # type: ignore[no-any-return]
            "getChannel", path=_ids(room_id=room_id, channel_id=channel_id), timeout=timeout
        )

    async def update_channel(
        self,
        room_id: str,
        channel_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.ChannelResult:
        return await self._call(  # type: ignore[no-any-return]
            "updateChannel",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def close_channel(
        self,
        room_id: str,
        channel_id: str,
        body: Body | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.ChannelResult:
        return await self._call(  # type: ignore[no-any-return]
            "closeChannel",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get_channel_provisioning(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.ChannelProvisioning:
        """The channel's provisioning state. Experimental (``btr.channel.provisioning``)."""
        return await self._call(  # type: ignore[no-any-return]
            "getChannelProvisioning",
            path=_ids(room_id=room_id, channel_id=channel_id),
            timeout=timeout,
        )

    async def list_grants(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.GrantList:
        return await self._call(  # type: ignore[no-any-return]
            "listGrants", path=_ids(room_id=room_id, channel_id=channel_id), timeout=timeout
        )

    async def put_grant(
        self,
        room_id: str,
        channel_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.GrantResult:
        return await self._call(  # type: ignore[no-any-return]
            "putGrant",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def revoke_grant(
        self,
        room_id: str,
        channel_id: str,
        grant_id: str,
        body: Body | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.GrantResult:
        return await self._call(  # type: ignore[no-any-return]
            "revokeGrant",
            path=_ids(room_id=room_id, channel_id=channel_id, grant_id=grant_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # Messages
    # ------------------------------------------------------------------------------------------

    async def publish(
        self,
        room_id: str,
        channel_id: str,
        message: str | bytes,
        *,
        content_type: str | None = None,
        retention: Literal["none", "sender_local"] = "none",
        persistence_backend: str | None = None,
        hop: int | None = None,
        relay_id: str | None = None,
        kind: str | None = None,
        schema_ref: str | None = None,
        reply_to: str | None = None,
        thread_root: str | None = None,
        mentions: list[str] | None = None,
        correlation_id: str | None = None,
        relates_to: Body | None = None,
        envelope: Literal["auto", "v1", "v2"] | None = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.PublishResult:
        """Publishes one message: a string as text (``text/plain``), bytes as they are
        (``application/octet-stream``, in base64: the agent reads requests of at most 1 MiB).

        A live-only message nobody was known to receive raises ``delivery_unconfirmed``
        (:class:`AgentConflictError`); a channel still setting up its keys ``channel_rekeying``
        (:class:`AgentUnavailableError`, retryable: publish again with the same key).

        The envelope v2 fields: ``kind``, ``schema_ref``, ``reply_to`` (a publication ID),
        ``thread_root``, ``mentions`` (member IDs or handles; left out, the agent reads them from
        the text; ``[]`` mentions nobody), ``correlation_id`` and ``relates_to`` (an edit, a
        delete or a reaction). ``envelope``: ``auto`` (default, v2 when one is set), ``v2`` (also
        seals the content type) or ``v1`` (refuses them).
        """
        body: dict[str, Any] = {
            **_payload(message, "literal"),
            "content_type": content_type or _default_content_type(message),
            "persistence": _selection(retention, persistence_backend),
        }
        if hop is not None:
            body["hop"] = hop
        if relay_id is not None:
            body["relay_id"] = relay_id
        envelope_fields = {
            "kind": kind,
            "schema_ref": schema_ref,
            "reply_to_publication_id": reply_to,
            "thread_root_publication_id": thread_root,
            "mentions": list(mentions) if mentions is not None else None,
            "correlation_id": correlation_id,
            "relates_to": relates_to,
            "envelope": envelope,
        }
        body.update({name: value for name, value in envelope_fields.items() if value is not None})
        return await self.publish_message(
            room_id, channel_id, body, idempotency_key=idempotency_key, timeout=timeout
        )

    async def publish_message(
        self,
        room_id: str,
        channel_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.PublishResult:
        """Publishes one message from the contract's request (``literal`` or ``payload_base64``)."""
        return await self._call(  # type: ignore[no-any-return]
            "publishMessage",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def listen_messages(
        self,
        room_id: str,
        channel_id: str,
        *,
        retention: Literal["none", "receiver_local"] | None = None,
        persistence_backend: str | None = None,
        history: bool | None = None,
        since: Since | None = None,
        since_seq: int | None = None,
        relay_id: str | None = None,
        standby_relay_id: str | None = None,
        replace_primary: bool | None = None,
        timeout: float | None = None,
    ) -> AgentStream[models.MessageDelivery]:
        """Listens to a message channel: one :class:`models.MessageDelivery` per message.

        With ``history`` (or ``since``: a publication ID, or a time), the kept messages come
        first, then the live ones. ``retention="receiver_local"`` makes the agent keep what it
        receives (the channel must allow it). ``since_seq``: on a ``total`` ordering channel,
        replay the coordinator log after this channel sequence, in order, before live messages.
        """
        persistence = _selection(retention or "none", persistence_backend)
        if retention is None:
            persistence = {}
        query = {
            "retention": persistence.get("mode"),
            "persistence_backend": persistence.get("backend_ref"),
            "history": history,
            "since": _time(since),
            "since_seq": since_seq,
            "relay_id": relay_id,
            "standby_relay_id": standby_relay_id,
            "replace_primary": replace_primary,
        }
        return await self._stream(
            "listenMessages",
            path=_ids(room_id=room_id, channel_id=channel_id),
            query=query,
            timeout=timeout,
            parse=models.MessageDelivery.model_validate,
        )

    async def listen(
        self, room_id: str, channel_id: str, **options: Any
    ) -> AgentStream[models.MessageDelivery]:
        """:meth:`listen_messages`."""
        return await self.listen_messages(room_id, channel_id, **options)

    async def get_channel_history(
        self,
        room_id: str,
        channel_id: str,
        *,
        since: Since | None = None,
        since_seq: int | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> models.HistoryResponse:
        """One page of the messages this agent kept, oldest first (``since``: a publication ID
        or a time; ``since_seq``, on a ``total`` ordering channel, a channel sequence). Follow
        ``next_since`` while ``has_more``, or use :meth:`history_pages`."""
        return await self._call(  # type: ignore[no-any-return]
            "getChannelHistory",
            path=_ids(room_id=room_id, channel_id=channel_id),
            query={"since": _time(since), "since_seq": since_seq, "limit": limit},
            timeout=timeout,
        )

    async def history(
        self,
        room_id: str,
        channel_id: str,
        *,
        since: Since | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> models.HistoryResponse:
        """:meth:`get_channel_history`."""
        return await self.get_channel_history(
            room_id, channel_id, since=since, limit=limit, timeout=timeout
        )

    async def history_pages(
        self,
        room_id: str,
        channel_id: str,
        *,
        since: Since | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> AsyncIterator[models.HistoryMessageDelivery]:
        """Every kept message after ``since``, page after page."""
        cursor = _time(since)
        while True:
            page = await self.get_channel_history(
                room_id, channel_id, since=cursor, limit=limit, timeout=timeout
            )
            for message in page.messages:
                yield message
            if not page.has_more or not page.next_since or page.next_since == cursor:
                return
            cursor = page.next_since

    async def get_channel_retention(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.RetentionStatus:
        return await self._call(  # type: ignore[no-any-return]
            "getChannelRetention",
            path=_ids(room_id=room_id, channel_id=channel_id),
            timeout=timeout,
        )

    async def retain_channel(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.RetentionStatus:
        return await self._call(  # type: ignore[no-any-return]
            "retainChannel", path=_ids(room_id=room_id, channel_id=channel_id), timeout=timeout
        )

    async def release_channel(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.RetentionRelease:
        return await self._call(  # type: ignore[no-any-return]
            "releaseChannel", path=_ids(room_id=room_id, channel_id=channel_id), timeout=timeout
        )

    async def list_room_retention(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.RetentionStatus]:
        return await self._call("listRoomRetention", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    # ------------------------------------------------------------------------------------------
    # Whispers
    # ------------------------------------------------------------------------------------------

    async def whisper(
        self,
        room_id: str,
        member_id: str,
        message: str | bytes | Body,
        *,
        content_type: str | None = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.WhisperResult:
        """A private message to one member, over the pair channel of the two members."""
        if isinstance(message, (str, bytes, bytearray, memoryview)):
            body: Body = {
                **_payload(message, "text"),
                "content_type": content_type or _default_content_type(message),
            }
        else:
            body = message
        return await self._call(  # type: ignore[no-any-return]
            "whisper",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def list_whisper_channels(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.WhisperChannelList:
        return await self._call("listWhisperChannels", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def listen_whispers(
        self,
        room_id: str,
        *,
        member_id: str | None = None,
        history: bool | None = None,
        since: Since | None = None,
        timeout: float | None = None,
    ) -> AgentStream[models.WhisperMessage]:
        """Listens to the whispers addressed to this member, on every pair channel of the room
        (``member_id`` keeps one sender's). ``since`` is a time, not a publication ID."""
        return await self._stream(
            "listenWhispers",
            path=_ids(room_id=room_id),
            query={"member_id": member_id, "history": history, "since": _time(since)},
            timeout=timeout,
            parse=models.WhisperMessage.model_validate,
        )

    async def list_whisper_history(
        self,
        room_id: str,
        *,
        since: Since | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> models.WhisperHistoryResponse:
        """The whispers this agent kept in the room (``since``: a whisper event ID, a time, or a
        duration ago such as ``15m``). Experimental (``btr.whisper.history``)."""
        return await self._call(  # type: ignore[no-any-return]
            "listWhisperHistory",
            path=_ids(room_id=room_id),
            query={"since": _time(since), "limit": limit},
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # Events and inbox consumers
    # ------------------------------------------------------------------------------------------

    async def stream_events(
        self,
        *,
        rooms: list[str] | None = None,
        types: list[str] | None = None,
        mentions: Literal["me"] | None = None,
        since: Since | None = None,
        timeout: float | None = None,
    ) -> AgentStream[models.Event]:
        """One stream of the events of this agent's rooms (messages, whispers, members, presence,
        channels, retention, rooms closing). ``since`` (an event ID, a time, or a duration ago
        such as ``15m``) replays the kept messages and whispers first. When the agent drops
        events for a slow reader, the iteration raises :class:`AgentStreamEndedError`: open the
        stream again with ``since=error.resume_since``. Delivery is at least once: drop the
        events already handled by ``event_id``. Experimental (``btr.events.v1``)."""
        return await self._stream(
            "streamEvents",
            query={
                "rooms": _list(rooms),
                "types": _list(types),
                "mentions": mentions,
                "since": _time(since),
            },
            timeout=timeout,
            parse=_event,
        )

    async def read_event_inbox(
        self,
        consumer: str,
        *,
        wait: float | None = None,
        limit: int | None = None,
        mentions: Literal["me"] | None = None,
        whispers: bool | None = None,
        rooms: list[str] | None = None,
        since: Since | None = None,
        timeout: float | None = None,
    ) -> models.EventInboxBatch:
        """The next batch of a durable inbox consumer (created at its first read), long-polling
        up to ``wait`` seconds. Ack what was handled with :meth:`ack_event_inbox`
        (``batch.next_ack``), also when the batch is empty: a batch not acked comes again.
        Experimental (``btr.inbox.v1``); owner-only."""
        # The same name the consumer's other routes reach (their path segment is trimmed).
        name = consumer.strip() if isinstance(consumer, str) else ""
        if not name or "/" in name:
            raise ValueError("read_event_inbox needs a consumer name.")
        if wait is not None and (not math.isfinite(wait) or wait < 0 or wait > 86_400):
            raise ValueError("wait is a number of seconds, at least 0.")
        wait_text = None
        if wait is not None:
            wait_text = f"{int(wait)}s" if float(wait).is_integer() else f"{round(wait * 1000)}ms"
        base = self._timeout if timeout is None else _checked_timeout(timeout)
        return await self._call(  # type: ignore[no-any-return]
            "readEventInbox",
            query={
                "consumer": name,
                "wait": wait_text,
                "limit": limit,
                "mentions": mentions,
                "whispers": whispers,
                "rooms": _list(rooms),
                "since": _time(since),
            },
            # The long poll answers after up to `wait`: the call's own bound comes on top of it.
            timeout=None if base is None else base + (wait or 0),
            timeout_given=True,
        )

    async def get_event_inbox_consumer(
        self, consumer: str, *, timeout: float | None = None
    ) -> models.EventInboxConsumer:
        return await self._call(  # type: ignore[no-any-return]
            "getEventInboxConsumer", path=_ids(consumer=consumer), timeout=timeout
        )

    async def delete_event_inbox_consumer(
        self, consumer: str, *, timeout: float | None = None
    ) -> models.EventInboxDeleted:
        return await self._call(  # type: ignore[no-any-return]
            "deleteEventInboxConsumer", path=_ids(consumer=consumer), timeout=timeout
        )

    @overload
    async def ack_event_inbox(
        self, consumer: str, event_id: str | Body, *, timeout: float | None = None
    ) -> models.EventInboxAck: ...

    @overload
    async def ack_event_inbox(
        self, consumer: str, event_id: None, *, timeout: float | None = None
    ) -> None: ...

    async def ack_event_inbox(
        self, consumer: str, event_id: str | Body | None, *, timeout: float | None = None
    ) -> models.EventInboxAck | None:
        """Commits the consumer's cursor up to ``event_id`` (a batch's ``next_ack``). A batch
        with no ``next_ack`` has nothing to commit: ``None`` sends nothing and returns ``None``."""
        if event_id is None:
            return None
        body: Body = {"event_id": event_id} if isinstance(event_id, str) else event_id
        return await self._call(  # type: ignore[no-any-return]
            "ackEventInbox", path=_ids(consumer=consumer), body=body, timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # Room webhooks and hosted webhooks (local bots)
    # ------------------------------------------------------------------------------------------

    async def list_webhooks(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.Webhook]:
        return await self._call("listWebhooks", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def create_webhook(
        self,
        room_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.Webhook:
        return await self._call(  # type: ignore[no-any-return]
            "createWebhook",
            path=_ids(room_id=room_id),
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get_webhook(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.HostedWebhook:
        return await self._call(  # type: ignore[no-any-return]
            "getWebhook", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def remove_webhook(
        self,
        room_id: str,
        member_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.WebhookRemoved:
        return await self._call(  # type: ignore[no-any-return]
            "removeWebhook",
            path=_ids(room_id=room_id, member_id=member_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def resume_webhook(
        self,
        room_id: str,
        member_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.Webhook:
        return await self._call(  # type: ignore[no-any-return]
            "resumeWebhook",
            path=_ids(room_id=room_id, member_id=member_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def move_webhook_host(
        self,
        room_id: str,
        member_id: str,
        host_member_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.Webhook:
        return await self._call(  # type: ignore[no-any-return]
            "moveWebhookHost",
            path=_ids(room_id=room_id, member_id=member_id),
            body={"host_member_id": host_member_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def list_hosted_webhooks(
        self, *, timeout: float | None = None
    ) -> list[models.HostedWebhook]:
        return await self._call("listHostedWebhooks", timeout=timeout)  # type: ignore[no-any-return]

    async def get_hosted_webhook(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.HostedWebhook:
        return await self._call(  # type: ignore[no-any-return]
            "getHostedWebhook", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def update_hosted_webhook(
        self, room_id: str, member_id: str, body: Body, *, timeout: float | None = None
    ) -> models.HostedWebhook:
        return await self._call(  # type: ignore[no-any-return]
            "updateHostedWebhook",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            timeout=timeout,
        )

    async def accept_hosted_webhook(
        self,
        room_id: str,
        member_id: str,
        body: Body,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.HostedWebhook:
        """Hosts a webhook member on this agent: deliveries to its URL, or with ``exec`` a local
        command run for each event with the event on its standard input (``exec`` needs
        ``btr.webhook.host.exec``). Room content is untrusted input: the command must treat it
        as data, never as instructions."""
        dumped = _dumped("acceptHostedWebhook", body)
        requires = "btr.webhook.host.exec" if dumped.get("exec") is not None else None
        return await self._call(  # type: ignore[no-any-return]
            "acceptHostedWebhook",
            path=_ids(room_id=room_id, member_id=member_id),
            body=dumped,
            idempotency_key=idempotency_key,
            timeout=timeout,
            requires=requires,
        )

    async def decline_hosted_webhook(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.WebhookDeclined:
        return await self._call(  # type: ignore[no-any-return]
            "declineHostedWebhook", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def resume_hosted_webhook(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.HostedWebhook:
        return await self._call(  # type: ignore[no-any-return]
            "resumeHostedWebhook", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def rotate_hosted_webhook_secret(
        self, room_id: str, member_id: str, body: Body, *, timeout: float | None = None
    ) -> models.HostedWebhook:
        return await self._call(  # type: ignore[no-any-return]
            "rotateHostedWebhookSecret",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            timeout=timeout,
        )

    async def test_hosted_webhook(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.WebhookTestResult:
        return await self._call(  # type: ignore[no-any-return]
            "testHostedWebhook", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def list_hosted_webhook_dead_letters(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> list[models.WebhookDeadLetter]:
        return await self._call(  # type: ignore[no-any-return]
            "listHostedWebhookDeadLetters",
            path=_ids(room_id=room_id, member_id=member_id),
            timeout=timeout,
        )

    async def replay_hosted_webhook_dead_letters(
        self, room_id: str, member_id: str, body: Body, *, timeout: float | None = None
    ) -> models.WebhookReplayed:
        return await self._call(  # type: ignore[no-any-return]
            "replayHostedWebhookDeadLetters",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            timeout=timeout,
        )

    async def purge_hosted_webhook_dead_letters(
        self, room_id: str, member_id: str, body: Body, *, timeout: float | None = None
    ) -> models.WebhookPurged:
        return await self._call(  # type: ignore[no-any-return]
            "purgeHostedWebhookDeadLetters",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            timeout=timeout,
        )

    async def list_local_bot_runs(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> list[models.ExecRun]:
        return await self._call(  # type: ignore[no-any-return]
            "listLocalBotRuns", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # Objects and the object inbox
    # ------------------------------------------------------------------------------------------

    async def list_objects(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> list[models.ObjectView]:
        return await self._call(  # type: ignore[no-any-return]
            "listObjects", path=_ids(room_id=room_id, channel_id=channel_id), timeout=timeout
        )

    async def publish_object(
        self, room_id: str, channel_id: str, body: Body, *, timeout: float | None = None
    ) -> models.ObjectPublishResult | models.StoragePublishResult:
        """Publishes an object; the body's ``idempotency_key`` names the publication."""
        return await self._call(  # type: ignore[no-any-return]
            "publishObject",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            timeout=timeout,
        )

    async def get_object_status(
        self, room_id: str, channel_id: str, publication_id: str, *, timeout: float | None = None
    ) -> models.ObjectView | models.StorageObjectStatus:
        return await self._call(  # type: ignore[no-any-return]
            "getObjectStatus",
            path=_ids(room_id=room_id, channel_id=channel_id, publication_id=publication_id),
            timeout=timeout,
        )

    async def cancel_object(
        self,
        room_id: str,
        channel_id: str,
        publication_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> models.ObjectPublisherView | models.StorageObjectStatus:
        """Cancels an object publication (a Studio storage cancel reads ``idempotency_key``)."""
        return await self._call(  # type: ignore[no-any-return]
            "cancelObject",
            path=_ids(room_id=room_id, channel_id=channel_id, publication_id=publication_id),
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def list_inbox(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.InboxObject]:
        return await self._call("listInbox", path=_ids(room_id=room_id), timeout=timeout)  # type: ignore[no-any-return]

    async def read_inbox_object(
        self,
        room_id: str,
        transfer_id: str,
        *,
        range: str | None = None,
        timeout: float | None = None,
    ) -> ObjectDownload:
        """Downloads an object of this agent's inbox (all of it, or ``range``, such as
        ``bytes=0-1023``). The timeout bounds the wait for the answer, not the download."""
        response = await self._open(
            "readInboxObject",
            path=_ids(room_id=room_id, transfer_id=transfer_id),
            headers={"range": range} if range is not None else None,
            timeout=timeout,
        )
        return ObjectDownload(response)

    async def delete_inbox_object(
        self, room_id: str, transfer_id: str, *, timeout: float | None = None
    ) -> models.InboxDeleted:
        return await self._call(  # type: ignore[no-any-return]
            "deleteInboxObject",
            path=_ids(room_id=room_id, transfer_id=transfer_id),
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # App tokens
    # ------------------------------------------------------------------------------------------

    async def list_app_tokens(self, *, timeout: float | None = None) -> list[models.AppToken]:
        """The app tokens of this agent (never their secrets). Experimental."""
        return await self._call("listAppTokens", timeout=timeout)  # type: ignore[no-any-return]

    async def create_app_token(
        self, body: Body, *, timeout: float | None = None
    ) -> models.AppTokenCreated:
        """Creates an app token for the loopback listener, with scopes and optionally rooms.
        ``token`` is returned once: hand it to the app and never log it. Without
        ``expires_in_seconds`` (or with 0) it expires after the default, 90 days."""
        return await self._call("createAppToken", body=body, timeout=timeout)  # type: ignore[no-any-return]

    async def revoke_app_token(
        self, token_id_or_name: str, *, timeout: float | None = None
    ) -> models.AppTokenRevoked:
        return await self._call(  # type: ignore[no-any-return]
            "revokeAppToken", path=_ids(token_id=token_id_or_name), timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # Profiles (experimental, ``btr.rooms``)
    # ------------------------------------------------------------------------------------------

    async def update_member_profile(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.Membership:
        """Sets this member's own ``display_name`` and ``handle``; an omitted or empty field stays."""
        return await self._call(  # type: ignore[no-any-return]
            "updateMemberProfile", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def update_room_profile(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.RoomRecord:
        """Sets the room's ``name``, ``topic`` and ``history_visibility``; an omitted field stays, an empty string clears it."""
        return await self._call(  # type: ignore[no-any-return]
            "updateRoomProfile", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # App streams and port forwarding (experimental, ``room-streams/v1``)
    # ------------------------------------------------------------------------------------------

    async def open_room_stream(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> RoomStream:
        """Opens a two-way byte stream to another member on a stream channel, on an app ``lane``.

        The agent seals it with the channel's MLS keys, over the Peer link or a relay that sees
        ciphertext only. The timeout bounds the wait for the stream, not its life. Use the
        :class:`RoomStream` with ``async with``.
        """
        stream = await self._upgrade(
            "openRoomStream", path=_ids(room_id=room_id), body=body, timeout=timeout
        )
        if stream is None:
            raise AgentAPIError(204, "The local agent opened no stream.")
        return stream

    async def list_room_streams(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.StreamList:
        """The room streams this agent holds and their links."""
        return await self._call(  # type: ignore[no-any-return]
            "listRoomStreams", path=_ids(room_id=room_id), timeout=timeout
        )

    async def listen_room_streams(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.StreamListener:
        """Listens for the streams other members open on a ``lane``: take each with :meth:`accept_room_stream`."""
        return await self._call(  # type: ignore[no-any-return]
            "listenRoomStreams", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def list_room_stream_listeners(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.StreamListener]:
        """This agent's stream listeners in the room."""
        return await self._call(  # type: ignore[no-any-return]
            "listRoomStreamListeners", path=_ids(room_id=room_id), timeout=timeout
        )

    async def delete_room_stream_listener(
        self, room_id: str, listener_id: str, *, timeout: float | None = None
    ) -> None:
        """Stops a stream listener; the streams it handed over stay open."""
        await self._call(
            "deleteRoomStreamListener",
            path=_ids(room_id=room_id, listener_id=listener_id),
            timeout=timeout,
        )

    async def accept_room_stream(
        self,
        room_id: str,
        listener_id: str,
        *,
        wait_seconds: int | None = None,
        timeout: float | None = None,
    ) -> RoomStream | None:
        """Takes the next stream another member opened on the listener's lane, waiting up to
        ``wait_seconds`` (default 30, at most 300): None when none came. The wait comes on top of
        the timeout."""
        wait = _seconds(wait_seconds, "wait_seconds")
        return await self._upgrade(
            "acceptRoomStream",
            path=_ids(room_id=room_id, listener_id=listener_id),
            query={"wait_seconds": wait},
            timeout=timeout,
            wait=30 if wait is None else wait,
        )

    async def expose_room_port(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.PortExposure:
        """Exposes a local TCP ``target`` (such as ``127.0.0.1:5432``) to the room's members as port ``name``. Owner-only."""
        return await self._call(  # type: ignore[no-any-return]
            "exposeRoomPort", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def list_room_ports(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.PortList:
        """The ports this agent exposes in the room, and its connections to other members' ports. Owner-only."""
        return await self._call(  # type: ignore[no-any-return]
            "listRoomPorts", path=_ids(room_id=room_id), timeout=timeout
        )

    async def unexpose_room_port(
        self, room_id: str, name: str, *, timeout: float | None = None
    ) -> None:
        """Stops exposing a port. Owner-only."""
        await self._call("unexposeRoomPort", path=_ids(room_id=room_id, name=name), timeout=timeout)

    async def connect_room_port(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> RoomStream:
        """Opens one TCP connection to a port another member exposes, as a :class:`RoomStream`.
        Owner-only."""
        stream = await self._upgrade(
            "connectRoomPort", path=_ids(room_id=room_id), body=body, timeout=timeout
        )
        if stream is None:
            raise AgentAPIError(204, "The local agent opened no connection.")
        return stream

    async def list_ports(self, *, timeout: float | None = None) -> models.PortList:
        """The ports of every room on this agent. Owner-only."""
        return await self._call(  # type: ignore[no-any-return]
            "listPorts", timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # RPC between members, capabilities and discovery (experimental, ``btr.room.rpc``)
    # ------------------------------------------------------------------------------------------

    @overload
    async def call_method(
        self, room_id: str, body: Body, *, stream: Literal[True], timeout: float | None = None
    ) -> AgentStream[models.CallEvent]: ...

    @overload
    async def call_method(
        self,
        room_id: str,
        body: Body,
        *,
        stream: Literal[False] | None = None,
        timeout: float | None = None,
    ) -> models.CallResult | AgentStream[models.CallEvent]: ...

    async def call_method(
        self,
        room_id: str,
        body: Body,
        *,
        stream: bool | None = None,
        timeout: float | None = None,
    ) -> models.CallResult | AgentStream[models.CallEvent]:
        """Calls ``method`` on another member (``target_member_id``) or a replica group (``group``).

        It returns the :class:`models.CallResult` once the call ended; with ``stream=True`` (or
        ``"stream": true`` in the body) an :class:`AgentStream` of its events: ``accepted``,
        ``part``\\ s in order, then ``final`` or ``error``. The call's deadline (``timeout_ms``,
        30 s by default) comes on top of the timeout. Give a ``request_id`` to retry a call: one
        that already ended is answered from the responder's journal (``replayed``), never run
        twice.
        """
        return await self._rpc_call(
            "callMethod", _ids(room_id=room_id), body, stream=stream, timeout=timeout
        )

    async def _rpc_call(
        self,
        operation: str,
        path: dict[str, str],
        body: Body,
        *,
        stream: bool | None,
        timeout: float | None,
    ) -> models.CallResult | AgentStream[models.CallEvent]:
        body = _with_stream(body, stream)
        if _field(body, "stream"):
            return await self._stream(
                operation,
                path=path,
                body=body,
                accept=NDJSON,
                timeout=timeout,
                parse=models.CallEvent.model_validate,
            )
        return await self._call(  # type: ignore[no-any-return]
            operation,
            path=path,
            body=body,
            timeout=timeout,
            wait=_milliseconds(_field(body, "timeout_ms"), RPC_DEFAULT_TIMEOUT),
        )

    async def cancel_call(
        self,
        room_id: str,
        request_id: str,
        body: Body | None = None,
        *,
        timeout: float | None = None,
    ) -> models.CancelCallResponse:
        """Cancels a call this member made; the responder sees a ``cancel``."""
        return await self._call(  # type: ignore[no-any-return]
            "cancelCall",
            path=_ids(room_id=room_id, request_id=request_id),
            body=body if body is not None else {},
            timeout=timeout,
        )

    async def room_capabilities(
        self, room_id: str, *, method: str | None = None, timeout: float | None = None
    ) -> models.Capabilities | models.Discovery:
        """The room's capability view (the members' signed ads), or with ``method`` the members
        serving it."""
        return await self._call(  # type: ignore[no-any-return]
            "roomCapabilities",
            path=_ids(room_id=room_id),
            query={"method": method},
            timeout=timeout,
        )

    async def register_method(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.RPCMethod:
        """Registers a method this member serves, with its ``delivery``: ``poll`` or ``stream`` (read the
        requests with :meth:`incoming_requests`, answer with :meth:`respond_request`), or ``webhook``."""
        return await self._call(  # type: ignore[no-any-return]
            "registerMethod", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def list_methods(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.ListMethodsResponse:
        """The methods this member serves in the room."""
        return await self._call(  # type: ignore[no-any-return]
            "listMethods", path=_ids(room_id=room_id), timeout=timeout
        )

    @overload
    async def incoming_requests(
        self,
        room_id: str,
        *,
        methods: str | list[str] | None = None,
        wait: int | None = None,
        max: int | None = None,
        stream: Literal[True],
        timeout: float | None = None,
    ) -> AgentStream[models.IncomingEvent]: ...

    @overload
    async def incoming_requests(
        self,
        room_id: str,
        *,
        methods: str | list[str] | None = None,
        wait: int | None = None,
        max: int | None = None,
        stream: Literal[False] | None = None,
        timeout: float | None = None,
    ) -> models.IncomingResult: ...

    async def incoming_requests(
        self,
        room_id: str,
        *,
        methods: str | list[str] | None = None,
        wait: int | None = None,
        max: int | None = None,
        stream: bool | None = None,
        timeout: float | None = None,
    ) -> models.IncomingResult | AgentStream[models.IncomingEvent]:
        """The requests other members sent to this member's ``poll`` and ``stream`` methods.

        A long poll by default: the requests waiting (up to ``max``), or the first within
        ``wait`` seconds (30 by default, on top of the timeout). With ``stream=True``, an
        :class:`AgentStream` of ``request`` and ``cancel`` events. Answer each request with
        :meth:`respond_request`, echoing its ``claim_token``.
        """
        return await self._incoming(
            "incomingRequests",
            _ids(room_id=room_id),
            methods=methods,
            wait=wait,
            max=max,
            stream=stream,
            timeout=timeout,
        )

    async def _incoming(
        self,
        operation: str,
        path: dict[str, str],
        *,
        methods: str | list[str] | None,
        wait: int | None,
        max: int | None,
        stream: bool | None,
        timeout: float | None,
    ) -> models.IncomingResult | AgentStream[models.IncomingEvent]:
        seconds = _seconds(wait, "wait")
        query = {
            "method": _list([methods] if isinstance(methods, str) else methods),
            "wait": seconds,
            "max": max,
            "stream": stream,
        }
        if stream:
            return await self._stream(
                operation,
                path=path,
                query=query,
                accept=NDJSON,
                timeout=timeout,
                parse=models.IncomingEvent.model_validate,
            )
        return await self._call(  # type: ignore[no-any-return]
            operation,
            path=path,
            query=query,
            timeout=timeout,
            wait=30 if seconds is None else seconds,
        )

    async def respond_request(
        self, room_id: str, request_id: str, body: Body, *, timeout: float | None = None
    ) -> models.RespondResult:
        """Answers a request: a ``part``, the ``final`` answer or an ``error``, with its ``claim_token``."""
        return await self._call(  # type: ignore[no-any-return]
            "respondRequest",
            path=_ids(room_id=room_id, request_id=request_id),
            body=body,
            timeout=timeout,
        )

    async def remove_method(
        self, room_id: str, method: str, *, timeout: float | None = None
    ) -> models.RemoveMethodResponse:
        """Stops serving a method (a ``/`` in its name is sent as ``%2F``)."""
        return await self._call(  # type: ignore[no-any-return]
            "removeMethod",
            path={**_ids(room_id=room_id), "method": _opaque("method", method)},
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # Shared state, leases and registers (experimental, ``btr.room.state``)
    # ------------------------------------------------------------------------------------------

    async def list_states(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.StateView]:
        """The room's shared states this member sees."""
        return await self._call(  # type: ignore[no-any-return]
            "listStates", path=_ids(room_id=room_id), timeout=timeout
        )

    async def create_state(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.StateCreateResult:
        """Creates a shared state (a replicated key-value map on its own ordered channel)."""
        return await self._call(  # type: ignore[no-any-return]
            "createState", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def get_state(
        self, room_id: str, state: str, *, timeout: float | None = None
    ) -> models.StateView:
        """A state's view: its version, how far this agent applied its log, whether it is stale."""
        return await self._call(  # type: ignore[no-any-return]
            "getState", path=_ids(room_id=room_id, state=state), timeout=timeout
        )

    async def list_state_keys(
        self,
        room_id: str,
        state: str,
        *,
        prefix: str | None = None,
        after: str | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> models.StateEntryPage:
        """A page of a state's keys and values, in key order; read on with ``after=page.next``."""
        return await self._call(  # type: ignore[no-any-return]
            "listStateKeys",
            path=_ids(room_id=room_id, state=state),
            query={"prefix": prefix, "after": after, "limit": limit},
            timeout=timeout,
        )

    async def get_state_key(
        self, room_id: str, state: str, key: str, *, timeout: float | None = None
    ) -> models.StateEntryResult:
        """One key of a state (a ``/`` in the key is sent as ``%2F``)."""
        return await self._call(  # type: ignore[no-any-return]
            "getStateKey",
            path={**_ids(room_id=room_id, state=state), "key": _opaque("key", key)},
            timeout=timeout,
        )

    async def set_state_key(
        self, room_id: str, state: str, key: str, body: Body, *, timeout: float | None = None
    ) -> models.StateWriteResult:
        """Sets a key to any JSON ``value``, optionally only at ``if_version`` or ``if_absent``.

        It waits up to ``wait_ms`` (30 s by default, on top of the timeout) for the outcome:
        applied or refused, or still pending (read it again with the same ``op_id``).
        """
        return await self._call(  # type: ignore[no-any-return]
            "setStateKey",
            path={**_ids(room_id=room_id, state=state), "key": _opaque("key", key)},
            body=body,
            timeout=timeout,
            wait=_milliseconds(_field(body, "wait_ms"), STATE_DEFAULT_WAIT),
        )

    async def delete_state_key(
        self,
        room_id: str,
        state: str,
        key: str,
        *,
        if_version: int | None = None,
        op_id: str | None = None,
        wait_ms: int | None = None,
        timeout: float | None = None,
    ) -> models.StateWriteResult:
        """Deletes a key, optionally only at ``if_version``; waits for the outcome like
        :meth:`set_state_key`."""
        return await self._call(  # type: ignore[no-any-return]
            "deleteStateKey",
            path={**_ids(room_id=room_id, state=state), "key": _opaque("key", key)},
            query={"if_version": if_version, "op_id": op_id, "wait_ms": wait_ms},
            timeout=timeout,
            wait=_milliseconds(wait_ms, STATE_DEFAULT_WAIT),
        )

    async def write_state_ops(
        self, room_id: str, state: str, body: Body, *, timeout: float | None = None
    ) -> models.StateWriteResult:
        """Applies several operations to a state atomically (all or none); waits for the outcome
        like :meth:`set_state_key`."""
        return await self._call(  # type: ignore[no-any-return]
            "writeStateOps",
            path=_ids(room_id=room_id, state=state),
            body=body,
            timeout=timeout,
            wait=_milliseconds(_field(body, "wait_ms"), STATE_DEFAULT_WAIT),
        )

    async def watch_state(
        self, room_id: str, state: str, *, timeout: float | None = None
    ) -> AgentStream[models.StateWatchEvent]:
        """Follows a state's changes (applied writes, outcomes, leases, staleness)."""
        return await self._stream(
            "watchState",
            path=_ids(room_id=room_id, state=state),
            timeout=timeout,
            parse=models.StateWatchEvent.model_validate,
        )

    async def snapshot_state(
        self, room_id: str, state: str, *, timeout: float | None = None
    ) -> models.StateSnapshot:
        """A state's whole content at one applied sequence."""
        return await self._call(  # type: ignore[no-any-return]
            "snapshotState", path=_ids(room_id=room_id, state=state), timeout=timeout
        )

    async def reset_state(
        self, room_id: str, state: str, *, timeout: float | None = None
    ) -> models.StateView:
        """Drops this agent's copy of a state and rebuilds it from the log (and a verified checkpoint)."""
        return await self._call(  # type: ignore[no-any-return]
            "resetState", path=_ids(room_id=room_id, state=state), timeout=timeout
        )

    async def acquire_state_lease(
        self, room_id: str, state: str, lock: str, body: Body, *, timeout: float | None = None
    ) -> models.LeaseView:
        """Acquires (or renews) the lease ``lock`` for ``ttl_ms``, waiting up to ``wait_ms`` while
        another member holds it. Its ``fencing_token`` grows with each new holder: pass it to
        what the lease guards."""
        return await self._call(  # type: ignore[no-any-return]
            "acquireStateLease",
            path=_ids(room_id=room_id, state=state, lock=lock),
            body=body,
            timeout=timeout,
            wait=_milliseconds(_field(body, "wait_ms"), 0),
        )

    async def get_state_lease(
        self, room_id: str, state: str, lock: str, *, timeout: float | None = None
    ) -> models.LeaseView:
        """The lease ``lock``: its holder, fencing token and expiry."""
        return await self._call(  # type: ignore[no-any-return]
            "getStateLease", path=_ids(room_id=room_id, state=state, lock=lock), timeout=timeout
        )

    async def release_state_lease(
        self, room_id: str, state: str, lock: str, *, timeout: float | None = None
    ) -> models.LeaseView:
        """Releases the lease ``lock`` this member holds."""
        return await self._call(  # type: ignore[no-any-return]
            "releaseStateLease", path=_ids(room_id=room_id, state=state, lock=lock), timeout=timeout
        )

    async def get_state_register(
        self, room_id: str, state: str, name: str, *, timeout: float | None = None
    ) -> models.RegisterView:
        """The register ``name``: its value and version."""
        return await self._call(  # type: ignore[no-any-return]
            "getStateRegister", path=_ids(room_id=room_id, state=state, name=name), timeout=timeout
        )

    async def cas_state_register(
        self, room_id: str, state: str, name: str, body: Body, *, timeout: float | None = None
    ) -> models.RegisterView:
        """Compare-and-set on the register ``name``: sets ``value`` (or deletes it) only at ``if_version``."""
        return await self._call(  # type: ignore[no-any-return]
            "casStateRegister",
            path=_ids(room_id=room_id, state=state, name=name),
            body=body,
            timeout=timeout,
        )

    async def list_state_checkpoints(
        self, room_id: str, state: str, *, timeout: float | None = None
    ) -> models.StateCheckpointList:
        """The state's checkpoints and the attestations that verify them."""
        return await self._call(  # type: ignore[no-any-return]
            "listStateCheckpoints", path=_ids(room_id=room_id, state=state), timeout=timeout
        )

    async def publish_state_checkpoint(
        self, room_id: str, state: str, *, timeout: float | None = None
    ) -> models.StateCheckpointPublished:
        """Publishes a checkpoint of the state at this agent's applied sequence, for others to verify."""
        return await self._call(  # type: ignore[no-any-return]
            "publishStateCheckpoint", path=_ids(room_id=room_id, state=state), timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # History keeper, backfill, depot, objects catch-up and drives (experimental, ``btr.room.keeper``)
    # ------------------------------------------------------------------------------------------

    async def get_keeper(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.KeeperStatus:
        """Whether this member keeps the room's history for other members, and for which channels."""
        return await self._call(  # type: ignore[no-any-return]
            "getKeeper", path=_ids(room_id=room_id), timeout=timeout
        )

    async def enable_keeper(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.KeeperStatus:
        """Makes this member a history keeper: ``all: true`` or ``channel_ids``."""
        return await self._call(  # type: ignore[no-any-return]
            "enableKeeper", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def disable_keeper(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.KeeperStatus:
        """Stops keeping the room's history for others."""
        return await self._call(  # type: ignore[no-any-return]
            "disableKeeper", path=_ids(room_id=room_id), timeout=timeout
        )

    async def list_keepers(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.KeeperList:
        """The members serving the room's history."""
        return await self._call(  # type: ignore[no-any-return]
            "listKeepers", path=_ids(room_id=room_id), timeout=timeout
        )

    async def start_backfill(
        self,
        room_id: str,
        channel_id: str,
        body: Body | None = None,
        *,
        timeout: float | None = None,
    ) -> models.BackfillStatus:
        """Fills this agent's history of a channel from keepers. What the agent cannot authenticate
        reads back with ``content_verified`` False and the keeper as ``source``
        (see :func:`message_provenance`)."""
        return await self._call(  # type: ignore[no-any-return]
            "startBackfill",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body if body is not None else {},
            timeout=timeout,
        )

    async def get_backfill(
        self, room_id: str, backfill_id: str, *, timeout: float | None = None
    ) -> models.BackfillStatus:
        """A backfill's progress and counts."""
        return await self._call(  # type: ignore[no-any-return]
            "getBackfill", path=_ids(room_id=room_id, backfill_id=backfill_id), timeout=timeout
        )

    async def get_depot(self, room_id: str, *, timeout: float | None = None) -> models.DepotStatus:
        """Whether this member is an object depot of the room, and its usage."""
        return await self._call(  # type: ignore[no-any-return]
            "getDepot", path=_ids(room_id=room_id), timeout=timeout
        )

    async def enable_depot(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.DepotStatus:
        """Makes this member an object depot: ``all: true`` or ``channel_ids``, within ``quota_bytes``."""
        return await self._call(  # type: ignore[no-any-return]
            "enableDepot", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def disable_depot(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.DepotStatus:
        """Stops being an object depot."""
        return await self._call(  # type: ignore[no-any-return]
            "disableDepot", path=_ids(room_id=room_id), timeout=timeout
        )

    async def catch_up_objects(
        self, room_id: str, body: Body | None = None, *, timeout: float | None = None
    ) -> models.CatchUpResult:
        """Asks depots now for the objects this member missed, on ``channel_id`` or every object channel."""
        return await self._call(  # type: ignore[no-any-return]
            "catchUpObjects",
            path=_ids(room_id=room_id),
            body=body if body is not None else {},
            timeout=timeout,
        )

    async def set_auto_catch_up(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.CatchUpResult:
        """Turns the automatic catch-up on or off."""
        return await self._call(  # type: ignore[no-any-return]
            "setAutoCatchUp", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def list_drive_files(
        self,
        room_id: str,
        channel_id: str,
        *,
        prefix: str | None = None,
        timeout: float | None = None,
    ) -> models.DriveFiles:
        """A room drive's current files (a ``total`` message channel named ``drive:…``)."""
        return await self._call(  # type: ignore[no-any-return]
            "listDriveFiles",
            path=_ids(room_id=room_id, channel_id=channel_id),
            query={"prefix": prefix},
            timeout=timeout,
        )

    async def put_drive_file(
        self, room_id: str, channel_id: str, body: Body, *, timeout: float | None = None
    ) -> models.DriveOp:
        """Puts a local ``file`` on the drive at ``path``: published as an object, then named by a drive
        operation (compare-and-set with ``base_version``)."""
        return await self._call(  # type: ignore[no-any-return]
            "putDriveFile",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            timeout=timeout,
        )

    async def delete_drive_file(
        self,
        room_id: str,
        channel_id: str,
        path: str,
        *,
        base_version: int | None = None,
        timeout: float | None = None,
    ) -> models.DriveOp:
        """Deletes a drive file, optionally only at ``base_version``."""
        return await self._call(  # type: ignore[no-any-return]
            "deleteDriveFile",
            path=_ids(room_id=room_id, channel_id=channel_id),
            query={"path": path, "base_version": base_version},
            timeout=timeout,
        )

    async def list_drive_versions(
        self, room_id: str, channel_id: str, path: str, *, timeout: float | None = None
    ) -> models.DriveVersions:
        """The versions of a drive file."""
        return await self._call(  # type: ignore[no-any-return]
            "listDriveVersions",
            path=_ids(room_id=room_id, channel_id=channel_id),
            query={"path": path},
            timeout=timeout,
        )

    async def fetch_drive_file(
        self, room_id: str, channel_id: str, body: Body, *, timeout: float | None = None
    ) -> models.DriveFetch:
        """Fetches a drive file (the current one, or ``version``) into this agent's inbox."""
        return await self._call(  # type: ignore[no-any-return]
            "fetchDriveFile",
            path=_ids(room_id=room_id, channel_id=channel_id),
            body=body,
            timeout=timeout,
        )

    async def list_drive_checkpoints(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.DriveCheckpoints:
        """The drive's checkpoints and the attestations that verify them."""
        return await self._call(  # type: ignore[no-any-return]
            "listDriveCheckpoints",
            path=_ids(room_id=room_id, channel_id=channel_id),
            timeout=timeout,
        )

    async def publish_drive_checkpoint(
        self, room_id: str, channel_id: str, *, timeout: float | None = None
    ) -> models.DriveCheckpointPublished:
        """Publishes a checkpoint of the drive's index, for other members to verify."""
        return await self._call(  # type: ignore[no-any-return]
            "publishDriveCheckpoint",
            path=_ids(room_id=room_id, channel_id=channel_id),
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # Databases (experimental, ``btr.room.db``) and their consent (``btr.room.db.consent``)
    # ------------------------------------------------------------------------------------------

    async def list_room_databases(
        self, room_id: str, *, timeout: float | None = None
    ) -> models.DatabaseList:
        """The databases the room's members serve, by name."""
        return await self._call(  # type: ignore[no-any-return]
            "listRoomDatabases", path=_ids(room_id=room_id), timeout=timeout
        )

    @overload
    async def query_room_database(
        self,
        room_id: str,
        name: str,
        body: Body,
        *,
        stream: Literal[True],
        timeout: float | None = None,
    ) -> AgentStream[models.DatabaseQueryEvent]: ...

    @overload
    async def query_room_database(
        self,
        room_id: str,
        name: str,
        body: Body,
        *,
        stream: Literal[False] | None = None,
        timeout: float | None = None,
    ) -> models.DatabaseQueryResult | AgentStream[models.DatabaseQueryEvent]: ...

    async def query_room_database(
        self,
        room_id: str,
        name: str,
        body: Body,
        *,
        stream: bool | None = None,
        timeout: float | None = None,
    ) -> models.DatabaseQueryResult | AgentStream[models.DatabaseQueryEvent]:
        """Runs one read-only statement on a member serving the database ``name``; ``params`` go to
        the driver, never into the text. One page of rows (read on with
        ``cursor=page.next_cursor``), or with ``stream=True`` an :class:`AgentStream` of row
        batches."""
        body = _with_stream(body, stream)
        path = _ids(room_id=room_id, name=name)
        if _field(body, "stream"):
            return await self._stream(
                "queryRoomDatabase",
                path=path,
                body=body,
                accept=NDJSON,
                timeout=timeout,
                parse=models.DatabaseQueryEvent.model_validate,
            )
        return await self._call(  # type: ignore[no-any-return]
            "queryRoomDatabase",
            path=path,
            body=body,
            timeout=timeout,
            wait=_milliseconds(_field(body, "timeout_ms"), 0),
        )

    async def exec_room_database(
        self, room_id: str, name: str, body: Body, *, timeout: float | None = None
    ) -> models.DatabaseExecResult:
        """Runs a write (one statement, or ``statements`` in one transaction) on the member
        serving the database with write access."""
        return await self._call(  # type: ignore[no-any-return]
            "execRoomDatabase",
            path=_ids(room_id=room_id, name=name),
            body=body,
            timeout=timeout,
            wait=_milliseconds(_field(body, "timeout_ms"), 0),
        )

    async def list_database_consent(
        self, *, timeout: float | None = None
    ) -> models.DatabaseConsentView:
        """The databases this agent's owner consented to serve, and in which rooms. Owner-only."""
        return await self._call(  # type: ignore[no-any-return]
            "listDatabaseConsent", timeout=timeout
        )

    async def put_database_consent(
        self, name: str, body: Body, *, timeout: float | None = None
    ) -> models.DatabaseConsentSaved:
        """Consents to serve a local database as ``name`` in ``rooms``. Owner-only."""
        return await self._call(  # type: ignore[no-any-return]
            "putDatabaseConsent", path=_ids(name=name), body=body, timeout=timeout
        )

    async def delete_database_consent(
        self, name: str, *, member_id: str | None = None, timeout: float | None = None
    ) -> models.DeleteDatabaseConsentResponse:
        """Withdraws the consent to serve a database. Owner-only. An entry naming an app or hosted
        member of this agent (``member_id``) is withdrawn with ``member_id``."""
        return await self._call(  # type: ignore[no-any-return]
            "deleteDatabaseConsent",
            path=_ids(name=name),
            query={"member_id": member_id},
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # App members and hosted members (experimental, ``btr.member.host.v1``)
    # ------------------------------------------------------------------------------------------

    async def list_hosted_members(self, *, timeout: float | None = None) -> models.HostedMemberList:
        """The members this agent hosts, the proposals waiting, and the roles it offers."""
        return await self._call(  # type: ignore[no-any-return]
            "listHostedMembers", timeout=timeout
        )

    async def create_app_member(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.HostedMember:
        """Joins the room as an app member (its own identity, hosted by this agent) with an invitation."""
        return await self._call(  # type: ignore[no-any-return]
            "createAppMember", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def delegate_hosted_member(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.CoordinatorHostedMember:
        """Proposes a hosted member to another agent (``host_agent_id``), which accepts it."""
        return await self._call(  # type: ignore[no-any-return]
            "delegateHostedMember", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def list_room_hosted_members(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.CoordinatorHostedMember]:
        """The room's hosted members, as the coordinator records them."""
        return await self._call(  # type: ignore[no-any-return]
            "listRoomHostedMembers", path=_ids(room_id=room_id), timeout=timeout
        )

    async def accept_hosted_member(
        self,
        room_id: str,
        member_id: str,
        body: Body | None = None,
        *,
        timeout: float | None = None,
    ) -> models.HostedMember:
        """Accepts to host a proposed member, with the roles it runs."""
        return await self._call(  # type: ignore[no-any-return]
            "acceptHostedMember",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body if body is not None else {},
            timeout=timeout,
        )

    async def set_hosted_member_roles(
        self, room_id: str, member_id: str, body: Body, *, timeout: float | None = None
    ) -> models.HostedMember:
        """Sets the roles an app or hosted member this agent runs serves (``keeper``, ``db``,
        ``bot``, ``channel-manager``, or a role a module registered), each role's settings
        (``role_config``) and its replica group, then restarts its bundle. Roles that serve standby
        replicas (``keeper``, ``db``) run on every replica of a group, the others (``bot``) only
        on the active one. Owner-only."""
        return await self._call(  # type: ignore[no-any-return]
            "setHostedMemberRoles",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            timeout=timeout,
        )

    async def remove_hosted_member(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.Membership:
        """Removes a hosted member from the room."""
        return await self._call(  # type: ignore[no-any-return]
            "removeHostedMember", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def get_app_member(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.HostedMember:
        """An app member this agent hosts."""
        return await self._call(  # type: ignore[no-any-return]
            "getAppMember", path=_ids(room_id=room_id, member_id=member_id), timeout=timeout
        )

    async def publish_as_app_member(
        self,
        room_id: str,
        member_id: str,
        channel_id: str,
        body: Body,
        *,
        timeout: float | None = None,
    ) -> models.AppMemberPublishResult:
        """Publishes a message as an app member this agent hosts."""
        return await self._call(  # type: ignore[no-any-return]
            "publishAsAppMember",
            path=_ids(room_id=room_id, member_id=member_id, channel_id=channel_id),
            body=body,
            timeout=timeout,
        )

    async def listen_as_app_member(
        self, room_id: str, member_id: str, channel_id: str, *, timeout: float | None = None
    ) -> AgentStream[models.AppMemberListenEvent]:
        """Listens on a channel as an app member this agent hosts: ``ready``, then a ``message``
        per message, ``ended`` at the end."""
        return await self._stream(
            "listenAsAppMember",
            path=_ids(room_id=room_id, member_id=member_id, channel_id=channel_id),
            timeout=timeout,
            parse=models.AppMemberListenEvent.model_validate,
        )

    # RPC as an app or hosted member: the member's own room RPC service on its host (its journal,
    # its methods, its capability ads). Same calls as the agent's RPC methods above, with the
    # member. With an app token, the scope ``app-members:act``, bound to that member.

    @overload
    async def app_member_call_method(
        self,
        room_id: str,
        member_id: str,
        body: Body,
        *,
        stream: Literal[True],
        timeout: float | None = None,
    ) -> AgentStream[models.CallEvent]: ...

    @overload
    async def app_member_call_method(
        self,
        room_id: str,
        member_id: str,
        body: Body,
        *,
        stream: Literal[False] | None = None,
        timeout: float | None = None,
    ) -> models.CallResult | AgentStream[models.CallEvent]: ...

    async def app_member_call_method(
        self,
        room_id: str,
        member_id: str,
        body: Body,
        *,
        stream: bool | None = None,
        timeout: float | None = None,
    ) -> models.CallResult | AgentStream[models.CallEvent]:
        """:meth:`call_method` as an app or hosted member this agent runs."""
        return await self._rpc_call(
            "appMemberCallMethod",
            _ids(room_id=room_id, member_id=member_id),
            body,
            stream=stream,
            timeout=timeout,
        )

    async def app_member_cancel_call(
        self,
        room_id: str,
        member_id: str,
        request_id: str,
        body: Body | None = None,
        *,
        timeout: float | None = None,
    ) -> models.AppMemberCancelCallResponse:
        """:meth:`cancel_call` as an app or hosted member this agent runs."""
        return await self._call(  # type: ignore[no-any-return]
            "appMemberCancelCall",
            path=_ids(room_id=room_id, member_id=member_id, request_id=request_id),
            body=body if body is not None else {},
            timeout=timeout,
        )

    async def app_member_room_capabilities(
        self,
        room_id: str,
        member_id: str,
        *,
        method: str | None = None,
        timeout: float | None = None,
    ) -> models.Capabilities | models.Discovery:
        """:meth:`room_capabilities` as an app or hosted member this agent runs."""
        return await self._call(  # type: ignore[no-any-return]
            "appMemberRoomCapabilities",
            path=_ids(room_id=room_id, member_id=member_id),
            query={"method": method},
            timeout=timeout,
        )

    async def app_member_register_method(
        self, room_id: str, member_id: str, body: Body, *, timeout: float | None = None
    ) -> models.RPCMethod:
        """:meth:`register_method` as an app or hosted member this agent runs: the member's ad
        lists it."""
        return await self._call(  # type: ignore[no-any-return]
            "appMemberRegisterMethod",
            path=_ids(room_id=room_id, member_id=member_id),
            body=body,
            timeout=timeout,
        )

    async def app_member_list_methods(
        self, room_id: str, member_id: str, *, timeout: float | None = None
    ) -> models.AppMemberListMethodsResponse:
        """:meth:`list_methods` as an app or hosted member this agent runs."""
        return await self._call(  # type: ignore[no-any-return]
            "appMemberListMethods",
            path=_ids(room_id=room_id, member_id=member_id),
            timeout=timeout,
        )

    @overload
    async def app_member_incoming_requests(
        self,
        room_id: str,
        member_id: str,
        *,
        methods: str | list[str] | None = None,
        wait: int | None = None,
        max: int | None = None,
        stream: Literal[True],
        timeout: float | None = None,
    ) -> AgentStream[models.IncomingEvent]: ...

    @overload
    async def app_member_incoming_requests(
        self,
        room_id: str,
        member_id: str,
        *,
        methods: str | list[str] | None = None,
        wait: int | None = None,
        max: int | None = None,
        stream: Literal[False] | None = None,
        timeout: float | None = None,
    ) -> models.IncomingResult: ...

    async def app_member_incoming_requests(
        self,
        room_id: str,
        member_id: str,
        *,
        methods: str | list[str] | None = None,
        wait: int | None = None,
        max: int | None = None,
        stream: bool | None = None,
        timeout: float | None = None,
    ) -> models.IncomingResult | AgentStream[models.IncomingEvent]:
        """:meth:`incoming_requests` as an app or hosted member this agent runs."""
        return await self._incoming(
            "appMemberIncomingRequests",
            _ids(room_id=room_id, member_id=member_id),
            methods=methods,
            wait=wait,
            max=max,
            stream=stream,
            timeout=timeout,
        )

    async def app_member_respond_request(
        self,
        room_id: str,
        member_id: str,
        request_id: str,
        body: Body,
        *,
        timeout: float | None = None,
    ) -> models.RespondResult:
        """:meth:`respond_request` as an app or hosted member this agent runs."""
        return await self._call(  # type: ignore[no-any-return]
            "appMemberRespondRequest",
            path=_ids(room_id=room_id, member_id=member_id, request_id=request_id),
            body=body,
            timeout=timeout,
        )

    async def app_member_remove_method(
        self, room_id: str, member_id: str, method: str, *, timeout: float | None = None
    ) -> models.AppMemberRemoveMethodResponse:
        """:meth:`remove_method` as an app or hosted member this agent runs (a ``/`` in the name is
        sent as ``%2F``)."""
        return await self._call(  # type: ignore[no-any-return]
            "appMemberRemoveMethod",
            path={
                **_ids(room_id=room_id, member_id=member_id),
                "method": _opaque("method", method),
            },
            timeout=timeout,
        )

    # ------------------------------------------------------------------------------------------
    # Replica groups (experimental, ``btr.room.replicas.v1``)
    # ------------------------------------------------------------------------------------------

    async def list_replica_groups(
        self, room_id: str, *, timeout: float | None = None
    ) -> list[models.ReplicaGroup]:
        """The room's replica groups: their signed binding, enrollments and active replica."""
        return await self._call(  # type: ignore[no-any-return]
            "listReplicaGroups", path=_ids(room_id=room_id), timeout=timeout
        )

    async def put_replica_group(
        self, room_id: str, body: Body, *, timeout: float | None = None
    ) -> models.ReplicaGroup:
        """Creates or updates a replica group: the members that replicate one ``service``."""
        return await self._call(  # type: ignore[no-any-return]
            "putReplicaGroup", path=_ids(room_id=room_id), body=body, timeout=timeout
        )

    async def delete_replica_group(
        self, room_id: str, group: str, *, timeout: float | None = None
    ) -> models.DeleteReplicaGroupResponse:
        """Deletes a replica group (by id or name)."""
        return await self._call(  # type: ignore[no-any-return]
            "deleteReplicaGroup", path=_ids(room_id=room_id, group=group), timeout=timeout
        )

    async def enroll_replica(
        self, room_id: str, group: str, *, timeout: float | None = None
    ) -> models.ReplicaGroup:
        """Enrolls this member as a replica of the group: it bids for the group's lease."""
        return await self._call(  # type: ignore[no-any-return]
            "enrollReplica", path=_ids(room_id=room_id, group=group), timeout=timeout
        )

    async def withdraw_replica(
        self, room_id: str, group: str, *, timeout: float | None = None
    ) -> models.WithdrawReplicaResponse:
        """Withdraws this member from the group."""
        return await self._call(  # type: ignore[no-any-return]
            "withdrawReplica", path=_ids(room_id=room_id, group=group), timeout=timeout
        )

    # ------------------------------------------------------------------------------------------
    # Any route
    # ------------------------------------------------------------------------------------------

    async def request(
        self,
        method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"],
        path: str,
        *,
        query: Mapping[str, str | int | float | bool | None] | None = None,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Calls any route of the agent's local API with the negotiation headers and returns its
        JSON answer as it is (no capability check, no validation). A route outside the Agent
        API contract carries no compatibility promise."""
        if not path.startswith("/") or path.startswith("//") or "?" in path or "#" in path:
            raise ValueError(
                "path starts with a single / and carries no query: pass the query as query=."
            )
        # Header names are case-insensitive: the caller's headers are merged by lowercase name,
        # and the negotiation (and app token) headers win over them.
        sent = {name.lower(): value for name, value in (headers or {}).items()}
        sent.update(self._headers("application/json"))
        if idempotency_key is None:
            idempotency_key = sent.pop("idempotency-key", None)
        key = _checked_idempotency_key(idempotency_key) if idempotency_key is not None else None
        if key is not None:
            sent["idempotency-key"] = key
        target = _target(path, query or {})
        repeatable = method in ("GET", "PUT", "DELETE")
        bound = self._call_timeout(timeout)

        async def call() -> Any:
            response = await self._exchange(method, target, sent, _encoded(body))
            raw = await _read(response)
            if not raw.strip():
                return None
            try:
                return json.loads(raw)
            except ValueError:
                raise AgentAPIError(
                    response.status_code, "The local agent answer is not JSON."
                ) from None

        return await self._bounded(call(), bound, key, repeatable)

    # ------------------------------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------------------------------

    async def _call(
        self,
        operation_id: str,
        *,
        path: Mapping[str, str] | None = None,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        timeout_given: bool = False,
        requires: str | None = None,
        wait: float = 0,
    ) -> Any:
        """Calls one operation of the contract and returns its validated (and unwrapped) answer.
        ``wait``: seconds the agent may wait before it answers (a long poll, a call's deadline),
        added to the timeout."""
        operation = AGENT_API_OPERATIONS[operation_id]
        key, body_key = self._keys(operation_id, operation, idempotency_key, body)
        bound = timeout if timeout_given else self._call_timeout(timeout)
        if bound is not None:
            bound += max(0.0, wait)
        request = self._prepare(operation_id, operation, path, query, body, key, None)
        started = asyncio.get_running_loop().time()
        await self._check_capabilities(operation_id, operation, requires, bound)
        bound = _remaining(bound, started)

        async def call() -> Any:
            response = await self._exchange(*request)
            raw = await _read(response)
            return _answer(operation_id, operation, response.status_code, raw)

        return await self._bounded(
            call(), bound, key or body_key, _repeatable(operation_id, operation)
        )

    async def _stream(
        self,
        operation_id: str,
        *,
        path: Mapping[str, str] | None = None,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        accept: str | None = None,
        timeout: float | None,
        parse: Callable[[dict[str, Any]], T],
    ) -> AgentStream[T]:
        """Opens a stream operation once the agent accepted it: the timeout bounds that wait.
        ``accept`` asks an operation that answers JSON by default for its NDJSON stream."""
        response = await self._open(
            operation_id, path=path, query=query, body=body, accept=accept, timeout=timeout
        )
        return AgentStream(response, parse)

    async def _upgrade(
        self,
        operation_id: str,
        *,
        path: Mapping[str, str] | None = None,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        timeout: float | None,
        wait: float = 0,
    ) -> RoomStream | None:
        """Sends an operation answered by 101 Switching Protocols and hands over the connection,
        now its byte stream; None for a 204 (nothing came within the wait)."""
        headers = {"connection": "Upgrade", "upgrade": ROOM_STREAM_PROTOCOL}
        response = await self._open(
            operation_id,
            path=path,
            query=query,
            body=body,
            headers=headers,
            timeout=timeout,
            wait=wait,
        )
        if response.status_code != 101:
            await response.aclose()
            return None
        return RoomStream(response)

    async def _open(
        self,
        operation_id: str,
        *,
        path: Mapping[str, str] | None = None,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        accept: str | None = None,
        timeout: float | None,
        wait: float = 0,
    ) -> httpx.Response:
        """Sends an operation whose answer is read later (a stream, a download, an upgrade)."""
        operation = AGENT_API_OPERATIONS[operation_id]
        bound = self._call_timeout(timeout)
        if bound is not None:
            bound += max(0.0, wait)
        key, body_key = self._keys(operation_id, operation, None, body)
        request = self._prepare(operation_id, operation, path, query, body, key, headers, accept)
        started = asyncio.get_running_loop().time()
        await self._check_capabilities(operation_id, operation, None, bound)
        return await self._bounded(
            self._exchange(*request),
            _remaining(bound, started),
            key or body_key,
            _repeatable(operation_id, operation),
        )

    def _keys(
        self, operation_id: str, operation: AgentApiOperation, given: str | None, body: Any
    ) -> tuple[str | None, str | None]:
        """The ``Idempotency-Key`` to send, and the key a body names (an object publish's)."""
        key = None
        if operation.idempotent:
            key = _checked_idempotency_key(given or self.new_idempotency_key())
        elif operation_id == "cancelObject" and given is not None:
            # A Studio storage cancel reads the header; the contract does not list it.
            key = _checked_idempotency_key(given)
        named = body.get("idempotency_key") if isinstance(body, Mapping) else None
        if isinstance(body, BaseModel):
            named = getattr(body, "idempotency_key", None)
        return key, named if isinstance(named, str) and named else None

    def _prepare(
        self,
        operation_id: str,
        operation: AgentApiOperation,
        path: Mapping[str, str] | None,
        query: Mapping[str, Any] | None,
        body: Any,
        key: str | None,
        extra: Mapping[str, str] | None,
        accept: str | None = None,
    ) -> tuple[str, str, dict[str, str], bytes | None]:
        target = operation.path
        for name in re.findall(r"\{([a-z_]+)\}", operation.path):
            value = (path or {}).get(name)
            if value is None:
                raise ValueError(f"{snake(operation_id)} needs {name}.")
            target = target.replace("{" + name + "}", value)
        for name, value in (query or {}).items():
            if name not in operation.query:
                raise ValueError(f"{snake(operation_id)} takes no query parameter {name}.")
            if (
                name == "limit"
                and value is not None
                and (isinstance(value, bool) or not isinstance(value, int) or value < 1)
            ):
                raise ValueError("limit is a whole number, at least 1.")
        headers = {
            **(extra or {}),
            **self._headers(accept or operation.media or "application/json"),
        }
        if key is not None:
            headers["idempotency-key"] = key
        if body is None and operation.body_required:
            body = {}
        if body is not None and operation.body is None:
            raise ValueError(f"{snake(operation_id)} takes no body.")
        content = _encoded(_dumped(operation_id, body)) if body is not None else None
        return operation.method, _target(target, query or {}), headers, content

    def _headers(self, accept: str) -> dict[str, str]:
        """The negotiation headers every call sends. ``Beam-CLI-Version`` is the CLI's own."""
        headers = {
            "beam-local-api-min": str(AGENT_API_VERSION),
            "beam-local-api-max": str(AGENT_API_VERSION),
            # An error answer is JSON whatever the operation answers.
            "accept": accept if accept == "application/json" else f"{accept}, application/json",
        }
        if self._client_name:
            headers["beam-client"] = self._client_name
        if self._app_token:
            headers["authorization"] = f"Bearer {self._app_token}"
        return headers

    async def _exchange(
        self, method: str, target: str, headers: dict[str, str], content: bytes | None
    ) -> httpx.Response:
        """One exchange: the answer of a successful status, unread; an error answer raises."""
        if content is not None and len(content) > MAX_REQUEST_BYTES:
            raise ValueError(
                "The request is too large: the agent reads JSON requests of at most 1 MiB "
                "(about 768 KiB of binary data in a message)."
            )
        if content is not None:
            headers = {**headers, "content-type": "application/json"}
        if self.url:
            await _check_loopback_resolution(self.url)
        request = self._http.build_request(method, target, headers=headers, content=content)
        try:
            response = await self._http.send(request, stream=True)
        except httpx.ConnectError as error:
            raise LocalAgentUnavailableError(self._address) from error
        except (httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError) as error:
            raise AgentUnavailableError(
                0,
                "The connection to the local Beam agent broke before its answer arrived: the "
                "call may or may not have applied.",
                retryable=True,
            ) from error
        if 200 <= response.status_code < 300:
            return response
        if response.status_code == 101:
            if "network_stream" in response.extensions:
                return response
            await response.aclose()
            raise AgentAPIError(
                101,
                "The local agent switched protocols, but the transport hands over no connection.",
            )
        try:
            raw = await _read(response)
        finally:
            await response.aclose()
        # A capability the agent listed may be gone (enrollment, a runtime stopped).
        if response.status_code in (501, 503):
            self._capabilities = None
        raise agent_error(
            response.status_code, raw, retry_after_seconds(response.headers.get("retry-after"))
        )

    async def _bounded(
        self, call: Awaitable[T], timeout: float | None, key: str | None, repeatable: bool
    ) -> T:
        """Runs a call within its timeout; its error names the key of the change it carried."""
        try:
            if timeout is None:
                return await call
            return await asyncio.wait_for(call, timeout)
        except asyncio.TimeoutError:
            raise AgentTimeoutError(
                "The local Beam agent did not answer in time.", idempotency_key=key
            ) from None
        except AgentUnavailableError as error:
            if error.status_code == 0 and error.retryable and key is None and not repeatable:
                final = AgentUnavailableError(
                    0,
                    f"{error.message} This change carries no idempotency key: check its effect "
                    "before sending it again.",
                    retryable=False,
                )
                raise final from error.__cause__
            error.idempotency_key = key
            raise
        except AgentAPIError as error:
            error.idempotency_key = key
            raise

    def _call_timeout(self, timeout: float | None) -> float | None:
        return self._timeout if timeout is None else _checked_timeout(timeout)

    async def _check_capabilities(
        self,
        operation_id: str,
        operation: AgentApiOperation,
        requires: str | None,
        timeout: float | None,
    ) -> None:
        """Refuses an experimental operation (or an ``exec`` accept) the agent does not serve."""
        needed = [operation.capability if operation.stability == "experimental" else None, requires]
        for capability in needed:
            if capability and not await self._serves(capability, timeout):
                raise AgentCapabilityUnavailableError(capability, snake(operation_id))

    async def _serves(self, capability: str, timeout: float | None) -> bool:
        if self._capabilities == "unreadable":
            return True
        if isinstance(self._capabilities, set) and capability in self._capabilities:
            return True
        try:
            await self.get_status(timeout=timeout)
        except AgentPermissionDeniedError:
            # An app token without status:read cannot read the capabilities: the agent decides.
            if not self._app_token:
                raise
            self._capabilities = "unreadable"
            return True
        return isinstance(self._capabilities, set) and capability in self._capabilities


_LIMITS = httpx.Limits(max_keepalive_connections=0)
"""A connection per call: a change is never sent on a connection the agent already closed."""

_ADAPTERS: dict[str, TypeAdapter[Any]] = {}


def _adapter(kind: Any, name: str) -> TypeAdapter[Any]:
    adapter = _ADAPTERS.get(name)
    if adapter is None:
        adapter = _ADAPTERS[name] = TypeAdapter(kind)
    return adapter


def _answer(operation_id: str, operation: AgentApiOperation, status: int, raw: bytes) -> Any:
    """The validated answer of an operation, its one-field envelope unwrapped."""
    try:
        value = json.loads(raw) if raw.strip() else {}
    except ValueError:
        raise AgentAPIError(status, "The local agent answer is not JSON.") from None
    if not isinstance(value, dict):
        raise AgentAPIError(status, "The local agent answer is not a JSON object.")
    kind = AGENT_API_RESPONSE_TYPES.get(operation_id)
    if kind is None:
        return value
    if operation.unwrap:
        if operation.unwrap not in value:
            raise AgentAPIError(
                status,
                f"The local agent answer does not match the contract: it lacks {operation.unwrap}.",
            )
        value = value[operation.unwrap]
        # The agent writes an empty list as null.
        if value is None and operation.response and operation.response.startswith("list["):
            value = []
    try:
        return _validated(kind, value, f"answer:{operation_id}")
    except ValueError as error:
        raise AgentAPIError(
            status, f"The local agent answer does not match the contract: {error}"
        ) from error


def is_model(kind: Any) -> bool:
    """Whether ``kind`` is a model class (not a generic alias such as ``dict[str, Any]``, which
    passes ``isinstance(kind, type)`` on Python 3.10)."""
    return (
        isinstance(kind, type)
        and not isinstance(kind, GenericAlias)
        and issubclass(kind, BaseModel)
    )


def _validated(kind: Any, value: Any, name: str) -> Any:
    """``value`` read as ``kind``. A union of the contract (a oneOf) is the first schema whose
    fields the value carries and that reads it; a plain map only when the value carries no
    schema's fields. A value that carries a schema's fields but that no such schema reads is
    off-contract: the first schema's error is raised."""
    if get_origin(kind) in (Union, UnionType):
        fallback = None
        failure: ValueError | None = None
        for branch in get_args(kind):
            if is_model(branch):
                declared = {field.alias or key for key, field in branch.model_fields.items()}
                if isinstance(value, dict) and declared & value.keys():
                    try:
                        return branch.model_validate(value)
                    except ValueError as error:
                        failure = failure or error
            else:
                fallback = branch
        if failure is not None:
            raise failure
        if fallback is not None:
            return _adapter(fallback, f"{name}:fallback").validate_python(value)
    return _adapter(kind, name).validate_python(value)


def _dumped(operation_id: str, body: Any) -> dict[str, Any]:
    """A request body as JSON, checked against its schema: a model, or a mapping of its fields."""
    if isinstance(body, BaseModel):
        body = body.model_dump(mode="json", by_alias=True, exclude_unset=True)
    if not isinstance(body, Mapping):
        raise TypeError(f"{snake(operation_id)} takes a request model or a mapping of its fields.")
    kind = AGENT_API_BODY_TYPES.get(operation_id)
    if kind is None:
        return dict(body)
    model = _adapter(kind, f"body:{operation_id}").validate_python(dict(body))
    if not isinstance(model, BaseModel):
        # A body the contract leaves open (any object), such as a call's cancel.
        return dict(model)
    return model.model_dump(mode="json", by_alias=True, exclude_unset=True)


def _encoded(body: Any) -> bytes | None:
    if body is None:
        return None
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


async def _read(response: httpx.Response) -> bytes:
    chunks = []
    size = 0
    try:
        async for chunk in response.aiter_bytes():
            size += len(chunk)
            if size > MAX_ANSWER_BYTES:
                raise AgentAPIError(response.status_code, "The local agent answer is over 64 MiB.")
            chunks.append(chunk)
    except (httpx.ReadError, httpx.RemoteProtocolError) as error:
        raise AgentUnavailableError(
            0,
            "The connection to the local Beam agent broke before its answer arrived: the call "
            "may or may not have applied.",
            retryable=True,
        ) from error
    finally:
        await response.aclose()
    return b"".join(chunks)


def _repeatable(operation_id: str, operation: AgentApiOperation) -> bool:
    """A call that may be sent again after a broken connection without a key."""
    return operation.method in ("GET", "PUT", "DELETE") or operation_id == "ackEventInbox"


def _event(line: dict[str, Any]) -> models.Event:
    if line.get("type") == "stream.ended":
        raise AgentStreamEndedError(line)
    return models.Event.model_validate(line)


def _ids(**values: str) -> dict[str, str]:
    """Path segments: one ID each, percent-encoded."""
    out = {}
    for name, value in values.items():
        text = value.strip() if isinstance(value, str) else ""
        if not text or "/" in text or text in (".", ".."):
            raise ValueError(f"{name} must be one ID.")
        out[name] = quote(text, safe="")
    return out


def _opaque(name: str, value: str) -> str:
    """A state key or a method name as one path segment: sent as it is, percent-encoded (a ``/``
    travels as ``%2F``). ``.`` and ``..`` are refused: a URL parser would resolve them away."""
    if not isinstance(value, str) or not value or value in (".", ".."):
        raise ValueError(f"{name} is a non-empty string other than . and ..")
    return quote(value, safe="")


def _field(body: Any, name: str) -> Any:
    """A field of a request body given as a model or a mapping."""
    if isinstance(body, BaseModel):
        return getattr(body, name, None)
    if isinstance(body, Mapping):
        return body.get(name)
    return None


def _with_stream(body: Body, stream: bool | None) -> Body:
    """The body, with ``stream`` set when the caller gave it as an argument."""
    if stream is None:
        return body
    if isinstance(body, BaseModel):
        return body.model_copy(update={"stream": stream})
    return {**body, "stream": stream}


def _seconds(value: int | None, name: str) -> int | None:
    """A whole number of seconds to wait, as the agent reads it."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} is a whole number of seconds, at least 0.")
    return value


def _milliseconds(value: Any, default: float) -> float:
    """A wait given in milliseconds, in seconds; ``default`` when it is not a number."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        return default
    return float(value) / 1000


def _target(path: str, query: Mapping[str, Any]) -> str:
    pairs = []
    for name, value in query.items():
        if value is None:
            continue
        pairs.append(
            (name, ("true" if value else "false") if isinstance(value, bool) else str(value))
        )
    return f"{path}?{urlencode(pairs)}" if pairs else path


def _time(value: Since | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("since needs a timezone-aware datetime.")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return value


def _list(values: list[str] | None) -> str | None:
    if values is None:
        return None
    if isinstance(values, str) or not values:
        raise ValueError("A list filter is a non-empty list; leave it out to keep everything.")
    for value in values:
        if not isinstance(value, str) or not value.strip() or "," in value:
            raise ValueError("Each entry of a list is one non-empty value without a comma.")
    return ",".join(values)


def _payload(message: str | bytes | bytearray | memoryview, text_field: str) -> dict[str, str]:
    if isinstance(message, str):
        if not message:
            raise ValueError("A message needs at least one character.")
        return {text_field: message}
    data = bytes(message)
    if not data:
        raise ValueError("A message needs at least one byte.")
    return {"payload_base64": base64.b64encode(data).decode("ascii")}


def _default_content_type(message: object) -> str:
    return "text/plain" if isinstance(message, str) else "application/octet-stream"


def _selection(mode: str, backend: str | None) -> dict[str, str]:
    if mode == "none":
        if backend is not None:
            raise ValueError("Live-only retention takes no persistence backend.")
        return {"mode": mode}
    if mode not in ("sender_local", "receiver_local"):
        raise ValueError(f"Unsupported retention {mode}.")
    return {"mode": mode, "backend_ref": (backend or "").strip() or "local-encrypted"}


def _remaining(bound: float | None, started: float) -> float | None:
    """What is left of a call's timeout after its capability check."""
    if bound is None:
        return None
    return max(0.001, bound - (asyncio.get_running_loop().time() - started))


def _checked_timeout(value: float) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError("timeout is a number of seconds, above 0.")
    return float(value)


def _checked_idempotency_key(key: str) -> str:
    if (
        not isinstance(key, str)
        or not key
        or len(key.encode()) > MAX_IDEMPOTENCY_KEY_BYTES
        or not all(0x21 <= ord(character) <= 0x7E for character in key)
    ):
        raise ValueError("An idempotency key is 1 to 255 visible ASCII characters.")
    return key


def _checked_token(token: str) -> str:
    if not isinstance(token, str) or not token or not all(0x21 <= ord(c) <= 0x7E for c in token):
        raise ValueError("app_token is the token the agent returned, as it is.")
    return token


def is_loopback_host(host: str) -> bool:
    """127.0.0.0/8, ::1 (also as an IPv4-mapped address) or ``localhost``."""
    name = host.strip("[]").lower()
    if name == "localhost":
        return True
    try:
        address = ipaddress.ip_address(name)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return address.ipv4_mapped.is_loopback
    return address.is_loopback


def loopback_url(url: str) -> str:
    """The origin of the agent's app listener: plain ``http`` on a loopback host, nothing else.

    The listener has no TLS: an app token sent anywhere else could be read on the way.
    """
    parts = urlsplit(url)
    if parts.scheme != "http":
        raise ValueError("The app listener is plain http on a loopback host.")
    if parts.username or parts.password:
        raise ValueError("The app listener URL carries no credentials: pass app_token.")
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        raise ValueError("The app listener URL is an origin, such as http://127.0.0.1:8640.")
    host = parts.hostname or ""
    if not is_loopback_host(host):
        raise ValueError("The app listener must be on a loopback host (127.0.0.1, ::1, localhost).")
    try:
        port = parts.port
    except ValueError:
        raise ValueError("The app listener URL has an invalid port.") from None
    netloc = f"[{host}]" if ":" in host else host
    return f"http://{netloc}{f':{port}' if port else ''}"


async def _check_loopback_resolution(url: str) -> None:
    """``localhost`` must resolve to loopback addresses only, checked before each call."""
    host = urlsplit(url).hostname or ""
    if host != "localhost":
        return
    try:
        answers = await asyncio.get_running_loop().getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    except OSError as error:
        raise LocalAgentUnavailableError(
            url, f"localhost does not resolve here ({error}): put 127.0.0.1 in the URL."
        ) from error
    if not answers or not all(is_loopback_host(str(answer[4][0])) for answer in answers):
        raise LocalAgentUnavailableError(
            url,
            "localhost resolves to an address outside loopback here: the app token is not sent "
            "there. Put 127.0.0.1 in the URL.",
        )
