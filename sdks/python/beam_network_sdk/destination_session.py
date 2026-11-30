"""Destination sessions: destinations BeamCore writes through provider upload sessions.

The SDK opens the sessions and holds the user's credential and the app credentials. BeamCore
holds only the tokens the SDK mints for it, and asks the SDK over the destination-session
control channel for every operation that needs more.

Hugging Face LFS destinations do not implement this protocol: the Hub presigns their part
URLs, there is nothing to renew, revoke or restart, and the SDK, not BeamCore, commits them
once the transfer completes.
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from beam_network_sdk.exceptions import DestinationSessionError
from beam_network_sdk.models import (
    CompactTransferPlanDescriptor,
    PreparedHttpSource,
    ProviderSourceConfig,
    TransferPrepareResponse,
)

#: Listed in ``runtime.hello``. BeamCore sends destination-session requests, and accepts a
#: session manifest group, only from an SDK that negotiated it.
DESTINATION_SESSION_CAPABILITY = "destination-session/v1"

DESTINATION_SESSION_OPERATIONS = (
    "renew_credentials",
    "revoke_credentials",
    "restart_session",
    "describe_group",
    "sign_source",
    "finalize",
    "abandon",
)
DESTINATION_SESSION_RESTART_REASONS = (
    "part_preempted",
    "box_session_lost",
    "content_digest_mismatch",
)

_SHA1 = re.compile(r"^[0-9a-fA-F]{40}$")


@dataclass(frozen=True)
class DestinationSessionPlanSource:
    """One discovered source and the provider config it came from."""

    prepared: PreparedHttpSource
    config: ProviderSourceConfig


#: Signs one GET of a planned source's whole content with a fresh expiry, pinned as the SDK pins
#: every read of it (``If-Match`` with the planned ETag, the planned version): a
#: ``{"url", "headers", "expires_at"}`` grant that never carries ``Range``.
DestinationSessionSourceSigner = Callable[
    [DestinationSessionPlanSource, CompactTransferPlanDescriptor], Awaitable[dict[str, Any]]
]


@dataclass(frozen=True)
class DestinationSessionPlan:
    #: The exact part size BeamCore must plan, sent as ``provider_part_size``.
    provider_part_size: int
    #: Sources the provider wrote itself (empty files); they are left out of the transfer.
    written_source_ids: list[str] = field(default_factory=list)


class DestinationSessionProvider(Protocol):
    """A destination BeamCore writes through upload sessions the SDK opens and controls.

    Every operation result is the JSON object the control channel returns to BeamCore.
    """

    destination_id: str

    async def plan(self, sources: list[DestinationSessionPlanSource]) -> DestinationSessionPlan:
        """Before ``transfer.prepare``: places every file and opens its upload session.

        Refuses a plan the provider cannot run before writing anything.
        """
        ...

    def assert_plan(self, prepared: TransferPrepareResponse) -> None:
        """After ``transfer.prepare``: fails unless BeamCore planned what was negotiated."""
        ...

    async def manifest_groups(self) -> list[dict[str, Any]]:
        """The route-stream manifest groups, each with credentials fresh enough to hand out."""
        ...

    def route_target(self, source_id: str) -> tuple[str, str]:
        """``(dest_url, group_id)`` for one source's chunks; a route carries no credential."""
        ...

    def has_group(self, group_id: str) -> bool: ...

    async def renew_credentials(
        self, group_id: str, credential_ids: list[str] | None
    ) -> dict[str, Any]:
        """Mints a fresh worker set, or one replacement per listed credential, and a control token."""
        ...

    async def revoke_credentials(self, group_id: str, credential_ids: list[str]) -> dict[str, Any]:
        """Revokes worker credentials, never the control token."""
        ...

    async def restart_session(self, group_id: str, reason: str) -> dict[str, Any]:
        """Aborts the session, revokes its tokens and returns a replacement group."""
        ...

    async def describe_group(self, group_id: str) -> dict[str, Any]:
        """The group's current entry for a BeamCore that lost it from memory.

        The same session, so the parts already uploaded stay, with freshly minted credentials.
        Every credential minted for the group before is revoked first. Never aborts the session.
        """
        ...

    async def sign_source(self, group_id: str, source_id: str) -> dict[str, Any]:
        """A fresh grant for one GET of the group's whole source.

        It is the only grant BeamCore's source digest pass reads with: BeamCore asks when the pass
        starts and again when that grant is about to expire. It never carries ``Range``, and keeps
        the pin the SDK puts on every read of the source.
        """
        ...

    async def finalize(self, group_id: str, committed: dict[str, Any]) -> dict[str, Any]:
        """Checks the committed version with the user's authority, then revokes every token."""
        ...

    async def abandon(self, group_id: str, reason: str) -> dict[str, Any]:
        """Deletes the placeholder the SDK created and revokes every token of the group."""
        ...

    async def abandon_all(self, reason: str) -> None:
        """Abandons every group not yet finalized: the SDK's own cleanup when a transfer fails."""
        ...

    async def close(self) -> None:
        """Revokes every minted token still live. Safe to call more than once."""
        ...


async def run_destination_session_operation(
    provider: DestinationSessionProvider,
    group_id: str,
    operation: str,
    args: dict[str, Any],
) -> dict[str, Any]:
    """Validate one control-channel request's arguments and run it against the provider."""
    if not provider.has_group(group_id):
        raise DestinationSessionError(
            "destination_session_unknown_group", f"no session group {group_id}"
        )
    if operation == "renew_credentials":
        ids = args.get("credential_ids")
        return await provider.renew_credentials(
            group_id, None if ids is None else _credential_ids(ids, non_empty=True)
        )
    if operation == "revoke_credentials":
        return await provider.revoke_credentials(
            group_id, _credential_ids(args.get("credential_ids"), non_empty=False)
        )
    if operation == "restart_session":
        reason = args.get("reason")
        if reason not in DESTINATION_SESSION_RESTART_REASONS:
            raise _invalid(
                "restart_session reason must be one of "
                + ", ".join(DESTINATION_SESSION_RESTART_REASONS)
            )
        return await provider.restart_session(group_id, str(reason))
    if operation == "describe_group":
        return await provider.describe_group(group_id)
    if operation == "sign_source":
        source_id = args.get("source_id")
        if not isinstance(source_id, str) or not source_id or len(source_id) > 256:
            raise _invalid("sign_source requires a source_id")
        return await provider.sign_source(group_id, source_id)
    if operation == "finalize":
        return await provider.finalize(group_id, _committed(args.get("committed")))
    if operation == "abandon":
        reason = args.get("reason")
        if not isinstance(reason, str) or not reason:
            raise _invalid("abandon requires a reason")
        return await provider.abandon(group_id, reason)
    raise _invalid(f"unknown operation {operation}")


def _credential_ids(value: object, *, non_empty: bool) -> list[str]:
    if (
        not isinstance(value, list)
        or (non_empty and not value)
        or len(value) > 256
        or any(not isinstance(item, str) or not item or len(item) > 256 for item in value)
    ):
        raise _invalid("credential_ids must be a list of credential IDs")
    return list(dict.fromkeys(value))


def _committed(value: object) -> dict[str, Any]:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("file_id"), str)
        or not value["file_id"]
        or not isinstance(value.get("version_id"), str)
        or not value["version_id"]
        or not isinstance(value.get("sha1"), str)
        or not _SHA1.fullmatch(value["sha1"])
        or not isinstance(value.get("size"), int)
        or isinstance(value.get("size"), bool)
        or value["size"] < 0
    ):
        raise _invalid("finalize requires committed {file_id, version_id, sha1, size}")
    return {
        "file_id": value["file_id"],
        "version_id": value["version_id"],
        "sha1": value["sha1"].lower(),
        "size": value["size"],
    }


def _invalid(message: str) -> DestinationSessionError:
    return DestinationSessionError("destination_session_invalid_request", message)
