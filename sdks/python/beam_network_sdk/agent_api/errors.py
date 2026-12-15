"""The errors of the Agent API client.

An error answer of the local agent is ``{"error": {"code", "message", "retryable", "details"}}``:
it raises an :class:`AgentAPIError` whose subclass follows the code, then the HTTP status.
"""

from __future__ import annotations

import email.utils
import json
import math
import time
from typing import Any

from beam_network_sdk.exceptions import BeamAPIError, BeamError, BeamTimeoutError


class AgentAPIError(BeamAPIError):
    """An error of the local agent's Agent API.

    - ``code``: the agent's error code (``room_not_found``, ``channel_rekeying``, …), or None.
    - ``message``: its message.
    - ``retryable``: whether the same call may succeed later (for a change: under the same
      ``idempotency_key``).
    - ``details``: the error's other fields (a dict, possibly empty).
    - ``retry_after``: the ``Retry-After`` seconds, or None.
    - ``idempotency_key``: the ``Idempotency-Key`` the failed change carried, to send it again.

    ``status_code`` is the HTTP status: 0 when no answer came (a broken connection), 200 for an
    error that ends a stream.
    """

    def __init__(
        self,
        status_code: int,
        message: str,
        *,
        code: str | None = None,
        retryable: bool | None = None,
        details: dict[str, Any] | None = None,
        retry_after: float | None = None,
        body: Any | None = None,
    ):
        super().__init__(status_code, message, body=body)
        self.message = message
        self.code = code
        self.retryable = _default_retryable(status_code) if retryable is None else retryable
        self.details: dict[str, Any] = details or {}
        self.retry_after = retry_after
        self.idempotency_key: str | None = None

    def __str__(self) -> str:
        code = f" {self.code}" if self.code else ""
        return f"Agent API{code} (HTTP {self.status_code}): {self.message}"


class AgentBadRequestError(AgentAPIError):
    """400, 413, 422: ``invalid_argument``, ``invalid_request``, ``invalid_payload``, …"""


class AgentAuthenticationError(AgentAPIError):
    """401: with an app token, ``app_token_required``, ``app_token_invalid``,
    ``app_token_expired``."""


class AgentInsufficientCreditsError(AgentAPIError):
    """402: ``insufficient_credits``, passed through from the coordinator (creating a room is
    billed): ``details`` carries the amounts when the coordinator gave them."""


class AgentPermissionDeniedError(AgentAPIError):
    """403: ``permission_denied``, ``organization_blocked``, ``billing_account_not_linked``; with
    an app token ``app_token_scope_denied``
    (``required_scope`` names the scope), ``app_token_room_denied``,
    ``app_token_route_not_allowed``."""

    @property
    def required_scope(self) -> str | None:
        scope = self.details.get("required_scope")
        return scope if isinstance(scope, str) else None


class AgentNotFoundError(AgentAPIError):
    """404: ``not_found``, ``room_not_found``, …"""


class AgentConflictError(AgentAPIError):
    """409: ``conflict``, ``idempotency_conflict``, ``message_idempotency_conflict``,
    ``delivery_unconfirmed``, ``channel_retention_off``, …"""


class AgentExpiredError(AgentAPIError):
    """410: ``expired``."""


class AgentRateLimitError(AgentAPIError):
    """429: ``resource_exhausted``; ``retry_after`` says when to retry."""


class AgentUnavailableError(AgentAPIError):
    """503, 504, or a connection that broke before the answer (``status_code`` 0):
    ``unavailable``, ``channel_rekeying``, ``daemon_stopping``, …"""


class AgentUnsupportedError(AgentAPIError):
    """426, 501, or a bare 404 or 405 from the agent (a route it does not know: update it):
    ``protocol_incompatible``, ``btr_protocol_incompatible``, ``btr_capability_unavailable``."""


class AgentServerError(AgentAPIError):
    """500 and other 5xx: ``internal``."""


class AgentCapabilityUnavailableError(AgentUnsupportedError):
    """The agent's status does not list the capability an experimental operation needs: nothing
    was sent. ``capability`` names it, ``operation`` the operation."""

    def __init__(self, capability: str, operation: str):
        super().__init__(
            0,
            f"The local Beam agent does not serve {capability} ({operation}): update the agent "
            "or enable the feature.",
            code="capability_unavailable",
            retryable=False,
        )
        self.capability = capability
        self.operation = operation


class AgentStreamEndedError(AgentAPIError):
    """The agent ended the event stream because it dropped events (``code``: ``lagging``,
    ``replay_failed``). Open the stream again with ``since=error.resume_since``."""

    def __init__(self, line: dict[str, Any]):
        reason = line.get("reason") if isinstance(line.get("reason"), str) else None
        resume = line.get("resume_since")
        super().__init__(
            200,
            f"The local Beam agent ended the event stream ({reason or 'no reason'}).",
            code=reason,
            retryable=True,
            details=line,
        )
        self.resume_since: str | None = resume if isinstance(resume, str) and resume else None


class LocalAgentUnavailableError(BeamError):
    """Nothing answers on the agent's socket (or its app listener): the agent is not running,
    or ``address`` is not its socket."""

    def __init__(self, address: str, message: str | None = None):
        super().__init__(
            message
            or (
                f"No Beam agent answers on {address}: start it (beam agent start), or point "
                "BEAM_AGENT_SOCKET at its socket."
            )
        )
        self.address = address


class AgentTimeoutError(BeamTimeoutError):
    """The agent did not answer within the call's timeout. ``idempotency_key`` is the key of
    the change, to send it again."""

    def __init__(self, message: str, idempotency_key: str | None = None):
        super().__init__(message)
        self.idempotency_key = idempotency_key


_ERRORS_BY_CODE: dict[str, type[AgentAPIError]] = {
    "invalid_argument": AgentBadRequestError,
    "invalid_request": AgentBadRequestError,
    "unauthenticated": AgentAuthenticationError,
    "api_key_invalid": AgentAuthenticationError,
    "app_token_required": AgentAuthenticationError,
    "app_token_invalid": AgentAuthenticationError,
    "app_token_expired": AgentAuthenticationError,
    "insufficient_credits": AgentInsufficientCreditsError,
    "permission_denied": AgentPermissionDeniedError,
    "organization_blocked": AgentPermissionDeniedError,
    "billing_account_not_linked": AgentPermissionDeniedError,
    "permission_required": AgentPermissionDeniedError,
    "app_token_scope_denied": AgentPermissionDeniedError,
    "app_token_room_denied": AgentPermissionDeniedError,
    "app_token_route_not_allowed": AgentPermissionDeniedError,
    "not_found": AgentNotFoundError,
    "room_not_found": AgentNotFoundError,
    "conflict": AgentConflictError,
    "idempotency_conflict": AgentConflictError,
    "stale_authorization_epoch": AgentConflictError,
    "stale_channel_revision": AgentConflictError,
    "replayed": AgentConflictError,
    "message_idempotency_conflict": AgentConflictError,
    "expired": AgentExpiredError,
    "resource_exhausted": AgentRateLimitError,
    "unavailable": AgentUnavailableError,
    "protocol_incompatible": AgentUnsupportedError,
    "btr_protocol_incompatible": AgentUnsupportedError,
    "btr_capability_unavailable": AgentUnsupportedError,
    "btr_persistence_protocol_incompatible": AgentUnsupportedError,
    "internal": AgentServerError,
}

_ERRORS_BY_STATUS: dict[int, type[AgentAPIError]] = {
    400: AgentBadRequestError,
    401: AgentAuthenticationError,
    402: AgentInsufficientCreditsError,
    403: AgentPermissionDeniedError,
    404: AgentNotFoundError,
    409: AgentConflictError,
    410: AgentExpiredError,
    413: AgentBadRequestError,
    422: AgentBadRequestError,
    426: AgentUnsupportedError,
    429: AgentRateLimitError,
    501: AgentUnsupportedError,
    503: AgentUnavailableError,
    504: AgentUnavailableError,
}


def agent_error(status: int, raw: bytes, retry_after: float | None = None) -> AgentAPIError:
    """The error for an error answer of the agent: its class follows the code, then the status."""
    payload: Any = None
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    nested = payload.get("error") if isinstance(payload, dict) else None
    code = message = None
    retryable: bool | None = None
    details: dict[str, Any] | None = None
    if isinstance(nested, dict):
        code = nested.get("code") if isinstance(nested.get("code"), str) else None
        message = nested.get("message") if isinstance(nested.get("message"), str) else None
        retryable = nested.get("retryable") if isinstance(nested.get("retryable"), bool) else None
        details = nested.get("details") if isinstance(nested.get("details"), dict) else None
    if retry_after is None and details:
        seconds = details.get("retry_after_seconds")
        if isinstance(seconds, (int, float)) and math.isfinite(seconds) and seconds >= 0:
            retry_after = float(seconds)
    # The agent answers every route it serves with a JSON error; a bare 404 or 405 comes from its
    # router: an agent too old to serve the route (or method) at all.
    unserved = status in (404, 405) and not isinstance(payload, dict)
    error_class = (
        (_ERRORS_BY_CODE.get(code) if code else None)
        or (AgentUnsupportedError if unserved else None)
        or _ERRORS_BY_STATUS.get(status)
        or (AgentServerError if status >= 500 else AgentAPIError)
    )
    if message is None:
        message = code or (
            "The local Beam agent does not serve this route; update the agent."
            if unserved
            else f"HTTP {status}"
        )
    return error_class(
        status,
        message,
        code=code,
        retryable=retryable,
        details=details,
        retry_after=retry_after,
        body=raw.decode("utf-8", "replace"),
    )


def retry_after_seconds(value: str | None, now: float | None = None) -> float | None:
    """The seconds of a ``Retry-After`` header: delay seconds, or an HTTP date (from now)."""
    if value is None or not value.strip():
        return None
    text = value.strip()
    try:
        seconds = float(text)
    except ValueError:
        seconds = math.nan
    if math.isfinite(seconds):
        return seconds if seconds >= 0 and text.replace(".", "", 1).isdigit() else None
    try:
        at = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if at is None or at.tzinfo is None:
        return None
    current = time.time() if now is None else now
    return float(max(0, math.ceil(at.timestamp() - current)))


def _default_retryable(status: int) -> bool:
    return status in (429, 503, 504)
