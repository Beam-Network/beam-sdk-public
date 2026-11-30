"""BEAM SDK exceptions."""

from __future__ import annotations

import math
from typing import Any


class BeamError(Exception):
    """Base exception for all BEAM SDK errors."""


class BeamAuthError(BeamError):
    """Authentication or signing failure."""


class BeamAPIError(BeamError):
    """HTTP error returned by a BEAM endpoint."""

    def __init__(
        self,
        status_code: int,
        detail: str,
        *,
        url: str | None = None,
        body: Any | None = None,
    ):
        self.status_code = status_code
        self.detail = detail
        self.url = url
        self.body = body
        super().__init__(f"HTTP {status_code}: {detail}")


class InsufficientCreditsError(BeamAPIError):
    code = "insufficient_credits"

    def __init__(
        self,
        status_code: int,
        detail: str,
        *,
        url: str | None = None,
        body: Any | None = None,
        credits_required: float | None = None,
        credits_available: float | None = None,
        reason: str | None = None,
    ):
        super().__init__(status_code, detail, url=url, body=body)
        self.credits_required = credits_required
        self.credits_available = credits_available
        self.reason = reason


class BillingAccountNotLinkedError(BeamAPIError):
    code = "billing_account_not_linked"


class ApiKeyInvalidError(BeamAPIError):
    code = "api_key_invalid"


class PermissionRequiredError(BeamAPIError):
    code = "permission_required"

    def __init__(
        self,
        status_code: int,
        detail: str,
        *,
        url: str | None = None,
        body: Any | None = None,
        permission: str | None = None,
    ):
        super().__init__(status_code, detail, url=url, body=body)
        self.permission = permission


def lifecycle_error(status_code: int, error: Any, *, url: str | None = None) -> BeamAPIError:
    fields: dict[str, Any] = error if isinstance(error, dict) else {}
    raw_code = fields.get("code")
    code = raw_code if isinstance(raw_code, str) and raw_code else None
    message = fields.get("message")
    detail = message if isinstance(message, str) and message else code or "unknown error"
    raw_extra = fields.get("detail")
    extra: dict[str, Any] = raw_extra if isinstance(raw_extra, dict) else {}
    if code == InsufficientCreditsError.code:
        reason = extra.get("reason")
        return InsufficientCreditsError(
            status_code,
            detail,
            url=url,
            body=error,
            credits_required=_credit_amount(extra.get("credits_required")),
            credits_available=_credit_amount(extra.get("credits_available")),
            reason=reason if isinstance(reason, str) and reason else None,
        )
    if code == BillingAccountNotLinkedError.code:
        return BillingAccountNotLinkedError(status_code, detail, url=url, body=error)
    if code == ApiKeyInvalidError.code:
        return ApiKeyInvalidError(status_code, detail, url=url, body=error)
    if code == PermissionRequiredError.code:
        permission = extra.get("permission")
        return PermissionRequiredError(
            status_code,
            detail,
            url=url,
            body=error,
            permission=permission if isinstance(permission, str) and permission else None,
        )
    return BeamAPIError(status_code, detail, url=url, body=error)


def _credit_amount(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    amount = float(value)
    return amount if math.isfinite(amount) else None


class BeamTimeoutError(BeamError):
    """Request timed out."""


class BeamTransferError(BeamError):
    """Error related to a specific transfer."""

    def __init__(self, transfer_id: str, message: str):
        self.transfer_id = transfer_id
        super().__init__(f"Transfer {transfer_id}: {message}")


STORAGE_ACCESS_ERROR_CODES = ("source_access_denied", "destination_access_denied")


class BeamTransferFailedError(BeamTransferError):
    """BeamCore reported the transfer as failed.

    ``error_message`` is BeamCore's message for the transfer, verbatim (``None`` when it
    sent none).
    """

    def __init__(self, transfer_id: str, error_message: str | None):
        self.error_message = error_message
        self.transfer_id = transfer_id
        BeamError.__init__(
            self, f"Transfer {transfer_id} failed: {error_message or 'unknown error'}"
        )


class BeamStorageAccessError(BeamTransferFailedError):
    """The source or destination storage refused Beam's requests.

    ``code`` is ``source_access_denied`` or ``destination_access_denied`` and
    ``error_message`` carries BeamCore's explanation verbatim.
    """

    def __init__(self, transfer_id: str, error_message: str, code: str):
        self.code = code
        super().__init__(transfer_id, error_message)


def transfer_failed_error(transfer_id: str, error_message: str | None) -> BeamTransferFailedError:
    """Build the error for a failed transfer from its ``error_message``.

    Returns a :class:`BeamStorageAccessError` when the message starts with a storage access
    code (the text before the first ``:``), otherwise a :class:`BeamTransferFailedError`.
    """
    if error_message is not None:
        code = error_message.split(":", 1)[0].strip()
        if code in STORAGE_ACCESS_ERROR_CODES:
            return BeamStorageAccessError(transfer_id, error_message, code)
    return BeamTransferFailedError(transfer_id, error_message)


class BeamRouteRecoveryPendingError(BeamTransferError):
    """The transfer is prepared and its in-memory route recovery lease is active."""

    def __init__(self, transfer_id: str, cause: BaseException):
        self.cause = cause
        super().__init__(transfer_id, "route recovery is continuing in the background")


class BeamProviderTransferError(BeamTransferError):
    """A provider-backed transfer failed without a recoverable route stream.

    The SDK has already asked BeamCore to cancel the transfer and aborted the
    multipart uploads it created. ``errors`` lists the original failure followed by
    any cancellation or cleanup failure; the two flags report whether those steps
    succeeded. Messages carry only error types and status codes, never signed URLs.
    """

    def __init__(
        self,
        transfer_id: str,
        cause: BaseException,
        *,
        cancel_error: BaseException | None = None,
        cleanup_error: BaseException | None = None,
    ):
        self.cause = cause
        self.errors: list[BaseException] = [cause]
        if cancel_error is not None:
            self.errors.append(cancel_error)
        if cleanup_error is not None:
            self.errors.append(cleanup_error)
        self.transfer_cancelled = cancel_error is None
        self.multipart_cleanup_complete = cleanup_error is None
        self.transfer_id = transfer_id
        BeamError.__init__(
            self,
            f"provider transfer failed for {transfer_id} "
            f"(transfer_cancelled={str(self.transfer_cancelled).lower()}, "
            f"multipart_cleanup_complete={str(self.multipart_cleanup_complete).lower()})",
        )


class BoxAPIError(BeamError):
    """A Box API call failed.

    ``status_code`` is the HTTP status and ``code`` is Box's error code when it sent one. A
    401 means the access token expired or is invalid; the SDK never refreshes it.
    """

    def __init__(self, message: str, status_code: int, code: str | None = None):
        self.status_code = status_code
        self.code = code
        super().__init__(message)


class DestinationSessionError(BeamError):
    """A destination-session failure.

    ``code`` is what the destination-session control channel reports to BeamCore.
    """

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


class BoxDestinationError(DestinationSessionError):
    """A Box destination refused a plan or an operation; ``code`` names the reason."""


class BeamCancelledError(BeamError):
    """An operation stopped because its cancellation token or ownership fence fired."""


class BeamChecksumError(BeamError):
    """Checksum verification failure."""

    def __init__(self, expected: str, actual: str, context: str = ""):
        self.expected = expected
        self.actual = actual
        self.context = context
        msg = f"Checksum mismatch: expected {expected[:16]}..., got {actual[:16]}..."
        if context:
            msg = f"{context}: {msg}"
        super().__init__(msg)
