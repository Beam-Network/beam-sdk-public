"""Shared input validation helpers."""

from __future__ import annotations

import re

_ID_PATTERN = re.compile(r"[a-zA-Z0-9_\-]+")
_BILLING_PARENT_PATTERN = re.compile(r"[A-Za-z0-9._:@/+=-]{1,256}")


def validate_id(value: str, name: str) -> None:
    """Raise ValueError if *value* contains unsafe characters for URL path interpolation."""
    if not _ID_PATTERN.fullmatch(value):
        raise ValueError(f"{name} contains invalid characters: {value!r}")


def validate_billing_parent(value: str | None) -> None:
    """Raise ValueError unless *value* is None or 1 to 256 of ``A-Z a-z 0-9 . _ : @ / + = -``."""
    if value is not None and not (
        isinstance(value, str) and _BILLING_PARENT_PATTERN.fullmatch(value)
    ):
        raise ValueError("billing_parent must be 1 to 256 letters, digits and . _ : @ / + = -")
