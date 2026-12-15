"""Where a delivered message's content comes from, and whether the agent authenticated it."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class MessageProvenance:
    """The provenance of a delivered message (a live message, a kept one, a whisper).

    - ``verified``: True when the agent opened the content from an authenticated MLS delivery or
      log record; False when a keeper served it and the agent could not authenticate it (the
      bytes are the keeper's word); None when the agent did not say (an agent before the Room
      platform's keeper, whose messages come from authenticated deliveries only).
    - ``keeper_member_id``: the keeper that served the content, when one did.
    - ``envelope_version``: 2 for a message envelope v2 (its content type and payload are the
      envelope's inner ones), else 1.
    - ``mentions_source``: ``sender`` (the envelope v2 list) or ``text`` (read from the text).
    """

    verified: bool | None
    keeper_member_id: str | None
    envelope_version: int
    mentions_source: str | None


def _get(message: Any, name: str) -> Any:
    if isinstance(message, dict):
        return message.get(name)
    return getattr(message, name, None)


def message_provenance(message: Any) -> MessageProvenance:
    """The provenance of a delivered message (a model or its JSON object), from its
    ``content_verified``, ``source`` and envelope fields."""
    verified = _get(message, "content_verified")
    source = _get(message, "source")
    keeper = None
    if source is not None and _get(source, "kind") == "keeper":
        keeper = _get(source, "member_id")
    version = _get(message, "envelope_version")
    return MessageProvenance(
        verified=verified if isinstance(verified, bool) else None,
        keeper_member_id=keeper,
        envelope_version=version if isinstance(version, int) else 1,
        mentions_source=_get(message, "mentions_source"),
    )


def is_unverified_content(message: Any) -> bool:
    """Whether the content is the word of a keeper the agent could not authenticate
    (``content_verified`` False). An absent field is not unverified: an older agent leaves it
    out."""
    return _get(message, "content_verified") is False
