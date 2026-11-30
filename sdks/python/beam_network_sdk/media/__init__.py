"""Beam media for Python servers (https://docs.b1m.ai/docs/media).

Install with ``pip install "beam-network-sdk[media]"`` (``cryptography``) for tokens, webhooks,
SFrame and key documents, and ``"beam-network-sdk[media-rtc]"`` (adds ``aiortc``) for server-side
participants: ``from beam_network_sdk.media.participant import Participant``.
"""

from beam_network_sdk.media.directory import MediaRequestError, fetch_ice, join, send_beacon
from beam_network_sdk.media.keys import (
    CallbackKeyProvider,
    CustomerKeyProvider,
    KeyDocumentError,
    KeyProvider,
    MediaKeyIssuer,
    MediaKeys,
    MemorySenderCounterStore,
    validate_media_keys,
)
from beam_network_sdk.media.sealed import (
    SEALED_KEYS_SCHEMA,
    SealedKeyProvider,
    open_sealed_keys,
    parse_seal_key,
    seal_keys,
    seal_public_key,
)
from beam_network_sdk.media.sframe import (
    SFrameError,
    SFrameReceiver,
    SFrameSender,
    SFrameSessionReceivers,
    derive_customer_base_key,
    sframe_base_key_from_mls,
)
from beam_network_sdk.media.token import (
    DEFAULT_TOKEN_AUDIENCE,
    MediaTokenSigner,
    MintedToken,
    TokenClaims,
    TokenDenyList,
    TokenError,
    TokenKey,
    TokenVerifier,
    authorize_token,
    generate_signing_key,
    load_signing_key,
    mint_token,
    parse_token_unverified,
    public_key_of,
    verify_token,
)
from beam_network_sdk.media.version import CLIENT, MEDIA_SDK_VERSION
from beam_network_sdk.media.webhook import (
    MediaWebhookEvent,
    WebhookError,
    verify_media_webhook,
    verify_webhook,
)

__all__ = [
    "CLIENT",
    "DEFAULT_TOKEN_AUDIENCE",
    "MEDIA_SDK_VERSION",
    "CallbackKeyProvider",
    "CustomerKeyProvider",
    "SEALED_KEYS_SCHEMA",
    "SealedKeyProvider",
    "KeyDocumentError",
    "KeyProvider",
    "MediaKeyIssuer",
    "MediaKeys",
    "MediaRequestError",
    "MediaTokenSigner",
    "MediaWebhookEvent",
    "MemorySenderCounterStore",
    "MintedToken",
    "SFrameError",
    "SFrameReceiver",
    "SFrameSender",
    "SFrameSessionReceivers",
    "TokenClaims",
    "TokenDenyList",
    "TokenError",
    "TokenKey",
    "TokenVerifier",
    "WebhookError",
    "authorize_token",
    "derive_customer_base_key",
    "fetch_ice",
    "generate_signing_key",
    "join",
    "load_signing_key",
    "mint_token",
    "open_sealed_keys",
    "parse_seal_key",
    "parse_token_unverified",
    "public_key_of",
    "seal_keys",
    "seal_public_key",
    "send_beacon",
    "sframe_base_key_from_mls",
    "validate_media_keys",
    "verify_media_webhook",
    "verify_token",
    "verify_webhook",
]
