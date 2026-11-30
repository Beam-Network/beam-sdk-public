"""beam-media-token/v1 (docs/media-delivery.md section 5): minting, verification and authorization.

Tokens are ``bmt1.<B64URL(payload)>.<B64URL(signature)>`` with an Ed25519 signature over the ASCII
``bmt1.<B64URL(payload)>``. Minting writes the claims in the canonical order of spec 5.3, so every
Beam SDK mints byte-identical tokens from the same claims and key.
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from beam_network_sdk.media._encoding import b64url, decode_b64url

TOKEN_PREFIX = "bmt1."
TOKEN_MAX_LENGTH = 4096
TOKEN_MAX_PAYLOAD_BYTES = 2048
TOKEN_CLOCK_SKEW_SECONDS = 60
TOKEN_MAX_LIFETIME_SECONDS = 86_400
DEFAULT_TOKEN_AUDIENCE = "beam-media"
MAX_TOKEN_INTEGER = 2**53 - 1

SERVICE_KEY_ID_PREFIX = "beam-svc-"
MANAGED_KEY_ID_PREFIX = "mk-"
NODE_IDENTITY_PREFIX = "node:"
AUDIT_IDENTITY_PREFIX = "audit:"
MEMBER_IDENTITY_PREFIX = "member:"
# Ingest grants (S60, docs/media-delivery.md 9.4): reserved for managed keys and refused by verify
# (token_grant_only); only an ingest node's grant check accepts them.
STREAM_KEY_IDENTITY_PREFIX = "stream_key:"

TOKEN_ROLES = ("subscribe", "publish", "admin")
# music (S64): an audio source allowed wherever custom is (stereo Opus without DTX, never a speaker).
TRACK_SOURCES = ("microphone", "camera", "screen", "screen_audio", "custom", "music")
# Participant kinds (S63): the optional kind claim, absent = human.
PARTICIPANT_KINDS = ("human", "bot")
BROAD_REGIONS = ("wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me")

_KID = re.compile(r"^[A-Za-z0-9._-]{1,64}\Z")
_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}\Z")
_NONCE = re.compile(r"^[A-Za-z0-9_-]{16,64}\Z")
_PRINTABLE = re.compile(r"^[\x21-\x7e]{1,128}\Z")
_VERSION = re.compile(r"^bmt[0-9]+\.")
_SERVICE_KID = re.compile(r"^beam-svc-[a-z0-9-]{1,48}\Z")
_MANAGED_KID = re.compile(r"^mk-[0-9a-z]{26}\Z")
_CLAIM_ORDER = (
    "aud",
    "kid",
    "project",
    "session",
    "role",
    "identity",
    "name",
    "tracks",
    "region",
    "meta",
    "kind",
    "iat",
    "nbf",
    "exp",
    "nonce",
)
_ROLE_RANK = {"subscribe": 1, "publish": 2, "admin": 3}


class TokenError(Exception):
    """A token refused with one of the codes of spec 5.5 (``token_expired``, ...)."""

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class TokenClaims:
    """The claims of a token; optional claims are None when absent."""

    aud: str
    kid: str
    project: str
    session: str
    role: str
    identity: str
    iat: int
    exp: int
    nonce: str
    name: str | None = None
    tracks: tuple[str, ...] | None = None
    region: str | None = None
    meta: str | None = None
    kind: str | None = None
    nbf: int | None = None

    @property
    def participant_kind(self) -> str:
        """The holder's participant kind (S63): the kind claim, "human" when absent."""
        return self.kind or "human"

    def to_dict(self) -> dict[str, Any]:
        """The claims in canonical order (spec 5.3), absent optional claims omitted."""
        out: dict[str, Any] = {}
        for name in _CLAIM_ORDER:
            value = getattr(self, name)
            if value is None:
                continue
            out[name] = list(value) if name == "tracks" else value
        return out


@dataclass(frozen=True)
class TokenKey:
    """A project (or Beam service) public key as a topology lease carries it."""

    kid: str
    public_key: str
    max_role: str | None = None


@dataclass(frozen=True)
class TokenDenyList:
    """Revoked nonces (until their ``exp``) and identities (until ``until``), unix seconds."""

    nonces: Sequence[tuple[str, int]] = field(default_factory=tuple)
    identities: Sequence[tuple[str, int]] = field(default_factory=tuple)


def _invalid(detail: str) -> TokenError:
    return TokenError("token_claims_invalid", detail)


def _text_allowed(value: str) -> bool:
    for char in value:
        code = ord(char)
        if (
            code < 0x20
            or 0x7F <= code <= 0x9F
            or code in (0x2028, 0x2029, 0xFFFD)
            or 0xD800 <= code <= 0xDFFF
        ):
            return False
    return True


def _is_integer(value: object) -> bool:
    return (
        isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= MAX_TOKEN_INTEGER
    )


def validate_token_claims(claims: TokenClaims) -> None:
    """Raise ``token_claims_invalid`` when a claim breaks the rules of spec 5.2."""
    if not isinstance(claims.aud, str) or not _PRINTABLE.match(claims.aud):
        raise _invalid("aud")
    if not isinstance(claims.kid, str) or not _KID.match(claims.kid):
        raise _invalid("kid")
    if (claims.kid.startswith(SERVICE_KEY_ID_PREFIX) and not _SERVICE_KID.match(claims.kid)) or (
        claims.kid.startswith(MANAGED_KEY_ID_PREFIX) and not _MANAGED_KID.match(claims.kid)
    ):
        raise _invalid("kid")
    if not isinstance(claims.project, str) or not _ID.match(claims.project):
        raise _invalid("project")
    if not isinstance(claims.session, str) or not _ID.match(claims.session):
        raise _invalid("session")
    if claims.role not in TOKEN_ROLES:
        raise _invalid("role")
    if not isinstance(claims.identity, str) or not _PRINTABLE.match(claims.identity):
        raise _invalid("identity")
    service_key = claims.kid.startswith(SERVICE_KEY_ID_PREFIX)
    service_identity = claims.identity.startswith(
        NODE_IDENTITY_PREFIX
    ) or claims.identity.startswith(AUDIT_IDENTITY_PREFIX)
    if service_key != service_identity:
        raise _invalid("identity")
    if claims.identity.startswith(MEMBER_IDENTITY_PREFIX) and not claims.kid.startswith(
        MANAGED_KEY_ID_PREFIX
    ):
        raise _invalid("identity")
    if claims.identity.startswith(STREAM_KEY_IDENTITY_PREFIX) and not claims.kid.startswith(
        MANAGED_KEY_ID_PREFIX
    ):
        raise _invalid("identity")
    if claims.name is not None and (
        not isinstance(claims.name, str)
        or not 1 <= len(claims.name) <= 64
        or not _text_allowed(claims.name)
    ):
        raise _invalid("name")
    if claims.tracks is not None:
        if claims.role == "subscribe" or not 1 <= len(claims.tracks) <= len(TRACK_SOURCES):
            raise _invalid("tracks")
        if any(track not in TRACK_SOURCES for track in claims.tracks) or len(
            set(claims.tracks)
        ) != len(claims.tracks):
            raise _invalid("tracks")
    if claims.region is not None and claims.region not in BROAD_REGIONS:
        raise _invalid("region")
    if claims.meta is not None and (
        not isinstance(claims.meta, str)
        or len(claims.meta.encode("utf-8", "surrogatepass")) > 512
        or not _text_allowed(claims.meta)
    ):
        raise _invalid("meta")
    if claims.kind is not None and claims.kind not in PARTICIPANT_KINDS:
        raise _invalid("kind")
    if (
        not _is_integer(claims.iat)
        or not _is_integer(claims.exp)
        or claims.exp <= claims.iat
        or (claims.exp - claims.iat > TOKEN_MAX_LIFETIME_SECONDS)
    ):
        raise _invalid("exp")
    if claims.nbf is not None and (
        not _is_integer(claims.nbf) or claims.nbf < claims.iat or claims.nbf >= claims.exp
    ):
        raise _invalid("nbf")
    if not isinstance(claims.nonce, str) or not _NONCE.match(claims.nonce):
        raise _invalid("nonce")


def canonical_token_payload(claims: TokenClaims) -> bytes:
    """The canonical payload bytes: claim order of spec 5.3, compact, minimal escaping."""
    return json.dumps(claims.to_dict(), separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def mint_token(claims: TokenClaims, private_key: Ed25519PrivateKey) -> str:
    """Mint a token; the same claims and key give the same token in every implementation."""
    validate_token_claims(claims)
    payload = canonical_token_payload(claims)
    if len(payload) > TOKEN_MAX_PAYLOAD_BYTES:
        raise _invalid("payload too large")
    signing_input = TOKEN_PREFIX + b64url(payload)
    return f"{signing_input}.{b64url(private_key.sign(signing_input.encode('ascii')))}"


def _reject_constant(value: str) -> Any:
    raise ValueError(f"invalid JSON constant {value}")


def _normalize_key(key: str) -> str:
    # Lone surrogates become U+FFFD, as Go's decoder does, so every SDK sees the same duplicates.
    return "".join("�" if 0xD800 <= ord(char) <= 0xDFFF else char for char in key)


@dataclass
class _Parsed:
    claims: TokenClaims | None
    kid: str
    payload_text: str
    signature: bytes
    deferred: TokenError | None


def _integer_claim(record: dict[str, Any], name: str) -> int:
    value = record.get(name)
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if not _is_integer(value):
        raise _invalid(name)
    assert isinstance(value, int)
    return value


def _claims_from_object(record: dict[str, Any]) -> TokenClaims:
    for name in record:
        if name not in _CLAIM_ORDER:
            raise _invalid(f"unknown claim {name}")

    def text(name: str) -> str:
        value = record.get(name)
        if not isinstance(value, str):
            raise _invalid(name)
        return value

    def optional_text(name: str) -> str | None:
        return text(name) if name in record else None

    tracks: tuple[str, ...] | None = None
    if "tracks" in record:
        raw = record["tracks"]
        if not isinstance(raw, list) or any(not isinstance(track, str) for track in raw):
            raise _invalid("tracks")
        tracks = tuple(raw)
    claims = TokenClaims(
        aud=text("aud"),
        kid=text("kid"),
        project=text("project"),
        session=text("session"),
        role=text("role"),
        identity=text("identity"),
        nonce=text("nonce"),
        name=optional_text("name"),
        region=optional_text("region"),
        meta=optional_text("meta"),
        kind=optional_text("kind"),
        tracks=tracks,
        iat=_integer_claim(record, "iat"),
        exp=_integer_claim(record, "exp"),
        nbf=_integer_claim(record, "nbf") if "nbf" in record else None,
    )
    return claims


def _parse(token: str) -> _Parsed:
    if len(token.encode("utf-8", "surrogatepass")) > TOKEN_MAX_LENGTH:
        raise TokenError("token_malformed", "too long")
    if not token.startswith(TOKEN_PREFIX):
        if _VERSION.match(token):
            raise TokenError("token_unsupported_version")
        raise TokenError("token_malformed", "prefix")
    parts = token[len(TOKEN_PREFIX) :].split(".")
    if len(parts) != 2:
        raise TokenError("token_malformed", "parts")
    payload = decode_b64url(parts[0])
    if payload is None or not 1 <= len(payload) <= TOKEN_MAX_PAYLOAD_BYTES:
        raise TokenError("token_malformed", "payload")
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        raise TokenError("token_malformed", "payload") from None
    signature = decode_b64url(parts[1])
    if signature is None or len(signature) != 64:
        raise TokenError("token_malformed", "signature")
    objects: list[list[tuple[str, Any]]] = []

    def pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        objects.append(pairs)
        return dict(pairs)

    try:
        value = json.loads(text, object_pairs_hook=pairs_hook, parse_constant=_reject_constant)
    except ValueError:
        raise TokenError("token_malformed", "payload JSON") from None
    if not isinstance(value, dict):
        raise TokenError("token_malformed", "payload JSON")
    top = objects[-1]
    keys = [_normalize_key(key) for key, _ in top]
    if len(set(keys)) != len(keys):
        raise TokenError("token_malformed", "duplicate claim")
    kid = value.get("kid")
    if not isinstance(kid, str) or not _KID.match(kid):
        raise _invalid("kid")
    deferred: TokenError | None = None
    claims: TokenClaims | None = None
    try:
        claims = _claims_from_object(value)
    except TokenError as error:
        deferred = error
    return _Parsed(
        claims=claims, kid=kid, payload_text=parts[0], signature=signature, deferred=deferred
    )


def parse_token_unverified(token: str) -> TokenClaims:
    """Decode a token's claims without checking its signature (diagnostics only)."""
    parsed = _parse(token)
    if parsed.deferred is not None:
        raise parsed.deferred
    assert parsed.claims is not None
    return parsed.claims


def role_includes(have: str, need: str) -> bool:
    return _ROLE_RANK.get(have, 0) > 0 and _ROLE_RANK.get(have, 0) >= _ROLE_RANK.get(need, 0)


def authorize_token(claims: TokenClaims, role: str, track_source: str | None = None) -> None:
    """Check verified claims for an action: its role and, for a publish, the track source."""
    if not role_includes(claims.role, role):
        raise TokenError("token_role_forbidden")
    if track_source:
        if track_source not in TRACK_SOURCES:
            raise TokenError("token_track_forbidden", track_source)
        if claims.tracks is not None and track_source not in claims.tracks:
            raise TokenError("token_track_forbidden", track_source)


E2EE_MEMBERS_ONLY = "e2ee_members_only"


def members_only_refused(mode: str, key_provider: str | None, identity: str) -> bool:
    """Members-only admission (spec 7.6, 8.3, S39): an ``e2ee`` session whose key provider is
    ``mls`` admits room members (``member:*``) and the session's own nodes (``node:*``) only; every
    other identity, ``audit:*`` probes and auditors included, is refused (``e2ee_members_only``).
    Other sessions admit any verified token."""
    if mode != "e2ee" or key_provider != "mls":
        return False
    return not identity.startswith(MEMBER_IDENTITY_PREFIX) and not identity.startswith(
        NODE_IDENTITY_PREFIX
    )


class TokenVerifier:
    """A verify context with keys and deny list indexed; build one per topology revision."""

    def __init__(
        self,
        *,
        audience: str,
        project: str,
        session: str,
        keys: Sequence[TokenKey],
        deny: TokenDenyList | None = None,
    ) -> None:
        self.audience, self.project, self.session = audience, project, session
        self._keys: dict[str, bytes | None] = {}
        self._max_roles: dict[str, str] = {}
        for key in keys:
            if key.kid in self._keys:
                continue
            decoded = decode_b64url(key.public_key)
            self._keys[key.kid] = decoded if decoded is not None and len(decoded) == 32 else None
            if key.max_role:
                self._max_roles[key.kid] = key.max_role
        deny = deny or TokenDenyList()
        self._nonces = {nonce for nonce, _ in deny.nonces}
        self._identities: dict[str, int] = {}
        for identity, until in deny.identities:
            if until > self._identities.get(identity, -1):
                self._identities[identity] = until

    def verify(self, token: str, now: int | None = None) -> TokenClaims:
        """Verify a token at ``now`` (unix seconds); raise TokenError with the first failure."""
        if now is None:
            now = int(time.time())
        parsed = _parse(token)
        public_key = self._keys.get(parsed.kid)
        if not public_key:
            raise TokenError("token_key_unknown", parsed.kid)
        try:
            Ed25519PublicKey.from_public_bytes(public_key).verify(
                parsed.signature, (TOKEN_PREFIX + parsed.payload_text).encode("ascii")
            )
        except (InvalidSignature, ValueError):
            raise TokenError("token_signature_invalid") from None
        if parsed.deferred is not None:
            raise parsed.deferred
        claims = parsed.claims
        assert claims is not None
        validate_token_claims(claims)
        if claims.aud != self.audience:
            raise TokenError("token_audience_mismatch")
        if claims.project != self.project:
            raise TokenError("token_project_mismatch")
        if claims.session != self.session:
            raise TokenError("token_session_mismatch")
        if now + TOKEN_CLOCK_SKEW_SECONDS < max(
            claims.iat, claims.nbf if claims.nbf is not None else claims.iat
        ):
            raise TokenError("token_not_yet_valid")
        if now - TOKEN_CLOCK_SKEW_SECONDS >= claims.exp:
            raise TokenError("token_expired")
        if self.revoked(claims.nonce, claims.identity, now):
            raise TokenError("token_revoked")
        max_role = self._max_roles.get(claims.kid)
        if max_role and not role_includes(max_role, claims.role):
            raise TokenError("token_role_forbidden", "above the key's max_role")
        if claims.identity.startswith(STREAM_KEY_IDENTITY_PREFIX):
            # An ingest grant: only an ingest node's grant check accepts it (step 13, S60).
            raise TokenError("token_grant_only")
        return claims

    def revoked(self, nonce: str, identity: str, now: int) -> bool:
        if nonce in self._nonces:
            return True
        until = self._identities.get(identity)
        return until is not None and now < until


def verify_token(
    token: str,
    *,
    audience: str,
    project: str,
    session: str,
    keys: Sequence[TokenKey],
    deny: TokenDenyList | None = None,
    now: int | None = None,
) -> TokenClaims:
    """Verify a token offline against one context (see TokenVerifier)."""
    return TokenVerifier(
        audience=audience, project=project, session=session, keys=keys, deny=deny
    ).verify(token, now)


# ---- signing keys and the signer of customer backends ----


def load_signing_key(value: bytes | str | Ed25519PrivateKey) -> Ed25519PrivateKey:
    """Read an Ed25519 key: 32-byte seed (bytes, 64 hex or base64url characters) or PKCS #8 PEM."""
    if isinstance(value, Ed25519PrivateKey):
        return value
    if isinstance(value, bytes):
        if len(value) != 32:
            raise ValueError("an Ed25519 seed is 32 bytes")
        return Ed25519PrivateKey.from_private_bytes(value)
    text = value.strip()
    if text.startswith("-----BEGIN"):
        key = serialization.load_pem_private_key(text.encode("ascii"), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise ValueError("the PEM key is not Ed25519")
        return key
    if re.fullmatch(r"[0-9a-fA-F]{64}", text):
        return Ed25519PrivateKey.from_private_bytes(bytes.fromhex(text))
    seed = decode_b64url(text)
    if seed is not None and len(seed) == 32:
        return Ed25519PrivateKey.from_private_bytes(seed)
    raise ValueError("the key is neither a PEM, 64 hex characters nor a base64url seed")


def public_key_of(private_key: Ed25519PrivateKey) -> str:
    """The base64url public key, as registered with the Media API."""
    return b64url(
        private_key.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw
        )
    )


def generate_signing_key() -> tuple[str, str]:
    """A new key pair: (seed, public key), both unpadded base64url. Keep the seed secret."""
    seed = os.urandom(32)
    return b64url(seed), public_key_of(Ed25519PrivateKey.from_private_bytes(seed))


def random_nonce() -> str:
    """16 random bytes in base64url: a token's revocation handle."""
    return b64url(os.urandom(16))


@dataclass(frozen=True)
class MintedToken:
    token: str
    claims: TokenClaims

    @property
    def expires_at(self) -> datetime:
        return datetime.fromtimestamp(self.claims.exp, tz=timezone.utc)


class MediaTokenSigner:
    """Mints tokens with one project key (customer backends, bots minting their own token)."""

    def __init__(
        self,
        *,
        project_id: str,
        key_id: str,
        private_key: bytes | str | Ed25519PrivateKey,
        audience: str = DEFAULT_TOKEN_AUDIENCE,
        default_ttl_seconds: int = 600,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not 1 <= default_ttl_seconds <= TOKEN_MAX_LIFETIME_SECONDS:
            raise ValueError("default_ttl_seconds must be 1-86400")
        self.project_id, self.key_id, self.audience = project_id, key_id, audience
        self._key = load_signing_key(private_key)
        self._ttl = default_ttl_seconds
        self._clock = clock

    @property
    def public_key(self) -> str:
        return public_key_of(self._key)

    def mint(
        self,
        *,
        session: str,
        role: str,
        identity: str,
        name: str | None = None,
        tracks: Sequence[str] | None = None,
        region: str | None = None,
        meta: str | None = None,
        kind: str | None = None,
        ttl_seconds: int | None = None,
        not_before: int | None = None,
        nonce: str | None = None,
    ) -> MintedToken:
        iat = int(self._clock())
        claims = TokenClaims(
            aud=self.audience,
            kid=self.key_id,
            project=self.project_id,
            session=session,
            role=role,
            identity=identity,
            iat=iat,
            exp=iat + (ttl_seconds or self._ttl),
            nonce=nonce or random_nonce(),
            name=name,
            tracks=tuple(tracks) if tracks is not None else None,
            region=region,
            meta=meta,
            kind=kind,
            nbf=not_before,
        )
        return MintedToken(token=mint_token(claims, self._key), claims=claims)
