"""Box API helpers: Box as a source and as a destination.

A Box file is read over plain HTTP. The SDK looks the file up with the caller's access token,
then asks Box for its content with redirects off; Box answers with a pre-authorised download
URL, and only that URL is passed on. A Box destination is written through upload sessions the
SDK opens, by workers holding file-scoped tokens the SDK mints. The user's token never leaves
this process.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import math
import re
import secrets
import threading
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Coroutine
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, TypeVar
from urllib.parse import quote, urlsplit

from pydantic import SecretStr

from beam_network_sdk.destination_session import (
    DestinationSessionPlan,
    DestinationSessionPlanSource,
    DestinationSessionSourceSigner,
)
from beam_network_sdk.exceptions import BoxAPIError, BoxDestinationError
from beam_network_sdk.models import (
    BoxProviderDestination,
    BoxProviderSource,
    CompactTransferPlanDescriptor,
    PreparedHttpSource,
    TransferPrepareResponse,
    _box_file_name_problem,
)

BOX_API_BASE_URL = "https://api.box.com/2.0"

#: Box documents its download URLs as valid for about 15 minutes. Routes claim one minute
#: less, so a URL is never advertised past its real expiry.
BOX_DOWNLOAD_URL_TTL_SECONDS = 14 * 60

#: BeamCore rejects a route with less than 600 s of life left. A resolved download link is
#: shared across chunks only while it keeps that plus a minute's margin, so a 14-minute link
#: serves for about 3 minutes before the next chunk resolves a fresh one.
BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS = 600 + 60

#: Attempts per Box call while Box answers 429 (rate limited) or, for a download, 202
#: (not ready).
BOX_MAX_ATTEMPTS = 5

#: Every Box call is abandoned after this long.
BOX_REQUEST_TIMEOUT_SECONDS = 30.0

_DOWNLOAD_CACHE_MAX_ENTRIES = 1024

_MAX_RETRY_WAIT_SECONDS = 30.0
_DEFAULT_RETRY_WAIT_SECONDS = 1.0
_FILE_FIELDS = "name,size,sha1,etag,file_version"
_FOLDER_ITEM_FIELDS = "id,type,name,size,sha1,etag,file_version"
_FOLDER_PAGE_LIMIT = 1000
_BOX_ID = re.compile(r"^[0-9]+$")
_ERROR_CODE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_WWW_AUTHENTICATE_ERROR = re.compile(r'error="([^"]*)"')


@dataclass(frozen=True)
class BoxFileInfo:
    """What ``GET /files/{id}`` tells us about a file."""

    file_id: str
    #: The file version current when the file was read. Every worker read is pinned to it.
    version_id: str
    name: str
    size: int
    sha1: str | None = None
    etag: str | None = None


@dataclass(frozen=True)
class BoxDownloadGrant:
    #: Pre-authorised download URL. It carries no token.
    url: str
    expires_at: str


_DownloadKey = tuple[str, str, str, str]

#: Resolved links, or the in-flight resolution other signers wait on, by API, file, version
#: and token digest. The digest keeps one caller's link from serving another; the token itself
#: is never stored. Failures are never cached.
_download_cache: OrderedDict[_DownloadKey, Future[BoxDownloadGrant]] = OrderedDict()
_download_cache_lock = threading.Lock()


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _api_base(base_url: str) -> str:
    return base_url.rstrip("/")


def file_info(source: BoxProviderSource) -> BoxFileInfo:
    """``GET /files/{id}``: the name, size, SHA-1, etag and current version of one file."""
    file_id = _box_id(source.file_id, "file_id")
    step = f"file {file_id} lookup"
    response, _ = _request(
        source.token,
        f"{_api_base(source.api_base_url)}/files/{file_id}?fields={_FILE_FIELDS}",
        step,
        retry_not_ready=False,
    )
    if response.status_code != 200:
        raise _error(response, step)
    file = _json(response, step)
    version = file.get("file_version")
    version_id = version.get("id") if isinstance(version, dict) else None
    name = file.get("name")
    size = file.get("size")
    if (
        file.get("id") != file_id
        or not isinstance(name, str)
        or not isinstance(size, int)
        or isinstance(size, bool)
        or not isinstance(version_id, str)
    ):
        raise RuntimeError(f"Box {step} returned a malformed file")
    sha1 = file.get("sha1")
    etag = file.get("etag")
    return BoxFileInfo(
        file_id=file_id,
        version_id=version_id,
        name=name,
        size=size,
        sha1=sha1 if isinstance(sha1, str) else None,
        etag=etag if isinstance(etag, str) else None,
    )


def download_url(source: BoxProviderSource, version_id: str) -> BoxDownloadGrant:
    """The pre-authorised download URL for one file version.

    Every chunk of a file reads the same link with its own ``Range``, so a link is shared until
    it nears ``BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS`` of remaining life, and concurrent signers
    wait on one in-flight resolution instead of each calling Box.
    """
    file_id = _box_id(source.file_id, "file_id")
    version = _box_id(version_id, "file version id")
    token_digest = hashlib.sha256(source.token.get_secret_value().encode()).hexdigest()
    key = (_api_base(source.api_base_url), file_id, version, token_digest)
    with _download_cache_lock:
        now = _utcnow()
        shared = _download_cache.get(key)
        if shared is not None and not _reusable(shared, now):
            shared = None
        if shared is None:
            owned: Future[BoxDownloadGrant] = Future()
            _download_cache.pop(key, None)
            _make_room(now)
            _download_cache[key] = owned
    if shared is not None:
        return shared.result()
    try:
        grant = _resolve_download_url(source, file_id, version)
    except BaseException as exc:
        with _download_cache_lock:
            if _download_cache.get(key) is owned:
                del _download_cache[key]
        owned.set_exception(exc)
        raise
    owned.set_result(grant)
    return grant


def _reusable(entry: Future[BoxDownloadGrant], now: datetime) -> bool:
    if not entry.done():
        return True
    if entry.exception() is not None:
        return False
    remaining = datetime.fromisoformat(entry.result().expires_at) - now
    return remaining.total_seconds() >= BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS


def _make_room(now: datetime) -> None:
    """Drop links too close to expiry to be served, then the oldest entries, to stay bounded."""
    if len(_download_cache) < _DOWNLOAD_CACHE_MAX_ENTRIES:
        return
    for key in [key for key, entry in _download_cache.items() if not _reusable(entry, now)]:
        del _download_cache[key]
    while len(_download_cache) >= _DOWNLOAD_CACHE_MAX_ENTRIES:
        _download_cache.popitem(last=False)


def _resolve_download_url(
    source: BoxProviderSource, file_id: str, version: str
) -> BoxDownloadGrant:
    """``GET /files/{id}/content?version=`` with redirects off.

    Box answers ``302`` with a pre-authorised download URL, which is the only form of the file
    that may reach BeamCore and the workers.
    """
    step = f"file {file_id} version {version} download"
    response, sent_at = _request(
        source.token,
        f"{_api_base(source.api_base_url)}/files/{file_id}/content?version={version}",
        step,
        retry_not_ready=True,
    )
    if response.status_code != 302:
        raise _error(response, step)
    location = response.headers.get("location") or ""
    parts = urlsplit(location)
    if not parts.netloc:
        raise RuntimeError(f"Box {step} redirected without an absolute download URL")
    if parts.scheme != "https":
        raise RuntimeError(f"Box {step} redirected to a non-HTTPS download URL")
    expires_at = sent_at + timedelta(seconds=BOX_DOWNLOAD_URL_TTL_SECONDS)
    return BoxDownloadGrant(url=location, expires_at=expires_at.isoformat())


def box_folder_sources(
    *,
    folder_id: str,
    token: str | SecretStr,
    api_base_url: str = BOX_API_BASE_URL,
    storage_location: str | None = None,
) -> list[BoxProviderSource]:
    """Expand one Box folder into one source per file, recursing into subfolders.

    Each source's ``path`` is the file's path relative to the chosen folder, so a destination
    prefix ending in ``/`` receives the folder's layout. The root folder is ``"0"``.
    Zero-byte files are skipped because Beam cannot transfer them.
    """
    secret = token if isinstance(token, SecretStr) else SecretStr(token)
    sources: list[BoxProviderSource] = []

    def walk(current: str, prefix: str) -> None:
        for entry in _list_folder(secret, api_base_url, current):
            if entry["type"] == "folder":
                walk(entry["id"], f"{prefix}{entry['name']}/")
            elif entry["type"] == "file" and entry.get("size") != 0:
                sources.append(
                    BoxProviderSource(
                        file_id=entry["id"],
                        token=secret,
                        path=f"{prefix}{entry['name']}",
                        api_base_url=api_base_url,
                        storage_location=storage_location,
                    )
                )

    walk(_box_id(folder_id, "folder_id"), "")
    return sources


def _list_folder(token: SecretStr, base_url: str, folder_id: str) -> list[dict[str, Any]]:
    """Every item of one folder, following ``next_marker`` until Box reports no further page."""
    step = f"folder {folder_id} listing"
    entries: list[dict[str, Any]] = []
    seen_markers: set[str] = set()
    marker: str | None = None
    while True:
        query = f"usemarker=true&limit={_FOLDER_PAGE_LIMIT}&fields={_FOLDER_ITEM_FIELDS}"
        if marker:
            query += f"&marker={quote(marker, safe='')}"
        response, _ = _request(
            token,
            f"{_api_base(base_url)}/folders/{folder_id}/items?{query}",
            step,
            retry_not_ready=False,
        )
        if response.status_code != 200:
            raise _error(response, step)
        page = _json(response, step)
        raw_entries = page.get("entries")
        if not isinstance(raw_entries, list):
            raise RuntimeError(f"Box {step} returned a malformed page")
        for raw in raw_entries:
            if (
                not isinstance(raw, dict)
                or not isinstance(raw.get("type"), str)
                or not isinstance(raw.get("id"), str)
                or not isinstance(raw.get("name"), str)
            ):
                raise RuntimeError(f"Box {step} returned a malformed item")
            entry: dict[str, Any] = {
                "type": raw["type"],
                "id": _box_id(raw["id"], "item id"),
                "name": raw["name"],
            }
            if isinstance(raw.get("size"), int):
                entry["size"] = raw["size"]
            entries.append(entry)
        next_marker = page.get("next_marker")
        if not isinstance(next_marker, str) or not next_marker:
            return entries
        if next_marker in seen_markers:
            raise RuntimeError(f"Box {step} repeated a page marker")
        seen_markers.add(next_marker)
        marker = next_marker


def _request(
    token: SecretStr, url: str, step: str, *, retry_not_ready: bool
) -> tuple[Any, datetime]:
    """One authenticated Box call.

    Redirects are never followed, so the token is only ever sent to the Box API. A 429, and a
    202 where ``retry_not_ready`` is set, is retried after ``Retry-After``.
    """
    import httpx  # type: ignore

    attempt = 1
    while True:
        sent_at = _utcnow()
        response = httpx.get(
            url,
            headers={"Authorization": f"Bearer {token.get_secret_value()}"},
            follow_redirects=False,
            timeout=BOX_REQUEST_TIMEOUT_SECONDS,
        )
        retryable = response.status_code == 429 or (retry_not_ready and response.status_code == 202)
        if not retryable:
            return response, sent_at
        if attempt >= BOX_MAX_ATTEMPTS:
            state = "rate limited" if response.status_code == 429 else "not ready"
            raise _error(response, f"{step} (still {state} after {BOX_MAX_ATTEMPTS} attempts)")
        time.sleep(_retry_after_seconds(response.headers.get("retry-after")))
        attempt += 1


def _retry_after_seconds(header: str | None) -> float:
    try:
        seconds = float(header) if header is not None and header.strip() else -1.0
    except ValueError:
        seconds = -1.0
    if seconds < 0 or seconds != seconds:
        return _DEFAULT_RETRY_WAIT_SECONDS
    return min(seconds, _MAX_RETRY_WAIT_SECONDS)


def _error(response: Any, step: str) -> BoxAPIError:
    """Name the status and Box's error code, never the token or the response body."""
    code = _error_code(response)
    status = int(response.status_code)
    detail = f"status={status}" + (f" code={code}" if code else "")
    if status == 401:
        return BoxAPIError(f"Box access token expired or invalid ({step}: {detail})", 401, code)
    return BoxAPIError(f"Box {step} failed {detail}", status, code)


def _error_code(response: Any) -> str | None:
    code: object = None
    try:
        body = json.loads(response.text or "null")
    except ValueError:
        body = None
    if isinstance(body, dict):
        # API errors carry ``code``; OAuth endpoints answer ``{"error": ...}``.
        code = body.get("code") or body.get("error")
    if not isinstance(code, str):
        match = _WWW_AUTHENTICATE_ERROR.search(response.headers.get("www-authenticate") or "")
        code = match.group(1) if match else None
    return code if isinstance(code, str) and _ERROR_CODE.fullmatch(code) else None


def _json(response: Any, step: str) -> dict[str, Any]:
    try:
        payload = response.json()
    except ValueError as exc:
        raise RuntimeError(f"Box {step} returned a malformed response") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"Box {step} returned a malformed response")
    return payload


def _box_id(value: object, label: str) -> str:
    """Box IDs are decimal strings; anything else would change the API path it is placed in."""
    if not isinstance(value, str) or not _BOX_ID.fullmatch(value):
        raise ValueError(f"Box {label} must be a numeric ID string")
    return value


# Box as a destination.

BOX_UPLOAD_BASE_URL = "https://upload.box.com/api/2.0"
BOX_OAUTH_BASE_URL = "https://api.box.com/oauth2"

#: Box opens chunked upload sessions only for files of 20 MB and more, so a source below this
#: size is one chunk written with a single form upload.
BOX_FORM_UPLOAD_MAX_BYTES = 20 * 1024 * 1024
BOX_WORKER_CREDENTIAL_MAX_COUNT = 16

#: Credentials handed to BeamCore keep at least this much life; an older set is replaced.
BOX_CREDENTIAL_MIN_REMAINING_SECONDS = 20 * 60

#: Route metadata naming a route's ``box_session`` group; the compact route carries it as its
#: group.
BOX_SESSION_GROUP_ID_METADATA_KEY = "box_session_group_id"

_TOKEN_EXCHANGE_GRANT = "urn:ietf:params:oauth:grant-type:token-exchange"
_ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token"
_DESTINATION_CONCURRENCY = 4
_VERSION_PAGE_LIMIT = 1000
_HEX_SHA1 = re.compile(r"^[0-9a-f]{40}$")
_ANY_SHA1 = re.compile(r"^[0-9a-fA-F]{40}$")
_ISO_TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$")
_SESSION_FIELDS = ("session_id", "list_parts_url", "commit_url", "abort_url", "status_url")
_GROUP_FIELDS = frozenset(
    {
        "kind",
        "multipart_group_id",
        "source_id",
        "destination_id",
        "file_id",
        "placeholder_created",
        "session_id",
        "upload_part_url",
        "list_parts_url",
        "commit_url",
        "abort_url",
        "status_url",
        "part_size",
        "expected_object_size",
        "trusted_sha1",
        "control_headers",
        "worker_credentials",
        "box_user_id",
    }
)
_PROTOCOL_OWNED_HEADERS = frozenset({"content-range", "content-md5", "content-type", "digest"})
#: Hugging Face and Box domains, whose downloads redirect to a CDN.
_REDIRECTING_DOWNLOAD_DOMAINS = ("hf.co", "huggingface.co", "box.com", "boxcloud.com")

_T = TypeVar("_T")


def source_digest_readable(source: PreparedHttpSource) -> bool:
    """Whether BeamCore's source digest pass can read a prepared source, by BeamCore's own rule.

    Without a trusted SHA-1, BeamCore commits an upload session with the SHA-1 its digest
    workers read from the source. They send one GET and never follow a redirect, so only a
    directly readable HTTPS source qualifies (an S3/R2-style presigned URL or plain HTTPS).
    Hugging Face and Box downloads redirect to a CDN, so they never do, by provider label or
    by URL host.
    """
    if (source.provider or "").strip().lower() in {"huggingface", "box"}:
        return False
    try:
        url = urlsplit(source.url)
        hostname = url.hostname
    except ValueError:
        return False
    if url.scheme != "https" or not hostname:
        return False
    return not _redirecting_download_host(hostname)


def _redirecting_download_host(hostname: str) -> bool:
    host = hostname.lower().removesuffix(".")
    return any(
        host == domain or host.endswith(f".{domain}") for domain in _REDIRECTING_DOWNLOAD_DOMAINS
    )


def _async_client() -> Any:
    """The HTTP client of one Box destination: no redirects, a timeout on every call."""
    import httpx  # type: ignore

    return httpx.AsyncClient(follow_redirects=False, timeout=BOX_REQUEST_TIMEOUT_SECONDS)


@dataclass
class _UploadSession:
    id: str
    part_size: int
    upload_part_url: str
    list_parts_url: str
    commit_url: str
    abort_url: str
    status_url: str


@dataclass
class _MintedToken:
    """A token the SDK minted.

    It is known by its fingerprint everywhere; the token itself is held in memory only until
    it is revoked or expires, because revoking it needs the value.
    """

    credential_id: str
    kind: Literal["worker", "control"]
    fingerprint: str
    expires_at: datetime
    token: str | None


@dataclass
class _Group:
    source_id: str
    #: The planned source, which ``sign_source`` signs a whole read of.
    source: DestinationSessionPlanSource
    name: str
    size: int
    trusted_sha1: str | None
    file_id: str
    placeholder_created: bool
    group_id: str = ""
    placeholder_deleted: bool = False
    #: Every version of the file when it was planned: the post-check allows only these and
    #: the committed one.
    planned_version_ids: set[str] = field(default_factory=set)
    #: ``None`` for a form upload.
    session: _UploadSession | None = None
    #: Every token minted for the group, revoked or not.
    tokens: list[_MintedToken] = field(default_factory=list)
    #: The worker credentials handed out last.
    worker_ids: list[str] = field(default_factory=list)
    control_id: str | None = None
    state: Literal["open", "finalized", "abandoned"] = "open"
    verified: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass
class _EmptyFile:
    file_id: str
    created: bool


class BoxDestinationSessionProvider:
    """The Box implementation of :class:`~beam_network_sdk.destination_session.DestinationSessionProvider`.

    Each source becomes one file in the configured folder: a source of 20 MiB or more is
    uploaded through a new-version upload session in parts of Box's size, a smaller one
    through one form upload, and an empty one is written here directly. The user's token
    never leaves this process: workers get file-scoped ``item_upload`` tokens, BeamCore a
    separate control token with the same scope.

    A Box token cannot be restricted to a byte range, so any worker token can write any range
    of the session. BeamCore therefore verifies every part before it commits, pins the part
    ids it listed, and aborts the session right after the commit to seal it.
    """

    def __init__(
        self,
        *,
        config: BoxProviderDestination,
        destination_id: str,
        trusted_sha1: Callable[[DestinationSessionPlanSource], Awaitable[str | None]],
        sign_source: DestinationSessionSourceSigner,
    ) -> None:
        self.destination_id = destination_id
        self._config = config.model_copy()
        self._resolve_trusted_sha1 = trusted_sha1
        self._sign_source_read = sign_source
        self._api = _api_base(self._config.api_base_url)
        self._upload = _api_base(self._config.upload_base_url)
        self._oauth = _api_base(self._config.oauth_base_url)
        self._limit = asyncio.Semaphore(_DESTINATION_CONCURRENCY)
        self._groups: dict[str, _Group] = {}
        self._empty_files: list[_EmptyFile] = []
        self._part_size = 0
        #: BeamCore's plan, once checked: the pin of every source read.
        self._plan_descriptor: CompactTransferPlanDescriptor | None = None
        self._box_user_id = ""
        self._closed = False
        self._client: Any = None
        _box_id(self._config.folder_id, "folder_id")

    async def plan(self, sources: list[DestinationSessionPlanSource]) -> DestinationSessionPlan:
        if self._groups or self._empty_files:
            raise RuntimeError("a Box destination is planned once")
        named = [(source, self._file_name(source, len(sources))) for source in sources]
        seen: set[str] = set()
        for _, name in named:
            if name in seen:
                raise BoxDestinationError(
                    "box_duplicate_file_name",
                    f'two sources would both be written as "{name}" in Box folder '
                    f"{self._config.folder_id}",
                )
            seen.add(name)
        empty = [(source, name) for source, name in named if source.prepared.size == 0]
        transferred = [(source, name) for source, name in named if source.prepared.size > 0]
        if not transferred:
            raise BoxDestinationError(
                "box_nothing_to_transfer",
                "every source is empty, so there is no transfer to run; Beam writes an empty "
                "source to Box only alongside a transfer",
            )
        form = [
            source.prepared.source_id
            for source, _ in transferred
            if source.prepared.size < BOX_FORM_UPLOAD_MAX_BYTES
        ]
        if form and len(form) != len(transferred):
            raise BoxDestinationError(
                "box_mixed_upload_kinds",
                f"a Box transfer cannot mix sources below {BOX_FORM_UPLOAD_MAX_BYTES} bytes, "
                "written with one form upload each, with larger sources, written through upload "
                f"sessions: split them into separate transfers (below: {', '.join(form)})",
            )

        async def digest(source: DestinationSessionPlanSource) -> str | None:
            # A form upload runs without a trusted digest, so failing to read one only lowers
            # its assurance.
            if not form:
                return await self._resolve_trusted_sha1(source)
            try:
                return await self._resolve_trusted_sha1(source)
            except Exception:
                return None

        digests = await self._settle([self._limited(digest(source)) for source, _ in transferred])
        for (source, _), value in zip(transferred, digests, strict=True):
            if value is not None and not _HEX_SHA1.fullmatch(value):
                raise ValueError(
                    f"the trusted SHA-1 of source {source.prepared.source_id} is not a hex SHA-1"
                )
            # Without a trusted SHA-1, a session commits with the SHA-1 of BeamCore's source
            # digest pass.
            if not form and value is None and not source_digest_readable(source.prepared):
                raise BoxDestinationError(
                    "box_trusted_digest_required",
                    f"source {source.prepared.source_id} has no trusted whole-file SHA-1, which "
                    "Box requires to commit an upload session, and BeamCore cannot digest it: its "
                    "digest pass reads only a directly readable HTTPS source, and Hugging Face and "
                    "Box downloads redirect",
                )

        async def place(
            source: DestinationSessionPlanSource, name: str, trusted: str | None
        ) -> None:
            prepared = source.prepared
            file_id, created = await self._place_file(name, prepared.size)
            group = _Group(
                source_id=prepared.source_id,
                source=source,
                name=name,
                size=prepared.size,
                trusted_sha1=trusted,
                file_id=file_id,
                placeholder_created=created,
            )
            self._groups[prepared.source_id] = group
            group.planned_version_ids = set((await self._file_versions(file_id))[1])
            if not form:
                group.session = await self._open_session(group)

        try:
            self._box_user_id = await self._current_user_id()
            await self._settle(
                [
                    self._limited(place(source, name, trusted))
                    for (source, name), trusted in zip(transferred, digests, strict=True)
                ]
            )
            part_sizes = {
                group.session.part_size if group.session else BOX_FORM_UPLOAD_MAX_BYTES
                for group in self._groups.values()
            }
            if len(part_sizes) != 1:
                raise BoxDestinationError(
                    "box_part_size_mismatch",
                    f"Box chose different part sizes ({', '.join(map(str, sorted(part_sizes)))}) "
                    "for these sources, and a transfer has one chunk size: split the sources by "
                    "size into separate transfers",
                )
            self._part_size = part_sizes.pop()
            for _, name in empty:
                self._empty_files.append(await self._write_empty_file(name))
        except BaseException:
            with suppress(Exception):
                await self.abandon_all("plan_failed")
            raise
        return DestinationSessionPlan(
            provider_part_size=self._part_size,
            written_source_ids=[source.prepared.source_id for source, _ in empty],
        )

    def assert_plan(self, prepared: TransferPrepareResponse) -> None:
        descriptor = prepared.plan_descriptor
        if descriptor is None:
            raise BoxDestinationError("box_plan_mismatch", "BeamCore returned no plan")

        def mismatch(detail: str) -> BoxDestinationError:
            return BoxDestinationError("box_plan_mismatch", f"BeamCore {detail}")

        if (
            len(descriptor.destinations) != 1
            or descriptor.destinations[0].destination_id != self.destination_id
        ):
            raise mismatch(
                f"planned {len(descriptor.destinations)} destinations; a Box destination travels alone"
            )
        destination = descriptor.destinations[0]
        if descriptor.chunk_size != self._part_size:
            raise mismatch(
                f"planned {descriptor.chunk_size}-byte chunks; the Box upload needs "
                f"{self._part_size}-byte parts"
            )
        if len(descriptor.sources) != len(self._groups):
            raise mismatch(
                f"planned {len(descriptor.sources)} sources for {len(self._groups)} Box files"
            )
        for group in self._groups.values():
            source = next(
                (item for item in descriptor.sources if item.source_id == group.source_id), None
            )
            chunks = math.ceil(group.size / self._part_size) if group.session else 1
            if source is None or source.size != group.size or source.chunk_count != chunks:
                raise mismatch(
                    f"planned source {group.source_id} differently from its Box upload "
                    f"({chunks} parts of {group.size} bytes)"
                )
            final_key = destination.final_object_keys.get(group.source_id) or ""
            final_name = next((part for part in reversed(final_key.split("/")) if part), "")
            if final_name != group.name:
                raise mismatch(
                    f'named source {group.source_id} "{final_name}", but its Box file is '
                    f'"{group.name}"'
                )
            group.group_id = (
                f"{prepared.transfer_id}:{self.destination_id}:{group.source_id}:box_session"
            )
        self._plan_descriptor = descriptor

    async def manifest_groups(self) -> list[dict[str, Any]]:
        async def build(group: _Group) -> dict[str, Any]:
            async with group.lock:
                if not group.group_id:
                    raise RuntimeError("the Box plan was not checked against BeamCore's plan")
                self._assert_open(group)
                await self._ensure_credentials(group)
                return self._group_entry(group)

        return await self._settle([build(group) for group in self._groups.values()])

    def route_target(self, source_id: str) -> tuple[str, str]:
        group = self._groups.get(source_id)
        if group is None or not group.group_id:
            raise ValueError(f"source {source_id} has no Box session group")
        return self._upload_url(group), group.group_id

    def has_group(self, group_id: str) -> bool:
        return self._group_by_id(group_id) is not None

    async def renew_credentials(
        self, group_id: str, credential_ids: list[str] | None
    ) -> dict[str, Any]:
        group = self._require_group(group_id)
        async with group.lock:
            self._assert_open(group)
            if credential_ids is not None:
                if len(credential_ids) > BOX_WORKER_CREDENTIAL_MAX_COUNT:
                    raise BoxDestinationError(
                        "box_too_many_credentials",
                        f"at most {BOX_WORKER_CREDENTIAL_MAX_COUNT} credentials are renewed at once",
                    )
                known = {token.credential_id for token in group.tokens if token.kind == "worker"}
                unknown = [item for item in credential_ids if item not in known]
                if unknown:
                    raise BoxDestinationError(
                        "box_unknown_credential",
                        f"group {group_id} has no worker credentials {', '.join(unknown)}",
                    )
                minted = await self._mint_many(group, "worker", len(credential_ids))
                group.worker_ids = [
                    *(item for item in group.worker_ids if item not in credential_ids),
                    *(token.credential_id for token in minted),
                ][-BOX_WORKER_CREDENTIAL_MAX_COUNT:]
            else:
                minted = await self._mint_many(group, "worker", self._config.worker_credentials)
                group.worker_ids = [token.credential_id for token in minted]
            control = await self._mint(group, "control")
            group.control_id = control.credential_id
            return {
                "worker_credentials": [_worker_credential(token) for token in minted],
                "control_headers": _bearer(control),
                "control_expires_at": _iso(control.expires_at),
            }

    async def revoke_credentials(self, group_id: str, credential_ids: list[str]) -> dict[str, Any]:
        group = self._require_group(group_id)
        async with group.lock:

            async def revoke(credential_id: str) -> bool:
                token = next(
                    (
                        item
                        for item in group.tokens
                        if item.kind == "worker" and item.credential_id == credential_id
                    ),
                    None,
                )
                return await self._revoke(token) if token is not None else False

            outcomes = await self._settle(
                [self._limited(revoke(credential_id)) for credential_id in credential_ids]
            )
            return {
                "revoked": [item for item, ok in zip(credential_ids, outcomes, strict=True) if ok],
                "failed": [
                    item for item, ok in zip(credential_ids, outcomes, strict=True) if not ok
                ],
            }

    async def restart_session(self, group_id: str, reason: str) -> dict[str, Any]:
        del reason
        group = self._require_group(group_id)
        async with group.lock:
            self._assert_open(group)
            if group.session is None:
                raise BoxDestinationError(
                    "box_session_required",
                    f"group {group_id} is a form upload, which has no upload session",
                )
            await self._abort_session(group.session)
            await self._revoke_all(group)
            group.worker_ids = []
            group.control_id = None
            group.session = await self._open_session(group)
            await self._ensure_credentials(group)
            return self._group_entry(group)

    async def describe_group(self, group_id: str) -> dict[str, Any]:
        """The group's current entry for a BeamCore that lost it from memory.

        A restart or an ownership move leaves BeamCore without the group. The entry keeps the
        same session, so the parts already uploaded stay, with freshly minted tokens. Every token
        minted for the group before, the control token included, is revoked first, so no earlier
        holder keeps one; a token that cannot be revoked fails the request before anything is
        minted. The session is never aborted.
        """
        group = self._require_group(group_id)
        async with group.lock:
            if group.state == "abandoned":
                raise BoxDestinationError(
                    "destination_session_abandoned", f"group {group_id} was abandoned"
                )
            self._assert_open(group)
            live = sum(1 for token in group.tokens if token.token is not None)
            revoked = await self._revoke_all(group)
            if len(revoked) != live:
                raise BoxDestinationError(
                    "box_revocation_failed",
                    f"{live - len(revoked)} earlier tokens of group {group_id} could not be "
                    "revoked, so no new ones are minted",
                )
            group.worker_ids = []
            group.control_id = None
            await self._ensure_credentials(group)
            return self._group_entry(group)

    async def sign_source(self, group_id: str, source_id: str) -> dict[str, Any]:
        """A fresh grant for one GET of the group's whole source.

        It is the only grant BeamCore's source digest pass reads with. It carries no ``Range``
        and keeps the pin of every read of the source (``If-Match`` with the planned ETag, the
        planned version). A finalized or abandoned group signs nothing.
        """
        group = self._require_group(group_id)
        async with group.lock:
            if group.state == "abandoned":
                raise BoxDestinationError(
                    "destination_session_abandoned", f"group {group_id} was abandoned"
                )
            self._assert_open(group)
            if source_id != group.source_id:
                raise BoxDestinationError(
                    "destination_session_invalid_request",
                    f"group {group_id} reads source {group.source_id}, not {source_id}",
                )
            if self._plan_descriptor is None:
                raise RuntimeError("the Box plan was not checked against BeamCore's plan")
            try:
                read = await self._sign_source_read(group.source, self._plan_descriptor)
            except Exception:
                raise BoxDestinationError(
                    "source_sign_failed",
                    f"source {source_id} could not be signed for a whole read",
                ) from None
            return {
                "source_id": group.source_id,
                "url": read["url"],
                "headers": dict(read["headers"]),
                "expires_at": read["expires_at"],
            }

    async def finalize(self, group_id: str, committed: dict[str, Any]) -> dict[str, Any]:
        group = self._require_group(group_id)
        async with group.lock:
            if group.state == "abandoned":
                raise BoxDestinationError(
                    "destination_session_abandoned", f"group {group_id} was abandoned"
                )
            try:
                result = await self._post_check(group, committed)
                group.verified = bool(result["verified"])
                return result
            finally:
                group.state = "finalized"
                await self._revoke_all(group)

    async def abandon(self, group_id: str, reason: str) -> dict[str, Any]:
        del reason
        group = self._require_group(group_id)
        async with group.lock:
            return await self._abandon_group(group)

    async def abandon_all(self, reason: str) -> None:
        del reason

        async def abandon(group: _Group) -> None:
            async with group.lock:
                if group.state == "abandoned":
                    return
                if group.state == "finalized" and group.verified:
                    await self._revoke_all(group)
                    return
                await self._abandon_group(group)

        await self._settle([abandon(group) for group in self._groups.values()])
        created = [item for item in self._empty_files if item.created]
        self._empty_files.clear()
        await self._settle([self._limited(self._delete_file(item.file_id)) for item in created])

    async def close(self) -> None:
        self._closed = True

        async def revoke(group: _Group) -> None:
            async with group.lock:
                await self._revoke_all(group)

        try:
            await self._settle([revoke(group) for group in self._groups.values()])
        finally:
            if self._client is not None:
                client, self._client = self._client, None
                await client.aclose()

    def _file_name(self, source: DestinationSessionPlanSource, source_count: int) -> str:
        if self._config.file_name is not None:
            if source_count != 1:
                raise BoxDestinationError(
                    "box_file_name_requires_single_source",
                    f"file_name names one file, but the transfer has {source_count} sources",
                )
            return self._config.file_name
        filename = source.prepared.filename or ""
        name = next((part for part in reversed(filename.split("/")) if part), "")
        if not name:
            raise BoxDestinationError(
                "box_file_name_required",
                f"source {source.prepared.source_id} has no file name; set file_name",
            )
        if problem := _box_file_name_problem(name):
            raise BoxDestinationError("box_file_name_invalid", problem)
        return name

    def _group_by_id(self, group_id: str) -> _Group | None:
        return next((group for group in self._groups.values() if group.group_id == group_id), None)

    def _require_group(self, group_id: str) -> _Group:
        group = self._group_by_id(group_id)
        if group is None:
            raise BoxDestinationError(
                "destination_session_unknown_group", f"no Box session group {group_id}"
            )
        return group

    def _assert_open(self, group: _Group) -> None:
        if self._closed or group.state != "open":
            raise BoxDestinationError(
                "destination_session_closed",
                f"Box session group {group.group_id or group.source_id} is "
                f"{'closed' if self._closed else group.state}",
            )

    def _upload_url(self, group: _Group) -> str:
        if group.session is not None:
            return group.session.upload_part_url
        return f"{self._upload}/files/{group.file_id}/content"

    def _group_entry(self, group: _Group) -> dict[str, Any]:
        control = next(
            (token for token in group.tokens if token.credential_id == group.control_id), None
        )
        if control is None or control.token is None:
            raise RuntimeError(f"Box session group {group.group_id} has no live control token")
        workers = [
            next(token for token in group.tokens if token.credential_id == credential_id)
            for credential_id in group.worker_ids
        ]
        session = group.session
        entry: dict[str, Any] = {
            "kind": "box_session",
            "multipart_group_id": group.group_id,
            "source_id": group.source_id,
            "destination_id": self.destination_id,
            "file_id": group.file_id,
            "placeholder_created": group.placeholder_created,
            "session_id": session.id if session else None,
            "upload_part_url": self._upload_url(group),
            "list_parts_url": session.list_parts_url if session else None,
            "commit_url": session.commit_url if session else None,
            "abort_url": session.abort_url if session else None,
            "status_url": session.status_url if session else None,
            "part_size": self._part_size,
            "expected_object_size": group.size,
            "trusted_sha1": group.trusted_sha1,
            "control_headers": _bearer(control),
            "worker_credentials": [_worker_credential(token) for token in workers],
            "box_user_id": self._box_user_id,
        }
        assert_box_session_group(entry)
        return entry

    async def _ensure_credentials(self, group: _Group) -> None:
        """Keep a worker set and a control token with at least the minimum remaining life."""
        fresh_after = _utcnow() + timedelta(seconds=BOX_CREDENTIAL_MIN_REMAINING_SECONDS)

        def fresh(credential_id: str | None) -> bool:
            token = next(
                (item for item in group.tokens if item.credential_id == credential_id), None
            )
            return token is not None and token.token is not None and token.expires_at > fresh_after

        if not group.worker_ids or not all(fresh(item) for item in group.worker_ids):
            minted = await self._mint_many(group, "worker", self._config.worker_credentials)
            group.worker_ids = [token.credential_id for token in minted]
        if not fresh(group.control_id):
            group.control_id = (await self._mint(group, "control")).credential_id

    async def _mint_many(
        self, group: _Group, kind: Literal["worker", "control"], count: int
    ) -> list[_MintedToken]:
        return await self._settle([self._mint(group, kind) for _ in range(count)])

    async def _mint(self, group: _Group, kind: Literal["worker", "control"]) -> _MintedToken:
        """Token exchange: downscope the user's token to ``item_upload`` on the group's file."""
        async with self._limit:
            step = f"token exchange for file {group.file_id}"
            response, sent_at = await self._call(
                "POST",
                f"{self._oauth}/token",
                step,
                data={
                    "grant_type": _TOKEN_EXCHANGE_GRANT,
                    "subject_token": await self._user_token(),
                    "subject_token_type": _ACCESS_TOKEN_TYPE,
                    "scope": "item_upload",
                    "resource": f"{self._api}/files/{group.file_id}",
                },
            )
            if response.status_code != 200:
                raise _error(response, step)
            issued = _json(response, step)
            token = issued.get("access_token")
            lifetime = issued.get("expires_in")
            if (
                not isinstance(token, str)
                or not token
                or not isinstance(lifetime, (int, float))
                or isinstance(lifetime, bool)
                or lifetime <= 0
            ):
                raise RuntimeError(f"Box {step} returned a malformed token")
            minted = _MintedToken(
                credential_id=f"{'w' if kind == 'worker' else 'c'}-{secrets.token_hex(8)}",
                kind=kind,
                fingerprint=hashlib.sha256(token.encode()).hexdigest(),
                expires_at=sent_at + timedelta(seconds=float(lifetime)),
                token=token,
            )
            group.tokens.append(minted)
            return minted

    async def _revoke(self, minted: _MintedToken) -> bool:
        """True once the token can no longer be used: revoked here, or expired."""
        token = minted.token
        if token is None:
            return True
        if minted.expires_at <= _utcnow():
            minted.token = None
            return True
        try:
            if self._config.revoke_token is not None:
                outcome = self._config.revoke_token(token)
                if inspect.isawaitable(outcome):
                    await outcome
            else:
                step = f"token revocation ({minted.fingerprint[:12]})"
                secret = self._config.client_secret
                response, _ = await self._call(
                    "POST",
                    f"{self._oauth}/revoke",
                    step,
                    data={
                        "client_id": self._config.client_id or "",
                        "client_secret": secret.get_secret_value() if secret else "",
                        "token": token,
                    },
                )
                if response.status_code != 200:
                    raise _error(response, step)
        except Exception:
            return False
        minted.token = None
        return True

    async def _revoke_all(self, group: _Group) -> list[str]:
        """Revoke every live token of the group, control included."""
        live = [token for token in group.tokens if token.token is not None]
        outcomes = await self._settle([self._limited(self._revoke(token)) for token in live])
        return [token.credential_id for token, ok in zip(live, outcomes, strict=True) if ok]

    async def _abandon_group(self, group: _Group) -> dict[str, Any]:
        if group.session is not None:
            with suppress(Exception):
                await self._abort_session(group.session)
        # A verified file is the transfer's result, never a placeholder to clean up.
        if (
            group.placeholder_created
            and not group.placeholder_deleted
            and not (group.state == "finalized" and group.verified)
        ):
            try:
                group.placeholder_deleted = await self._delete_file(group.file_id)
            except Exception:
                group.placeholder_deleted = False
        revoked = await self._revoke_all(group)
        group.state = "abandoned"
        return {"placeholder_deleted": group.placeholder_deleted, "revoked": revoked}

    async def _post_check(self, group: _Group, committed: dict[str, Any]) -> dict[str, Any]:
        if committed["file_id"] != group.file_id:
            return _unverified(
                None,
                None,
                [],
                f"BeamCore committed file {committed['file_id']}, but the session wrote file "
                f"{group.file_id}",
            )
        try:
            (current_version, current_sha1), versions = await self._file_versions(group.file_id)
        except BoxAPIError as exc:
            if exc.status_code == 404:
                return _unverified(None, None, [], f"file {group.file_id} no longer exists")
            raise
        # A later version with the committed content repeats the same bytes (a late form-upload
        # retry or a repeated commit); only a version with other content is tampering.
        unexpected = sorted(
            version
            for version, content in versions.items()
            if version not in group.planned_version_ids
            and version != committed["version_id"]
            and content != (committed["sha1"], committed["size"])
        )
        problems: list[str] = []
        if current_version != committed["version_id"]:
            problems.append(
                f"the current version {current_version} is not the committed version "
                f"{committed['version_id']}"
            )
        if current_sha1 != committed["sha1"]:
            problems.append(
                f"the current SHA-1 {current_sha1} is not the committed SHA-1 {committed['sha1']}"
            )
        if committed["size"] != group.size:
            problems.append(
                f"the committed size {committed['size']} is not the source size {group.size}"
            )
        if group.trusted_sha1 and committed["sha1"] != group.trusted_sha1:
            problems.append(
                f"the committed SHA-1 {committed['sha1']} is not the source's trusted SHA-1 "
                f"{group.trusted_sha1}"
            )
        if unexpected:
            problems.append(
                f"versions {', '.join(unexpected)} appeared after the upload was planned"
            )
        if problems:
            return _unverified(current_version, current_sha1, unexpected, "; ".join(problems))
        return {
            "verified": True,
            "current_version_id": current_version,
            "current_sha1": current_sha1,
            "unexpected_versions": [],
        }

    async def _user_token(self) -> str:
        value = self._config.token_provider()
        token = await value if inspect.isawaitable(value) else value
        if not isinstance(token, str) or not token:
            raise BoxDestinationError(
                "box_token_unavailable", "token_provider returned no Box access token"
            )
        return token

    async def _call(
        self,
        method: str,
        url: str,
        step: str,
        *,
        user: bool = False,
        **request: Any,
    ) -> tuple[Any, datetime]:
        """One Box call, retried after ``Retry-After`` while Box answers 429.

        Redirects are never followed, so a token only reaches the host it was meant for.
        """
        if self._client is None:
            self._client = _async_client()
        base_headers = dict(request.pop("headers", None) or {})
        attempt = 1
        while True:
            headers = dict(base_headers)
            if user:
                headers["Authorization"] = f"Bearer {await self._user_token()}"
            sent_at = _utcnow()
            response = await self._client.request(method, url, headers=headers, **request)
            if response.status_code != 429:
                return response, sent_at
            if attempt >= BOX_MAX_ATTEMPTS:
                raise _error(
                    response, f"{step} (still rate limited after {BOX_MAX_ATTEMPTS} attempts)"
                )
            await asyncio.sleep(_retry_after_seconds(response.headers.get("retry-after")))
            attempt += 1

    async def _current_user_id(self) -> str:
        step = "current user lookup"
        response, _ = await self._call("GET", f"{self._api}/users/me?fields=id", step, user=True)
        if response.status_code != 200:
            raise _error(response, step)
        return _box_id(_json(response, step).get("id"), "user id")

    async def _place_file(self, name: str, size: int) -> tuple[str, bool]:
        """The file a source is written to and whether the SDK created it.

        An existing file of that name in the folder receives a new version; otherwise the SDK
        creates an empty placeholder.
        """
        existing = await self._preflight(name, size)
        if existing is not None:
            return existing, False
        created, conflict = await self._create_empty_file(name)
        return (conflict, False) if conflict is not None else (created, True)

    async def _write_empty_file(self, name: str) -> _EmptyFile:
        existing = await self._preflight(name, 0)
        if existing is None:
            created, conflict = await self._create_empty_file(name)
            if conflict is None:
                return _EmptyFile(file_id=created, created=True)
            existing = conflict
        await self._upload_empty_version(existing, name)
        return _EmptyFile(file_id=existing, created=False)

    async def _preflight(self, name: str, size: int) -> str | None:
        """``OPTIONS /files/content``: the file already using the name, or ``None`` when free."""
        step = f'upload preflight for "{name}" in folder {self._config.folder_id}'
        response, _ = await self._call(
            "OPTIONS",
            f"{self._api}/files/content",
            step,
            user=True,
            json={"name": name, "parent": {"id": self._config.folder_id}, "size": size},
        )
        if response.status_code == 200:
            return None
        if response.status_code == 409:
            return self._conflicting_file(_json(response, step), name)
        raise _error(response, step)

    async def _create_empty_file(self, name: str) -> tuple[str, str | None]:
        """``(created_file_id, "")`` or ``("", conflicting_file_id)``."""
        step = f'placeholder upload for "{name}" in folder {self._config.folder_id}'
        response, _ = await self._call(
            "POST",
            f"{self._upload}/files/content",
            step,
            user=True,
            data={
                "attributes": json.dumps({"name": name, "parent": {"id": self._config.folder_id}})
            },
            files={"file": (name, b"")},
        )
        if response.status_code == 409:
            return "", self._conflicting_file(_json(response, step), name)
        if response.status_code != 201:
            raise _error(response, step)
        entries = _json(response, step).get("entries")
        first = entries[0] if isinstance(entries, list) and entries else None
        return _box_id(
            first.get("id") if isinstance(first, dict) else None, "uploaded file id"
        ), None

    async def _upload_empty_version(self, file_id: str, name: str) -> None:
        step = f"empty version upload for file {file_id}"
        response, _ = await self._call(
            "POST",
            f"{self._upload}/files/{file_id}/content",
            step,
            user=True,
            data={"attributes": json.dumps({"name": name})},
            files={"file": (name, b"")},
        )
        if response.status_code != 201:
            raise _error(response, step)

    def _conflicting_file(self, body: dict[str, Any], name: str) -> str:
        context = body.get("context_info")
        conflicts = context.get("conflicts") if isinstance(context, dict) else None
        item = conflicts[0] if isinstance(conflicts, list) and conflicts else conflicts
        if body.get("code") != "item_name_in_use" or not isinstance(item, dict):
            raise BoxDestinationError(
                "box_name_conflict",
                f'Box refused the name "{name}" in folder {self._config.folder_id}',
            )
        if item.get("type") != "file":
            raise BoxDestinationError(
                "box_name_conflict",
                f'a {item.get("type")} named "{name}" already exists in Box folder '
                f"{self._config.folder_id}",
            )
        return _box_id(item.get("id"), "conflicting file id")

    async def _file_versions(
        self, file_id: str
    ) -> tuple[tuple[str, str], dict[str, tuple[str | None, int | None]]]:
        """``((current_version_id, current_sha1), {version id: (sha1, size)})`` of a file."""
        step = f"file {file_id} versions"
        response, _ = await self._call(
            "GET", f"{self._api}/files/{file_id}?fields=file_version,sha1,size", step, user=True
        )
        if response.status_code != 200:
            raise _error(response, step)
        file = _json(response, step)
        version = file.get("file_version")
        version_id = version.get("id") if isinstance(version, dict) else None
        sha1 = file.get("sha1")
        if not isinstance(version_id, str) or not isinstance(sha1, str):
            raise RuntimeError(f"Box {step} returned a malformed file")
        versions = {version_id: _version_content(file)}
        offset = 0
        while True:
            page, _ = await self._call(
                "GET",
                f"{self._api}/files/{file_id}/versions?fields=sha1,size"
                f"&limit={_VERSION_PAGE_LIMIT}&offset={offset}",
                step,
                user=True,
            )
            if page.status_code != 200:
                raise _error(page, step)
            listing = _json(page, step)
            entries = listing.get("entries")
            if not isinstance(entries, list):
                raise RuntimeError(f"Box {step} returned a malformed listing")
            for entry in entries:
                if not isinstance(entry, dict) or not isinstance(entry.get("id"), str):
                    raise RuntimeError(f"Box {step} returned a malformed version")
                versions[entry["id"]] = _version_content(entry)
            total = listing.get("total_count")
            if not entries or offset + len(entries) >= (total if isinstance(total, int) else 0):
                break
            offset += _VERSION_PAGE_LIMIT
        return (version_id, sha1.lower()), versions

    async def _open_session(self, group: _Group) -> _UploadSession:
        """A new-version upload session on the group's file."""
        step = f"upload session for file {group.file_id}"
        response, _ = await self._call(
            "POST",
            f"{self._upload}/files/{group.file_id}/upload_sessions",
            step,
            user=True,
            json={"file_size": group.size},
        )
        if response.status_code != 201:
            raise _error(response, step)
        body = _json(response, step)
        endpoints = body.get("session_endpoints")

        def endpoint(name: str) -> str:
            value = endpoints.get(name) if isinstance(endpoints, dict) else None
            if not isinstance(value, str) or not _is_https_url(value):
                raise RuntimeError(f"Box {step} returned no HTTPS {name} endpoint")
            return value

        session_id = body.get("id")
        part_size = body.get("part_size")
        if (
            not isinstance(session_id, str)
            or not session_id
            or not isinstance(part_size, int)
            or isinstance(part_size, bool)
            or part_size <= 0
        ):
            raise RuntimeError(f"Box {step} returned a malformed session")
        if self._part_size and part_size != self._part_size:
            raise BoxDestinationError(
                "box_part_size_mismatch",
                f"Box chose {part_size}-byte parts for the new session; the transfer is planned "
                f"at {self._part_size}",
            )
        return _UploadSession(
            id=session_id,
            part_size=part_size,
            upload_part_url=endpoint("upload_part"),
            list_parts_url=endpoint("list_parts"),
            commit_url=endpoint("commit"),
            abort_url=endpoint("abort"),
            status_url=endpoint("status"),
        )

    async def _abort_session(self, session: _UploadSession) -> None:
        step = f"upload session {session.id} abort"
        response, _ = await self._call("DELETE", session.abort_url, step, user=True)
        if response.status_code not in (204, 404):
            raise _error(response, step)

    async def _delete_file(self, file_id: str) -> bool:
        """True once the file is gone. Box moves a deleted file to the trash."""
        step = f"file {file_id} delete"
        response, _ = await self._call("DELETE", f"{self._api}/files/{file_id}", step, user=True)
        if response.status_code not in (204, 404):
            raise _error(response, step)
        return True

    async def _limited(self, operation: Awaitable[_T]) -> _T:
        async with self._limit:
            return await operation

    @staticmethod
    async def _settle(operations: list[Coroutine[Any, Any, _T]]) -> list[_T]:
        """Run every operation to completion, then raise the first failure."""
        outcomes = await asyncio.gather(*operations, return_exceptions=True)
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome
        return list(outcomes)  # type: ignore[arg-type]


def assert_box_session_group(group: dict[str, Any]) -> None:
    """Fail unless a group is exactly what BeamCore's ``box_session`` manifest schema accepts."""
    problems: list[str] = []
    if set(group) != _GROUP_FIELDS:
        problems.append("fields")
    if group.get("kind") != "box_session":
        problems.append("kind")
    for key in ("multipart_group_id", "source_id", "destination_id", "file_id", "box_user_id"):
        if not isinstance(group.get(key), str) or not group[key]:
            problems.append(key)
    if not isinstance(group.get("placeholder_created"), bool):
        problems.append("placeholder_created")
    if not _is_https_url(group.get("upload_part_url")):
        problems.append("upload_part_url")
    present = [name for name in _SESSION_FIELDS if group.get(name) is not None]
    if present and len(present) != len(_SESSION_FIELDS):
        problems.append("session fields")
    if group.get("session_id") is not None and (
        not isinstance(group["session_id"], str) or not group["session_id"]
    ):
        problems.append("session_id")
    for name in _SESSION_FIELDS[1:]:
        if group.get(name) is not None and not _is_https_url(group[name]):
            problems.append(name)
    for name, minimum in (("part_size", 1), ("expected_object_size", 1)):
        value = group.get(name)
        if not isinstance(value, int) or isinstance(value, bool) or not minimum <= value < 2**53:
            problems.append(name)
    trusted = group.get("trusted_sha1")
    if trusted is not None and (not isinstance(trusted, str) or not _ANY_SHA1.fullmatch(trusted)):
        problems.append("trusted_sha1")
    if not _has_authorization(group.get("control_headers")):
        problems.append("control_headers")
    credentials = group.get("worker_credentials")
    if (
        not isinstance(credentials, list)
        or not 1 <= len(credentials) <= BOX_WORKER_CREDENTIAL_MAX_COUNT
    ):
        problems.append("worker_credentials")
    else:
        for index, credential in enumerate(credentials):
            if (
                not isinstance(credential, dict)
                or set(credential) != {"credential_id", "headers", "expires_at"}
                or not isinstance(credential["credential_id"], str)
                or not 1 <= len(credential["credential_id"]) <= 256
                or not _has_authorization(credential["headers"])
                or any(name.lower() in _PROTOCOL_OWNED_HEADERS for name in credential["headers"])
                or not isinstance(credential["expires_at"], str)
                or not _ISO_TIMESTAMP.fullmatch(credential["expires_at"])
            ):
                problems.append(f"worker_credentials[{index}]")
        ids = [
            credential.get("credential_id")
            for credential in credentials
            if isinstance(credential, dict)
        ]
        if len(set(ids)) != len(credentials):
            problems.append("worker_credentials ids")
    if problems:
        raise ValueError(
            f"box_session group {group.get('multipart_group_id')} is invalid: {', '.join(problems)}"
        )


def _has_authorization(headers: object) -> bool:
    if not isinstance(headers, dict):
        return False
    return all(
        isinstance(name, str)
        and isinstance(value, str)
        and len(value) <= 8192
        and "\r" not in value
        and "\n" not in value
        for name, value in headers.items()
    ) and any(name.lower() == "authorization" for name in headers)


def _is_https_url(value: object) -> bool:
    if not isinstance(value, str):
        return False
    parts = urlsplit(value)
    return parts.scheme == "https" and bool(parts.netloc)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + (
        f"{value.microsecond // 1000:03d}Z"
    )


def _bearer(token: _MintedToken) -> dict[str, str]:
    if token.token is None:
        raise RuntimeError(f"Box token {token.fingerprint[:12]} is no longer live")
    return {"Authorization": f"Bearer {token.token}"}


def _worker_credential(token: _MintedToken) -> dict[str, Any]:
    return {
        "credential_id": token.credential_id,
        "headers": _bearer(token),
        "expires_at": _iso(token.expires_at),
    }


def _version_content(entry: dict[str, Any]) -> tuple[str | None, int | None]:
    """The content identity ``(sha1, size)`` of one file version; ``None`` where Box omits it."""
    sha1 = entry.get("sha1")
    size = entry.get("size")
    return (
        sha1.lower() if isinstance(sha1, str) else None,
        size if isinstance(size, int) and not isinstance(size, bool) else None,
    )


def _unverified(
    version_id: str | None, sha1: str | None, unexpected: list[str], reason: str
) -> dict[str, Any]:
    return {
        "verified": False,
        "current_version_id": version_id,
        "current_sha1": sha1,
        "unexpected_versions": unexpected,
        "reason": reason,
    }
