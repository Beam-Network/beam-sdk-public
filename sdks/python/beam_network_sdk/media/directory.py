"""Edge directory join, node ICE servers and QoE beacons (docs/media-delivery.md 8.1, 8.5, 9.7)."""

from __future__ import annotations

import random
from collections.abc import Callable
from typing import Any, TypedDict
from urllib.parse import quote, urlsplit

import httpx

from beam_network_sdk.media.version import CLIENT

JOIN_SCHEMA = "media-join/v1"
QOE_SCHEMA = "beam-media-qoe/v1"


class MediaRequestError(Exception):
    """A media HTTP error body ``{"error", "detail"}`` with its status (0: no response).

    ``field`` is set on ``400 unknown_field`` (spec 9.2): the first request key the route does not
    define, as a dotted path (``client.foo``, ``rtt_hints.0.x``)."""

    def __init__(
        self,
        status: int,
        code: str,
        detail: str | None = None,
        retry_after_ms: int | None = None,
        field: str | None = None,
    ) -> None:
        super().__init__(f"{code} ({status}): {detail}" if detail else f"{code} ({status})")
        self.status, self.code, self.detail, self.retry_after_ms = (
            status,
            code,
            detail,
            retry_after_ms,
        )
        self.field = field


def _field(body: dict[str, Any]) -> str | None:
    field = body.get("field")
    return field if isinstance(field, str) and field else None


#: Codes the directory answers while the session's nodes are being placed or grown (spec 8.2,
#: 8.3): a join asks again after ``retry_after_ms``.
JOIN_WAIT_CODES = ("topology_pending", "no_capacity", "rate_limited")


def join_retry_delay(
    attempt: int, retry_after_ms: int | None, rand: Callable[[], float] = random.random
) -> float:
    """Seconds to wait before join attempt ``attempt + 1`` after a wait code (same rule as the web
    SDK): the directory's ``retry_after_ms`` is a floor, never shortened; the delay doubles from
    0.5 s up to 10 s so a client waiting out ``topology_pending`` does not spend its token's join
    budget; up to 20 % jitter spreads clients that started together."""
    backoff = min(10.0, 0.5 * 2 ** min(max(0, attempt), 5))
    floor = retry_after_ms / 1000 if isinstance(retry_after_ms, int) and retry_after_ms > 0 else 0.0
    base = max(backoff, floor)
    return float(base + rand() * base * 0.2)


class JoinEndpoint(TypedDict):
    node_id: str
    role: str
    region: str
    url: str
    rank: int


class ICEServer(TypedDict):
    urls: list[str]
    username: str | None
    credential: str | None


def _error(response: httpx.Response) -> MediaRequestError:
    try:
        body = response.json()
    except ValueError:
        body = {}
    if not isinstance(body, dict):
        body = {}
    retry = body.get("retry_after_ms")
    if retry is None and response.headers.get("retry-after", "").isdigit():
        retry = int(response.headers["retry-after"]) * 1000
    return MediaRequestError(
        response.status_code,
        str(body.get("error") or f"http_{response.status_code}"),
        body.get("detail"),
        retry if isinstance(retry, int) else None,
        _field(body),
    )


async def _request(
    client: httpx.AsyncClient | None, method: str, url: str, token: str, body: Any = None
) -> Any:
    own = client is None
    http = client or httpx.AsyncClient(timeout=20.0)
    try:
        response = await http.request(
            method,
            url,
            json=body,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        )
    except httpx.HTTPError as error:
        raise MediaRequestError(0, "network_error", str(error)) from error
    finally:
        if own:
            await http.aclose()
    if not 200 <= response.status_code < 300:
        raise _error(response)
    return response.json() if response.content else None


async def join(
    directory_url: str,
    token: str,
    *,
    transport: str = "auto",
    rtt_hints: list[dict[str, Any]] | None = None,
    exclude_node_ids: list[str] | None = None,
    exclude_epoch: int | None = None,
    client: dict[str, str] | None = None,
    receipt_key: str | None = None,
    http: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """``POST /v1/media/join``: ranked endpoints for the token's session (platform ``server-python``).

    ``exclude_epoch`` (S56) is the ``topology_epoch`` of the join whose endpoints failed: the directory
    ignores ``exclude_node_ids`` once the session's epoch is greater (a node re-placed under its id).

    ``receipt_key`` (S68) is the client's receipt public key; a directory from before S68 refuses it
    ``400 unknown_field`` (``field`` ``receipt_key``): join again without it."""
    body: dict[str, Any] = {
        "schema_version": JOIN_SCHEMA,
        "transport": transport,
        "client": client or dict(CLIENT),
    }
    if rtt_hints:
        body["rtt_hints"] = rtt_hints
    if exclude_node_ids:
        body["exclude_node_ids"] = exclude_node_ids[-32:]
        if exclude_epoch is not None:
            body["exclude_epoch"] = exclude_epoch
    if receipt_key is not None:
        body["receipt_key"] = receipt_key
    response = await _request(
        http, "POST", directory_url.rstrip("/") + "/v1/media/join", token, body
    )
    if not isinstance(response, dict) or response.get("schema_version") != JOIN_SCHEMA:
        raise MediaRequestError(200, "invalid_response", "not a media-join/v1 response")
    return response


def node_base_url(endpoint_url: str) -> str:
    parts = urlsplit(endpoint_url)
    return f"{parts.scheme}://{parts.netloc}"


async def fetch_ice(
    endpoint_url: str, session_id: str, token: str, http: httpx.AsyncClient | None = None
) -> list[ICEServer]:
    """The node's STUN/TURN servers with short-lived TURN credentials (``GET /v1/rtc/<session>/ice``)."""
    response = await _request(
        http, "GET", f"{node_base_url(endpoint_url)}/v1/rtc/{quote(session_id)}/ice", token
    )
    servers = response.get("ice_servers") if isinstance(response, dict) else None
    return list(servers) if isinstance(servers, list) else []


async def send_beacon(
    beacon_url: str, token: str, beacon: dict[str, Any], http: httpx.AsyncClient | None = None
) -> None:
    """One QoE beacon (spec 9.7)."""
    await _request(
        http,
        "POST",
        beacon_url,
        token,
        {"schema_version": QOE_SCHEMA, "client": dict(CLIENT), **beacon},
    )
