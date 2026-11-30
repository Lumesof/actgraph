"""An `httpx` client for the Capability Token Service HTTPS API (CTS design §9).

`HttpxCtsApiClient` is CTS's official client, the `HttpxSimApiClient` shape:
the Security Controller reads the verification keys (the JWKS) through it. The
mint call has no production caller; tests exercise it. The routes and bodies
are `contract.py`'s.

`base_url` is an `https://` URL, an `http://` URL whose host is loopback
(`localhost`, `127.0.0.1`, `::1`), or `unix:///<socket path>` for a server
bound on a Unix socket (parsed with `NetTarget.parseTarget`); anything else is
refused at construction. The JWKS is the trust anchor for every capability
token, so it is never fetched in cleartext across a network.

Any `5xx`, `408` or `429` is a `TransientCtsApiError`, as SIM's client treats
them: both routes are idempotent, and a front end's `502`/`504` is an outage.

Nothing here logs a bearer token or a minted token.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Optional
import base64
import logging
import urllib.parse
import uuid

import httpx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.iam.capability_token_service.api.contract import (
    CLUSTER_MINT_PATH,
    JWKS_PATH,
    MINT_PATH,
    CtsApiRefusal,
    MintClusterCapabilityTokenRequest,
    MintedJobCapabilityToken,
    MintJobCapabilityTokenRequest,
    TransientCtsApiError,
    parseJsonObject,
    parseMintedJobCapabilityToken,
    parseVerificationKeys,
)

__all__ = ["HttpxCtsApiClient"]

logger = logging.getLogger(__name__)

_DEFAULT_TIMEOUT_SECONDS = 10.0
# The `Host` a Unix-socket request carries; the socket, not the name, routes it.
_UDS_BASE_URL = "http://cts.local"
_UNPARSEABLE_CODE = "UNPARSEABLE"
_TRANSPORT_STATUS = 0
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_TRANSIENT_CLIENT_STATUSES = frozenset({408, 429})


class HttpxCtsApiClient:
    """Speaks HTTP to `auth-ctsapi`."""

    def __init__(
        self,
        *,
        base_url: str,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        client: Optional[httpx.AsyncClient] = None,
        user_agent: Optional[str] = None,
    ) -> None:
        """`user_agent`, when given, is sent as `User-Agent` on every request
        (lumectl sends its own, as it does to every Lumesof service); ignored
        with `client`, which carries its own headers."""
        httpBaseUrl, socketPath = _resolveBaseUrl(base_url)
        headers = {"User-Agent": user_agent} if user_agent else None
        if client is not None:
            self._client = client
        elif socketPath is not None:
            self._client = httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=socketPath),
                base_url=httpBaseUrl,
                timeout=timeout_seconds,
                headers=headers,
            )
        else:
            self._client = httpx.AsyncClient(
                base_url=httpBaseUrl, timeout=timeout_seconds, headers=headers
            )

    async def async_close(self) -> None:
        """Close the underlying connection pool."""
        await self._client.aclose()

    async def async_mintJobCapabilityToken(
        self, *, user_token: str, request: MintJobCapabilityTokenRequest
    ) -> MintedJobCapabilityToken:
        """`POST /v1/job-capability-tokens` with the user's token."""
        minted = await self._async_mint(MINT_PATH, user_token, request.toJson())
        logger.info(
            f"minted job capability token {minted.token_id} for cluster "
            f"{request.cluster_id}, expires {minted.expires_at.isoformat()}"
        )
        return minted

    async def async_mintClusterCapabilityToken(
        self, *, user_token: str, cluster_id: uuid.UUID, actions: Sequence[str]
    ) -> MintedJobCapabilityToken:
        """`POST /v1/cluster-capability-tokens` with the user's token: the
        reusable cluster capability for `actions` on `cluster_id`."""
        request = MintClusterCapabilityTokenRequest(
            cluster_id=cluster_id, actions=tuple(actions)
        )
        minted = await self._async_mint(CLUSTER_MINT_PATH, user_token, request.toJson())
        logger.info(
            f"minted cluster capability token {minted.token_id} for cluster "
            f"{cluster_id} actions={','.join(request.actions)}, "
            f"expires {minted.expires_at.isoformat()}"
        )
        return minted

    async def _async_mint(
        self, path: str, user_token: str, body: dict[str, Any]
    ) -> MintedJobCapabilityToken:
        response = await self._async_send(
            "POST",
            path,
            json=body,
            headers={
                "Authorization": "Basic "
                + base64.b64encode(f"_token:{user_token}".encode("utf-8")).decode(
                    "ascii"
                )
            },
        )
        _raiseForStatus(path, response)
        try:
            return parseMintedJobCapabilityToken(parseJsonObject(response.text))
        except ValueError as error:
            raise CtsApiRefusal(
                status_code=response.status_code,
                code="INVALID_RESPONSE",
                message=f"{path} returned a body that is not the mint shape: {error}",
            ) from None

    async def async_getVerificationKeys(self) -> Mapping[str, Ed25519PublicKey]:
        """`GET /v1/jwks`, unauthenticated; `kid` to public key."""
        response = await self._async_send("GET", JWKS_PATH)
        _raiseForStatus(JWKS_PATH, response)
        try:
            keys = parseVerificationKeys(response.text)
        except ValueError as error:
            raise CtsApiRefusal(
                status_code=response.status_code,
                code="INVALID_JWKS",
                message=f"{JWKS_PATH} returned a JWKS that is refused: {error}",
            ) from None
        logger.info(f"{JWKS_PATH} returned {len(keys)} capability verification keys")
        return keys

    async def _async_send(
        self,
        method: str,
        path: str,
        *,
        json: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
    ) -> httpx.Response:
        try:
            return await self._client.request(
                method, path, json=json, headers=headers
            )
        except httpx.TransportError as error:
            # No answer: a timeout, a refused or dropped connection, a read or
            # write that failed partway, a protocol error. The request may or
            # may not have been applied; both routes are idempotent, so the
            # caller may retry.
            raise TransientCtsApiError(
                status_code=_TRANSPORT_STATUS,
                code=type(error).__name__,
                message=f"{method} {path} did not complete",
            ) from error


def _resolveBaseUrl(base_url: str) -> tuple[str, Optional[str]]:
    """`(the httpx base URL, the Unix socket path or None)`."""
    if not isinstance(base_url, str) or not base_url:
        raise ValueError("base_url must be provided")
    if base_url.startswith("unix:"):
        socketPath = NetTarget.parseTarget(base_url).getPath()
        if socketPath is None:
            raise ValueError(f"base_url {base_url!r} names no socket path")
        return _UDS_BASE_URL, socketPath
    parsed = urllib.parse.urlsplit(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            f"base_url must be http://, https:// or unix:///, got {base_url!r}"
        )
    if parsed.scheme == "http" and parsed.hostname not in _LOOPBACK_HOSTS:
        raise ValueError(
            f"base_url must be https:// unless the host is loopback, got {base_url!r}"
        )
    return base_url, None


def _raiseForStatus(path: str, response: httpx.Response) -> None:
    status = response.status_code
    if 200 <= status <= 299:
        return
    code, message = _errorBody(response)
    logger.info(f"{path} returned HTTP {status} {code}")
    if status >= 500 or status in _TRANSIENT_CLIENT_STATUSES:
        raise TransientCtsApiError(status_code=status, code=code, message=message)
    raise CtsApiRefusal(status_code=status, code=code, message=message)


def _errorBody(response: httpx.Response) -> tuple[str, str]:
    """The §10 `{"code", "message"}` body, or `UNPARSEABLE` and the status."""
    try:
        body = parseJsonObject(response.text)
    except ValueError:
        return _unparseable(response)
    if (
        set(body) == {"code", "message"}
        and isinstance(body["code"], str)
        and body["code"]
        and isinstance(body["message"], str)
    ):
        return body["code"], body["message"]
    return _unparseable(response)


def _unparseable(response: httpx.Response) -> tuple[str, str]:
    return _UNPARSEABLE_CODE, f"HTTP {response.status_code} with no {{code, message}} body"

