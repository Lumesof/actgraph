"""The reusable cluster capability on `cluster-api`'s protected routes (design §10.2).

`CapabilityGate.requireAction(action)` is a FastAPI dependency. On a cluster
whose service identity authority is `lumesof` it reads the token from
`X-Lumesof-Capability-Token` only (bare, no scheme; `Authorization` is never
read) and verifies it offline against the Capability Token Service's cached
keys (CTS design §9) for this cluster and `action`:

- absent, empty or whitespace-only: `401 UNAUTHENTICATED`, before any key is
  read;
- unverifiable (malformed, an unknown key, a bad signature, another cluster's
  token, a launch token, expired): `401 UNAUTHENTICATED`;
- verified but without `action` (`ACTION_NOT_GRANTED`): `403
  PERMISSION_DENIED`;
- the keys unavailable (no fetch has succeeded yet, the held set is past its
  maximum age, or the forced refresh for an unknown `kid` failed): `503
  UNAVAILABLE`, retryable.

On a `fake` cluster there is no Capability Token Service and no key, so the
dependency allows every request without reading the header (design §10.2,
the fake authority README): `fake` mode is for local and self-managed clusters.

The keys come from `HttpxCtsApiClient` over `GET /v1/jwks` at the configured
CTS base URL, held by a `CapabilityKeyCache` whose first fetch and refresh loop
run in one background task (`start`), exactly as the Security Controller runs
them (`_async_runCapabilityKeyLoop` in `security_controller_main.py`): a
failed first fetch is not fatal, the loop retries, and the protected routes
answer 503 until a fetch succeeds. `async_close` cancels the loop, waits for a
fetch in flight, then closes the client, in the cache's documented order.

Nothing here logs a token or its `kid`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import contextlib
import time
import uuid

from fastapi import Request

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.key_cache import (
    CapabilityKeyCache,
    CapabilityKeysUnavailableError,
)
from lumecode.iam.capability_token_service.api.verifier import (
    CachedClusterCapabilityVerifier,
)
from lumecode.iam.job_capability_tokens.contract import (
    REUSABLE_ACTIONS,
    InvalidCapabilityTokenError,
    VerificationFailureReason,
)
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError

__all__ = [
    "CAPABILITY_TOKEN_HEADER",
    "SERVICE_IDENTITY_AUTHORITIES",
    "SERVICE_IDENTITY_AUTHORITY_FAKE",
    "SERVICE_IDENTITY_AUTHORITY_LUMESOF",
    "CapabilityGate",
    "buildCapabilityGate",
]

#: The one header every capability travels in, launch and reusable alike.
CAPABILITY_TOKEN_HEADER = "X-Lumesof-Capability-Token"
SERVICE_IDENTITY_AUTHORITY_LUMESOF = "lumesof"
SERVICE_IDENTITY_AUTHORITY_FAKE = "fake"
SERVICE_IDENTITY_AUTHORITIES = (
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
    SERVICE_IDENTITY_AUTHORITY_FAKE,
)

_LOG = lumesof_logging.getLogger(__name__)

#: A route dependency: returns once the request may proceed, else raises `ApiError`.
RouteDependency = Callable[[Request], Awaitable[None]]


class CapabilityGate:
    """The protected routes' check; open when built without a verifier (`fake`)."""

    def __init__(
        self,
        *,
        verifier: CachedClusterCapabilityVerifier | None,
        keyCache: CapabilityKeyCache | None = None,
        ctsClient: HttpxCtsApiClient | None = None,
    ) -> None:
        if verifier is not None and (keyCache is None or ctsClient is None):
            raise ValueError("a verifying gate needs its key cache and CTS client")
        self._verifier = verifier
        self.keyCache = keyCache
        self._ctsClient = ctsClient
        self._refreshTask: asyncio.Task[None] | None = None

    @property
    def enforcing(self) -> bool:
        return self._verifier is not None

    def start(self) -> None:
        """Start the key cache's first fetch and refresh loop; a no-op when open."""
        if self.keyCache is None or self._refreshTask is not None:
            return
        self._refreshTask = asyncio.create_task(
            _async_runCapabilityKeyLoop(self.keyCache), name="capability-keys-refresh"
        )

    async def async_close(self) -> None:
        task, self._refreshTask = self._refreshTask, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self.keyCache is not None:
            await self.keyCache.async_close()
        if self._ctsClient is not None:
            await self._ctsClient.async_close()

    def requireAction(self, action: str) -> RouteDependency:
        """The dependency for a route that needs `action`, one of `REUSABLE_ACTIONS`."""
        if action not in REUSABLE_ACTIONS:
            raise ValueError(f"{action!r} is not a reusable cluster capability action")

        async def async_requireAction(request: Request) -> None:
            if self._verifier is None:
                return
            token = request.headers.get(CAPABILITY_TOKEN_HEADER, "").strip()
            if not token:
                raise ApiError(
                    code="UNAUTHENTICATED",
                    message=(
                        f"a cluster capability token is required in the "
                        f"{CAPABILITY_TOKEN_HEADER} header"
                    ),
                    http_status=401,
                    retryable=False,
                )
            try:
                await self._verifier.async_verify(token, required_action=action)
            except CapabilityKeysUnavailableError:
                _LOG.warning(
                    "capability verification keys unavailable; refusing a protected route",
                    attrs={"required_action": action},
                )
                raise ApiError(
                    code="UNAVAILABLE",
                    message="the capability verification keys are not available yet",
                    http_status=503,
                    retryable=True,
                ) from None
            except InvalidCapabilityTokenError as error:
                if error.reason is VerificationFailureReason.ACTION_NOT_GRANTED:
                    raise ApiError(
                        code="PERMISSION_DENIED",
                        message=f"the cluster capability token does not grant {action}",
                        http_status=403,
                        retryable=False,
                    ) from None
                raise ApiError(
                    code="UNAUTHENTICATED",
                    message=(
                        f"the cluster capability token is not valid here "
                        f"({error.reason.name})"
                    ),
                    http_status=401,
                    retryable=False,
                ) from None

        async_requireAction.__qualname__ = f"requireAction[{action}]"
        return async_requireAction


def buildCapabilityGate(
    *,
    serviceIdentityAuthority: str,
    clusterId: uuid.UUID,
    ctsBaseUrl: str,
    ctsIssuer: str = "",
    clock: Callable[[], int] = lambda: int(time.time()),
) -> CapabilityGate:
    """The gate for the configured authority; `ValueError` on any other value.

    `lumesof` builds the CTS client (which refuses a base URL that is not
    `https://`, loopback `http://` or `unix:///`), the key cache over it and
    the verifier for `clusterId`, accepting only tokens whose `iss` is
    `ctsIssuer` (`LUMESOF_CTS_ISSUER`, required there); `fake` builds an open
    gate and no client.
    """
    if serviceIdentityAuthority == SERVICE_IDENTITY_AUTHORITY_FAKE:
        return CapabilityGate(verifier=None)
    if serviceIdentityAuthority != SERVICE_IDENTITY_AUTHORITY_LUMESOF:
        raise ValueError(
            f"service identity authority must be one of "
            f"{', '.join(SERVICE_IDENTITY_AUTHORITIES)}, got {serviceIdentityAuthority!r}"
        )
    if not ctsBaseUrl.strip():
        raise ValueError("a lumesof-mode gateway needs the CTS base URL")
    if not ctsIssuer.strip():
        raise ValueError(
            "a lumesof-mode gateway needs the CTS issuer, LUMESOF_CTS_ISSUER "
            "(unified design §4.5)"
        )
    ctsClient = HttpxCtsApiClient(base_url=ctsBaseUrl.strip())
    keyCache = CapabilityKeyCache(fetch_keys=ctsClient.async_getVerificationKeys)
    return CapabilityGate(
        verifier=CachedClusterCapabilityVerifier(
            cache=keyCache, clock=clock, cluster_id=clusterId,
            issuer=ctsIssuer.strip(),
        ),
        keyCache=keyCache,
        ctsClient=ctsClient,
    )


async def _async_runCapabilityKeyLoop(keyCache: CapabilityKeyCache) -> None:
    """The first capability key fetch, then the refresh loop; cancel to stop."""
    await keyCache.async_start()
    await keyCache.async_runRefreshLoop()
