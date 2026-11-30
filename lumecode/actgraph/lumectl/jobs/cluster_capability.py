"""The reusable cluster capability lumectl sends to a `lumesof` cluster's protected routes.

A cluster whose service identity authority is `lumesof` refuses list, get,
start, cancel, delete and `GET /v1/podhealth` without a reusable cluster
capability carrying the route's action (boundary design §10.2): `jobs.read`
for list and get, `jobs.cancel` for start, cancel and delete, `cluster.read`
for pod health. `ClusterCapabilitySource` is the SDK `Client`'s
`capability_token_provider` for such a cluster (`core/profiles.py` builds it
when the profile's authority is not `fake`):

- on first use it mints ONE token for all three actions (`CLUSTER_ACTIONS`,
  the union: one token covers every route any command can call) at
  `POST <cts>/v1/cluster-capability-tokens` through `HttpxCtsApiClient`, as
  the invocation's caller -- the signed-in user, a workload account,
  `--access-token-file` or an external-account credential
  (`auth/caller_tokens.py`, any accessor of unified design §4.2) -- at
  `https://cts.api.<dev domain>` or `--cts-api-url`;
- for a signed-in user's session only, it keeps it in process memory
  (`PROCESS_CLUSTER_CAPABILITY_CACHE`), keyed by the CTS URL, the dev domain,
  the session (its auth URL and hashed session cookie) and the cluster, until
  60 s before its `expires_at`, so every later request of the command, and
  of any later command in the same process, reuses it; any other caller
  mints on every request and never reads or writes the cache;
- a `401` is answered once more with a fresh caller token, and
  refusals map to exits as `jobs submit`'s launch mint does
  (`capability_token.py`'s `_refusalError`, `_transientError`).

Nothing it does blocks the command's event loop: the caller's local state is
read (SQLite) once, when the source is built -- `profiles.resolveRuntimeConfig`,
before the command's loop starts, as the launch mint reads it before its own
`asyncio.run` -- and a user token is exchanged with
`UserTokenSource.async_getUserToken` (`httpx.AsyncClient`), any other caller's
token obtained on a worker thread, as the mint is sent with
`HttpxCtsApiClient`. A caller that cannot be read (not signed in, expired,
malformed) is not an error until a request asks for a token, so a command that
sends none (`requests submit-sync`) is not refused for it.

The token is never written to disk, logged, or put in a message or `details`.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import hashlib
import logging
import os
import time
from typing import TYPE_CHECKING
import uuid

from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.caller_tokens import callerTokenSource, identityTokenUrlFor
from lumecode.actgraph.lumectl.auth.user_token_source import UserToken, UserTokenSource
from lumecode.actgraph.lumectl.core.environments import ctsApiUrl, resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.jobs.capability_token import (
    CTS_API_URL_FLAG,
    MINT_TIMEOUT_SECONDS,
    _refusalError,
    _transientError,
)

if TYPE_CHECKING:
    from lumecode.iam.capability_token_service.api.contract import MintedJobCapabilityToken

__all__ = [
    "CLUSTER_ACTIONS",
    "PROCESS_CLUSTER_CAPABILITY_CACHE",
    "REMINT_MARGIN_SECONDS",
    "ClusterCapabilityCache",
    "ClusterCapabilitySource",
]

#: Every reusable action a lumectl command can need, minted into one token
#: (spelled as `job_capability_tokens.contract` spells them).
CLUSTER_ACTIONS = ("jobs.read", "jobs.cancel", "cluster.read")
#: A cached token with this little left is minted again.
REMINT_MARGIN_SECONDS = 60.0
_TOKEN_KIND = "a cluster capability token"

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class _CachedCapability:
    # A bearer credential: kept out of the repr.
    token: str = field(repr=False)
    expiresAtUnix: float


class ClusterCapabilityCache:
    """Minted cluster capabilities, in this process's memory only."""

    def __init__(self, *, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._entries: dict[tuple[str, ...], _CachedCapability] = {}

    def get(self, key: tuple[str, ...]) -> str | None:
        """The cached token for `key` while it has more than `REMINT_MARGIN_SECONDS` left."""
        entry = self._entries.get(key)
        if entry is None or entry.expiresAtUnix - self._clock() <= REMINT_MARGIN_SECONDS:
            return None
        return entry.token

    def put(self, key: tuple[str, ...], *, token: str, expiresAtUnix: float) -> None:
        self._entries[key] = _CachedCapability(token=token, expiresAtUnix=expiresAtUnix)


#: The cache every `ClusterCapabilitySource` of this process shares.
PROCESS_CLUSTER_CAPABILITY_CACHE = ClusterCapabilityCache()


class ClusterCapabilitySource:
    """`capability_token_provider` for one cluster: the cached reusable capability, minted on first use."""

    def __init__(
        self,
        args: argparse.Namespace,
        clusterId: str,
        *,
        environ: Mapping[str, str] | None = None,
        cache: ClusterCapabilityCache | None = None,
        tokenSource: CallerTokenSource | None = None,
    ) -> None:
        """`clusterId` is the profile's, checked on first use; `args` carries
        `--dev-domain`, `--cts-api-url` and `--access-token-file`. `cache`
        defaults to the process's. `tokenSource` defaults to the invocation's
        caller token source (`callerTokenSource`, as `jobs submit`'s launch
        mint builds it), with lumectl's User-Agent; a test passes its own.

        Call it where no event loop runs: it reads the caller's local state
        (`precheck`, SQLite). A `LumeCliError` building the source or checking
        it is kept and raised by each `__call__`.
        """
        self._args = args
        self._clusterId = str(clusterId or "").strip()
        self._environ = os.environ if environ is None else environ
        self._cache = PROCESS_CLUSTER_CAPABILITY_CACHE if cache is None else cache
        self._source: CallerTokenSource | None = tokenSource
        self._callerError: LumeCliError | None = None
        try:
            if self._source is None:
                # Imported here: `core/user_agent.py` reads the stamped version.
                from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent

                self._source = callerTokenSource(
                    environ=self._environ,
                    devDomain=resolveDevDomain(self._args, self._environ),
                    userAgent=lumectlUserAgent(),
                    accessTokenFile=getattr(self._args, "access_token_file", None),
                    externalTokenFile=getattr(self._args, "external_token", None),
                    workloadIdentity=getattr(self._args, "workload_identity_selector", None),
                    identityTokenUrl=identityTokenUrlFor(self._args),
                )
            self._source.precheck()
        except LumeCliError as exc:
            self._callerError = exc

    @property
    def tokenSource(self) -> CallerTokenSource | None:
        """The invocation's caller token source, `None` when building it failed."""
        return self._source

    async def __call__(self, action: str) -> str:
        """The token to send for `action`, one of `CLUSTER_ACTIONS`.

        Raises:
            LumeCliError: `validation.error` (exit `10`) with no cluster id or
                one that is not a UUID; the caller token source's errors (not
                signed in or no usable account: `15`; conflicting
                configuration: `11`; usage errors: `10`); and the mint's, as
                `capability_token.py` maps them.
        """
        if action not in CLUSTER_ACTIONS:
            raise ValueError(f"not a reusable cluster capability action: {action!r}")
        clusterId = self._clusterUuid()
        if self._callerError is not None:
            raise self._callerError
        source = self._source
        assert source is not None  # Built in the constructor, or its error kept.
        devDomain = resolveDevDomain(self._args, self._environ)
        baseUrl = str(getattr(self._args, "cts_api_url", None) or "").strip() or ctsApiUrl(devDomain)
        if not isinstance(source, UserTokenSource):
            # Only a user's session identifies its caller without I/O; any
            # other caller mints each time rather than share a cached token.
            minted = await self._async_mintWithRetry(source, baseUrl=baseUrl, clusterId=clusterId)
            return minted.token
        key = (baseUrl, devDomain, *_userCallerKey(source), str(clusterId))
        cached = self._cache.get(key)
        if cached is not None:
            return cached
        minted = await self._async_mintWithRetry(source, baseUrl=baseUrl, clusterId=clusterId)
        self._cache.put(key, token=minted.token, expiresAtUnix=minted.expires_at.timestamp())
        return minted.token

    def _clusterUuid(self) -> uuid.UUID:
        if not self._clusterId:
            # The jobs commands take the cluster as `--cluster`, `clusters
            # podhealth` as its `CLUSTER` positional; the message names it so.
            from lumecode.actgraph.lumectl.core.cluster_resolution import (
                CLUSTER_FLAG,
                clusterSelectorName,
                clusterSelectorUsage,
            )

            selectorName = clusterSelectorName(self._args)
            raise makeError(
                ErrorType.validation,
                message=(
                    "A lumesof cluster's jobs need a cluster capability minted for the cluster: "
                    f"pass {clusterSelectorUsage(selectorName)} (see `lumectl clusters list`), "
                    "or --cluster-id <uuid>."
                ),
                details=(
                    {"flags": [CLUSTER_FLAG, "--cluster-id"]}
                    if selectorName == CLUSTER_FLAG
                    else {"argument": selectorName, "flags": ["--cluster-id"]}
                ),
            )
        try:
            return uuid.UUID(self._clusterId)
        except ValueError:
            raise makeError(
                ErrorType.validation,
                message=f"Profile cluster id is not a UUID: {self._clusterId!r}",
                details={"clusterId": self._clusterId},
            ) from None

    async def _async_mintWithRetry(
        self, source: CallerTokenSource, *, baseUrl: str, clusterId: uuid.UUID
    ) -> "MintedJobCapabilityToken":
        # Imported here: CTS's client carries `httpx` and `cryptography`.
        from lumecode.iam.capability_token_service.api.contract import (
            CtsApiRefusal,
            TransientCtsApiError,
        )

        _LOG.debug(
            f"minting a cluster capability token at {baseUrl} for cluster {clusterId}, "
            f"actions {list(CLUSTER_ACTIONS)}"
        )
        try:
            callerToken = await _async_callerToken(source, refresh=False)
            return await self._async_mint(baseUrl, source, callerToken.token, clusterId)
        except CtsApiRefusal as exc:
            if exc.status_code != 401:
                raise _refusalError(baseUrl, exc, source, tokenKind=_TOKEN_KIND) from None
            _LOG.debug(
                f"the Capability Token Service at {baseUrl} refused the caller token; obtaining it once more"
            )
        except TransientCtsApiError as exc:
            raise _transientError(baseUrl, exc, tokenKind=_TOKEN_KIND) from None
        refreshed = await _async_callerToken(source, refresh=True)
        try:
            return await self._async_mint(baseUrl, source, refreshed.token, clusterId)
        except CtsApiRefusal as exc:
            raise _refusalError(baseUrl, exc, source, tokenKind=_TOKEN_KIND) from None
        except TransientCtsApiError as exc:
            raise _transientError(baseUrl, exc, tokenKind=_TOKEN_KIND) from None

    async def _async_mint(
        self, baseUrl: str, source: CallerTokenSource, callerToken: str, clusterId: uuid.UUID
    ) -> "MintedJobCapabilityToken":
        from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient

        try:
            client = HttpxCtsApiClient(
                base_url=baseUrl, timeout_seconds=MINT_TIMEOUT_SECONDS, user_agent=source.userAgent
            )
        except ValueError as exc:
            raise makeError(
                ErrorType.config,
                f"{CTS_API_URL_FLAG} cannot be used: {exc}",
                details={"flag": CTS_API_URL_FLAG},
            ) from None
        try:
            return await client.async_mintClusterCapabilityToken(
                user_token=callerToken, cluster_id=clusterId, actions=CLUSTER_ACTIONS
            )
        finally:
            await client.async_close()


def _userCallerKey(source: UserTokenSource) -> tuple[str, ...]:
    """Who the cached token was minted for: the user's stored session (no I/O,
    its expiry checked against the clock), its auth URL and hashed cookie."""
    session = source.session()
    return (session.authUrl, hashlib.sha256(session.sessionCookie.encode("utf-8")).hexdigest())


async def _async_callerToken(source: CallerTokenSource, *, refresh: bool) -> UserToken:
    """The caller token, never blocking the loop: a user's through the async
    exchange, any other source's blocking call on a worker thread."""
    if isinstance(source, UserTokenSource):
        return await source.async_getUserToken(forceRefresh=refresh)
    return await asyncio.to_thread(source.refresh if refresh else source.getToken)
