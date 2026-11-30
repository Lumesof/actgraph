"""The credential an operator uses to access Lumesof, on the public surface.

This is identity design §13's one SDK primitive and the "Client library" half
of Security Controller design §8.3. An operator Pod runs in its identity's
namespace under that identity's ServiceAccount, with a projected Kubernetes
token mounted read-only; `Credentials` turns that file into a Lumesof service
access token by calling the Security Controller's `MintAccessToken`, and hands
the same token back until shortly before it expires.

Four decisions are made here and nowhere else:

- **The projected token is re-read from disk on every mint attempt.** The
  kubelet rotates the file in place well inside a Pod's lifetime, so a copy
  taken at construction is expired long before the process is. Re-reading is
  the whole of the rotation handling; there is no watch and no cache. The read
  sits *inside* the retry loop, so a file that is not mounted yet at startup,
  or that is momentarily gone while the kubelet swaps it, is a transient
  condition waited out on the same doubling backoff as a cold identity --
  never an immediate `CredentialsUnavailable`.

- **The refresh point comes from the exchange's answer, not from the token.**
  `MintAccessTokenResponse.expires_at_unix` exists precisely so a client never
  has to decode an unverified token to learn its lifetime. A client that parsed
  the token instead would be one edit away from trusting its claims, which is a
  verifier bypass wearing a caching hat.

- **The two refusals of §8.3 are two different outcomes.**
  `FAILED_PRECONDITION` means the identity's certificate has not been issued
  yet -- the first Pod of a cold identity outruns the issuance loop -- so it is
  retried with doubling backoff and only becomes `CredentialsUnavailable` once
  the waits have run out. `PERMISSION_DENIED` and `UNAUTHENTICATED` mean this
  ServiceAccount maps to nothing, or the projected token is not one the API
  server will vouch for; retrying cannot change either, so they raise
  `CredentialsRejected` immediately and without sleeping. Collapsing the two
  would make an operator either fail on a cold start or spin forever against a
  permanent refusal.

- **Neither token is ever logged.** The projected token goes to the exchange
  and nowhere else; the minted token is returned to the caller and nowhere
  else. The one log record this module writes carries an expiry and a target.

`clock` and `sleep` are injected so a test owns time rather than spending it.
`max_attempts` and `mint_timeout_seconds` narrow the policy for a caller that
has its own retry across calls (the workload connection credential): one
attempt, bounded by a deadline, raising `CredentialsUnavailable` on a transient
failure instead of waiting it out. Both default to today's behaviour.
"""

from __future__ import annotations

import asyncio
import logging
import pathlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional

from grpclib import GRPCError
from grpclib.const import Status

from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.security_controller import (
    security_controller_api_grpc,
    security_controller_api_pb2,
)

logger = logging.getLogger(__name__)

__all__ = [
    "AUTHORIZATION_METADATA_KEY",
    "DEFAULT_CONTROL_NAMESPACE",
    "IDENTITY_TOKEN_PATH_DEFAULT",
    "MAX_WAIT_SECONDS",
    "REFRESH_MARGIN_SECONDS",
    "SECURITY_CONTROLLER_API_PORT",
    "SECURITY_CONTROLLER_SERVICE_NAME",
    "SECURITY_CONTROLLER_TARGET_DEFAULT",
    "Credentials",
    "CredentialsError",
    "CredentialsRejected",
    "CredentialsUnavailable",
    "MintedAccessToken",
]

AUTHORIZATION_METADATA_KEY = "authorization"

#: Where the projected `lumesof-identity-token` volume is mounted. Operator
#: execution design §8.1 fixes `/var/run/lumesof/identity/` and `token`, and
#: `kubernetes_identity.py` names both.
IDENTITY_TOKEN_PATH_DEFAULT = "/var/run/lumesof/identity/token"

#: The Security Controller's token-exchange `Service` and port, operator design
#: §17.5 row 6 and Security Controller design §8.3.
SECURITY_CONTROLLER_SERVICE_NAME = "security-controller"
SECURITY_CONTROLLER_API_PORT = 50076

#: The control namespace a deployed cluster renders into. Flow Server's
#: `--security-controller-target` help text names the same one.
DEFAULT_CONTROL_NAMESPACE = "actgraph"

#: The in-cluster address of the exchange, as `NetTarget.parseTarget` accepts
#: it. The four names above are duplicated from the cluster framework rather
#: than imported: this module ships inside the `lumesof-actgraph` wheel, and
#: importing the manifest builder to read a string would drag the whole cluster
#: renderer and its PyPI requirements into every SDK install. The duplication
#: is pinned by `test_theDefaultTargetIsBuiltFromTheClusterFrameworksNames`,
#: which asserts equality against `namespace_posture` and `kubernetes_identity`.
SECURITY_CONTROLLER_TARGET_DEFAULT = (
    f"tcp://{SECURITY_CONTROLLER_SERVICE_NAME}.{DEFAULT_CONTROL_NAMESPACE}"
    f":{SECURITY_CONTROLLER_API_PORT}"
)

#: How long before expiry a cached access token is thrown away. Long enough for
#: an in-flight call to complete under the old token and for a mint to fail and
#: be retried under the new one.
REFRESH_MARGIN_SECONDS = 60

#: The first backoff, and the budget the doubling waits are spent out of. Seven
#: attempts separated by 1, 2, 4, 8, 16 and 32 seconds spend 63s and stop, which
#: outlasts the Security Controller's issuance loop reaching a cold identity and
#: is short enough that an operator does not sit silent for a minute more.
FIRST_WAIT_SECONDS = 1.0
MAX_WAIT_SECONDS = 60.0

_RETRYABLE_STATUSES = frozenset({Status.FAILED_PRECONDITION, Status.UNAVAILABLE})
_REJECTING_STATUSES = frozenset({Status.PERMISSION_DENIED, Status.UNAUTHENTICATED})


class CredentialsError(Exception):
    """Base of the two outcomes a caller must tell apart."""


class CredentialsUnavailable(CredentialsError):
    """No credential could be obtained, and trying again later may work.

    The projected token file was still missing or unreadable, the Security
    Controller could not be reached, or the identity still had no valid
    certificate, after the backoff ran out. Every one of those is waited out
    first; none of them raises on the first attempt.
    """


class _ProjectedTokenUnavailable(Exception):
    """The mounted token could not be read *this* attempt. Module local.

    Deliberately not a `CredentialsUnavailable`: that type is the public
    verdict after the waits have run out, and raising it from the read would
    let a token file the kubelet has not written yet escape the bound. It is
    never raised to a caller -- `_async_mintWithBackoff` either retries past it
    or reports its message as the cause of a `CredentialsUnavailable`.
    """


class CredentialsRejected(CredentialsError):
    """The Security Controller refused this Pod's identity. Permanent.

    The ServiceAccount maps to no principal on this cluster, or the projected
    token is not one the Kubernetes API server vouches for. Retrying is
    pointless and would only turn a clear misconfiguration into a hang.
    """


@dataclass(frozen=True)
class MintedAccessToken:
    """A Lumesof service access token and the expiry the exchange reported.

    `ordinary_audience` is the environment's ordinary audience the exchange
    returned beside the token, empty from a Security Controller that predates
    the field.
    """

    token: str
    expires_at_unix: int
    ordinary_audience: str = ""


class Credentials:
    """Lumesof access credentials for the identity this Pod runs as.

    ```python
    from lumesof.actgraph import Credentials

    credentials = Credentials()
    bearer = await credentials.async_accessToken()
    ```

    Safe to share across tasks: one lock serialises minting, so twenty
    concurrent operators inside a process make one exchange call, not twenty.
    """

    def __init__(
        self,
        *,
        token_path: str = IDENTITY_TOKEN_PATH_DEFAULT,
        target: str = SECURITY_CONTROLLER_TARGET_DEFAULT,
        refresh_margin_seconds: int = REFRESH_MARGIN_SECONDS,
        ca_cert_path: str = "",
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        max_attempts: int | None = None,
        mint_timeout_seconds: float | None = None,
    ) -> None:
        if not (token_path or "").strip():
            raise ValueError("token_path must be provided")
        if not (target or "").strip():
            raise ValueError("target must be provided")
        if refresh_margin_seconds < 0:
            raise ValueError("refresh_margin_seconds must not be negative")
        if max_attempts is not None and max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if mint_timeout_seconds is not None and mint_timeout_seconds <= 0:
            raise ValueError("mint_timeout_seconds must be positive")
        self._tokenPath = pathlib.Path(token_path.strip())
        self._target = target.strip()
        # Parsed here rather than at the first call, so a typo in a flag is a
        # startup failure naming the flag instead of a mint failure naming a
        # socket.
        NetTarget.parseTarget(self._target)
        self._refreshMarginSeconds = int(refresh_margin_seconds)
        self._caCertPath = ca_cert_path
        self._clock = clock if clock is not None else _utcNow
        self._sleep = sleep if sleep is not None else asyncio.sleep
        # None: attempts are bounded only by the backoff budget, and a mint
        # carries no deadline of its own.
        self._maxAttempts = max_attempts
        self._mintTimeoutSeconds = mint_timeout_seconds
        # Keyed by the audience asked for: a token minted for one audience is
        # not a token for the other, so each is cached and refreshed on its own.
        self._cached: dict[str, MintedAccessToken] = {}
        # The last non-empty `ordinary_audience` a mint returned, of either
        # audience; empty while unknown. An empty answer (a Security Controller
        # older than the field) never overwrites a known value.
        self._lastOrdinaryAudience: str = ""
        self._channel = None
        self._lock = asyncio.Lock()

    async def async_accessToken(self, *, audience: str = "") -> str:
        """A Lumesof service access token for this Pod's identity.

        `audience` empty asks for the environment's ordinary audience; the only
        other value the Security Controller accepts is its identity audience,
        which a workload asks for to federate outbound (Security Controller
        design §8.3). Any other value is refused by the exchange with
        `INVALID_ARGUMENT`, which this library raises as that `GRPCError`
        without retrying, as it does every status it has no rule for.

        The identity audience is the string the cluster's Security Controller
        was started with (`LUMESOF_IDENTITY_AUDIENCE`, rendered by Cluster
        Manager or lumectl); delivering that value to a workload is the federation SDK's
        job (backlog), not this library's.

        Cached per audience until `refresh_margin_seconds` before the expiry the
        exchange reported; minted, with the retry policy above, otherwise.
        """
        async with self._lock:
            return (await self._async_cachedOrMinted(audience=audience)).token

    async def async_ordinaryAudience(self) -> str:
        """The environment's ordinary audience, e.g. `lumesof-staging.dev`.

        It is also the Lumesof domain a workload builds endpoint hosts from:
        `creds.api.<ordinary audience>` (identity design §9.4). The value is the
        last non-empty one the Security Controller returned with a mint, of
        either audience; a later mint answering empty does not forget it. While
        none is known, every call asks for the ordinary-audience token, which
        re-mints only once the cached token is past its refresh point, with
        the retry policy of `async_accessToken`.

        Raises `RuntimeError` when none is known after asking: the Security
        Controller predates the field, and guessing the domain would send a
        credential to the wrong environment. Because an empty answer is never
        remembered, an upgraded Security Controller is picked up at the next
        refresh without restarting the workload.
        """
        async with self._lock:
            if not self._lastOrdinaryAudience:
                await self._async_cachedOrMinted(audience="")
            ordinaryAudience = self._lastOrdinaryAudience
        if not ordinaryAudience:
            raise RuntimeError(
                f"the cluster's Security Controller at {self._target} predates "
                f"ordinary_audience; upgrade the control plane"
            )
        return ordinaryAudience

    async def async_close(self) -> None:
        """Drop the channel. Idempotent; a later call redials."""
        channel = self._channel
        self._channel = None
        if channel is not None:
            channel.close()

    # ---------------------------------------------------------- module local

    async def _async_cachedOrMinted(self, *, audience: str) -> MintedAccessToken:
        """The cached token for `audience` while fresh, else a new one.

        Called with `_lock` held.
        """
        cached = self._cached.get(audience)
        if cached is not None and self._isFresh(cached):
            return cached
        minted = await self._async_mintWithBackoff(audience=audience)
        self._cached[audience] = minted
        if minted.ordinary_audience:
            self._lastOrdinaryAudience = minted.ordinary_audience
        logger.info(
            "minted a Lumesof access token from %s expires_at_unix=%d",
            self._target,
            minted.expires_at_unix,
        )
        return minted

    def _isFresh(self, minted: MintedAccessToken) -> bool:
        nowUnix = int(self._clock().timestamp())
        return nowUnix < minted.expires_at_unix - self._refreshMarginSeconds

    async def _async_mintWithBackoff(self, *, audience: str) -> MintedAccessToken:
        """Mint, waiting out every transient condition inside one budget.

        Three things are transient and share the doubling backoff: the
        projected token file not being readable yet, a dial or socket failure,
        and the `FAILED_PRECONDITION` refusal of design §8.3. A mapping refusal
        is permanent and raises without sleeping. With `max_attempts` set, the
        transient conditions also raise `CredentialsUnavailable` once that many
        attempts have failed, without a wait after the last one.
        """
        waitSeconds = FIRST_WAIT_SECONDS
        totalWaited = 0.0
        attempts = 0
        lastError: Optional[BaseException] = None
        while True:
            attempts += 1
            try:
                # Inside the loop on purpose: at startup the projected volume
                # may not be mounted yet, and the kubelet replaces the file in
                # place on rotation. Both are transient and get the same waits.
                projectedToken = self._readProjectedToken()
                return await self._async_mintOnce(projectedToken, audience=audience)
            except _ProjectedTokenUnavailable as error:
                lastError = error
            except GRPCError as error:
                if error.status in _REJECTING_STATUSES:
                    raise CredentialsRejected(
                        f"the Security Controller at {self._target} refused this "
                        f"pod's identity ({error.status.name}): "
                        f"{error.message or ''}"
                    ) from None
                if error.status not in _RETRYABLE_STATUSES:
                    raise
                lastError = error
            except (OSError, asyncio.TimeoutError) as error:
                # The channel may be half-open after a Security Controller
                # restart, or stuck behind a mint that passed its deadline;
                # dropping it makes the next attempt dial afresh rather than
                # fail forever on a dead socket.
                await self.async_close()
                lastError = error
            if totalWaited >= MAX_WAIT_SECONDS or (
                self._maxAttempts is not None and attempts >= self._maxAttempts
            ):
                raise CredentialsUnavailable(
                    f"no Lumesof access token could be obtained from "
                    f"{self._target} after {attempts} attempt(s) and "
                    f"{totalWaited:.0f}s of waits: {type(lastError).__name__}: {lastError}"
                ) from lastError
            await self._sleep(waitSeconds)
            totalWaited += waitSeconds
            waitSeconds = min(waitSeconds * 2.0, MAX_WAIT_SECONDS)

    async def _async_mintOnce(
        self, projectedToken: str, *, audience: str
    ) -> MintedAccessToken:
        stub = self._stub()
        response = await stub.MintAccessToken(
            security_controller_api_pb2.MintAccessTokenRequest(audience=audience),
            metadata={AUTHORIZATION_METADATA_KEY: f"Bearer {projectedToken}"},
            timeout=self._mintTimeoutSeconds,
        )
        return MintedAccessToken(
            token=response.token,
            expires_at_unix=int(response.expires_at_unix),
            ordinary_audience=response.ordinary_audience,
        )

    def _stub(self):
        if self._channel is None:
            self._channel = buildChannelForTarget(
                self._target, caCertPath=self._caCertPath
            )
        return security_controller_api_grpc.SecurityControllerServiceStub(
            self._channel
        )

    def _readProjectedToken(self) -> str:
        """The mounted token, or a message that names the path and not the file.

        Read on every mint attempt: the kubelet rotates this file in place.
        Every failure below is raised as the module-local transient type, so
        the caller retries them; the messages carry the path and never a byte
        of the file.
        """
        try:
            token = self._tokenPath.read_text(encoding="ascii").strip()
        except UnicodeDecodeError:
            # Deliberately raised with no detail and no `__cause__`: a
            # UnicodeDecodeError quotes the offending byte, and that byte is a
            # byte of the token. A partially written or truncated file can read
            # this way, so it is transient like the empty read above it --
            # without this clause the ValueError would escape
            # `async_accessToken` untyped and unretried.
            raise _ProjectedTokenUnavailable(
                f"the projected identity token at {self._tokenPath} is not "
                f"ASCII"
            ) from None
        except OSError as error:
            raise _ProjectedTokenUnavailable(
                f"the projected identity token at {self._tokenPath} could not be "
                f"read: {error}"
            ) from error
        if not token:
            raise _ProjectedTokenUnavailable(
                f"the projected identity token at {self._tokenPath} is empty"
            )
        return token


def _utcNow() -> datetime:
    return datetime.now(timezone.utc)
