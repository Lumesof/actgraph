"""A workload connection's Google credential, on the public surface.

`googleCredentials(connectionId)` is SCP design §6.6's SDK wrapper, exported as
`lumesof.actgraph.googleCredentials`. A `WORKLOAD` connection with the
`FEDERATED` mechanism stops at an assertion: `creds.api` issues a short-lived
OIDC assertion for the connection's identity (`workload.oidc-token`), and the
exchange for a Google token -- STS, then `generateAccessToken` on the
connection's one customer service account -- runs here, in the caller's
process, through google-auth's own identity-pool credential. Lumesof runs no
provider code for it.

What this module adds to google-auth, and nothing else:

- **The assertion source.** A `SubjectTokenSupplier` that POSTs
  `workload.oidc-token` for the connection to
  `https://creds.api.<ordinary audience>/v1/credentials:acquire`, with the
  calling workload's own ordinary-audience service access token as bearer.
  Both come from the SDK's `Credentials`: the token from `async_accessToken()`,
  the domain from `async_ordinaryAudience()`. No environment variable or flag
  names the host.
- **Assertion reuse.** An assertion with more than `ASSERTION_REUSE_MIN_SECONDS`
  left is handed to the exchange again; otherwise a fresh one is fetched.
- **Refresh 15 minutes early.** The credential reports itself expired
  `REFRESH_EARLY_SECONDS` before the Google token's expiry, in place of
  google-auth's 3 minutes 45 seconds.
- **Retries across refreshes, never inside one.** Each `refresh` makes one
  attempt, and the Lumesof token mint inside it is itself one attempt bounded
  by `MINT_TIMEOUT_SECONDS` (the SDK `Credentials` it builds is narrowed to
  `max_attempts=1`, so its own doubling waits never run here). While the current Google token has not expired, a transient failure
  of either step -- the assertion from `creds.api` (or the Lumesof token it is
  asked for with) or the STS exchange and impersonation -- keeps the current
  token, schedules the next attempt with full jitter (1 s first, doubling,
  capped at `MAX_BACKOFF_SECONDS`) and returns; a `refresh` before that time
  returns at once. So a client library keeps sending the still-valid token
  through an outage in the fifteen-minute window instead of waiting in
  `refresh`. Once the token has expired, or there is none, a failure is
  raised. A denial, a deleted or disabled connection and any other
  precondition failure are raised at once.

**Sync over async.** google-auth's refresh is synchronous and `Credentials` is
asynchronous. The assertion fetch runs `Credentials` with `asyncio.run` on a
fresh `Credentials` per fetch, so it must not run on a thread with a running
event loop: there, `googleCredentials` and `refresh` raise `RuntimeError`, and
an async caller refreshes off the loop with
`await asyncio.to_thread(credentials.refresh, request)`. The wrapper starts no
threads.

Neither the assertion nor any token is logged by this module. The `creds.api`
call goes through a plain `requests` session this module owns, not through
google-auth's transport, whose DEBUG request and response records carry the
headers (the Lumesof bearer) and the answer (the assertion) unredacted.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
import logging
import random
import threading
from dataclasses import dataclass
from typing import Callable, Mapping, Optional

import google.auth.credentials
import google.auth.exceptions
import google.auth.transport
from google.auth import identity_pool
import requests
from grpclib import GRPCError
from grpclib.const import Status

from lumecode.actgraph.runtime.v1.identity.credentials import (
    Credentials,
    CredentialsRejected,
    CredentialsUnavailable,
)

logger = logging.getLogger(__name__)

__all__ = [
    "ACQUIRE_PATH",
    "ASSERTION_REUSE_MIN_SECONDS",
    "FIRST_BACKOFF_SECONDS",
    "MAX_BACKOFF_SECONDS",
    "MINT_TIMEOUT_SECONDS",
    "REFRESH_EARLY_SECONDS",
    "WORKLOAD_OIDC_TOKEN_CAPABILITY",
    "WORKLOAD_OIDC_TOKEN_FORMAT",
    "ConnectionCredentialsError",
    "buildGoogleCredentials",
    "credsApiBaseUrl",
    "googleCredentials",
]

#: The capability and artifact format of SCP design §6.6.
WORKLOAD_OIDC_TOKEN_CAPABILITY = "workload.oidc-token"
WORKLOAD_OIDC_TOKEN_FORMAT = "workload-oidc-token.v1+json"

#: `scp-api`'s one route (SCP design §3.6).
ACQUIRE_PATH = "/v1/credentials:acquire"

#: How long before the Google token's expiry the credential calls itself
#: expired (SCP design §6.6).
REFRESH_EARLY_SECONDS = 15 * 60

#: An assertion with more than this left is reused for an exchange retry.
ASSERTION_REUSE_MIN_SECONDS = 2 * 60

#: The full-jitter backoff: the first ceiling, doubled per retry up to the cap.
FIRST_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 120.0

#: The scope the impersonated token is asked for. IAM's `generateAccessToken`
#: requires one; what the token may do is the customer's grant to its account.
_CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"

#: A `creds.api` answer that is worth waiting out: rate limited, or a 5xx
#: (`scp-api` maps `UNAVAILABLE` and `DEADLINE_EXCEEDED` to 503). Any other
#: refusal -- 401, 403, 404, 409, 422 -- is raised at once.
_TRANSIENT_HTTP_STATUS_MIN = 500
_TOO_MANY_REQUESTS = 429

_CREDS_API_TIMEOUT_SECONDS = 30

#: The deadline of the one Lumesof token mint an assertion fetch makes. The
#: Security Controller is in the cluster; a mint that has not answered by then
#: is a transient failure, retried at a later refresh.
MINT_TIMEOUT_SECONDS = 10.0

#: A Security Controller answer to the Lumesof token mint that is worth waiting
#: out (`Credentials` itself turns `UNAVAILABLE`, `FAILED_PRECONDITION`, a
#: socket failure and a passed deadline into `CredentialsUnavailable` and
#: raises the rest).
_TRANSIENT_GRPC_STATUSES = frozenset({Status.UNAVAILABLE, Status.DEADLINE_EXCEEDED, Status.RESOURCE_EXHAUSTED})

_SDK_CONFIG_KEYS = (
    "audience",
    "subject_token_type",
    "token_url",
    "service_account_impersonation_url",
)
_SDK_CONFIG_TYPE = "external_account"

_OFF_THE_LOOP = (
    "the workload connection credential refreshes synchronously and runs the "
    "Lumesof credential client with asyncio.run, so it cannot refresh on a "
    "thread with a running event loop; refresh it off the loop, e.g. "
    "`await asyncio.to_thread(credentials.refresh, request)`"
)


class ConnectionCredentialsError(google.auth.exceptions.RefreshError):
    """The assertion for a workload connection could not be obtained.

    `status` is the `creds.api` HTTP status, `None` when the failure was not an
    HTTP answer (the Security Controller, the network, a malformed artifact).
    `retryable` says whether the failure is transient: while the current Google
    token is valid the wrapper keeps it and tries again at a later refresh.
    """

    def __init__(self, message: str, *, status: Optional[int] = None, retryable: bool = False) -> None:
        super().__init__(message, retryable=retryable)
        self.status = status


def credsApiBaseUrl(ordinaryAudience: str) -> str:
    """`https://creds.api.<ordinary audience>` (identity design §9.4)."""
    return f"https://creds.api.{ordinaryAudience}"


def googleCredentials(connectionId: str) -> google.auth.credentials.Credentials:
    """A Google credential for a `WORKLOAD` connection, for the calling workload.

    ```python
    from lumesof.actgraph import googleCredentials
    from google.cloud import storage

    client = storage.Client(project="customer-project",
                            credentials=googleCredentials(connection_id))
    ```

    Fetches the connection's `workload.oidc-token` artifact once, for its
    google-auth configuration and its first assertion, and returns an
    identity-pool credential that exchanges assertions for the connection's
    customer service account's token. The credential refreshes 15 minutes
    before that token expires; a transient failure in that window keeps the
    current token and is retried at a later refresh, and once the token has
    expired a failure is raised.

    Synchronous, like google-auth. On a thread with a running event loop this
    and the credential's `refresh` raise `RuntimeError`: call both off the
    loop, e.g. `await asyncio.to_thread(googleCredentials, connectionId)` and
    `await asyncio.to_thread(credentials.refresh, request)`.

    Raises `ConnectionCredentialsError` (a `google.auth.exceptions.RefreshError`)
    when the first artifact cannot be obtained.
    """
    return buildGoogleCredentials(connectionId)


def buildGoogleCredentials(
    connectionId: str,
    *,
    lumesofCredentials: Callable[..., Credentials] = Credentials,
    credsApiUrl: Callable[[str], str] = credsApiBaseUrl,
    clock: Optional[Callable[[], datetime.datetime]] = None,
    jitter: Optional[Callable[[float], float]] = None,
) -> google.auth.credentials.Credentials:
    """`googleCredentials` with its collaborators named.

    `lumesofCredentials` builds the SDK `Credentials` an assertion fetch uses;
    it is called once per fetch, inside that fetch's `asyncio.run`, with the
    keywords `max_attempts=1` and `mint_timeout_seconds=MINT_TIMEOUT_SECONDS`,
    and the client is closed after. `credsApiUrl` maps the ordinary audience to the
    `creds.api` base URL. `clock` returns an aware UTC `datetime`;
    `jitter(ceiling)` picks the wait before the next attempt in `[0, ceiling]`.
    """
    if not isinstance(connectionId, str) or not connectionId.strip():
        raise ValueError("connectionId must be a non-empty string")
    _refuseOnTheEventLoop()
    supplier = _AssertionSupplier(
        connectionId=connectionId.strip(),
        lumesofCredentials=lumesofCredentials,
        credsApiUrl=credsApiUrl,
        clock=clock if clock is not None else _utcNow,
    )
    artifact = supplier.fetch()
    config = artifact.sdk_config
    inner = identity_pool.Credentials(
        audience=config["audience"],
        subject_token_type=config["subject_token_type"],
        token_url=config["token_url"],
        service_account_impersonation_url=config["service_account_impersonation_url"],
        subject_token_supplier=supplier,
        scopes=[_CLOUD_PLATFORM_SCOPE],
    )
    return _ConnectionCredentials(
        inner,
        connectionId=connectionId.strip(),
        clock=clock if clock is not None else _utcNow,
        jitter=jitter if jitter is not None else _fullJitter,
    )


# ------------------------------------------------------------------ the source


@dataclass(frozen=True)
class _Artifact:
    assertion: str
    expires_at: datetime.datetime
    sdk_config: Mapping[str, str]


class _AssertionSupplier(identity_pool.SubjectTokenSupplier):
    """Hands google-auth the connection's assertion, fetching one when needed."""

    def __init__(
        self,
        *,
        connectionId: str,
        lumesofCredentials: Callable[..., Credentials],
        credsApiUrl: Callable[[str], str],
        clock: Callable[[], datetime.datetime],
    ) -> None:
        self._connectionId = connectionId
        self._lumesofCredentials = lumesofCredentials
        self._credsApiUrl = credsApiUrl
        self._clock = clock
        self._current: Optional[_Artifact] = None
        # Not google-auth's transport: that logs request headers and response
        # bodies at DEBUG, which here are the bearer and the assertion.
        self._session = requests.Session()

    def get_subject_token(self, context, request) -> str:  # google-auth's name
        current = self._current
        remaining = None if current is None else (current.expires_at - self._clock()).total_seconds()
        if remaining is None or remaining <= ASSERTION_REUSE_MIN_SECONDS:
            current = self.fetch()
        return current.assertion

    def fetch(self) -> _Artifact:
        """One `workload.oidc-token` acquisition; the artifact becomes current."""
        _refuseOnTheEventLoop()
        bearer, ordinaryAudience = self._lumesofAccess()
        url = f"{self._credsApiUrl(ordinaryAudience)}{ACQUIRE_PATH}"
        body = {
            "connection_id": self._connectionId,
            "capability": WORKLOAD_OIDC_TOKEN_CAPABILITY,
            "accepted_credential_kinds": ["BEARER_TOKEN"],
            "target_resource": self._connectionId,
            "reason": "lumesof.actgraph.googleCredentials",
        }
        try:
            response = self._session.post(
                url,
                data=json.dumps(body).encode("utf-8"),
                headers={"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"},
                timeout=_CREDS_API_TIMEOUT_SECONDS,
            )
        except requests.exceptions.RequestException as error:
            raise ConnectionCredentialsError(
                f"creds.api at {url} could not be reached: {type(error).__name__}", retryable=True,
            ) from error
        if response.status_code != 200:
            raise ConnectionCredentialsError(
                f"creds.api refused {WORKLOAD_OIDC_TOKEN_CAPABILITY} for connection "
                f"{self._connectionId}: HTTP {response.status_code} {_errorCode(response.content)}",
                status=response.status_code,
                retryable=_isTransientStatus(response.status_code),
            )
        artifact = _parseArtifact(response.content, self._connectionId)
        self._current = artifact
        logger.info(
            "fetched a workload assertion for connection %s expires_at=%s",
            self._connectionId,
            artifact.expires_at.isoformat(),
        )
        return artifact

    def _lumesofAccess(self) -> tuple[str, str]:
        """This workload's ordinary-audience access token and that audience."""

        async def _async_access() -> tuple[str, str]:
            # One bounded attempt: the backoff lives across refreshes, and a
            # mint that waited out its own 63 s of retries would hold every
            # thread's `before_request` behind `_refreshLock` meanwhile.
            credentials = self._lumesofCredentials(max_attempts=1, mint_timeout_seconds=MINT_TIMEOUT_SECONDS)
            try:
                try:
                    ordinaryAudience = await credentials.async_ordinaryAudience()
                except RuntimeError as error:
                    # The Security Controller reported no ordinary audience:
                    # there is no domain to send the bearer to. Not transient.
                    raise ConnectionCredentialsError(f"no Lumesof domain for this workload: {error}") from error
                return await credentials.async_accessToken(), ordinaryAudience
            finally:
                await credentials.async_close()

        try:
            return asyncio.run(_async_access())
        except CredentialsUnavailable as error:
            raise ConnectionCredentialsError(
                f"no Lumesof access token for this workload: {error}", retryable=True,
            ) from error
        except CredentialsRejected as error:
            raise ConnectionCredentialsError(f"this workload's identity was refused: {error}") from error
        except GRPCError as error:
            # A status `Credentials` has no rule for: it raises it unretried.
            raise ConnectionCredentialsError(
                f"the Security Controller did not mint this workload's access token: "
                f"{error.status.name} {error.message or ''}".rstrip(),
                retryable=error.status in _TRANSIENT_GRPC_STATUSES,
            ) from error


def _parseArtifact(data: bytes, connectionId: str) -> _Artifact:
    """The `workload-oidc-token.v1+json` payload of a `creds.api` answer."""
    try:
        envelope = json.loads(data)
        if envelope.get("format") != WORKLOAD_OIDC_TOKEN_FORMAT:
            raise ValueError(f"format {envelope.get('format')!r}")
        payload = json.loads(base64.b64decode(envelope["payload_base64"], validate=True))
        assertion = payload["assertion"]
        expiresAt = datetime.datetime.strptime(payload["expires_at"], "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=datetime.timezone.utc
        )
        config = payload["sdk_config"]
        if config.get("type") != _SDK_CONFIG_TYPE:
            raise ValueError(f"sdk_config type {config.get('type')!r}")
        sdkConfig = {key: config[key] for key in _SDK_CONFIG_KEYS}
        if not isinstance(assertion, str) or not assertion or not all(
            isinstance(value, str) and value for value in sdkConfig.values()
        ):
            raise ValueError("empty or non-string field")
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        # The message names the defect, never a byte of the payload.
        raise ConnectionCredentialsError(
            f"creds.api answered connection {connectionId} with a malformed "
            f"{WORKLOAD_OIDC_TOKEN_FORMAT} artifact: {type(error).__name__}"
        ) from None
    return _Artifact(assertion=assertion, expires_at=expiresAt, sdk_config=sdkConfig)


def _errorCode(data: bytes) -> str:
    """`scp-api`'s `error` code, which names the refusal and carries no secret."""
    try:
        error = json.loads(data).get("error")
    except (ValueError, AttributeError):
        return ""
    return error if isinstance(error, str) else ""


# -------------------------------------------------------------- the credential


class _StatusRecordingRequest(google.auth.transport.Request):
    """The caller's transport, remembering the status of the last answer.

    google-auth turns an STS or IAM refusal into an `OAuthError` or
    `RefreshError` that carries the response body but not its status, and
    marks neither retryable. The status is what tells a 503 from a 400, so it
    is read here, on the way through.
    """

    def __init__(self, inner: google.auth.transport.Request) -> None:
        self._inner = inner
        self.lastStatus: Optional[int] = None

    def __call__(self, url, method="GET", body=None, headers=None, **kwargs):
        # `timeout` travels in `kwargs` only when the caller passed one: an
        # explicit `timeout=None` would replace the inner transport's default
        # with "wait forever".
        response = self._inner(url=url, method=method, body=body, headers=headers, **kwargs)
        self.lastStatus = response.status
        return response


class _ConnectionCredentials(google.auth.credentials.Credentials):
    """The identity-pool credential, with §6.6's refresh point and retries."""

    def __init__(
        self,
        inner: identity_pool.Credentials,
        *,
        connectionId: str,
        clock: Callable[[], datetime.datetime],
        jitter: Callable[[float], float],
    ) -> None:
        super().__init__()
        self._inner = inner
        self._connectionId = connectionId
        self._clock = clock
        self._jitter = jitter
        self._refreshLock = threading.Lock()
        # The backoff across refreshes: no attempt before `_nextAttemptAt`
        # (naive UTC, like `expiry`) while the current token is unexpired;
        # `_ceiling` is the jitter ceiling of the next failure's wait.
        self._nextAttemptAt: Optional[datetime.datetime] = None
        self._ceiling = FIRST_BACKOFF_SECONDS

    @property
    def expired(self) -> bool:
        if not self.expiry:
            return False
        return self._now() >= self.expiry - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS)

    @property
    def token_state(self) -> google.auth.credentials.TokenState:  # google-auth's name
        if self.token is None:
            return google.auth.credentials.TokenState.INVALID
        if self.expiry is None:
            return google.auth.credentials.TokenState.FRESH
        now = self._now()
        if now >= self.expiry:
            return google.auth.credentials.TokenState.INVALID
        if now >= self.expiry - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS):
            return google.auth.credentials.TokenState.STALE
        return google.auth.credentials.TokenState.FRESH

    def refresh(self, request: google.auth.transport.Request) -> None:
        """One attempt to exchange an assertion for a Google token.

        While the current token has not expired, a transient failure keeps it,
        schedules the next attempt on the backoff and returns; a call before
        that time returns at once. With no token, or one expired by the end of
        the attempt, a failure is raised. Never sleeps; the attempt is bounded
        by its calls' deadlines (`MINT_TIMEOUT_SECONDS` for the Lumesof mint,
        30 s for `creds.api`, the caller's for STS and IAM). Raises
        `RuntimeError` on a thread with a running event loop.
        """
        _refuseOnTheEventLoop()
        with self._refreshLock:
            now = self._now()
            if self.token is not None and not self.expired:
                # Another thread refreshed while this one waited for the lock.
                return
            serving = self.token is not None and (self.expiry is None or now < self.expiry)
            if serving and self._nextAttemptAt is not None and now < self._nextAttemptAt:
                return
            recording = _StatusRecordingRequest(request)
            try:
                self._inner.refresh(recording)
            except google.auth.exceptions.GoogleAuthError as error:
                # The token is kept only if it is still unexpired after the
                # attempt: a slow failure can outlast it.
                failedAt = self._now()
                stillServing = self.token is not None and (self.expiry is None or failedAt < self.expiry)
                if not stillServing or not _isTransient(error, recording.lastStatus):
                    raise
                wait = self._jitter(self._ceiling)
                # From the end of the attempt, not its start: a slow failure
                # would otherwise leave the next attempt already due.
                self._nextAttemptAt = failedAt + datetime.timedelta(seconds=wait)
                self._ceiling = min(self._ceiling * 2.0, MAX_BACKOFF_SECONDS)
                logger.warning(
                    "refreshing the credential for connection %s failed transiently "
                    "(%s, status %s); keeping the current token, next attempt in %.1fs",
                    self._connectionId,
                    type(error).__name__,
                    recording.lastStatus,
                    wait,
                )
                return
            self.token = self._inner.token
            self.expiry = self._inner.expiry
            self._nextAttemptAt = None
            self._ceiling = FIRST_BACKOFF_SECONDS

    def _now(self) -> datetime.datetime:
        # google-auth keeps `expiry` as a naive UTC datetime.
        return self._clock().astimezone(datetime.timezone.utc).replace(tzinfo=None)


def _isTransient(error: google.auth.exceptions.GoogleAuthError, lastStatus: Optional[int]) -> bool:
    if isinstance(error, ConnectionCredentialsError):
        return error.retryable
    if isinstance(error, google.auth.exceptions.TransportError):
        # No answer at all: a connection failure or a timeout.
        return True
    if error.retryable:
        return True
    return lastStatus is not None and _isTransientStatus(lastStatus)


def _isTransientStatus(status: int) -> bool:
    return status == _TOO_MANY_REQUESTS or status >= _TRANSIENT_HTTP_STATUS_MIN


def _refuseOnTheEventLoop() -> None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError(_OFF_THE_LOOP)


def _fullJitter(ceiling: float) -> float:
    return random.uniform(0.0, ceiling)


def _utcNow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)
