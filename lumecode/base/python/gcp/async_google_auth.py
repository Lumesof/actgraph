"""Async Google token calls over httpx.

The shared client for every Google token call a Lumesof service makes: an
ambient access token (metadata server on Cloud Run and GCE, gcloud
`authorized_user` ADC locally), service-account impersonation and signing
through the IAM Credentials API, Credential Access Boundary downscoping through
STS, and an ambient identity token. Every call is a native httpx coroutine; no
synchronous google-auth transport is parked in an executor, and google-auth is
not imported here.

The request shapes are google-auth's, field for field, so a caller moving off
google-auth sends what it sent before. The tests prove each shape against
google-auth itself.

Service-account key files are not supported. Lumesof services never hold one:
deployed services run on their ambient Cloud Run identity, and local
development uses gcloud `authorized_user` application default credentials.
Supporting key files would need RS256 JWT assertions and so `cryptography`;
refusing them keeps this module to httpx. A key file found where ADC is looked
up is refused with a `GoogleAuthError`, never silently ignored.

Every request uses the injected client's timeout (default 10 seconds) and is
tried once: retrying is the caller's decision, guided by
`GoogleAuthError.retryable`. The metadata server is the exception: its token
and identity GETs use google-auth's compute_engine/_metadata.py numbers. Each
attempt has a 3 second timeout, whatever the client's default; there are up to
5 attempts; the waits between them are 1, 2, 4 and 8 seconds, each with +/-10%
jitter (google-auth's ExponentialBackoff); and a timeout, a transport error or
HTTP 408, 429, 500, 503 or 504 is retried (google-auth's
DEFAULT_RETRYABLE_STATUS_CODES). Every httpx failure surfaces as a
`GoogleAuthError`. An error response body is logged at WARNING with its token
fields redacted and is never put in the exception message.

A class that creates its own httpx client when none is injected closes it in
`async_close()`; an injected client belongs to the caller and is never closed
here.

The metadata server host honours `GCE_METADATA_HOST`, then `GCE_METADATA_ROOT`,
as google-auth does. `GCE_METADATA_IP` is not read: google-auth uses it only to
ping the metadata server, never for a token request, and this module does not
ping.

An authorized_user source's `quota_project_id` is `GOOGLE_CLOUD_QUOTA_PROJECT`
when set, else the ADC file's, as google-auth's `with_quota_project_from_environment()`
resolves it. Pass it to `IamCredentialsClient` to send `x-goog-user-project`, as
google-auth's credential `apply()` does. `StsClient` takes none: google-auth's
STS exchange is unauthenticated and never sends the header.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import random as _random
import urllib.parse
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

import httpx

_LOGGER = logging.getLogger(__name__)

_DEFAULT_TIMEOUT_SECONDS = 10.0
_CACHE_MARGIN = timedelta(seconds=60)
_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
# Metadata-server retry, google-auth's numbers: compute_engine/_metadata.py
# (retry_count=5, _METADATA_DEFAULT_TIMEOUT=3), _exponential_backoff.py
# (initial 1.0 s, multiplier 2.0, randomization factor 0.1) and
# transport.DEFAULT_RETRYABLE_STATUS_CODES.
_METADATA_ATTEMPTS = 5
_METADATA_TIMEOUT_SECONDS = 3.0
_METADATA_BACKOFF_INITIAL_SECONDS = 1.0
_METADATA_BACKOFF_MULTIPLIER = 2.0
_METADATA_BACKOFF_RANDOMIZATION = 0.1
_METADATA_RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 503, 504})
_REDACTED = "<redacted>"
# Response and request fields that carry a credential, redacted before a body
# is logged.
_TOKEN_FIELDS = frozenset({
    "access_token",
    "accessToken",
    "id_token",
    "idToken",
    "token",
    "refresh_token",
    "client_secret",
    "signedBlob",
    "subject_token",
})
_NON_JSON_LOG_LIMIT = 512

_GCE_METADATA_HOST_ENV_VAR = "GCE_METADATA_HOST"
_GCE_METADATA_ROOT_ENV_VAR = "GCE_METADATA_ROOT"
_GCE_DEFAULT_METADATA_HOST = "metadata.google.internal"
METADATA_SERVER_BASE_URL = f"http://{_GCE_DEFAULT_METADATA_HOST}"
_METADATA_ACCOUNT_PATH = "/computeMetadata/v1/instance/service-accounts/default"
_METADATA_HEADERS = {"Metadata-Flavor": "Google"}

GOOGLE_OAUTH2_TOKEN_URL = "https://oauth2.googleapis.com/token"
IAM_CREDENTIALS_BASE_URL = "https://iamcredentials.googleapis.com"
STS_BASE_URL = "https://sts.googleapis.com"

_STS_GRANT_TYPE = "urn:ietf:params:oauth:grant-type:token-exchange"
_STS_ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token"
_GCS_BUCKET_RESOURCE_PREFIX = "//storage.googleapis.com/projects/_/buckets/"

_ADC_ENV_VAR = "GOOGLE_APPLICATION_CREDENTIALS"
_CLOUDSDK_CONFIG_ENV_VAR = "CLOUDSDK_CONFIG"
_ADC_FILE_NAME = "application_default_credentials.json"
_QUOTA_PROJECT_ENV_VAR = "GOOGLE_CLOUD_QUOTA_PROJECT"
_AUTHORIZED_USER_TYPE = "authorized_user"


@dataclass(frozen=True)
class AccessToken:
    token: str
    expires_at: datetime  # UTC, timezone-aware


class GoogleAuthError(Exception):
    """A Google token call failed.

    The message never carries a token or a response body. `status_code` is the
    HTTP status when Google answered, `None` when the request never completed
    or the failure is local. `retryable` says whether the same call may succeed
    if tried again.
    """

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.retryable = retryable


class AmbientCredentialSource(Protocol):
    # The quota project google-auth would send as `x-goog-user-project` for
    # calls this source's token authorises; None when there is none.
    quota_project_id: str | None

    async def async_getAccessToken(self, scopes: Sequence[str]) -> AccessToken: ...

    async def async_close(self) -> None: ...


def _utcNow() -> datetime:
    return datetime.now(timezone.utc)


def _defaultClient() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=_DEFAULT_TIMEOUT_SECONDS)


class _OwnedClient:
    """The httpx client a class uses: the injected one, or one it created and
    so must close."""

    def __init__(self, client: httpx.AsyncClient | None) -> None:
        self.client = client if client is not None else _defaultClient()
        self._owned = client is None

    async def async_close(self) -> None:
        if self._owned:
            await self.client.aclose()


def _metadataServerBaseUrl() -> str:
    """google-auth's metadata host resolution (compute_engine/_metadata.py):
    GCE_METADATA_HOST, else the older GCE_METADATA_ROOT, else the default."""
    host = os.environ.get(_GCE_METADATA_HOST_ENV_VAR) or os.environ.get(
        _GCE_METADATA_ROOT_ENV_VAR, _GCE_DEFAULT_METADATA_HOST
    )
    return f"http://{host}"


def _scopeTuple(scopes: Sequence[str]) -> tuple[str, ...]:
    # A bare str is a Sequence[str] of characters; refuse it rather than send
    # "h,t,t,p,...".
    if isinstance(scopes, str):
        raise TypeError("scopes must be a sequence of strings")
    return tuple(scopes)


def _redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: (_REDACTED if key in _TOKEN_FIELDS else _redact(item)) for key, item in value.items()}
    if isinstance(value, list):
        return [_redact(item) for item in value]
    return value


def _redactedBody(response: httpx.Response) -> str:
    try:
        return json.dumps(_redact(response.json()))
    except ValueError:
        return f"<non-JSON body, {len(response.content)} bytes>"


async def _async_request(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    operation: str,
    retryable_statuses: frozenset[int] = _RETRYABLE_STATUS_CODES,
    **kwargs: Any,
) -> httpx.Response:
    try:
        response = await client.send(client.build_request(method, url, **kwargs))
    except httpx.TimeoutException as exc:
        raise GoogleAuthError(f"{operation} timed out", retryable=True) from exc
    except (httpx.UnsupportedProtocol, httpx.InvalidURL) as exc:
        # A misconfigured URL: retrying the same call can never succeed.
        raise GoogleAuthError(f"{operation} has an invalid URL: {type(exc).__name__}") from exc
    except httpx.TransportError as exc:
        raise GoogleAuthError(f"{operation} failed in transport: {type(exc).__name__}", retryable=True) from exc
    except httpx.HTTPError as exc:
        # DecodingError, TooManyRedirects and any other request failure that is
        # not a transport fault: the same response would fail the same way.
        raise GoogleAuthError(f"{operation} failed: {type(exc).__name__}") from exc
    if response.status_code >= 400:
        _LOGGER.warning(
            "%s returned HTTP %d: %s",
            operation,
            response.status_code,
            _redactedBody(response),
        )
        raise GoogleAuthError(
            f"{operation} returned HTTP {response.status_code}",
            status_code=response.status_code,
            retryable=response.status_code in retryable_statuses,
        )
    return response


async def _async_requestWithRetry(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    operation: str,
    sleep: Callable[[float], Awaitable[None]],
    uniform: Callable[[float, float], float],
    **kwargs: Any,
) -> httpx.Response:
    """A metadata-server `_async_request` with google-auth's retry: a 3 s
    timeout per attempt, up to `_METADATA_ATTEMPTS` attempts, and before
    attempt n+1 a wait of 1 s x 2^(n-1) drawn by `uniform` within +/-10%. A
    timeout, a transport error and an HTTP status in
    `_METADATA_RETRYABLE_STATUS_CODES` are retried; any other error fails at
    once. After the last attempt the last error is raised unchanged, its
    attempt count in the log only."""
    attempt = 1
    wait = _METADATA_BACKOFF_INITIAL_SECONDS
    while True:
        try:
            return await _async_request(
                client,
                method,
                url,
                operation=operation,
                retryable_statuses=_METADATA_RETRYABLE_STATUS_CODES,
                timeout=_METADATA_TIMEOUT_SECONDS,
                **kwargs,
            )
        except GoogleAuthError as exc:
            if not exc.retryable:
                raise
            if attempt >= _METADATA_ATTEMPTS:
                _LOGGER.warning("%s failed after %d attempts: %s", operation, attempt, exc.message)
                raise
            variance = wait * _METADATA_BACKOFF_RANDOMIZATION
            delay = uniform(wait - variance, wait + variance)
            _LOGGER.info(
                "%s attempt %d of %d failed (%s); retrying in %.2fs",
                operation,
                attempt,
                _METADATA_ATTEMPTS,
                exc.message,
                delay,
            )
            await sleep(delay)
            wait *= _METADATA_BACKOFF_MULTIPLIER
            attempt += 1


def _jsonObject(response: httpx.Response, *, operation: str) -> dict[str, Any]:
    try:
        payload = response.json()
    except ValueError as exc:
        raise GoogleAuthError(f"{operation} returned a non-JSON body", status_code=response.status_code) from exc
    if not isinstance(payload, dict):
        raise GoogleAuthError(f"{operation} returned a JSON body that is not an object", status_code=response.status_code)
    return payload


def _requiredString(payload: dict[str, Any], field: str, *, operation: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        raise GoogleAuthError(f"{operation} response has no {field!r}")
    return value


def _expiresIn(payload: dict[str, Any], *, now: datetime, operation: str) -> datetime:
    value = payload.get("expires_in")
    return _expiresAt(value, now=now, operation=operation)


def _expiresAt(value: Any, *, now: datetime, operation: str) -> datetime:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise GoogleAuthError(f"{operation} response has no numeric 'expires_in'")
    return now + timedelta(seconds=value)


def _parseRfc3339(value: str, *, operation: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise GoogleAuthError(f"{operation} response has an unparseable 'expireTime'") from exc
    if parsed.tzinfo is None:
        raise GoogleAuthError(f"{operation} response 'expireTime' carries no offset")
    return parsed.astimezone(timezone.utc)


def _bearerHeaders(bearer: str, quota_project_id: str | None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"}
    return _withQuotaProject(headers, quota_project_id)


def _withQuotaProject(headers: dict[str, str], quota_project_id: str | None) -> dict[str, str]:
    # google-auth credentials.py `apply()`: x-goog-user-project when the
    # credential carries a quota project.
    if quota_project_id:
        headers["x-goog-user-project"] = quota_project_id
    return headers


class _ExpiringCache:
    """Caches one token per key until `_CACHE_MARGIN` before its expiry.

    Concurrent callers for one key share a single in-flight fetch and its
    outcome, success or error; callers for different keys never wait on each
    other. A failed fetch is not cached: the next caller after it fetches
    again. The check-then-start below has no await between the lookup and the
    insert, so on one event loop it needs no lock.
    """

    def __init__(self, clock: Callable[[], datetime]) -> None:
        self._clock = clock
        self._tokens: dict[tuple[str, ...], AccessToken] = {}
        self._inflight: dict[tuple[str, ...], asyncio.Task[AccessToken]] = {}

    async def async_get(
        self,
        key: tuple[str, ...],
        fetch: Callable[[], Awaitable[AccessToken]],
    ) -> AccessToken:
        cached = self._tokens.get(key)
        if cached is not None and self._clock() < cached.expires_at - _CACHE_MARGIN:
            return cached
        inflight = self._inflight.get(key)
        if inflight is None:
            inflight = asyncio.ensure_future(self._async_fetchAndStore(key, fetch))
            # Retrieve the outcome even when every waiter was cancelled, so a
            # failure is never reported as an unretrieved task exception.
            inflight.add_done_callback(lambda task: task.cancelled() or task.exception())
            self._inflight[key] = inflight
        # Shielded: one waiter's cancellation must not cancel the fetch the
        # other waiters share.
        return await asyncio.shield(inflight)

    async def _async_fetchAndStore(
        self,
        key: tuple[str, ...],
        fetch: Callable[[], Awaitable[AccessToken]],
    ) -> AccessToken:
        try:
            token = await fetch()
            self._tokens[key] = token
            return token
        finally:
            del self._inflight[key]


class MetadataServerCredentialSource:
    """The ambient service account's access token from the metadata server
    (Cloud Run, GCE), cached per scope set.

    The token and identity GETs are retried with google-auth's metadata
    numbers (see the module docstring). `sleep` waits between attempts and
    `uniform` draws each jittered wait, as `random.uniform`; tests inject both
    to control time.
    """

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str | None = None,
        clock: Callable[[], datetime] = _utcNow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        uniform: Callable[[float, float], float] = _random.uniform,
    ) -> None:
        self._owned = _OwnedClient(client)
        self._client = self._owned.client
        self._base_url = (base_url if base_url is not None else _metadataServerBaseUrl()).rstrip("/")
        self._clock = clock
        self._sleep = sleep
        self._uniform = uniform
        self._cache = _ExpiringCache(clock)
        # The metadata server's token is a service account's; google-auth's
        # compute_engine credentials carry no quota project from it either.
        self.quota_project_id: str | None = None

    async def async_close(self) -> None:
        await self._owned.async_close()

    async def async_getAccessToken(self, scopes: Sequence[str]) -> AccessToken:
        key = _scopeTuple(scopes)
        return await self._cache.async_get(key, lambda: self._async_fetchAccessToken(key))

    async def async_getIdentityToken(self, audience: str) -> str:
        operation = "metadata server identity token"
        response = await _async_requestWithRetry(
            self._client,
            "GET",
            f"{self._base_url}{_METADATA_ACCOUNT_PATH}/identity",
            operation=operation,
            sleep=self._sleep,
            uniform=self._uniform,
            params={"audience": audience, "format": "full"},
            headers=_METADATA_HEADERS,
        )
        token = response.text.strip()
        if not token:
            raise GoogleAuthError(f"{operation} response is empty")
        return token

    async def _async_fetchAccessToken(self, scopes: tuple[str, ...]) -> AccessToken:
        operation = "metadata server access token"
        params = {"scopes": ",".join(scopes)} if scopes else {}
        now = self._clock()
        response = await _async_requestWithRetry(
            self._client,
            "GET",
            f"{self._base_url}{_METADATA_ACCOUNT_PATH}/token",
            operation=operation,
            sleep=self._sleep,
            uniform=self._uniform,
            params=params,
            headers=_METADATA_HEADERS,
        )
        payload = _jsonObject(response, operation=operation)
        return AccessToken(
            token=_requiredString(payload, "access_token", operation=operation),
            expires_at=_expiresIn(payload, now=now, operation=operation),
        )


def _adcPath() -> tuple[str, bool]:
    """The ADC file google.auth.default reads, and whether it was named
    explicitly through GOOGLE_APPLICATION_CREDENTIALS."""
    explicit = os.environ.get(_ADC_ENV_VAR)
    if explicit:
        return explicit, True
    config_dir = os.environ.get(_CLOUDSDK_CONFIG_ENV_VAR) or os.path.join(os.path.expanduser("~"), ".config", "gcloud")
    return os.path.join(config_dir, _ADC_FILE_NAME), False


def _loadAuthorizedUser(path: str) -> dict[str, str | None]:
    try:
        with open(path, encoding="utf-8") as handle:
            info = json.load(handle)
    except OSError as exc:
        raise GoogleAuthError(f"could not read application default credentials at {path!r}") from exc
    except ValueError as exc:
        raise GoogleAuthError(f"application default credentials at {path!r} are not JSON") from exc
    if not isinstance(info, dict):
        raise GoogleAuthError(f"application default credentials at {path!r} are not a JSON object")
    credential_type = info.get("type")
    if credential_type == "service_account":
        raise GoogleAuthError(
            "service-account key files are not supported; use a metadata server or authorized_user ADC"
        )
    if credential_type != _AUTHORIZED_USER_TYPE:
        raise GoogleAuthError(
            f"application default credentials of type {credential_type!r} are not supported; "
            "use a metadata server or authorized_user ADC"
        )
    fields = {}
    for field in ("client_id", "client_secret", "refresh_token"):
        value = info.get(field)
        if not isinstance(value, str) or not value:
            raise GoogleAuthError(f"authorized_user credentials at {path!r} have no {field!r}")
        fields[field] = value
    # Optional, as in google.oauth2.credentials.Credentials.from_authorized_user_info.
    quota_project_id = info.get("quota_project_id")
    if quota_project_id is not None and not isinstance(quota_project_id, str):
        raise GoogleAuthError(f"authorized_user credentials at {path!r} have a non-string 'quota_project_id'")
    # google-auth's with_quota_project_from_environment(): the environment
    # variable, when set, overrides the file.
    fields["quota_project_id"] = os.environ.get(_QUOTA_PROJECT_ENV_VAR) or quota_project_id or None
    return fields


class AuthorizedUserCredentialSource:
    """A gcloud `authorized_user` ADC file's access token, from Google's OAuth2
    refresh grant (local development).

    Scopes are not settable: a user refresh token yields a token for the scopes
    granted at `gcloud auth application-default login`, so `scopes` is accepted
    for the protocol and not sent. One cached token serves every scope set.

    `quota_project_id` is `GOOGLE_CLOUD_QUOTA_PROJECT` when set, else the ADC
    file's, else None.
    """

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        credentials_path: str | None = None,
        token_url: str = GOOGLE_OAUTH2_TOKEN_URL,
        clock: Callable[[], datetime] = _utcNow,
    ) -> None:
        path = credentials_path if credentials_path is not None else _adcPath()[0]
        self._fields = _loadAuthorizedUser(path)
        self.quota_project_id: str | None = self._fields["quota_project_id"]
        self._owned = _OwnedClient(client)
        self._client = self._owned.client
        self._token_url = token_url
        self._clock = clock
        self._cache = _ExpiringCache(clock)

    async def async_close(self) -> None:
        await self._owned.async_close()

    async def async_getAccessToken(self, scopes: Sequence[str]) -> AccessToken:
        _scopeTuple(scopes)
        return await self._cache.async_get((), self._async_refresh)

    async def _async_refresh(self) -> AccessToken:
        operation = "OAuth2 refresh grant"
        now = self._clock()
        response = await _async_request(
            self._client,
            "POST",
            self._token_url,
            operation=operation,
            data={
                "grant_type": "refresh_token",
                "client_id": self._fields["client_id"],
                "client_secret": self._fields["client_secret"],
                "refresh_token": self._fields["refresh_token"],
            },
        )
        payload = _jsonObject(response, operation=operation)
        return AccessToken(
            token=_requiredString(payload, "access_token", operation=operation),
            expires_at=_expiresIn(payload, now=now, operation=operation),
        )


def defaultAmbientCredentialSource(
    *,
    client: httpx.AsyncClient,
    clock: Callable[[], datetime] = _utcNow,
) -> AmbientCredentialSource:
    """The ambient source google.auth.default would pick, for the two cases
    Lumesof supports: an ADC file (GOOGLE_APPLICATION_CREDENTIALS, else the
    gcloud default path) of type authorized_user, else the metadata server.

    A file named by GOOGLE_APPLICATION_CREDENTIALS that does not exist, and an
    ADC file of any other type, raise `GoogleAuthError` rather than falling
    through to the metadata server, as google.auth.default does.
    """
    path, explicit = _adcPath()
    if explicit or os.path.isfile(path):
        return AuthorizedUserCredentialSource(client=client, credentials_path=path, clock=clock)
    return MetadataServerCredentialSource(client=client, clock=clock)


def _serviceAccountResource(email: str) -> str:
    return f"projects/-/serviceAccounts/{email}"


class IamCredentialsClient:
    """The IAM Credentials API: mint an access or identity token as a service
    account, or sign with its key, authorised by the caller's bearer token."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = IAM_CREDENTIALS_BASE_URL,
        quota_project_id: str | None = None,
    ) -> None:
        self._owned = _OwnedClient(client)
        self._client = self._owned.client
        self._base_url = base_url.rstrip("/")
        self._quota_project_id = quota_project_id

    async def async_close(self) -> None:
        await self._owned.async_close()

    def _url(self, service_account_email: str, method: str) -> str:
        return f"{self._base_url}/v1/{_serviceAccountResource(service_account_email)}:{method}"

    async def async_generateAccessToken(
        self,
        *,
        bearer: str,
        service_account_email: str,
        scopes: Sequence[str],
        lifetime_seconds: int,
        delegates: Sequence[str] = (),
    ) -> AccessToken:
        scopes = _scopeTuple(scopes)
        if not scopes:
            raise ValueError("generateAccessToken needs at least one scope")
        operation = "IAM generateAccessToken"
        body = {
            "delegates": [_serviceAccountResource(delegate) for delegate in delegates],
            "scope": list(scopes),
            "lifetime": f"{lifetime_seconds}s",
        }
        response = await _async_request(
            self._client,
            "POST",
            self._url(service_account_email, "generateAccessToken"),
            operation=operation,
            headers=_bearerHeaders(bearer, self._quota_project_id),
            content=json.dumps(body).encode("utf-8"),
        )
        payload = _jsonObject(response, operation=operation)
        return AccessToken(
            token=_requiredString(payload, "accessToken", operation=operation),
            expires_at=_parseRfc3339(_requiredString(payload, "expireTime", operation=operation), operation=operation),
        )

    async def async_generateIdToken(
        self,
        *,
        bearer: str,
        service_account_email: str,
        audience: str,
        include_email: bool = True,
    ) -> str:
        operation = "IAM generateIdToken"
        body = {"audience": audience, "delegates": [], "includeEmail": include_email}
        response = await _async_request(
            self._client,
            "POST",
            self._url(service_account_email, "generateIdToken"),
            operation=operation,
            headers=_bearerHeaders(bearer, self._quota_project_id),
            content=json.dumps(body).encode("utf-8"),
        )
        return _requiredString(_jsonObject(response, operation=operation), "token", operation=operation)

    async def async_signBlob(self, *, bearer: str, service_account_email: str, payload: bytes) -> bytes:
        operation = "IAM signBlob"
        body = {"payload": base64.b64encode(payload).decode("utf-8"), "delegates": []}
        response = await _async_request(
            self._client,
            "POST",
            self._url(service_account_email, "signBlob"),
            operation=operation,
            headers=_bearerHeaders(bearer, self._quota_project_id),
            content=json.dumps(body).encode("utf-8"),
        )
        signed = _requiredString(_jsonObject(response, operation=operation), "signedBlob", operation=operation)
        try:
            return base64.b64decode(signed, validate=True)
        except ValueError as exc:
            raise GoogleAuthError(f"{operation} response 'signedBlob' is not base64") from exc


def accessBoundaryForBucket(*, bucket_name: str, permissions: Sequence[str]) -> dict:
    """The Credential Access Boundary google-auth sends for one GCS bucket: the
    value of `CredentialAccessBoundary.to_json()["accessBoundary"]` for a
    single `AccessBoundaryRule` with no availability condition."""
    if not bucket_name:
        raise ValueError("bucket_name must be non-empty")
    if not permissions:
        raise ValueError("permissions must be non-empty")
    for permission in permissions:
        if not permission.startswith("inRole:"):
            raise ValueError(f"permission {permission!r} must be prefixed with 'inRole:'")
    return {
        "accessBoundaryRules": [
            {
                "availablePermissions": list(permissions),
                "availableResource": f"{_GCS_BUCKET_RESOURCE_PREFIX}{bucket_name}",
            },
        ],
    }


class StsClient:
    """Google's Security Token Service: exchange an access token for one
    downscoped by a Credential Access Boundary."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = STS_BASE_URL,
        clock: Callable[[], datetime] = _utcNow,
    ) -> None:
        self._owned = _OwnedClient(client)
        self._client = self._owned.client
        self._base_url = base_url.rstrip("/")
        self._clock = clock

    async def async_close(self) -> None:
        await self._owned.async_close()

    async def async_exchangeDownscoped(
        self,
        *,
        subject_token: str,
        access_boundary: dict,
        subject_token_expires_at: datetime | None = None,
    ) -> AccessToken:
        """Exchange `subject_token` for a downscoped token.

        `subject_token_expires_at` is the subject token's expiry. STS may leave
        `expires_in` out of the response for a downscoping exchange; google-auth
        (downscoped.py, "the STS endpoint may not return the expiration field
        for some flows") then takes the source credential's expiry, and so does
        this method. With neither, the exchange fails with `GoogleAuthError`.
        """
        if subject_token_expires_at is not None and subject_token_expires_at.tzinfo is None:
            raise ValueError("subject_token_expires_at must be timezone-aware")
        operation = "STS token exchange"
        now = self._clock()
        # Field order and the percent-encoded `options` JSON are google-auth's
        # (google.oauth2.sts.Client.exchange_token), byte for byte.
        response = await _async_request(
            self._client,
            "POST",
            f"{self._base_url}/v1/token",
            operation=operation,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            content=urllib.parse.urlencode({
                "grant_type": _STS_GRANT_TYPE,
                "requested_token_type": _STS_ACCESS_TOKEN_TYPE,
                "subject_token": subject_token,
                "subject_token_type": _STS_ACCESS_TOKEN_TYPE,
                "options": urllib.parse.quote(json.dumps({"accessBoundary": access_boundary})),
            }).encode("utf-8"),
        )
        payload = _jsonObject(response, operation=operation)
        token = _requiredString(payload, "access_token", operation=operation)
        # google-auth falls back on a falsy `expires_in` (absent, null or 0).
        expires_in = payload.get("expires_in")
        if expires_in:
            return AccessToken(token=token, expires_at=_expiresAt(expires_in, now=now, operation=operation))
        if subject_token_expires_at is None:
            raise GoogleAuthError(
                f"{operation} response has no 'expires_in' and no subject token expiry was given"
            )
        return AccessToken(token=token, expires_at=subject_token_expires_at.astimezone(timezone.utc))


class IdentityTokenClient:
    """An identity token for the ambient service account, from the metadata
    server.

    An authorized_user source has no service identity to mint for; it raises,
    as google-auth's fetch_id_token does for user credentials. Locally, run
    on Cloud Run or impersonate a service account through
    `IamCredentialsClient.async_generateIdToken`.
    """

    def __init__(self, *, source: AmbientCredentialSource) -> None:
        self._source = source

    async def async_getIdToken(self, audience: str) -> str:
        if not isinstance(self._source, MetadataServerCredentialSource):
            raise GoogleAuthError("identity tokens need a service identity; run on Cloud Run or impersonate")
        return await self._source.async_getIdentityToken(audience)
