from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import os
import random
import tempfile
import unittest
import urllib.parse
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone
from typing import Any

import google.auth.compute_engine._metadata
import google.auth.credentials
import google.auth.downscoped
import google.auth.impersonated_credentials
import google.auth.transport
import google.auth.transport.requests
import google.oauth2.credentials
import httpx
import requests
import requests.adapters

from lumecode.base.python.gcp.async_google_auth import (
    AccessToken,
    AuthorizedUserCredentialSource,
    GoogleAuthError,
    IamCredentialsClient,
    IdentityTokenClient,
    MetadataServerCredentialSource,
    StsClient,
    accessBoundaryForBucket,
    defaultAmbientCredentialSource,
)

logging.basicConfig(level=logging.INFO)

_TARGET = "customer@customer-project.iam.gserviceaccount.com"
_DELEGATE = "intermediary@lumesof-project.iam.gserviceaccount.com"
_SCOPES = ["https://www.googleapis.com/auth/devstorage.read_only", "https://www.googleapis.com/auth/cloud-platform"]
_SOURCE_TOKEN = "source-access-token"
_START = datetime(2026, 10, 2, 12, 0, 0, tzinfo=timezone.utc)


class _Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


class _FakeSourceCredentials(google.auth.credentials.Credentials):
    """A google-auth source credential holding a fixed, never-expiring token."""

    def __init__(self, token: str) -> None:
        super().__init__()
        self.token = token
        self.expiry = None

    def refresh(self, request: Any) -> None:
        pass


class _GoogleAuthResponse(google.auth.transport.Response):
    def __init__(self, status: int, body: bytes, headers: dict[str, str]) -> None:
        self._status = status
        self._body = body
        self._headers = headers

    @property
    def status(self) -> int:
        return self._status

    @property
    def headers(self) -> dict[str, str]:
        return self._headers

    @property
    def data(self) -> bytes:
        return self._body


class _RecordingGoogleAuthRequest(google.auth.transport.Request):
    """google-auth's transport seam: records each request google-auth makes and
    answers with a canned JSON body."""

    def __init__(self, responseBody: dict[str, Any]) -> None:
        self.responseBody = responseBody
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url, method="GET", body=None, headers=None, timeout=None, **kwargs):
        self.calls.append({"url": url, "method": method, "body": body, "headers": dict(headers or {})})
        return _GoogleAuthResponse(
            200,
            json.dumps(self.responseBody).encode("utf-8"),
            {"content-type": "application/json"},
        )


@contextlib.contextmanager
def _recordRequestsTransport(responseBody: dict[str, Any]) -> Iterator[list[requests.PreparedRequest]]:
    """requests' transport seam, for google-auth paths that build their own
    AuthorizedSession: every adapter send is recorded and answered locally."""
    recorded: list[requests.PreparedRequest] = []
    originalSend = requests.adapters.HTTPAdapter.send

    def send(adapter, request, **kwargs):
        recorded.append(request)
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(responseBody).encode("utf-8")
        response.headers["content-type"] = "application/json"
        response.url = request.url
        response.request = request
        return response

    requests.adapters.HTTPAdapter.send = send
    try:
        yield recorded
    finally:
        requests.adapters.HTTPAdapter.send = originalSend


class _RecordingTransport:
    """httpx's transport seam: records each request and answers from a handler."""

    def __init__(self, handler: Callable[[httpx.Request], httpx.Response]) -> None:
        self.handler = handler
        self.requests: list[httpx.Request] = []

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._handle), timeout=10.0)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.handler(request)


def _unsignedJwt(claims: dict[str, Any]) -> str:
    def segment(value: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode("utf-8")).rstrip(b"=").decode("ascii")

    return f"{segment({'alg': 'RS256', 'typ': 'JWT'})}.{segment(claims)}.c2lnbmF0dXJl"


def _jsonResponse(payload: dict[str, Any], status: int = 200) -> Callable[[httpx.Request], httpx.Response]:
    return lambda request: httpx.Response(status, json=payload)


def _splitUrl(url: str) -> tuple[str, dict[str, list[str]]]:
    parts = urllib.parse.urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}{parts.path}", urllib.parse.parse_qs(parts.query)


@contextlib.contextmanager
def _environ(**values: str | None) -> Iterator[None]:
    saved = {key: os.environ.get(key) for key in values}
    for key, value in values.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value
    try:
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _writeJson(directory: str, name: str, payload: dict[str, Any]) -> str:
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
    return path


_AUTHORIZED_USER = {
    "type": "authorized_user",
    "client_id": "client-id.apps.googleusercontent.com",
    "client_secret": "client-secret-value",
    "refresh_token": "refresh-token-value",
}


class GoogleAuthEqualityTest(unittest.IsolatedAsyncioTestCase):
    """Each request this module sends is the request google-auth sends for the
    same call, compared on google-auth's own transport seam."""

    async def test_generateAccessTokenRequestMatchesGoogleAuth(self) -> None:
        googleRequest = _RecordingGoogleAuthRequest({"accessToken": "minted", "expireTime": "2026-10-02T13:00:00Z"})
        credentials = google.auth.impersonated_credentials.Credentials(
            source_credentials=_FakeSourceCredentials(_SOURCE_TOKEN),
            target_principal=_TARGET,
            target_scopes=_SCOPES,
            delegates=[f"projects/-/serviceAccounts/{_DELEGATE}"],
            lifetime=900,
        )
        credentials.refresh(googleRequest)
        googleCalls = [call for call in googleRequest.calls if call["url"].endswith(":generateAccessToken")]
        self.assertEqual(len(googleCalls), 1)
        googleCall = googleCalls[0]

        transport = _RecordingTransport(_jsonResponse({"accessToken": "minted", "expireTime": "2026-10-02T13:00:00Z"}))
        async with transport.client() as client:
            token = await IamCredentialsClient(client=client).async_generateAccessToken(
                bearer=_SOURCE_TOKEN,
                service_account_email=_TARGET,
                scopes=_SCOPES,
                lifetime_seconds=900,
                delegates=[_DELEGATE],
            )
        (ours,) = transport.requests

        self.assertEqual(ours.method, googleCall["method"])
        self.assertEqual(str(ours.url), googleCall["url"])
        self.assertEqual(ours.headers["authorization"], googleCall["headers"]["authorization"])
        self.assertEqual(ours.headers["content-type"], googleCall["headers"]["Content-Type"])
        self.assertEqual(json.loads(ours.content), json.loads(googleCall["body"]))
        self.assertEqual(token, AccessToken(token="minted", expires_at=datetime(2026, 10, 2, 13, 0, 0, tzinfo=timezone.utc)))
        self.assertEqual(credentials.token, token.token)
        self.assertEqual(credentials.expiry.replace(tzinfo=timezone.utc), token.expires_at)

    async def test_signBlobRequestMatchesGoogleAuth(self) -> None:
        payload = b"string-to-sign\nwith bytes \x00\xff"
        signed = b"signature-bytes"
        responseBody = {"keyId": "key", "signedBlob": base64.b64encode(signed).decode("ascii")}
        credentials = google.auth.impersonated_credentials.Credentials(
            source_credentials=_FakeSourceCredentials(_SOURCE_TOKEN),
            target_principal=_TARGET,
            target_scopes=_SCOPES,
            delegates=[],
        )
        with _recordRequestsTransport(responseBody) as recorded:
            googleSigned = credentials.sign_bytes(payload)
        (googleCall,) = recorded

        transport = _RecordingTransport(_jsonResponse(responseBody))
        async with transport.client() as client:
            ourSigned = await IamCredentialsClient(client=client).async_signBlob(
                bearer=_SOURCE_TOKEN,
                service_account_email=_TARGET,
                payload=payload,
            )
        (ours,) = transport.requests

        self.assertEqual(ours.method, googleCall.method)
        self.assertEqual(str(ours.url), googleCall.url)
        self.assertEqual(ours.headers["authorization"], googleCall.headers["authorization"])
        self.assertEqual(ours.headers["content-type"], googleCall.headers["Content-Type"])
        self.assertEqual(json.loads(ours.content), json.loads(googleCall.body))
        self.assertEqual(ourSigned, googleSigned)
        self.assertEqual(ourSigned, signed)

    async def test_stsExchangeRequestMatchesGoogleAuthDownscoped(self) -> None:
        responseBody = {
            "access_token": "downscoped",
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "token_type": "Bearer",
            "expires_in": 3599,
        }
        permissions = ["inRole:roles/storage.objectViewer", "inRole:roles/storage.objectCreator"]
        googleRequest = _RecordingGoogleAuthRequest(responseBody)
        boundary = google.auth.downscoped.CredentialAccessBoundary(rules=[
            google.auth.downscoped.AccessBoundaryRule(
                available_resource="//storage.googleapis.com/projects/_/buckets/customer-bucket",
                available_permissions=permissions,
            ),
        ])
        credentials = google.auth.downscoped.Credentials(
            source_credentials=_FakeSourceCredentials(_SOURCE_TOKEN),
            credential_access_boundary=boundary,
        )
        credentials.refresh(googleRequest)
        (googleCall,) = googleRequest.calls

        ourBoundary = accessBoundaryForBucket(bucket_name="customer-bucket", permissions=permissions)
        self.assertEqual({"accessBoundary": ourBoundary}, boundary.to_json())

        clock = _Clock(_START)
        transport = _RecordingTransport(_jsonResponse(responseBody))
        async with transport.client() as client:
            token = await StsClient(client=client, clock=clock).async_exchangeDownscoped(
                subject_token=_SOURCE_TOKEN,
                access_boundary=ourBoundary,
            )
        (ours,) = transport.requests

        self.assertEqual(ours.method, googleCall["method"])
        self.assertEqual(str(ours.url), googleCall["url"])
        self.assertEqual(ours.headers["content-type"], googleCall["headers"]["Content-Type"])
        self.assertNotIn("authorization", ours.headers)
        # Byte-for-byte: field order and the double-encoded options JSON.
        self.assertEqual(ours.content, googleCall["body"])
        self.assertEqual(token, AccessToken(token="downscoped", expires_at=_START + timedelta(seconds=3599)))

    async def test_metadataServerTokenRequestMatchesGoogleAuth(self) -> None:
        responseBody = {"access_token": "ambient", "expires_in": 3599, "token_type": "Bearer"}
        googleRequest = _RecordingGoogleAuthRequest(responseBody)
        google.auth.compute_engine._metadata.get_service_account_token(googleRequest, scopes=_SCOPES)
        googleTokenCalls = [call for call in googleRequest.calls if "/token" in call["url"]]
        self.assertEqual(len(googleTokenCalls), 1)
        googleCall = googleTokenCalls[0]

        transport = _RecordingTransport(_jsonResponse(responseBody))
        async with transport.client() as client:
            await MetadataServerCredentialSource(client=client).async_getAccessToken(_SCOPES)
        (ours,) = transport.requests

        self.assertEqual(ours.method, googleCall["method"])
        self.assertEqual(_splitUrl(str(ours.url)), _splitUrl(googleCall["url"]))
        self.assertEqual(ours.headers["metadata-flavor"], googleCall["headers"]["metadata-flavor"])

    async def test_authorizedUserRefreshMatchesGoogleAuth(self) -> None:
        responseBody = {"access_token": "user-token", "expires_in": 3599, "token_type": "Bearer"}
        googleRequest = _RecordingGoogleAuthRequest(responseBody)
        google.oauth2.credentials.Credentials(
            token=None,
            refresh_token=_AUTHORIZED_USER["refresh_token"],
            client_id=_AUTHORIZED_USER["client_id"],
            client_secret=_AUTHORIZED_USER["client_secret"],
            token_uri="https://oauth2.googleapis.com/token",
        ).refresh(googleRequest)
        (googleCall,) = googleRequest.calls

        transport = _RecordingTransport(_jsonResponse(responseBody))
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            async with transport.client() as client:
                await AuthorizedUserCredentialSource(client=client, credentials_path=path).async_getAccessToken(_SCOPES)
        (ours,) = transport.requests

        self.assertEqual(ours.method, googleCall["method"])
        self.assertEqual(str(ours.url), googleCall["url"])
        self.assertEqual(ours.headers["content-type"], googleCall["headers"]["Content-Type"])
        self.assertEqual(
            urllib.parse.parse_qs(ours.content.decode("utf-8")),
            urllib.parse.parse_qs(googleCall["body"].decode("utf-8")),
        )


    async def test_generateIdTokenRequestMatchesGoogleAuth(self) -> None:
        audience = "https://callee.example"
        idToken = _unsignedJwt({"aud": audience, "exp": int((_START + timedelta(hours=1)).timestamp())})
        responseBody = {"token": idToken}
        target = google.auth.impersonated_credentials.Credentials(
            source_credentials=_FakeSourceCredentials(_SOURCE_TOKEN),
            target_principal=_TARGET,
            target_scopes=_SCOPES,
            delegates=[],
        )
        credentials = google.auth.impersonated_credentials.IDTokenCredentials(
            target_credentials=target,
            target_audience=audience,
            include_email=True,
        )
        with _recordRequestsTransport(responseBody) as recorded:
            credentials.refresh(google.auth.transport.requests.Request())
        (googleCall,) = recorded

        transport = _RecordingTransport(_jsonResponse(responseBody))
        async with transport.client() as client:
            ourToken = await IamCredentialsClient(client=client).async_generateIdToken(
                bearer=_SOURCE_TOKEN,
                service_account_email=_TARGET,
                audience=audience,
                include_email=True,
            )
        (ours,) = transport.requests

        self.assertEqual(ours.method, googleCall.method)
        self.assertEqual(str(ours.url), googleCall.url)
        self.assertEqual(ours.headers["authorization"], googleCall.headers["authorization"])
        self.assertEqual(ours.headers["content-type"], googleCall.headers["Content-Type"])
        self.assertEqual(json.loads(ours.content), json.loads(googleCall.body))
        self.assertEqual(json.loads(ours.content)["includeEmail"], True)
        self.assertEqual(ourToken, credentials.token)
        self.assertEqual(ourToken, idToken)

    async def test_quotaProjectHeaderMatchesGoogleAuthImpersonation(self) -> None:
        googleRequest = _RecordingGoogleAuthRequest({"accessToken": "minted", "expireTime": "2026-10-02T13:00:00Z"})
        google.auth.impersonated_credentials.Credentials(
            source_credentials=google.oauth2.credentials.Credentials(token=_SOURCE_TOKEN, quota_project_id="quota-project"),
            target_principal=_TARGET,
            target_scopes=_SCOPES,
            lifetime=900,
        ).refresh(googleRequest)
        (googleCall,) = [call for call in googleRequest.calls if call["url"].endswith(":generateAccessToken")]

        transport = _RecordingTransport(_jsonResponse({"accessToken": "minted", "expireTime": "2026-10-02T13:00:00Z"}))
        async with transport.client() as client:
            await IamCredentialsClient(client=client, quota_project_id="quota-project").async_generateAccessToken(
                bearer=_SOURCE_TOKEN,
                service_account_email=_TARGET,
                scopes=_SCOPES,
                lifetime_seconds=900,
            )
        (ours,) = transport.requests
        self.assertEqual(googleCall["headers"]["x-goog-user-project"], "quota-project")
        self.assertEqual(ours.headers["x-goog-user-project"], googleCall["headers"]["x-goog-user-project"])


class QuotaProjectTest(unittest.IsolatedAsyncioTestCase):

    async def test_authorizedUserSourceExposesTheAdcQuotaProject(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            withQuota = _writeJson(directory, "quota.json", {**_AUTHORIZED_USER, "quota_project_id": "quota-project"})
            withoutQuota = _writeJson(directory, "plain.json", _AUTHORIZED_USER)
            async with httpx.AsyncClient() as client:
                with _environ(GOOGLE_APPLICATION_CREDENTIALS=withQuota):
                    self.assertEqual(defaultAmbientCredentialSource(client=client).quota_project_id, "quota-project")
                self.assertIsNone(
                    AuthorizedUserCredentialSource(client=client, credentials_path=withoutQuota).quota_project_id
                )
                self.assertIsNone(MetadataServerCredentialSource(client=client).quota_project_id)

    async def test_quotaProjectEnvironmentVariableOverridesTheAdcFile(self) -> None:
        # google-auth: google.auth.default -> _apply_quota_project_id ->
        # with_quota_project_from_environment(), which wins over the file.
        with tempfile.TemporaryDirectory() as directory:
            withQuota = _writeJson(directory, "quota.json", {**_AUTHORIZED_USER, "quota_project_id": "file-project"})
            withoutQuota = _writeJson(directory, "plain.json", _AUTHORIZED_USER)
            async with httpx.AsyncClient() as client:
                with _environ(GOOGLE_APPLICATION_CREDENTIALS=withQuota, GOOGLE_CLOUD_QUOTA_PROJECT="env-project"):
                    googleCredentials, _ = google.auth.default()
                    ours = defaultAmbientCredentialSource(client=client)
                self.assertEqual(googleCredentials.quota_project_id, "env-project")
                self.assertEqual(ours.quota_project_id, googleCredentials.quota_project_id)
                with _environ(GOOGLE_APPLICATION_CREDENTIALS=withoutQuota, GOOGLE_CLOUD_QUOTA_PROJECT="env-project"):
                    self.assertEqual(defaultAmbientCredentialSource(client=client).quota_project_id, "env-project")
                with _environ(GOOGLE_APPLICATION_CREDENTIALS=withQuota, GOOGLE_CLOUD_QUOTA_PROJECT=""):
                    # An empty variable is unset, as google-auth's `if quota_from_env:`.
                    self.assertEqual(defaultAmbientCredentialSource(client=client).quota_project_id, "file-project")

    async def test_iamClientSendsQuotaProjectOnEveryCallWhenSet(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith(":generateAccessToken"):
                return httpx.Response(200, json={"accessToken": "minted", "expireTime": "2026-10-02T13:00:00Z"})
            if request.url.path.endswith(":generateIdToken"):
                return httpx.Response(200, json={"token": "id-token"})
            return httpx.Response(200, json={"signedBlob": base64.b64encode(b"sig").decode("ascii")})

        transport = _RecordingTransport(handler)
        async with transport.client() as client:
            for quota in ("quota-project", None):
                iam = IamCredentialsClient(client=client, quota_project_id=quota)
                await iam.async_generateAccessToken(
                    bearer=_SOURCE_TOKEN, service_account_email=_TARGET, scopes=_SCOPES, lifetime_seconds=900
                )
                await iam.async_generateIdToken(bearer=_SOURCE_TOKEN, service_account_email=_TARGET, audience="aud")
                await iam.async_signBlob(bearer=_SOURCE_TOKEN, service_account_email=_TARGET, payload=b"x")
        self.assertEqual(len(transport.requests), 6)
        self.assertEqual([r.headers.get("x-goog-user-project") for r in transport.requests[:3]], ["quota-project"] * 3)
        self.assertEqual([r.headers.get("x-goog-user-project") for r in transport.requests[3:]], [None] * 3)


class StsExpiryTest(unittest.IsolatedAsyncioTestCase):

    _BOUNDARY = accessBoundaryForBucket(bucket_name="customer-bucket", permissions=["inRole:roles/storage.objectViewer"])
    _NO_EXPIRY = {
        "access_token": "downscoped",
        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "token_type": "Bearer",
    }

    async def test_missingExpiresInTakesTheSubjectTokenExpiry(self) -> None:
        subjectExpiry = _START + timedelta(minutes=37)
        transport = _RecordingTransport(_jsonResponse(self._NO_EXPIRY))
        async with transport.client() as client:
            token = await StsClient(client=client, clock=_Clock(_START)).async_exchangeDownscoped(
                subject_token=_SOURCE_TOKEN,
                access_boundary=self._BOUNDARY,
                subject_token_expires_at=subjectExpiry,
            )
        self.assertEqual(token, AccessToken(token="downscoped", expires_at=subjectExpiry))

    async def test_missingExpiresInMatchesGoogleAuthFallback(self) -> None:
        subjectExpiry = _START + timedelta(minutes=37)
        source = _FakeSourceCredentials(_SOURCE_TOKEN)
        source.expiry = subjectExpiry.replace(tzinfo=None)  # google-auth keeps naive UTC
        credentials = google.auth.downscoped.Credentials(
            source_credentials=source,
            credential_access_boundary=google.auth.downscoped.CredentialAccessBoundary(rules=[
                google.auth.downscoped.AccessBoundaryRule(
                    available_resource="//storage.googleapis.com/projects/_/buckets/customer-bucket",
                    available_permissions=["inRole:roles/storage.objectViewer"],
                ),
            ]),
        )
        credentials.refresh(_RecordingGoogleAuthRequest(self._NO_EXPIRY))

        transport = _RecordingTransport(_jsonResponse(self._NO_EXPIRY))
        async with transport.client() as client:
            token = await StsClient(client=client).async_exchangeDownscoped(
                subject_token=_SOURCE_TOKEN,
                access_boundary=self._BOUNDARY,
                subject_token_expires_at=subjectExpiry,
            )
        self.assertEqual(credentials.token, token.token)
        self.assertEqual(credentials.expiry.replace(tzinfo=timezone.utc), token.expires_at)

    async def test_missingExpiresInWithoutSubjectExpiryIsAnError(self) -> None:
        transport = _RecordingTransport(_jsonResponse(self._NO_EXPIRY))
        async with transport.client() as client:
            with self.assertRaises(GoogleAuthError) as raised:
                await StsClient(client=client).async_exchangeDownscoped(
                    subject_token=_SOURCE_TOKEN,
                    access_boundary=self._BOUNDARY,
                )
        self.assertIn("expires_in", raised.exception.message)
        self.assertFalse(raised.exception.retryable)

    async def test_presentExpiresInWinsOverTheSubjectExpiry(self) -> None:
        transport = _RecordingTransport(_jsonResponse({**self._NO_EXPIRY, "expires_in": 600}))
        async with transport.client() as client:
            token = await StsClient(client=client, clock=_Clock(_START)).async_exchangeDownscoped(
                subject_token=_SOURCE_TOKEN,
                access_boundary=self._BOUNDARY,
                subject_token_expires_at=_START + timedelta(minutes=37),
            )
        self.assertEqual(token.expires_at, _START + timedelta(seconds=600))


class CacheConcurrencyTest(unittest.IsolatedAsyncioTestCase):

    async def _async_settle(self) -> None:
        # Enough loop turns for every started caller to reach its first await.
        for _ in range(50):
            await asyncio.sleep(0)

    async def test_concurrentCallersForOneKeyMintOnce(self) -> None:
        release = asyncio.Event()
        counter = iter(range(1, 100))

        async def handler(request: httpx.Request) -> httpx.Response:
            await release.wait()
            return httpx.Response(200, json={"access_token": f"ambient-{next(counter)}", "expires_in": 3600})

        transport = _RecordingTransport(handler)
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START))
            callers = [asyncio.create_task(source.async_getAccessToken(_SCOPES)) for _ in range(5)]
            await self._async_settle()
            release.set()
            tokens = await asyncio.gather(*callers)
        self.assertEqual(len(transport.requests), 1)
        self.assertEqual({token.token for token in tokens}, {"ambient-1"})

    async def test_concurrentCallersShareOneFailureAndItIsNotCached(self) -> None:
        release = asyncio.Event()
        # Non-retryable, so the shared fetch is one request, not the metadata
        # server's retry sequence.
        status = [403]

        async def handler(request: httpx.Request) -> httpx.Response:
            await release.wait()
            if status[0] != 200:
                return httpx.Response(status[0], json={"error": {"code": status[0]}})
            return httpx.Response(200, json={"access_token": "recovered", "expires_in": 3600})

        transport = _RecordingTransport(handler)
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START))
            callers = [asyncio.create_task(source.async_getAccessToken(_SCOPES)) for _ in range(5)]
            await self._async_settle()
            release.set()
            outcomes = await asyncio.gather(*callers, return_exceptions=True)
            self.assertEqual(len(transport.requests), 1)
            for outcome in outcomes:
                self.assertIsInstance(outcome, GoogleAuthError)
                self.assertEqual(outcome.status_code, 403)

            status[0] = 200
            recovered = await source.async_getAccessToken(_SCOPES)
        self.assertEqual(recovered.token, "recovered")
        self.assertEqual(len(transport.requests), 2)

    async def test_distinctScopeSetsDoNotQueue(self) -> None:
        releaseFirst = asyncio.Event()
        firstScope = ",".join(_SCOPES)

        async def handler(request: httpx.Request) -> httpx.Response:
            scopes = request.url.params["scopes"]
            if scopes == firstScope:
                await releaseFirst.wait()
            return httpx.Response(200, json={"access_token": f"for-{scopes}", "expires_in": 3600})

        transport = _RecordingTransport(handler)
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START))
            first = asyncio.create_task(source.async_getAccessToken(_SCOPES))
            await self._async_settle()
            second = await asyncio.wait_for(source.async_getAccessToken(_SCOPES[:1]), timeout=5)
            self.assertEqual(second.token, f"for-{_SCOPES[0]}")
            self.assertFalse(first.done())
            releaseFirst.set()
            self.assertEqual((await first).token, f"for-{firstScope}")
        self.assertEqual(len(transport.requests), 2)

    async def test_concurrentAuthorizedUserCallersRefreshOnce(self) -> None:
        release = asyncio.Event()

        async def handler(request: httpx.Request) -> httpx.Response:
            await release.wait()
            return httpx.Response(200, json={"access_token": "user-token", "expires_in": 3599})

        transport = _RecordingTransport(handler)
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            async with transport.client() as client:
                source = AuthorizedUserCredentialSource(client=client, credentials_path=path, clock=_Clock(_START))
                callers = [asyncio.create_task(source.async_getAccessToken(_SCOPES)) for _ in range(5)]
                await self._async_settle()
                release.set()
                tokens = await asyncio.gather(*callers)
        self.assertEqual(len(transport.requests), 1)
        self.assertEqual({token.token for token in tokens}, {"user-token"})


class AmbientSourceTest(unittest.IsolatedAsyncioTestCase):

    async def test_metadataServerTokenIsCachedUntilExpiryMinusMargin(self) -> None:
        counter = iter(range(1, 100))
        transport = _RecordingTransport(
            lambda request: httpx.Response(200, json={"access_token": f"ambient-{next(counter)}", "expires_in": 3600})
        )
        clock = _Clock(_START)
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=clock)
            first = await source.async_getAccessToken(_SCOPES)
            self.assertEqual(first, AccessToken(token="ambient-1", expires_at=_START + timedelta(seconds=3600)))

            clock.now = _START + timedelta(seconds=3600 - 61)
            self.assertEqual(await source.async_getAccessToken(_SCOPES), first)
            self.assertEqual(len(transport.requests), 1)

            otherScopes = await source.async_getAccessToken(_SCOPES[:1])
            self.assertEqual(otherScopes.token, "ambient-2")
            self.assertEqual(len(transport.requests), 2)

            clock.now = _START + timedelta(seconds=3600 - 60)
            refreshed = await source.async_getAccessToken(_SCOPES)
            self.assertEqual(refreshed.token, "ambient-3")
            self.assertEqual(len(transport.requests), 3)

        url, query = _splitUrl(str(transport.requests[0].url))
        self.assertEqual(url, "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token")
        self.assertEqual(query, {"scopes": [",".join(_SCOPES)]})
        self.assertEqual(transport.requests[0].headers["metadata-flavor"], "Google")

    async def test_authorizedUserAdcRefreshesWithGoogleOauth2(self) -> None:
        transport = _RecordingTransport(_jsonResponse({"access_token": "user-token", "expires_in": 3599}))
        clock = _Clock(_START)
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            with _environ(GOOGLE_APPLICATION_CREDENTIALS=path):
                async with transport.client() as client:
                    source = AuthorizedUserCredentialSource(client=client, clock=clock)
                    token = await source.async_getAccessToken(_SCOPES)
                    again = await source.async_getAccessToken(_SCOPES[:1])

        self.assertEqual(token, AccessToken(token="user-token", expires_at=_START + timedelta(seconds=3599)))
        self.assertEqual(again, token)
        (request,) = transport.requests
        self.assertEqual(str(request.url), "https://oauth2.googleapis.com/token")
        self.assertEqual(
            urllib.parse.parse_qs(request.content.decode("utf-8")),
            {
                "grant_type": ["refresh_token"],
                "client_id": [_AUTHORIZED_USER["client_id"]],
                "client_secret": [_AUTHORIZED_USER["client_secret"]],
                "refresh_token": [_AUTHORIZED_USER["refresh_token"]],
            },
        )

    async def test_serviceAccountKeyFileIsRefused(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "key.json", {
                "type": "service_account",
                "client_email": _TARGET,
                "private_key": "-----BEGIN PRIVATE KEY-----\nnot-a-key\n-----END PRIVATE KEY-----\n",
            })
            with self.assertRaises(GoogleAuthError) as raised:
                AuthorizedUserCredentialSource(credentials_path=path)
            self.assertIn("service-account key files are not supported", raised.exception.message)
            self.assertNotIn("not-a-key", raised.exception.message)

            async with httpx.AsyncClient() as client:
                with _environ(GOOGLE_APPLICATION_CREDENTIALS=path):
                    with self.assertRaises(GoogleAuthError):
                        defaultAmbientCredentialSource(client=client)

    async def test_defaultSourcePrefersAdcFile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            explicit = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            gcloudConfig = os.path.join(directory, "gcloud")
            os.makedirs(gcloudConfig)
            async with httpx.AsyncClient() as client:
                with _environ(GOOGLE_APPLICATION_CREDENTIALS=explicit, CLOUDSDK_CONFIG=gcloudConfig):
                    self.assertIsInstance(defaultAmbientCredentialSource(client=client), AuthorizedUserCredentialSource)

                with _environ(GOOGLE_APPLICATION_CREDENTIALS=None, CLOUDSDK_CONFIG=gcloudConfig):
                    self.assertIsInstance(defaultAmbientCredentialSource(client=client), MetadataServerCredentialSource)
                    _writeJson(gcloudConfig, "application_default_credentials.json", _AUTHORIZED_USER)
                    self.assertIsInstance(defaultAmbientCredentialSource(client=client), AuthorizedUserCredentialSource)

                with _environ(GOOGLE_APPLICATION_CREDENTIALS=os.path.join(directory, "missing.json")):
                    with self.assertRaises(GoogleAuthError):
                        defaultAmbientCredentialSource(client=client)


    async def test_metadataHostHonoursGceMetadataHost(self) -> None:
        transport = _RecordingTransport(_jsonResponse({"access_token": "ambient", "expires_in": 3600}))
        async with transport.client() as client:
            with _environ(GCE_METADATA_HOST="127.0.0.1:8085", GCE_METADATA_ROOT="ignored.example"):
                source = MetadataServerCredentialSource(client=client)
            await source.async_getAccessToken(_SCOPES)
            with _environ(GCE_METADATA_HOST=None, GCE_METADATA_ROOT="legacy-root.example"):
                legacy = MetadataServerCredentialSource(client=client)
            await legacy.async_getAccessToken(_SCOPES)
            with _environ(GCE_METADATA_HOST=None, GCE_METADATA_ROOT=None):
                default = MetadataServerCredentialSource(client=client)
            await default.async_getAccessToken(_SCOPES)
        self.assertEqual(
            [_splitUrl(str(request.url))[0] for request in transport.requests],
            [
                "http://127.0.0.1:8085/computeMetadata/v1/instance/service-accounts/default/token",
                "http://legacy-root.example/computeMetadata/v1/instance/service-accounts/default/token",
                "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
            ],
        )

    async def test_stringScopesAreATypeError(self) -> None:
        transport = _RecordingTransport(_jsonResponse({"access_token": "ambient", "expires_in": 3600}))
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            async with transport.client() as client:
                calls = [
                    MetadataServerCredentialSource(client=client).async_getAccessToken(_SCOPES[0]),
                    AuthorizedUserCredentialSource(client=client, credentials_path=path).async_getAccessToken(_SCOPES[0]),
                    IamCredentialsClient(client=client).async_generateAccessToken(
                        bearer=_SOURCE_TOKEN, service_account_email=_TARGET, scopes=_SCOPES[0], lifetime_seconds=900
                    ),
                ]
                for call in calls:
                    with self.assertRaises(TypeError) as raised:
                        await call
                    self.assertEqual(str(raised.exception), "scopes must be a sequence of strings")
        self.assertEqual(transport.requests, [])


class CloseTest(unittest.IsolatedAsyncioTestCase):

    async def test_asyncCloseClosesOnlyAClientItCreated(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            factories = [
                lambda client: MetadataServerCredentialSource(client=client),
                lambda client: AuthorizedUserCredentialSource(client=client, credentials_path=path),
                lambda client: IamCredentialsClient(client=client),
                lambda client: StsClient(client=client),
            ]
            for factory in factories:
                async with httpx.AsyncClient() as injected:
                    owner = factory(injected)
                    await owner.async_close()
                    self.assertFalse(injected.is_closed, type(owner).__name__)

                owned = factory(None)
                created = owned._client
                self.assertFalse(created.is_closed)
                await owned.async_close()
                self.assertTrue(created.is_closed, type(owned).__name__)


class IdentityTokenTest(unittest.IsolatedAsyncioTestCase):

    async def test_identityTokenComesFromTheMetadataServer(self) -> None:
        transport = _RecordingTransport(lambda request: httpx.Response(200, text="header.payload.signature"))
        async with transport.client() as client:
            token = await IdentityTokenClient(
                source=MetadataServerCredentialSource(client=client),
            ).async_getIdToken("https://callee.example")
        self.assertEqual(token, "header.payload.signature")
        (request,) = transport.requests
        url, query = _splitUrl(str(request.url))
        self.assertEqual(url, "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity")
        self.assertEqual(query, {"audience": ["https://callee.example"], "format": ["full"]})
        self.assertEqual(request.headers["metadata-flavor"], "Google")

    async def test_authorizedUserHasNoIdentityToken(self) -> None:
        transport = _RecordingTransport(_jsonResponse({}))
        with tempfile.TemporaryDirectory() as directory:
            path = _writeJson(directory, "adc.json", _AUTHORIZED_USER)
            async with transport.client() as client:
                source = AuthorizedUserCredentialSource(client=client, credentials_path=path)
                with self.assertRaises(GoogleAuthError) as raised:
                    await IdentityTokenClient(source=source).async_getIdToken("https://callee.example")
        self.assertIn("identity tokens need a service identity", raised.exception.message)
        self.assertEqual(transport.requests, [])


class _RecordingUniform:
    """Injected jitter: records each (low, high) range and draws from it with
    the real random.uniform."""

    def __init__(self) -> None:
        self.ranges: list[tuple[float, float]] = []

    def __call__(self, low: float, high: float) -> float:
        self.ranges.append((low, high))
        return random.uniform(low, high)


def _assertGoogleAuthBackoff(test: unittest.TestCase, sleep: "_RecordingSleep", uniform: _RecordingUniform, count: int) -> None:
    """The waits are google-auth's ExponentialBackoff: 1, 2, 4, 8 s, each
    drawn within +/-10% (randomization factor 0.1)."""
    nominal = [1.0, 2.0, 4.0, 8.0][:count]
    test.assertEqual(len(sleep.delays), count)
    test.assertEqual(uniform.ranges, [_jitterRange(wait) for wait in nominal])
    for wait, delay in zip(nominal, sleep.delays):
        test.assertGreaterEqual(delay, wait * 0.9)
        test.assertLessEqual(delay, wait * 1.1)


def _jitterRange(wait: float) -> tuple[float, float]:
    variance = wait * 0.1
    return (wait - variance, wait + variance)


def _metadataTimeouts(requests: list[httpx.Request]) -> list[dict[str, float]]:
    return [request.extensions["timeout"] for request in requests]


class _RecordingSleep:
    """Injected sleep: records each delay and returns at once."""

    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


def _failingThen(failures: list[Callable[[httpx.Request], httpx.Response]], success: Callable[[httpx.Request], httpx.Response]) -> Callable[[httpx.Request], httpx.Response]:
    remaining = list(failures)

    def handler(request: httpx.Request) -> httpx.Response:
        if remaining:
            return remaining.pop(0)(request)
        return success(request)

    return handler


def _raiseConnectError(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("refused", request=request)


class MetadataRetryTest(unittest.IsolatedAsyncioTestCase):

    async def test_twoFailuresThenSuccessYieldOneToken(self) -> None:
        sleep = _RecordingSleep()
        transport = _RecordingTransport(
            _failingThen(
                [_jsonResponse({"error": {"code": 503}}, status=503), _raiseConnectError],
                _jsonResponse({"access_token": "ambient-token", "expires_in": 3600}),
            )
        )
        uniform = _RecordingUniform()
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START), sleep=sleep, uniform=uniform)
            token = await source.async_getAccessToken(_SCOPES)
        self.assertEqual(token.token, "ambient-token")
        self.assertEqual(len(transport.requests), 3)
        _assertGoogleAuthBackoff(self, sleep, uniform, 2)
        # google-auth's _METADATA_DEFAULT_TIMEOUT, not the client's 10 s.
        expected = {"connect": 3.0, "read": 3.0, "write": 3.0, "pool": 3.0}
        self.assertEqual(_metadataTimeouts(transport.requests), [expected] * 3)

    async def test_fiveFailuresRaiseTheLastRetryableError(self) -> None:
        sleep = _RecordingSleep()
        transport = _RecordingTransport(_jsonResponse({"error": {"code": 429}}, status=429))
        uniform = _RecordingUniform()
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START), sleep=sleep, uniform=uniform)
            with self.assertLogs("lumecode.base.python.gcp.async_google_auth", level="INFO") as logs:
                with self.assertRaises(GoogleAuthError) as raised:
                    await source.async_getAccessToken(_SCOPES)
        self.assertTrue(raised.exception.retryable)
        self.assertEqual(raised.exception.status_code, 429)
        self.assertEqual(raised.exception.message, "metadata server access token returned HTTP 429")
        self.assertEqual(len(transport.requests), 5)
        _assertGoogleAuthBackoff(self, sleep, uniform, 4)
        self.assertIn("failed after 5 attempts", "\n".join(logs.output))

    async def test_notFoundFailsAtOnce(self) -> None:
        sleep = _RecordingSleep()
        transport = _RecordingTransport(_jsonResponse({"error": {"code": 404}}, status=404))
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START), sleep=sleep)
            with self.assertRaises(GoogleAuthError) as raised:
                await source.async_getAccessToken(_SCOPES)
        self.assertFalse(raised.exception.retryable)
        self.assertEqual(raised.exception.status_code, 404)
        self.assertEqual(len(transport.requests), 1)
        self.assertEqual(sleep.delays, [])

    async def test_retriedStatusesAreGoogleAuths(self) -> None:
        # transport.DEFAULT_RETRYABLE_STATUS_CODES: 408 is retried, 502 is not.
        self.assertEqual(
            sorted(google.auth.transport.DEFAULT_RETRYABLE_STATUS_CODES), [408, 429, 500, 503, 504]
        )
        for status in (408, 429, 500, 503, 504):
            sleep = _RecordingSleep()
            transport = _RecordingTransport(
                _failingThen(
                    [_jsonResponse({"error": {"code": status}}, status=status)],
                    _jsonResponse({"access_token": "ambient-token", "expires_in": 3600}),
                )
            )
            async with transport.client() as client:
                source = MetadataServerCredentialSource(client=client, clock=_Clock(_START), sleep=sleep)
                token = await source.async_getAccessToken(_SCOPES)
            self.assertEqual(token.token, "ambient-token", status)
            self.assertEqual(len(transport.requests), 2, status)
        sleep = _RecordingSleep()
        transport = _RecordingTransport(_jsonResponse({"error": {"code": 502}}, status=502))
        async with transport.client() as client:
            source = MetadataServerCredentialSource(client=client, clock=_Clock(_START), sleep=sleep)
            with self.assertRaises(GoogleAuthError) as raised:
                await source.async_getAccessToken(_SCOPES)
        self.assertEqual(raised.exception.status_code, 502)
        self.assertFalse(raised.exception.retryable)
        self.assertEqual(len(transport.requests), 1)
        self.assertEqual(sleep.delays, [])

    async def test_identityTokenIsRetried(self) -> None:
        sleep = _RecordingSleep()
        transport = _RecordingTransport(
            _failingThen(
                [lambda request: httpx.Response(500, text="busy")],
                lambda request: httpx.Response(200, text="header.payload.signature"),
            )
        )
        uniform = _RecordingUniform()
        async with transport.client() as client:
            token = await IdentityTokenClient(
                source=MetadataServerCredentialSource(client=client, sleep=sleep, uniform=uniform),
            ).async_getIdToken("https://callee.example")
        self.assertEqual(token, "header.payload.signature")
        self.assertEqual(len(transport.requests), 2)
        _assertGoogleAuthBackoff(self, sleep, uniform, 1)
        self.assertEqual(transport.requests[0].extensions["timeout"]["read"], 3.0)


class ErrorMappingTest(unittest.IsolatedAsyncioTestCase):

    async def _async_generate(self, handler: Callable[[httpx.Request], httpx.Response]) -> AccessToken:
        transport = _RecordingTransport(handler)
        async with transport.client() as client:
            return await IamCredentialsClient(client=client).async_generateAccessToken(
                bearer=_SOURCE_TOKEN,
                service_account_email=_TARGET,
                scopes=_SCOPES,
                lifetime_seconds=900,
            )

    async def test_timeoutIsRetryable(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out", request=request)

        with self.assertRaises(GoogleAuthError) as raised:
            await self._async_generate(handler)
        self.assertTrue(raised.exception.retryable)
        self.assertIsNone(raised.exception.status_code)

    async def test_transportErrorIsRetryable(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused", request=request)

        with self.assertRaises(GoogleAuthError) as raised:
            await self._async_generate(handler)
        self.assertTrue(raised.exception.retryable)
        self.assertIsNone(raised.exception.status_code)

    async def test_forbiddenIsNotRetryableAndKeepsTheBodyOutOfTheMessage(self) -> None:
        body = {
            "error": {"code": 403, "message": "Permission iam.serviceAccounts.getAccessToken denied", "status": "PERMISSION_DENIED"},
            "accessToken": "leaked-token-value",
        }
        with self.assertLogs("lumecode.base.python.gcp.async_google_auth", level="WARNING") as logs:
            with self.assertRaises(GoogleAuthError) as raised:
                await self._async_generate(_jsonResponse(body, status=403))
        self.assertFalse(raised.exception.retryable)
        self.assertEqual(raised.exception.status_code, 403)
        self.assertNotIn("Permission", str(raised.exception))
        self.assertNotIn("leaked-token-value", str(raised.exception))
        logged = "\n".join(logs.output)
        self.assertIn("PERMISSION_DENIED", logged)
        self.assertNotIn("leaked-token-value", logged)
        self.assertIn("<redacted>", logged)

    async def test_unavailableIsRetryable(self) -> None:
        with self.assertRaises(GoogleAuthError) as raised:
            await self._async_generate(_jsonResponse({"error": {"code": 503}}, status=503))
        self.assertTrue(raised.exception.retryable)
        self.assertEqual(raised.exception.status_code, 503)

    async def test_everyHttpxFailureIsAGoogleAuthError(self) -> None:
        # (exception raised by the transport, expected retryable)
        cases = [
            (lambda request: httpx.ReadTimeout("timed out", request=request), True),
            (lambda request: httpx.ConnectError("refused", request=request), True),
            (lambda request: httpx.RemoteProtocolError("reset", request=request), True),
            (lambda request: httpx.DecodingError("bad gzip", request=request), False),
            (lambda request: httpx.TooManyRedirects("loop", request=request), False),
            (lambda request: httpx.UnsupportedProtocol("ftp", request=request), False),
            (lambda request: httpx.InvalidURL("bad url"), False),
        ]
        for makeError, retryable in cases:
            def handler(request: httpx.Request, makeError=makeError) -> httpx.Response:
                raise makeError(request)

            with self.subTest(error=type(makeError(httpx.Request("GET", "http://x"))).__name__):
                with self.assertRaises(GoogleAuthError) as raised:
                    await self._async_generate(handler)
                self.assertEqual(raised.exception.retryable, retryable)
                self.assertIsNone(raised.exception.status_code)

    async def test_corruptGzipBodyIsAGoogleAuthError(self) -> None:
        handler = lambda request: httpx.Response(200, headers={"content-encoding": "gzip"}, content=b"not gzip")
        with self.assertRaises(GoogleAuthError) as raised:
            await self._async_generate(handler)
        self.assertIsInstance(raised.exception.__cause__, httpx.DecodingError)
        self.assertFalse(raised.exception.retryable)

    async def test_misconfiguredSchemeIsNotRetryable(self) -> None:
        async with httpx.AsyncClient() as client:
            with self.assertRaises(GoogleAuthError) as raised:
                await IamCredentialsClient(client=client, base_url="ftp://iamcredentials.example").async_generateAccessToken(
                    bearer=_SOURCE_TOKEN, service_account_email=_TARGET, scopes=_SCOPES, lifetime_seconds=900
                )
        self.assertIsInstance(raised.exception.__cause__, httpx.UnsupportedProtocol)
        self.assertFalse(raised.exception.retryable)

    async def test_emptyScopesIsAValueError(self) -> None:
        transport = _RecordingTransport(_jsonResponse({}))
        async with transport.client() as client:
            with self.assertRaises(ValueError):
                await IamCredentialsClient(client=client).async_generateAccessToken(
                    bearer=_SOURCE_TOKEN,
                    service_account_email=_TARGET,
                    scopes=[],
                    lifetime_seconds=900,
                )
        self.assertEqual(transport.requests, [])


if __name__ == "__main__":
    unittest.main()
