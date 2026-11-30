"""`googleCredentials` against a real Security Controller and real google-auth.

The path under test is the whole of SCP design §6.6's client side: the SDK's
`Credentials` mints this workload's ordinary-audience access token from a real
Security Controller (`SecurityControllerHarness`: the real exchange over the
security schema's own in-memory PostgreSQL, behind a UNIX socket); the wrapper
POSTs `workload.oidc-token` with it to `creds.api`; google-auth's own
identity-pool credential exchanges the assertion at STS and impersonates the
connection's customer account at IAM Credentials.

The fakes are the external services and nothing else: `creds.api` (scp-api's
route and answer shape, which verifies the bearer with the real service token
verifier against the harness's SIM key), Google STS and Google IAM
Credentials, all three on one loopback HTTP server; plus `FakeSimApi` and
`FakeKubernetesApi` inside the harness. The server listens on TCP because
google-auth's `requests` transport, which the wrapper and its callers use, has
no UNIX-socket support. The clock and the jitter are injected, so the
fifteen-minute retry window costs no wall time. There is no `unittest.mock`.

One class, `ScriptedSecurityControllerTest`, replaces the Security Controller
with a scripted `MintAccessToken` route on a real grpclib server (the pattern
of `credentials_test`): the real controller cannot be made to answer
`DEADLINE_EXCEEDED`, to answer `UNAVAILABLE` on demand, to never answer, or to
omit `ordinary_audience`, and those are the answers under test there. Its SDK
`sleep` is injected and records, so a wait the SDK would make is seen without
being spent.

google-auth's refresh is synchronous and the wrapper runs the SDK's async
`Credentials` under `asyncio.run`, so every call into the wrapper here goes
through `asyncio.to_thread`, exactly as the docstring tells an async caller to.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import functools
import http.server
import json
import logging
import os
import socket
import tempfile
import threading
import time
import unittest
import urllib.parse
import uuid

import google.auth.credentials
import google.auth.exceptions
import google.auth.transport.requests
from grpclib import GRPCError
from grpclib.const import Cardinality, Handler, Status
from grpclib.server import Server

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.service_identity_tokens.contract import (
    AudiencePolicy,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.fake_authority_bootstrap import FAKE_TOKEN_ENV
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    MutableClock,
    SecurityControllerHarness,
)
from lumecode.actgraph.runtime.v1.identity.connection_credentials import (
    ACQUIRE_PATH,
    MAX_BACKOFF_SECONDS,
    MINT_TIMEOUT_SECONDS,
    REFRESH_EARLY_SECONDS,
    WORKLOAD_OIDC_TOKEN_CAPABILITY,
    WORKLOAD_OIDC_TOKEN_FORMAT,
    ConnectionCredentialsError,
    buildGoogleCredentials,
    credsApiBaseUrl,
    googleCredentials,
)
from lumecode.actgraph.runtime.v1.identity.credentials import Credentials
from lumecode.actgraph.security_controller import security_controller_api_pb2
from lumecode.actgraph.security_controller.workload.certification import (
    CertificationOutcome,
)

logger = logging.getLogger(__name__)

_ASSERTION_LIFETIME = datetime.timedelta(seconds=600)
_GOOGLE_TOKEN_LIFETIME = datetime.timedelta(hours=1)
_CUSTOMER_ACCOUNT = "workload-sa@customer-project.iam.gserviceaccount.com"
_STS_AUDIENCE = (
    "//iam.googleapis.com/projects/123456789012/locations/global/"
    "workloadIdentityPools/lumesof/providers/lumesof-connection"
)
_SUBJECT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt"
_IAM_PATH = f"/v1/projects/-/serviceAccounts/{_CUSTOMER_ACCOUNT}:generateAccessToken"
# scp-api's `AcquireCredentialBody` fields; the fake refuses anything else
# with the 422 the real model answers.
_ACQUIRE_FIELDS = frozenset(
    {
        "connection_id",
        "capability",
        "accepted_credential_kinds",
        "target_resource",
        "requested_lifetime_seconds",
        "reason",
        "idempotency_key",
    }
)


class _RecordingJitter:
    """The injected jitter: answers `fraction` of the ceiling, remembers each."""

    def __init__(self, fraction: float = 1.0) -> None:
        self._fraction = fraction
        self.ceilings: list[float] = []

    def __call__(self, ceiling: float) -> float:
        self.ceilings.append(ceiling)
        return ceiling * self._fraction


class _RecordingRequest(google.auth.transport.requests.Request):
    """google-auth's real `requests` transport, remembering each call's arguments."""

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[dict] = []

    def __call__(self, url, method="GET", body=None, headers=None, **kwargs):
        self.calls.append({"url": url, **kwargs})
        return super().__call__(url, method=method, body=body, headers=headers, **kwargs)


class _CapturingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def _closedPortUrl() -> str:
    """An `http://` base URL nothing listens on."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _envelope(payload: dict | bytes, *, format: str = WORKLOAD_OIDC_TOKEN_FORMAT) -> dict:
    data = payload if isinstance(payload, bytes) else json.dumps(payload, separators=(",", ":")).encode()
    return {
        "kind": "BEARER_TOKEN",
        "format": format,
        "payload_base64": base64.b64encode(data).decode("ascii"),
    }


class _FakeGoogleAndCredsApi:
    """`creds.api`, Google STS and IAM Credentials on one loopback server.

    Each route answers the next status queued in its `...Failures` list, then
    succeeds. `creds.api` answers scp-api's envelope around a
    `workload-oidc-token.v1+json` payload whose `sdk_config` points STS and the
    impersonation at this same server; `credsApiAnswers` queues whole answers
    in its place. `stsDrops` closes that many STS connections unanswered.
    `stsFailureTakes` moves the clock by that much inside each failing STS
    call: an attempt that takes time.
    """

    def __init__(self, *, clock, verifyBearer) -> None:
        self._clock = clock
        self._verifyBearer = verifyBearer
        self._lock = threading.Lock()
        self.credsApiRequests: list[dict] = []
        self.credsApiFailures: list[int] = []
        self.credsApiAnswers: list[tuple[int, dict]] = []
        self.stsRequests: list[dict] = []
        self.stsFailures: list[int] = []
        self.stsDrops = 0
        self.stsFailureTakes: datetime.timedelta | None = None
        self.iamRequests: list[dict] = []
        self.iamFailures: list[int] = []
        self.issuedAssertions: list[str] = []
        self.issuedGoogleTokens: list[str] = []
        self.issuedPayloads: list[str] = []
        self.lastGoogleExpiry: datetime.datetime | None = None
        fake = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # http.server's name
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                with fake._lock:
                    if self.path == "/v1/token" and fake.stsDrops > 0:
                        fake.stsDrops -= 1
                        fake.stsRequests.append({"dropped": True})
                        self.close_connection = True
                        return
                    status, answer = fake._answer(self.path, self.headers, body)
                data = json.dumps(answer).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, format, *args) -> None:  # http.server's name
                logger.info("fake google/creds.api: %s", format % args)

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.baseUrl = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=60)

    def payload(self, assertion: str) -> dict:
        """A well-formed `workload-oidc-token.v1+json` payload."""
        return {
            "assertion": assertion,
            "expires_at": (self._clock() + _ASSERTION_LIFETIME).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sdk_config": {
                "type": "external_account",
                "audience": _STS_AUDIENCE,
                "subject_token_type": _SUBJECT_TOKEN_TYPE,
                "token_url": f"{self.baseUrl}/v1/token",
                "service_account_impersonation_url": f"{self.baseUrl}{_IAM_PATH}",
            },
        }

    # ------------------------------------------------------------- routes

    def _answer(self, path: str, headers, body: bytes) -> tuple[int, dict]:
        if path == ACQUIRE_PATH:
            return self._credsApi(headers, body)
        if path == "/v1/token":
            return self._sts(body)
        if path == _IAM_PATH:
            return self._iam(headers, body)
        return 404, {"error": "not_found", "message": "no such route"}

    def _credsApi(self, headers, body: bytes) -> tuple[int, dict]:
        authorization = headers.get("Authorization", "")
        request = json.loads(body)
        record = {"body": request, "bearer": None, "principal": None, "audience": None}
        if authorization.startswith("Bearer "):
            record["bearer"] = authorization[len("Bearer "):]
            verified = self._verifyBearer(record["bearer"])
            if verified is not None:
                record["principal"] = str(verified.principal)
                record["audience"] = verified.audience
        self.credsApiRequests.append(record)
        if not authorization.startswith("Bearer "):
            return 401, {"error": "unauthenticated", "message": "no token"}
        if not set(request) <= _ACQUIRE_FIELDS:
            return 422, {"error": "invalid_request", "message": "unknown field"}
        if self.credsApiAnswers:
            return self.credsApiAnswers.pop(0)
        if self.credsApiFailures:
            status = self.credsApiFailures.pop(0)
            return status, {"error": f"status_{status}", "message": f"credential acquisition failed: {status}"}
        assertion = f"assertion-{len(self.issuedAssertions) + 1}"
        self.issuedAssertions.append(assertion)
        payload = self.payload(assertion)
        answer = _envelope(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode())
        answer["expires_at"] = payload["expires_at"]
        self.issuedPayloads.append(answer["payload_base64"])
        return 200, answer

    def _sts(self, body: bytes) -> tuple[int, dict]:
        form = {key: values[0] for key, values in urllib.parse.parse_qs(body.decode("utf-8")).items()}
        self.stsRequests.append(form)
        if self.stsFailures:
            status = self.stsFailures.pop(0)
            if self.stsFailureTakes is not None:
                self._clock.advance(self.stsFailureTakes)
            if status >= 500:
                return status, {"error": "temporarily_unavailable", "error_description": "try again"}
            return status, {"error": "invalid_grant", "error_description": "the subject token is refused"}
        return 200, {
            "access_token": f"sts-token-{len(self.stsRequests)}",
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "token_type": "Bearer",
            # Shorter than google-auth's 3m45s threshold, so its source
            # credential is stale at once and every refresh reaches STS.
            "expires_in": 60,
        }

    def _iam(self, headers, body: bytes) -> tuple[int, dict]:
        self.iamRequests.append({"authorization": headers.get("Authorization", ""), "body": json.loads(body)})
        if self.iamFailures:
            status = self.iamFailures.pop(0)
            return status, {"error": {"code": status, "message": "backend error", "status": "INTERNAL"}}
        token = f"google-token-{len(self.issuedGoogleTokens) + 1}"
        self.issuedGoogleTokens.append(token)
        expiry = self._clock() + _GOOGLE_TOKEN_LIFETIME
        self.lastGoogleExpiry = expiry
        return 200, {"accessToken": token, "expireTime": expiry.strftime("%Y-%m-%dT%H:%M:%SZ")}


class _ScriptedSecurityController:
    """`MintAccessToken` on the real route over a real grpclib server.

    Each mint answers the next status queued in `failures` as a `GRPCError`,
    else a token with `ordinaryAudience` (empty: a Security Controller older
    than the field).
    """

    def __init__(self, *, clock) -> None:
        self._clock = clock
        self.ordinaryAudience = FAKE_TOKEN_ENV.ordinaryAudience
        self.failures: list[Status] = []
        self.mints = 0
        # Set: every mint waits on `released` and never answers before it.
        self.hang = False
        self.released = asyncio.Event()

    async def _async_mintAccessToken(self, stream) -> None:
        await stream.recv_message()
        self.mints += 1
        if self.hang:
            await self.released.wait()
            return
        if self.failures:
            status = self.failures.pop(0)
            raise GRPCError(status, f"scripted {status.name}")
        await stream.send_message(
            security_controller_api_pb2.MintAccessTokenResponse(
                token=f"scripted-sc-token-{self.mints}",
                expires_at_unix=int((self._clock() + _GOOGLE_TOKEN_LIFETIME).timestamp()),
                ordinary_audience=self.ordinaryAudience,
            )
        )

    def __mapping__(self) -> dict[str, Handler]:
        return {
            "/lumecode.lumeflow.security_controller.v1.SecurityControllerService/MintAccessToken": Handler(
                self._async_mintAccessToken,
                Cardinality.UNARY_UNARY,
                security_controller_api_pb2.MintAccessTokenRequest,
                security_controller_api_pb2.MintAccessTokenResponse,
            )
        }


class GoogleCredentialsSurfaceTest(unittest.IsolatedAsyncioTestCase):
    """What needs no Security Controller."""

    def test_theHostIsCredsApiUnderTheOrdinaryAudience(self) -> None:
        self.assertEqual(credsApiBaseUrl("lumesof-staging.dev"), "https://creds.api.lumesof-staging.dev")

    async def test_onTheEventLoopThreadItRefusesAndSaysHowToCallIt(self) -> None:
        # A blocking refresh on the loop thread would stall the loop, and
        # `asyncio.run` inside it cannot work; the refusal names the fix.
        with self.assertRaises(RuntimeError) as caught:
            googleCredentials(str(uuid.uuid4()))
        self.assertIn("asyncio.to_thread", str(caught.exception))


class GoogleCredentialsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        self.harness = SecurityControllerHarness()
        await self.harness.async_start()
        self.addAsyncCleanup(self.harness.async_close)

        tokenDir = tempfile.TemporaryDirectory(prefix="operator_identity_")
        self.addCleanup(tokenDir.cleanup)
        self.tokenPath = os.path.join(tokenDir.name, "token")
        self.principal = await self.async_admitCertifyAndMount("payments")

        self.fake = _FakeGoogleAndCredsApi(clock=self.harness.clock, verifyBearer=self.verify)
        self.fake.start()
        self.addCleanup(self.fake.stop)
        self.credsApiBase = self.fake.baseUrl
        self.credsApiAudiences: list[str] = []
        self.connectionId = str(uuid.uuid4())
        self.request = google.auth.transport.requests.Request()

    # ------------------------------------------------------------ end to end

    async def test_aRefreshExchangesTheConnectionAssertionForTheCustomerAccountsToken(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        self.assertIsInstance(credentials, google.auth.credentials.Credentials)
        self.assertFalse(credentials.valid)

        await asyncio.to_thread(credentials.refresh, self.request)

        # creds.api: the capability for this connection, asked for with this
        # workload's own ordinary-audience token, at the host the Security
        # Controller's ordinary audience names.
        self.assertEqual(self.credsApiAudiences, [FAKE_TOKEN_ENV.ordinaryAudience])
        [acquisition] = self.fake.credsApiRequests
        self.assertEqual(
            acquisition["body"],
            {
                "connection_id": self.connectionId,
                "capability": WORKLOAD_OIDC_TOKEN_CAPABILITY,
                "accepted_credential_kinds": ["BEARER_TOKEN"],
                "target_resource": self.connectionId,
                "reason": "lumesof.actgraph.googleCredentials",
            },
        )
        self.assertEqual(acquisition["principal"], self.principal)
        self.assertEqual(acquisition["audience"], frozenset({FAKE_TOKEN_ENV.ordinaryAudience}))
        # STS: the assertion, for the audience the artifact configured.
        [exchange] = self.fake.stsRequests
        self.assertEqual(exchange["subject_token"], "assertion-1")
        self.assertEqual(exchange["audience"], _STS_AUDIENCE)
        self.assertEqual(exchange["subject_token_type"], _SUBJECT_TOKEN_TYPE)
        # IAM: the customer account impersonated with the STS token.
        [impersonation] = self.fake.iamRequests
        self.assertEqual(impersonation["authorization"], "Bearer sts-token-1")
        self.assertEqual(impersonation["body"]["scope"], ["https://www.googleapis.com/auth/cloud-platform"])
        # The credential carries the impersonated token and its expiry.
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(credentials.expiry, self.fake.lastGoogleExpiry.replace(tzinfo=None))
        self.assertTrue(credentials.valid)
        self.assertEqual(jitter.ceilings, [])

    async def test_theCredentialReportsItselfExpiredFifteenMinutesEarly(self) -> None:
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)

        early = _GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS)
        self.harness.clock.advance(early - datetime.timedelta(seconds=1))
        self.assertFalse(credentials.expired)
        self.assertEqual(credentials.token_state, google.auth.credentials.TokenState.FRESH)

        self.harness.clock.advance(datetime.timedelta(seconds=2))
        self.assertTrue(credentials.expired)
        self.assertFalse(credentials.valid)
        self.assertEqual(credentials.token_state, google.auth.credentials.TokenState.STALE)

        # A client library's `before_request` now refreshes before sending.
        headers: dict[str, str] = {}
        await asyncio.to_thread(
            credentials.before_request, self.request, "GET", "https://storage.googleapis.com/", headers
        )
        self.assertEqual(headers["authorization"], "Bearer google-token-2")
        self.assertEqual(len(self.fake.iamRequests), 2)

    async def test_aFreshTokenIsNotRefreshedAgain(self) -> None:
        # A thread that waited on the refresh lock while another refreshed
        # finds the token fresh and makes no exchange of its own.
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)

        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(len(self.fake.stsRequests), 1)
        self.assertEqual(len(self.fake.iamRequests), 1)
        self.assertEqual(credentials.token, "google-token-1")

    # --------------------------------------------------------------- retries

    async def test_anOutageInTheEarlyWindowReturnsAtOnceWithTheCurrentToken(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsFailures.extend([503] * 10)

        # One attempt, which fails; the refresh returns without raising and
        # without trying again, and the still-valid token stays in place.
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(len(self.fake.stsRequests), 2)
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(jitter.ceilings, [1.0])
        # A client library's request goes out with that token, and the
        # refresh it triggers before the next attempt is due tries nothing.
        headers: dict[str, str] = {}
        await asyncio.to_thread(
            credentials.before_request, self.request, "GET", "https://storage.googleapis.com/", headers
        )
        self.assertEqual(headers["authorization"], "Bearer google-token-1")
        self.assertEqual(len(self.fake.stsRequests), 2)

    async def test_attemptsFollowTheBackoffAcrossRefreshes(self) -> None:
        # The jitter returns its ceiling, so each wait is the ceiling.
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsFailures.extend([503] * 100)
        schedule = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, MAX_BACKOFF_SECONDS, MAX_BACKOFF_SECONDS]

        for ceiling in schedule:
            attempts = len(self.fake.stsRequests)
            await asyncio.to_thread(credentials.refresh, self.request)
            self.assertEqual(len(self.fake.stsRequests), attempts + 1)
            # Until the wait has passed, a refresh tries nothing.
            self.harness.clock.advance(datetime.timedelta(seconds=ceiling - 0.5))
            await asyncio.to_thread(credentials.refresh, self.request)
            self.assertEqual(len(self.fake.stsRequests), attempts + 1)
            self.harness.clock.advance(datetime.timedelta(seconds=0.5))

        self.assertEqual(jitter.ceilings, schedule)
        self.assertEqual(credentials.token, "google-token-1")
        # The outage ends: the next attempt replaces the token and the
        # backoff starts over.
        self.fake.stsFailures.clear()
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(credentials.token, "google-token-2")
        self.advanceIntoTheEarlyWindow()
        self.fake.stsFailures.append(503)
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(jitter.ceilings, schedule + [1.0])

    async def test_theJitteredWaitIsWhatTheNextAttemptWaitsFor(self) -> None:
        jitter = _RecordingJitter(fraction=0.25)
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsFailures.extend([503, 503])
        await asyncio.to_thread(credentials.refresh, self.request)
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(len(self.fake.stsRequests), 2)

        self.harness.clock.advance(datetime.timedelta(seconds=0.25))
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(len(self.fake.stsRequests), 3)
        self.assertEqual(jitter.ceilings, [1.0, 2.0])

    async def test_theNextAttemptIsCountedFromTheEndOfASlowFailure(self) -> None:
        # The failing STS call takes 5 s, longer than the 1 s wait it earns.
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsFailures.extend([503, 503])
        self.fake.stsFailureTakes = datetime.timedelta(seconds=5)
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(len(self.fake.stsRequests), 2)

        # Straight after it, the next attempt is still 1 s away.
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(len(self.fake.stsRequests), 2)
        self.harness.clock.advance(datetime.timedelta(seconds=1))
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(len(self.fake.stsRequests), 3)
        self.assertEqual(jitter.ceilings, [1.0, 2.0])
        self.assertEqual(credentials.token, "google-token-1")

    async def test_afterExpiryAFailureIsRaised(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await asyncio.to_thread(credentials.refresh, self.request)
        self.harness.clock.advance(_GOOGLE_TOKEN_LIFETIME)
        self.fake.stsFailures.append(503)

        with self.assertRaises(google.auth.exceptions.OAuthError):
            await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(jitter.ceilings, [])
        # The old token is kept until it is replaced.
        self.assertEqual(credentials.token, "google-token-1")

    async def test_aFailureThatOutlastsTheTokenIsRaised(self) -> None:
        # Unexpired when the attempt starts, expired by the time it fails.
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsFailures.append(503)
        self.fake.stsFailureTakes = datetime.timedelta(seconds=REFRESH_EARLY_SECONDS)

        with self.assertRaises(google.auth.exceptions.OAuthError):
            await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(len(self.fake.stsRequests), 2)
        self.assertEqual(jitter.ceilings, [])

    async def test_aTransientCredsApiFailureIsRetriedAtLaterRefreshes(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.credsApiFailures.extend([429, 503])

        await asyncio.to_thread(credentials.refresh, self.request)
        self.harness.clock.advance(datetime.timedelta(seconds=1))
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(credentials.token, "google-token-1")
        self.harness.clock.advance(datetime.timedelta(seconds=2))
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(jitter.ceilings, [1.0, 2.0])
        self.assertEqual(credentials.token, "google-token-2")

    async def test_aTransientImpersonationFailureIsRetriedAtTheNextRefresh(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.iamFailures.append(500)

        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(credentials.token, "google-token-1")
        self.harness.clock.advance(datetime.timedelta(seconds=1))
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(jitter.ceilings, [1.0])
        self.assertEqual(credentials.token, "google-token-2")

    async def test_aDenialFromCredsApiIsRaisedWithoutRetrying(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.credsApiFailures.append(403)

        with self.assertRaises(ConnectionCredentialsError) as caught:
            await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(caught.exception.status, 403)
        self.assertFalse(caught.exception.retryable)
        self.assertEqual(jitter.ceilings, [])

    async def test_aNonRetryableStsRefusalIsRaisedAtOnce(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsFailures.append(400)

        with self.assertRaises(google.auth.exceptions.OAuthError):
            await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(jitter.ceilings, [])

    async def test_withNoCurrentTokenAFailureIsRaisedAtOnce(self) -> None:
        # Nothing to keep serving: the first refresh raises.
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        self.fake.stsFailures.append(503)

        with self.assertRaises(google.auth.exceptions.OAuthError):
            await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(jitter.ceilings, [])

    async def test_credsApiUnreachableIsRetryable(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.credsApiBase = _closedPortUrl()

        # In the early window: kept, and retried later.
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(jitter.ceilings, [1.0])

        # Once expired, raised -- marked retryable, with no status.
        self.harness.clock.advance(datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))
        with self.assertRaises(ConnectionCredentialsError) as caught:
            await asyncio.to_thread(credentials.refresh, self.request)
        self.assertTrue(caught.exception.retryable)
        self.assertIsNone(caught.exception.status)

    async def test_aConnectionDroppedByStsIsRetryable(self) -> None:
        jitter = _RecordingJitter()
        credentials = await self.async_build(jitter=jitter)
        await self.async_refreshIntoTheEarlyWindow(credentials)
        self.fake.stsDrops = 1

        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(jitter.ceilings, [1.0])
        self.harness.clock.advance(datetime.timedelta(seconds=1))
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(credentials.token, "google-token-2")

    async def test_aRefreshOnTheEventLoopThreadIsRefused(self) -> None:
        credentials = await self.async_build()

        with self.assertRaises(RuntimeError) as caught:
            credentials.refresh(self.request)

        self.assertIn("asyncio.to_thread", str(caught.exception))
        self.assertEqual(self.fake.stsRequests, [])

    # ------------------------------------------------------- the transports

    async def test_stsAndIamCallsCarryNoTimeoutOfTheWrappersOwn(self) -> None:
        # google-auth calls STS and IAM without a timeout and relies on the
        # transport's default; the wrapper must not replace it with None.
        credentials = await self.async_build()
        recording = _RecordingRequest()

        await asyncio.to_thread(credentials.refresh, recording)

        self.assertEqual(
            [call["url"] for call in recording.calls],
            [f"{self.fake.baseUrl}/v1/token", f"{self.fake.baseUrl}{_IAM_PATH}"],
        )
        for call in recording.calls:
            self.assertNotIn("timeout", call)

    async def test_aCallersTimeoutIsForwardedUnchanged(self) -> None:
        credentials = await self.async_build()
        recording = _RecordingRequest()

        await asyncio.to_thread(credentials.refresh, functools.partial(recording, timeout=7))

        self.assertEqual([call.get("timeout") for call in recording.calls], [7, 7])
        self.assertEqual(credentials.token, "google-token-1")

    async def test_googleDebugLoggingCarriesNeitherTheBearerNorTheArtifact(self) -> None:
        # A workload that turns Google client debug logging on: google-auth's
        # transport then logs request headers and response bodies. The
        # creds.api call must not go through it.
        handler = _CapturingHandler()
        googleLogger = logging.getLogger("google")
        rootLogger = logging.getLogger()
        saved = (
            googleLogger.level,
            googleLogger.propagate,
            rootLogger.level,
            os.environ.get("GOOGLE_SDK_PYTHON_LOGGING_SCOPE"),
        )
        os.environ["GOOGLE_SDK_PYTHON_LOGGING_SCOPE"] = "google"
        googleLogger.setLevel(logging.DEBUG)
        googleLogger.addHandler(handler)
        rootLogger.addHandler(handler)
        rootLogger.setLevel(logging.DEBUG)

        def _restore() -> None:
            googleLogger.removeHandler(handler)
            rootLogger.removeHandler(handler)
            googleLogger.setLevel(saved[0])
            googleLogger.propagate = saved[1]
            rootLogger.setLevel(saved[2])
            if saved[3] is None:
                os.environ.pop("GOOGLE_SDK_PYTHON_LOGGING_SCOPE", None)
            else:
                os.environ["GOOGLE_SDK_PYTHON_LOGGING_SCOPE"] = saved[3]

        self.addCleanup(_restore)

        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)
        _restore()

        [acquisition] = self.fake.credsApiRequests
        secrets = [acquisition["bearer"], *self.fake.issuedPayloads]
        stsUrl = f"{self.fake.baseUrl}/v1/token"
        for record in handler.records:
            text = f"{record.getMessage()} {record.__dict__!r}"
            for secret in secrets:
                self.assertNotIn(secret, text, msg=f"{record.name}: {record.msg}")
            # The assertion reaches a log only where google-auth itself logs
            # the STS form it posts on the caller's transport.
            if getattr(record, "httpRequest", {}).get("url") != stsUrl:
                self.assertNotIn("assertion-1", text, msg=f"{record.name}: {record.msg}")
        # The capture is live: google-auth logged its own STS and IAM calls,
        # and not the creds.api one.
        loggedUrls = [
            record.httpRequest["url"] for record in handler.records if hasattr(record, "httpRequest")
        ]
        self.assertIn(f"{self.fake.baseUrl}{_IAM_PATH}", loggedUrls)
        self.assertNotIn(f"{self.fake.baseUrl}{ACQUIRE_PATH}", loggedUrls)

    # ----------------------------------------------------- malformed artifact

    async def test_aMalformedArtifactIsRefusedNamingNoPayloadByte(self) -> None:
        secret = "do-not-log-this-assertion"

        def _payload(**changes) -> dict:
            payload = self.fake.payload(secret)
            for key, value in changes.items():
                if key.startswith("sdk_config_"):
                    name = key[len("sdk_config_"):]
                    if value is None:
                        del payload["sdk_config"][name]
                    else:
                        payload["sdk_config"][name] = value
                else:
                    payload[key] = value
            return payload

        expiresAt = self.fake.payload(secret)["expires_at"]
        cases = {
            "wrongFormat": _envelope(_payload(), format="something-else.v1+json"),
            "badBase64": {**_envelope(_payload()), "payload_base64": f"!!{secret}!!"},
            "missingSdkConfigKey": _envelope(_payload(sdk_config_token_url=None)),
            "notExternalAccount": _envelope(_payload(sdk_config_type="service_account")),
            "fractionalExpiry": _envelope(_payload(expires_at=expiresAt.replace("Z", ".5Z"))),
            "notJson": _envelope(f"{{{secret}".encode()),
        }
        for name, answer in cases.items():
            with self.subTest(name):
                self.fake.credsApiAnswers.append((200, answer))
                with self.assertRaises(ConnectionCredentialsError) as caught:
                    await self.async_build()
                error = caught.exception
                self.assertIn("malformed", str(error))
                self.assertFalse(error.retryable)
                self.assertIsNone(error.__cause__)
                for fragment in (secret, answer["payload_base64"]):
                    self.assertNotIn(fragment, str(error))
                    self.assertNotIn(fragment, repr(error.args))

    # -------------------------------------------------------- fixture helpers

    async def async_build(self, *, jitter=None) -> google.auth.credentials.Credentials:
        def _lumesofCredentials(**narrowing) -> Credentials:
            # The wrapper's own narrowing (one attempt, a mint deadline) is
            # passed through unchanged.
            return Credentials(
                token_path=self.tokenPath, target=self.harness.target(), clock=self.harness.clock, **narrowing
            )

        def _credsApiUrl(ordinaryAudience: str) -> str:
            self.credsApiAudiences.append(ordinaryAudience)
            return self.credsApiBase

        return await asyncio.to_thread(
            buildGoogleCredentials,
            self.connectionId,
            lumesofCredentials=_lumesofCredentials,
            credsApiUrl=_credsApiUrl,
            clock=self.harness.clock,
            jitter=jitter,
        )

    async def async_refreshIntoTheEarlyWindow(self, credentials) -> None:
        """One good refresh, then the clock into its fifteen-minute window."""
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(credentials.token, "google-token-1")
        self.advanceIntoTheEarlyWindow()
        self.assertTrue(credentials.expired)

    def advanceIntoTheEarlyWindow(self) -> None:
        self.harness.clock.advance(_GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))

    async def async_admitCertifyAndMount(self, name: str) -> str:
        """Admit an identity, certify it, and mount its Pod's projected token."""
        principal = self.harness.principal(name)
        result = await self.harness.admitter.async_admit(
            requested_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=jobSubmissionHashHex(
                    serialized_dag=f"connection-credentials-test-graph-for-{name}".encode("utf-8")
                ),
                service_principals=[principal],
            ),
        )
        [identity] = result.identities
        self.assertTrue(identity.kubernetes_objects_ready)
        self.assertEqual(
            await self.harness.certifier.async_certifyOnce(principal), CertificationOutcome.CERTIFIED
        )
        token = self.harness.issueOperatorProjectedToken(namespace=identity.namespace_name, podName=f"{name}-op-0")
        with open(self.tokenPath, "w", encoding="ascii") as handle:
            handle.write(token)
        return principal

    def verify(self, token: str):
        """The real verifier, anchored on the fake SIM's issuer key."""
        return verifyServiceAccessToken(
            token,
            trust_anchors=[self.harness.sim.issuerPublicKey],
            nowUnix=int(self.harness.clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
                issuer=FAKE_TOKEN_ENV.simIssuer,
            ),
        )


class ScriptedSecurityControllerTest(unittest.IsolatedAsyncioTestCase):
    """Lumesof-mint failures the real Security Controller cannot be made to give."""

    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        self.clock = MutableClock()
        socketDir = tempfile.TemporaryDirectory(prefix="scripted_sc_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "sc.sock")
        self.controller = _ScriptedSecurityController(clock=self.clock)
        server = Server([self.controller])
        await server.start(path=socketPath)

        async def _async_stop() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_stop)
        self.target = f"unix://{socketPath}"
        self.socketDir = socketDir.name
        self.tokenPath = os.path.join(socketDir.name, "token")
        with open(self.tokenPath, "w", encoding="ascii") as handle:
            handle.write("projected-token")

        # The scripted controller's tokens verify against nothing; creds.api
        # here only records that one arrived.
        self.fake = _FakeGoogleAndCredsApi(clock=self.clock, verifyBearer=lambda token: None)
        self.fake.start()
        self.addCleanup(self.fake.stop)
        self.jitter = _RecordingJitter()
        self.request = google.auth.transport.requests.Request()
        # The SDK's own waits, on an injected sleep: what each would have
        # slept, and no wall time spent.
        self.sdkWaits: list[float] = []
        self.narrowings: list[dict] = []

    async def test_anUnavailableSecurityControllerIsOneAttemptWithNoWait(self) -> None:
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)
        self.clock.advance(_GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))
        mints = self.controller.mints
        # More UNAVAILABLE answers than the SDK's whole backoff would try.
        self.controller.failures.extend([Status.UNAVAILABLE] * 10)

        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(self.controller.mints, mints + 1)
        self.assertEqual(self.sdkWaits, [])
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(self.jitter.ceilings, [1.0])
        self.assertEqual(
            self.narrowings[-1], {"max_attempts": 1, "mint_timeout_seconds": MINT_TIMEOUT_SECONDS}
        )
        # Before the next attempt is due, a refresh mints nothing.
        await asyncio.to_thread(credentials.refresh, self.request)
        self.assertEqual(self.controller.mints, mints + 1)

    async def test_aRefusedSecurityControllerSocketIsOneAttemptWithNoWait(self) -> None:
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)
        self.clock.advance(_GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))
        # A socket file nobody listens on: the dial is refused.
        refusedPath = os.path.join(self.socketDir, "refused.sock")
        refused = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        refused.bind(refusedPath)
        self.addCleanup(refused.close)
        self.target = f"unix://{refusedPath}"

        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(self.sdkWaits, [])
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(self.jitter.ceilings, [1.0])

    async def test_aSecurityControllerThatNeverAnswersIsBoundedByTheMintDeadline(self) -> None:
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)
        self.clock.advance(_GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))
        self.controller.hang = True
        self.addAsyncCleanup(self._async_release)

        started = time.monotonic()
        # A hang guard well past the deadline, so a missing deadline fails
        # here instead of at the test runner's timeout.
        await asyncio.wait_for(asyncio.to_thread(credentials.refresh, self.request), timeout=6 * MINT_TIMEOUT_SECONDS)
        elapsed = time.monotonic() - started

        self.assertEqual(self.narrowings[-1]["mint_timeout_seconds"], MINT_TIMEOUT_SECONDS)
        self.assertGreaterEqual(elapsed, MINT_TIMEOUT_SECONDS * 0.9)
        self.assertEqual(self.sdkWaits, [])
        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(self.jitter.ceilings, [1.0])

    async def _async_release(self) -> None:
        self.controller.released.set()

    async def test_aTransientMintStatusKeepsTheTokenAndIsRetried(self) -> None:
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)
        self.clock.advance(_GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))

        self.controller.failures.append(Status.DEADLINE_EXCEEDED)
        await asyncio.to_thread(credentials.refresh, self.request)
        self.clock.advance(datetime.timedelta(seconds=1))
        self.controller.failures.append(Status.RESOURCE_EXHAUSTED)
        await asyncio.to_thread(credentials.refresh, self.request)

        self.assertEqual(credentials.token, "google-token-1")
        self.assertEqual(self.jitter.ceilings, [1.0, 2.0])
        # Once expired, the same answer is raised, classified.
        self.clock.advance(datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))
        self.controller.failures.append(Status.DEADLINE_EXCEEDED)
        with self.assertRaises(ConnectionCredentialsError) as caught:
            await asyncio.to_thread(credentials.refresh, self.request)
        self.assertTrue(caught.exception.retryable)
        self.assertIn("DEADLINE_EXCEEDED", str(caught.exception))

    async def test_aNonTransientMintStatusIsRaisedAtOnce(self) -> None:
        credentials = await self.async_build()
        await asyncio.to_thread(credentials.refresh, self.request)
        self.clock.advance(_GOOGLE_TOKEN_LIFETIME - datetime.timedelta(seconds=REFRESH_EARLY_SECONDS))
        self.controller.failures.append(Status.INTERNAL)

        with self.assertRaises(ConnectionCredentialsError) as caught:
            await asyncio.to_thread(credentials.refresh, self.request)

        self.assertFalse(caught.exception.retryable)
        self.assertIn("INTERNAL", str(caught.exception))
        self.assertEqual(self.jitter.ceilings, [])

    async def test_aSecurityControllerWithoutTheOrdinaryAudienceIsRefused(self) -> None:
        self.controller.ordinaryAudience = ""

        with self.assertRaises(ConnectionCredentialsError) as caught:
            await self.async_build()

        self.assertFalse(caught.exception.retryable)
        self.assertIn("predates ordinary_audience", str(caught.exception))
        self.assertEqual(self.fake.credsApiRequests, [])

    async def async_build(self) -> google.auth.credentials.Credentials:
        async def _async_recordWait(seconds: float) -> None:
            self.sdkWaits.append(seconds)

        def _lumesofCredentials(**narrowing) -> Credentials:
            # Read at each fetch, so a test can move the target; the wrapper's
            # narrowing is recorded and passed through unchanged.
            self.narrowings.append(narrowing)
            return Credentials(
                token_path=self.tokenPath, target=self.target, clock=self.clock, sleep=_async_recordWait, **narrowing
            )

        return await asyncio.to_thread(
            buildGoogleCredentials,
            str(uuid.uuid4()),
            lumesofCredentials=_lumesofCredentials,
            credsApiUrl=lambda ordinaryAudience: self.fake.baseUrl,
            clock=self.clock,
            jitter=self.jitter,
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
