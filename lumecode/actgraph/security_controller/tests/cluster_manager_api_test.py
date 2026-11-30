"""Tests for the image-pull route client (design §8.3, "The registry entry").

`HttpxClusterManagerApiClient.async_acquireImagePullCredential` against
`FakeClusterManagerApiServer`, which speaks the gateway's real JSON on a Unix
domain socket; the real `httpx.AsyncClient`, with httpx's real
`AsyncHTTPTransport(uds=...)`, dials it. Cluster Manager is the one external
dependency here; everything else is real. The bearer is a string, as the
registry entries pass the minted token's `token`.

No `unittest.mock` appears in this file.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
import logging
import tempfile
import time
import unittest
import uuid
from typing import Any

from lumecode.iam.http_token_transport.basic_token import extractBasicToken
from lumecode.actgraph.security_controller.cluster_manager_api import (
    DOCKER_REGISTRY_LOGIN_FORMAT,
    MAX_RESPONSE_BYTES,
    HttpxClusterManagerApiClient,
    ImagePullCredentialMalformed,
    ImagePullCredentialRefused,
    ImagePullCredentialTransient,
    RegistryLogin,
)
from lumecode.actgraph.security_controller.tests.fake_cluster_manager_api_server import (
    Answer,
    FakeClusterManagerApiServer,
    statusAnswer,
)

_START = datetime.datetime(2026, 10, 30, 12, 0, 0, tzinfo=datetime.timezone.utc)
_START_UNIX = int(_START.timestamp())
_PREFIX = "us-central1-docker.pkg.dev/example-project/operators"
_HOST = "us-central1-docker.pkg.dev"
# The binary passes `args.cluster_id`, a `uuid.UUID`.
_CLUSTER_ID = uuid.UUID("6a1d4c0e-2f7b-4b8e-9a51-0c3d2e1f4a5b")
# Cluster Manager writes a UUID string for `connection_reference`.
_CONNECTION_ID = str(uuid.UUID("0f3e1c2d-8b4a-4e6f-9c1d-2a3b4c5d6e7f"))
_ROUTE = f"/api/v1/clusters/{_CLUSTER_ID}/image-pull-credential"
_ABSENT = object()


def _rfc3339(when: datetime.datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


def _payload(**overrides: Any) -> bytes:
    payload: dict[str, Any] = {
        "username": "oauth2accesstoken",
        "password": f"registry-password-{uuid.uuid4().hex}",
        "registry_host": _HOST,
    }
    payload.update(overrides)
    return json.dumps({k: v for k, v in payload.items() if v is not _ABSENT}).encode()


class _RecordingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class ImagePullCredentialClientTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._now = _START
        self._socketDir = tempfile.TemporaryDirectory(prefix="cm_api_")
        self.addCleanup(self._socketDir.cleanup)
        self._cm = FakeClusterManagerApiServer(
            socket_dir=self._socketDir.name, clock=lambda: self._now
        )
        await self._cm.async_start()
        self.addAsyncCleanup(self._cm.async_stop)
        self._client = self._newClient()
        self._bearers: list[str] = []
        self._handler = _RecordingHandler()
        rootLogger = logging.getLogger()
        rootLogger.addHandler(self._handler)
        self.addCleanup(rootLogger.removeHandler, self._handler)

    def _newClient(
        self, *, base_url: str | None = None, deadline_seconds: float = 30.0
    ) -> HttpxClusterManagerApiClient:
        baseUrl = self._cm.base_url if base_url is None else base_url
        client = HttpxClusterManagerApiClient(
            base_url=baseUrl,
            client=self._cm.httpxClient(base_url=baseUrl),
            image_pull_deadline_seconds=deadline_seconds,
        )
        self.addAsyncCleanup(client.async_close)
        return client

    async def _async_acquire(
        self,
        client: HttpxClusterManagerApiClient | None = None,
        *,
        target_resource: str = _PREFIX,
    ) -> RegistryLogin:
        bearer = f"image-puller-bearer-{len(self._bearers)}-{uuid.uuid4().hex}"
        self._bearers.append(bearer)
        return await (client or self._client).async_acquireImagePullCredential(
            bearer=bearer,
            cluster_id=_CLUSTER_ID,
            connection_id=_CONNECTION_ID,
            target_resource=target_resource,
        )

    # ---------------------------------------------------------- the request

    async def test_theRequestCarriesTheBearerTheConnectionAndTheTarget(self) -> None:
        await self._async_acquire()
        await self._async_acquire()

        self.assertEqual(len(self._cm.requests), 2)
        for request, bearer in zip(self._cm.requests, self._bearers):
            self.assertEqual(request.method, "POST")
            self.assertEqual(request.path, _ROUTE)
            # `_token` Basic, as the origin routes send theirs: exact bytes,
            # and the real shared server-side parser, strict, returns the token.
            expected = "Basic " + base64.b64encode(
                f"_token:{bearer}".encode("utf-8")
            ).decode("ascii")
            self.assertEqual(request.headers.get("authorization"), expected)
            self.assertEqual(
                extractBasicToken([request.headers["authorization"]], acceptAnyUsername=False),
                bearer,
            )
            self.assertEqual(request.headers["content-type"], "application/json")
            self.assertEqual(
                request.json(),
                {"connection_id": _CONNECTION_ID, "target_resource": _PREFIX},
            )

    async def test_aBaseUrlPathIsKeptUnderTheRoute(self) -> None:
        client = self._newClient(base_url=f"{self._cm.base_url}/prefix")
        # The fake answers 404 off its one route.
        with self.assertRaises(ImagePullCredentialRefused) as raised:
            await self._async_acquire(client=client)
        self.assertEqual(raised.exception.code, "NOT_FOUND")
        self.assertEqual([r.path for r in self._cm.requests], [f"/prefix{_ROUTE}"])

    async def test_anEmptyBaseUrlIsRefusedBeforeAnyRequest(self) -> None:
        with self.assertRaises(RuntimeError):
            await self._async_acquire(client=self._newClient(base_url=""))
        self.assertEqual(self._cm.requests, [])

    # ------------------------------------------------------------- the 200

    async def test_aGoodAnswerIsARegistryLoginAtTheRfc3339Instant(self) -> None:
        cases = {
            "2026-10-30T13:00:00Z": _START_UNIX + 3600,
            "2026-10-30T13:00:00+00:00": _START_UNIX + 3600,
            "2026-10-30T15:00:00+02:00": _START_UNIX + 3600,
            "2026-10-30T12:00:01.500Z": _START_UNIX + 1,
            # The gateway writes `expires_at` with protobuf's `ToJsonString`,
            # up to nine fractional digits.
            "2026-10-30T13:00:00.123456789Z": _START_UNIX + 3600,
        }
        for expiresAt, expectedUnix in cases.items():
            with self.subTest(expires_at=expiresAt):
                self._cm.queue.append(
                    self._cm.login(expires_at=expiresAt, payload=_payload(password="pw-good"))
                )
                login = await self._async_acquire()
                self.assertEqual(
                    login,
                    RegistryLogin(
                        username="oauth2accesstoken",
                        password="pw-good",
                        registry_host=_HOST,
                        expires_at_unix=expectedUnix,
                    ),
                )

    # ------------------------------------------------- the outcome table

    async def test_eachTransientStatusIsImagePullCredentialTransient(self) -> None:
        for status, code in (
            (503, "UNAVAILABLE"),
            (502, "BAD_GATEWAY"),
            (429, "RESOURCE_EXHAUSTED"),
        ):
            with self.subTest(status=status):
                self._cm.queue.append(statusAnswer(status, code=code))
                with self.assertRaises(ImagePullCredentialTransient) as raised:
                    await self._async_acquire()
                self.assertEqual(raised.exception.status, status)
                self.assertNotIn(self._bearers[-1], str(raised.exception))

    async def test_aTransportErrorIsImagePullCredentialTransient(self) -> None:
        await self._cm.async_stop()
        with self.assertRaises(ImagePullCredentialTransient) as raised:
            await self._async_acquire()
        self.assertIsNone(raised.exception.status)
        self.assertIn("could not be reached", str(raised.exception))

    async def test_eachRefusalIsImagePullCredentialRefusedWithTheCode(self) -> None:
        # The gateway's codes for each status (`_IMAGE_PULL_GRPC_STATUS_TO_HTTP`).
        cases = {
            401: "UNAUTHENTICATED",
            403: "PERMISSION_DENIED",
            404: "NOT_FOUND",
            409: "FAILED_PRECONDITION",
            422: "INVALID_ARGUMENT",
        }
        for status, code in cases.items():
            with self.subTest(status=status):
                self._cm.queue.append(statusAnswer(status, code=code))
                with self.assertRaises(ImagePullCredentialRefused) as raised:
                    await self._async_acquire()
                self.assertNotIsInstance(raised.exception, ImagePullCredentialTransient)
                self.assertEqual(raised.exception.status, status)
                self.assertEqual(raised.exception.code, code)
                self.assertEqual(raised.exception.detail, f"fixed detail for {status}")

    async def test_aRefusalWithoutAJsonBodyHasEmptyCodes(self) -> None:
        self._cm.queue.append(lambda request: Answer(status=403, body=b"<html>no</html>"))
        with self.assertRaises(ImagePullCredentialRefused) as raised:
            await self._async_acquire()
        self.assertEqual((raised.exception.code, raised.exception.detail), ("", ""))

    async def test_anyOtherStatusIsMalformed(self) -> None:
        for status in (500, 418, 413, 301):
            with self.subTest(status=status):
                self._cm.queue.append(statusAnswer(status, code="WHATEVER"))
                with self.assertRaises(ImagePullCredentialMalformed) as raised:
                    await self._async_acquire()
                self.assertIn(str(status), raised.exception.reason)

    async def test_aWrongKindIsMalformed(self) -> None:
        self._cm.queue.append(self._cm.login(kind="BEARER_TOKEN"))
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertIn("BEARER_TOKEN", raised.exception.reason)

    async def test_aWrongFormatIsMalformedTheOldGarFormatIncluded(self) -> None:
        for format_ in ("gcp.gar-login.v1+json", "docker-registry-login.v2+json"):
            with self.subTest(format=format_):
                self._cm.queue.append(self._cm.login(format_=format_))
                with self.assertRaises(ImagePullCredentialMalformed) as raised:
                    await self._async_acquire()
                self.assertIn(format_, raised.exception.reason)
                self.assertIn(DOCKER_REGISTRY_LOGIN_FORMAT, raised.exception.reason)

    async def test_aMalformedPayloadIsMalformed(self) -> None:
        cases = {
            "not base64": self._cm.login(payload_base64="%%not-base64%%"),
            "not JSON": self._cm.login(payload=b"not json at all"),
            "not an object": self._cm.login(payload=b"[1, 2]"),
            "no registry_host": self._cm.login(payload=_payload(registry_host=_ABSENT)),
            "no username": self._cm.login(payload=_payload(username=_ABSENT)),
            "empty password": self._cm.login(payload=_payload(password="")),
            "body not JSON": lambda request: Answer(status=200, body=b"not json"),
            "body not an object": lambda request: Answer(status=200, body=b"[]"),
        }
        for name, answerer in cases.items():
            with self.subTest(case=name):
                self._cm.queue.append(answerer)
                with self.assertRaises(ImagePullCredentialMalformed):
                    await self._async_acquire()

    async def test_aRegistryHostMismatchIsMalformedAndNamesBothHosts(self) -> None:
        self._cm.queue.append(self._cm.login(registry_host="eu-docker.pkg.dev"))
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertIn("eu-docker.pkg.dev", raised.exception.reason)
        self.assertIn(_HOST, raised.exception.reason)

    async def test_aMissingOrNonRfc3339ExpiryIsMalformed(self) -> None:
        for expiresAt in ("tomorrow", "2026-10-30T13:00:00", 1793451600):
            with self.subTest(expires_at=expiresAt):
                self._cm.queue.append(self._cm.login(expires_at=expiresAt))
                with self.assertRaises(ImagePullCredentialMalformed) as raised:
                    await self._async_acquire()
                self.assertIn("expires_at", raised.exception.reason)

        # The gateway renders an unset `expires_at` as JSON null.
        def nullExpiry(request: Any) -> Answer:
            body = json.loads(self._cm.login()(request).body)
            body["expires_at"] = None
            return Answer(status=200, body=json.dumps(body).encode())

        self._cm.queue.append(nullExpiry)
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertEqual(raised.exception.reason, "the answer's expires_at is missing")

    async def test_aHungAnswerIsTransientAtTheDeadline(self) -> None:
        # The deadline is the injected seam; a hang guard far above it bounds
        # the test if the deadline were not applied.
        client = self._newClient(deadline_seconds=0.3)
        self._cm.hang = True
        started = time.monotonic()
        with self.assertRaises(ImagePullCredentialTransient) as raised:
            await asyncio.wait_for(self._async_acquire(client=client), timeout=60.0)
        elapsed = time.monotonic() - started
        self.assertIsNone(raised.exception.status)
        self.assertIn("deadline exceeded", str(raised.exception))
        self.assertEqual(len(self._cm.requests), 1)
        self.assertLess(elapsed, 30.0)

    async def test_aBodyOverTheCapIsMalformed(self) -> None:
        # No Content-Length, so only the read length can catch it.
        self._cm.queue.append(
            lambda request: Answer(status=200, body=b"x" * 70_000, omit_length=True)
        )
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertIn(str(MAX_RESPONSE_BYTES), raised.exception.reason)

    async def test_anEndlessBodyStopsAtTheCap(self) -> None:
        self._cm.queue.append(lambda request: Answer(status=200, endless=True))
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertEqual(
            raised.exception.reason, f"response body exceeds {MAX_RESPONSE_BYTES} bytes"
        )

    async def test_aDeclaredLengthOverTheCapIsMalformedUnread(self) -> None:
        self._cm.queue.append(
            lambda request: Answer(status=200, body=b"short", declared_length=100_000)
        )
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertIn("Content-Length", raised.exception.reason)

    async def test_aTransientStatusWithAnOverSizeBodyIsTransient(self) -> None:
        # The status is classified before any size check: a 503 whose body is
        # over the cap is still a 503, declared length or not.
        for name, answer in {
            "declared": Answer(status=503, body=b"x" * 70 * 1024),
            "undeclared": Answer(status=503, body=b"x" * 70 * 1024, omit_length=True),
        }.items():
            with self.subTest(length=name):
                self._cm.queue.append(lambda request, answer=answer: answer)
                with self.assertRaises(ImagePullCredentialTransient) as raised:
                    await self._async_acquire()
                self.assertEqual(raised.exception.status, 503)

    async def test_aRefusalWithAnOverSizeBodyIsMalformed(self) -> None:
        # The refusal body's read stays bounded.
        self._cm.queue.append(
            lambda request: Answer(status=403, body=b"x" * 70 * 1024, omit_length=True)
        )
        with self.assertRaises(ImagePullCredentialMalformed) as raised:
            await self._async_acquire()
        self.assertIn(str(MAX_RESPONSE_BYTES), raised.exception.reason)

    async def test_noSecretReachesReprOrAnyLogRecord(self) -> None:
        login = await self._async_acquire()
        self.assertNotIn(self._cm.passwords[0], repr(login))
        forbidden = self._bearers + list(self._cm.passwords)
        for record in self._handler.records:
            rendered = f"{record.getMessage()} {record.__dict__}"
            for secret in forbidden:
                self.assertNotIn(secret, rendered)


if __name__ == "__main__":
    unittest.main()
