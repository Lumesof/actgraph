"""Tests for `HttpxSimApiClient` against `httpx.MockTransport`.

`MockTransport` is httpx's own transport seam: the request is built, encoded,
and routed by the real client, and only the socket is replaced. Every assertion
below is made on what the real encoder produced, so a change to the wire format
fails here.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from unittest import IsolatedAsyncioTestCase
import base64
import json
import logging
import unittest
import uuid

import httpx

from lumecode.iam.http_token_transport.basic_token import extractBasicToken
from lumecode.iam.service_identity_manager.api.client import (
    CERTIFY_INFRASTRUCTURE_PATH,
    CERTIFY_WORKLOAD_PATH,
    ENROLL_PATH,
    HttpxSimApiClient,
    RESOLVE_WORKLOAD_INCARNATIONS_PATH,
    ROTATE_PATH,
)
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    CertifyInfrastructureKeyRequest,
    CertifyWorkloadKeyRequest,
    EnrollSecurityControllerRequest,
    IssuedCertificate,
    KeyAlreadyCertified,
    NotEnrolled,
    ResolveWorkloadIncarnationsRequest,
    RotateSecurityControllerRequest,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
    WorkloadIncarnationState,
)

_BASE_URL = "https://identity.lumesof.dev"
_TOKEN = "a-bearer-token"
_CERTIFICATE_DER = bytes(range(256))
_ISSUED_AT = datetime(2026, 9, 6, 12, 0, 0, tzinfo=timezone.utc)
_EXPIRES_AT = _ISSUED_AT + timedelta(hours=72)


class _RecordedRequest:
    """What the real httpx client actually put on the wire."""

    def __init__(self, request: httpx.Request) -> None:
        self.method = request.method
        self.url = request.url
        self.path = request.url.path
        self.headers = dict(request.headers)
        # Every `Authorization` value, in order: `dict` above keeps one.
        self.authorization = request.headers.get_list("authorization")
        self.body: Any = json.loads(request.content.decode("utf-8"))


def _tokenBasic(token: str) -> str:
    """`token` as HTTP_TOKEN_TRANSPORT_DESIGN.md §2's `_token` Basic header value."""
    return "Basic " + base64.b64encode(f"_token:{token}".encode("utf-8")).decode("ascii")


class _Recorder:
    """A `MockTransport` handler that records and replies with a script."""

    def __init__(
        self, responder: Callable[[httpx.Request], httpx.Response]
    ) -> None:
        self._responder = responder
        self.requests: list[_RecordedRequest] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(_RecordedRequest(request))
        return self._responder(request)

    @property
    def only(self) -> _RecordedRequest:
        assert len(self.requests) == 1, f"expected one request, got {len(self.requests)}"
        return self.requests[0]


def issuedCertificateBody(
    *,
    certificate_der: bytes = _CERTIFICATE_DER,
    issued_at: str = "2026-09-06T12:00:00+00:00",
    expires_at: str = "2026-09-09T12:00:00+00:00",
) -> dict[str, Any]:
    """The `200` body the Service Identity Manager frontend returns."""
    return {
        "certificate_der": base64.b64encode(certificate_der).decode("ascii"),
        "issued_at": issued_at,
        "expires_at": expires_at,
    }


class SimApiClientTest(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self.clusterId = uuid.UUID("11111111-2222-3333-4444-555555555555")
        self.csrDer = b"\x30\x82\x00\x01not-really-a-csr\xff\x00"

    # ---------------------------------------------------------------- plumbing

    def _clientFor(
        self, responder: Callable[[httpx.Request], httpx.Response]
    ) -> tuple[HttpxSimApiClient, _Recorder]:
        recorder = _Recorder(responder)
        httpxClient = httpx.AsyncClient(
            base_url=_BASE_URL, transport=httpx.MockTransport(recorder)
        )
        self.addAsyncCleanup(httpxClient.aclose)
        return (
            HttpxSimApiClient(base_url=_BASE_URL, client=httpxClient),
            recorder,
        )

    def _okClient(
        self, body: dict[str, Any] | None = None
    ) -> tuple[HttpxSimApiClient, _Recorder]:
        payload = issuedCertificateBody() if body is None else body
        return self._clientFor(lambda request: httpx.Response(200, json=payload))

    def _statusClient(
        self, status: int, body: dict[str, Any] | None = None
    ) -> HttpxSimApiClient:
        client, _ = self._clientFor(
            lambda request: (
                httpx.Response(status)
                if body is None
                else httpx.Response(status, json=body)
            )
        )
        return client

    def _assertTokenBasic(self, request: _RecordedRequest) -> None:
        """The request carried the token once, as `_token` Basic (design §2).

        Exact bytes, and the real shared server-side parser, in strict mode,
        returns exactly the token from them.
        """
        self.assertEqual(request.authorization, [_tokenBasic(_TOKEN)])
        self.assertEqual(
            extractBasicToken(request.authorization, acceptAnyUsername=False), _TOKEN
        )

    async def _async_enroll(self, client: HttpxSimApiClient) -> IssuedCertificate:
        return await client.async_enrollSecurityController(
            bearer_token=_TOKEN,
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=self.csrDer
            ),
        )

    # -------------------------------------------------------------- the routes

    async def test_enrollPostsTheClusterIdAndCsrToTheEnrollRoute(self) -> None:
        client, recorder = self._okClient()

        await self._async_enroll(client)

        request = recorder.only
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, ENROLL_PATH)
        self.assertEqual(str(request.url), f"{_BASE_URL}{ENROLL_PATH}")
        self._assertTokenBasic(request)
        self.assertEqual(set(request.body), {"cluster_id", "csr_der"})
        self.assertEqual(uuid.UUID(request.body["cluster_id"]), self.clusterId)
        self.assertEqual(base64.b64decode(request.body["csr_der"]), self.csrDer)

    async def test_rotatePostsTheClusterIdAndCsrToTheRotateRoute(self) -> None:
        client, recorder = self._okClient()

        await client.async_rotateSecurityController(
            bearer_token=_TOKEN,
            request=RotateSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=self.csrDer
            ),
        )

        request = recorder.only
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, ROTATE_PATH)
        self._assertTokenBasic(request)
        self.assertEqual(set(request.body), {"cluster_id", "csr_der"})
        self.assertEqual(uuid.UUID(request.body["cluster_id"]), self.clusterId)
        self.assertEqual(base64.b64decode(request.body["csr_der"]), self.csrDer)

    async def test_certifyInfrastructureKeyPostsEveryField(self) -> None:
        client, recorder = self._okClient()
        principal = f"service:flow-server@{self.clusterId}-cluster.lumesof.dev"

        await client.async_certifyInfrastructureKey(
            bearer_token=_TOKEN,
            request=CertifyInfrastructureKeyRequest(
                target_principal=principal,
                csr_der=self.csrDer,
                idempotency_key="flow-server-1",
            ),
        )

        request = recorder.only
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, CERTIFY_INFRASTRUCTURE_PATH)
        self._assertTokenBasic(request)
        self.assertEqual(
            set(request.body), {"target_principal", "csr_der", "idempotency_key"}
        )
        self.assertEqual(request.body["target_principal"], principal)
        self.assertEqual(base64.b64decode(request.body["csr_der"]), self.csrDer)
        self.assertEqual(request.body["idempotency_key"], "flow-server-1")

    async def test_certifyWorkloadKeyPostsExactlyTheThreeIdentityFields(self) -> None:
        client, recorder = self._okClient()
        principal = "service:billing@33333333-3333-3333-3333-333333333333-workloads.lumesof.dev"

        await client.async_certifyWorkloadKey(
            bearer_token=_TOKEN,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=self.csrDer,
                idempotency_key="reporting-generation-1",
            ),
        )

        request = recorder.only
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, "/v1/workload-keys/certify")
        self.assertEqual(request.path, CERTIFY_WORKLOAD_PATH)
        self._assertTokenBasic(request)
        # An exact set, not a superset: the route carries no job and no
        # deployment delegation (identity design §10.6), and a field creeping
        # back in is what this assertion exists to catch.
        self.assertEqual(
            set(request.body),
            {"workload_principal", "csr_der", "idempotency_key"},
        )
        self.assertEqual(request.body["workload_principal"], principal)
        self.assertEqual(base64.b64decode(request.body["csr_der"]), self.csrDer)
        self.assertEqual(request.body["idempotency_key"], "reporting-generation-1")

    async def test_certifyWorkloadKeyCarriesTheSelectorOnlyWhenSet(self) -> None:
        """SIM design §5, §8: `expected_identity_uuid` is its canonical string,
        beside the three identity fields; unset, the key is absent (above)."""
        client, recorder = self._okClient()
        principal = "service:billing@33333333-3333-3333-3333-333333333333-workloads.lumesof.dev"
        pinned = uuid.UUID("44444444-5555-6666-7777-888888888888")

        await client.async_certifyWorkloadKey(
            bearer_token=_TOKEN,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=self.csrDer,
                idempotency_key="reporting-generation-2",
                expected_identity_uuid=pinned,
            ),
        )

        body = recorder.only.body
        self.assertEqual(
            set(body),
            {"workload_principal", "csr_der", "idempotency_key", "expected_identity_uuid"},
        )
        self.assertEqual(body["expected_identity_uuid"], "44444444-5555-6666-7777-888888888888")

    # ----------------------------------------------------------- status mapping

    async def test_twoHundredParsesTheIssuedCertificate(self) -> None:
        client, _ = self._okClient()

        issued = await self._async_enroll(client)

        self.assertEqual(issued.certificate_der, _CERTIFICATE_DER)
        self.assertEqual(issued.issued_at, _ISSUED_AT)
        self.assertEqual(issued.expires_at, _EXPIRES_AT)
        self.assertIsNotNone(issued.issued_at.tzinfo)
        self.assertIsNotNone(issued.expires_at.tzinfo)

    async def test_twoHundredWithANonUtcOffsetKeepsTheInstant(self) -> None:
        client, _ = self._okClient(
            issuedCertificateBody(
                issued_at="2026-09-06T14:00:00+02:00",
                expires_at="2026-09-09T14:00:00+02:00",
            )
        )

        issued = await self._async_enroll(client)

        self.assertEqual(issued.issued_at, _ISSUED_AT)
        self.assertEqual(issued.expires_at, _EXPIRES_AT)

    async def test_twoHundredWithANaiveTimestampIsRejected(self) -> None:
        client, _ = self._okClient(
            issuedCertificateBody(issued_at="2026-09-06T12:00:00")
        )

        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(client)
        self.assertNotIsInstance(caught.exception, TransientSimApiError)
        self.assertIn("issued_at", str(caught.exception))

    async def test_twoHundredWithAMissingFieldIsRejected(self) -> None:
        body = issuedCertificateBody()
        del body["expires_at"]
        client, _ = self._okClient(body)

        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(client)
        self.assertIn("expires_at", str(caught.exception))

    async def test_fourHundredOneIsUnauthorized(self) -> None:
        with self.assertRaises(Unauthorized) as caught:
            await self._async_enroll(self._statusClient(401))
        # The caller tells its own refused credential from a policy refusal
        # by this (SIM design §12).
        self.assertEqual(caught.exception.status, 401)

    async def test_fourHundredThreeIsUnauthorized(self) -> None:
        with self.assertRaises(Unauthorized) as caught:
            await self._async_enroll(self._statusClient(403))
        self.assertEqual(caught.exception.status, 403)

    async def test_conflictWithAlreadyCertifiedDifferentCsrIsTerminal(self) -> None:
        client = self._statusClient(409, {"code": "ALREADY_CERTIFIED_DIFFERENT_CSR"})

        with self.assertRaises(AlreadyCertifiedDifferentCsr):
            await self._async_enroll(client)

    async def test_conflictWithNotEnrolledIsNotEnrolled(self) -> None:
        client = self._statusClient(409, {"code": "NOT_ENROLLED"})

        with self.assertRaises(NotEnrolled) as caught:
            await client.async_rotateSecurityController(
                bearer_token=_TOKEN,
                request=RotateSecurityControllerRequest(
                    cluster_id=self.clusterId, csr_der=self.csrDer
                ),
            )
        self.assertNotIsInstance(caught.exception, TransientSimApiError)

    async def test_conflictWithKeyAlreadyCertifiedIsKeyAlreadyCertified(self) -> None:
        client = self._statusClient(409, {"code": "KEY_ALREADY_CERTIFIED"})

        with self.assertRaises(KeyAlreadyCertified) as caught:
            await self._async_enroll(client)
        self.assertNotIsInstance(caught.exception, TransientSimApiError)

    async def test_conflictWithAnUnknownCodeIsAPlainSimApiError(self) -> None:
        client = self._statusClient(409, {"code": "SOMETHING_NEW"})

        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(client)
        self.assertIs(type(caught.exception), SimApiError)
        self.assertIn("SOMETHING_NEW", str(caught.exception))

    async def test_conflictWithNoCodeIsAPlainSimApiError(self) -> None:
        client = self._statusClient(409)

        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(client)
        self.assertIs(type(caught.exception), SimApiError)

    # ------------------------------------- the certify route's incarnation answers

    async def _async_certifyWorkload(self, client: HttpxSimApiClient) -> IssuedCertificate:
        return await client.async_certifyWorkloadKey(
            bearer_token=_TOKEN,
            request=CertifyWorkloadKeyRequest(
                workload_principal="service:billing@33333333-3333-3333-3333-333333333333"
                "-workloads.lumesof.dev",
                csr_der=self.csrDer,
                idempotency_key="reporting-generation-1",
                expected_identity_uuid=uuid.UUID("44444444-5555-6666-7777-888888888888"),
            ),
        )

    async def _async_certifyInfrastructure(self, client: HttpxSimApiClient) -> IssuedCertificate:
        return await client.async_certifyInfrastructureKey(
            bearer_token=_TOKEN,
            request=CertifyInfrastructureKeyRequest(
                target_principal=f"service:flow-server@{self.clusterId}-cluster.lumesof.dev",
                csr_der=self.csrDer,
                idempotency_key="flow-server-generation-1",
            ),
        )

    async def test_aWorkloadNotActive403FromTheWorkloadRouteIsIncarnationEnded(self) -> None:
        """SIM design §12: the deleted refusal's body code, not `Unauthorized`."""
        detail = "workload identity w incarnation u is DELETED"
        client = self._statusClient(403, {"code": "WORKLOAD_NOT_ACTIVE", "message": detail})

        with self.assertRaises(WorkloadIncarnationEnded) as caught:
            await self._async_certifyWorkload(client)
        self.assertNotIsInstance(caught.exception, Unauthorized)
        self.assertEqual(caught.exception.code, "WORKLOAD_NOT_ACTIVE")
        self.assertEqual(caught.exception.detail, detail)

    async def test_anIdentityUuidMismatch409FromTheWorkloadRouteIsIncarnationEnded(self) -> None:
        client = self._statusClient(
            409, {"code": "IDENTITY_UUID_MISMATCH", "message": "not the live incarnation"}
        )

        with self.assertRaises(WorkloadIncarnationEnded) as caught:
            await self._async_certifyWorkload(client)
        self.assertEqual(caught.exception.code, "IDENTITY_UUID_MISMATCH")
        self.assertEqual(caught.exception.detail, "not the live incarnation")

    async def test_anIdentityUuidRequired409IsAPlainSimApiError(self) -> None:
        client = self._statusClient(409, {"code": "IDENTITY_UUID_REQUIRED", "message": "name it"})

        with self.assertRaises(SimApiError) as caught:
            await self._async_certifyWorkload(client)
        self.assertIs(type(caught.exception), SimApiError)
        self.assertIn("IDENTITY_UUID_REQUIRED", str(caught.exception))

    async def test_everyOther401And403FromTheWorkloadRouteStaysUnauthorized(self) -> None:
        for status, body in (
            (403, {"code": "FORBIDDEN", "message": "organization o is DELETED"}),
            (403, None),
            (403, {"message": "WORKLOAD_NOT_ACTIVE"}),
            (401, {"code": "WORKLOAD_NOT_ACTIVE"}),
            (401, {"code": "UNAUTHORIZED"}),
        ):
            with self.subTest(status=status, body=body):
                with self.assertRaises(Unauthorized):
                    await self._async_certifyWorkload(self._statusClient(status, body))

    async def test_theIncarnationAnswersOnAnyOtherRouteAreNotIncarnationEnded(self) -> None:
        """Only the workload certify route carries them (SIM design §12)."""
        notActive = {"code": "WORKLOAD_NOT_ACTIVE", "message": "m"}
        mismatch = {"code": "IDENTITY_UUID_MISMATCH", "message": "m"}
        with self.assertRaises(Unauthorized):
            await self._async_certifyInfrastructure(self._statusClient(403, notActive))
        with self.assertRaises(Unauthorized):
            await self._async_enroll(self._statusClient(403, notActive))
        with self.assertRaises(SimApiError) as caught:
            await self._async_certifyInfrastructure(self._statusClient(409, mismatch))
        self.assertIs(type(caught.exception), SimApiError)

    async def test_fiveHundredIsTransient(self) -> None:
        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(self._statusClient(500))

    async def test_fiveHundredThreeIsTransient(self) -> None:
        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(self._statusClient(503))

    async def test_fourHundredTwentyNineIsTransient(self) -> None:
        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(self._statusClient(429))

    async def test_fourHundredEightIsTransient(self) -> None:
        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(self._statusClient(408))

    async def test_fourHundredFourIsAPlainSimApiError(self) -> None:
        # A missing route is not knowably transient: it must stay visible.
        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(self._statusClient(404))
        self.assertIs(type(caught.exception), SimApiError)

    async def test_connectErrorIsTransient(self) -> None:
        def _refuse(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        client, _ = self._clientFor(_refuse)

        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(client)

    async def test_timeoutIsTransient(self) -> None:
        def _timeOut(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("read timed out", request=request)

        client, _ = self._clientFor(_timeOut)

        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(client)

    async def test_anUnexpectedStatusIsAPlainSimApiError(self) -> None:
        client = self._statusClient(418)

        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(client)
        self.assertIs(type(caught.exception), SimApiError)
        self.assertIn("418", str(caught.exception))


_LIVE = "service:billing@33333333-3333-3333-3333-333333333333-workloads.lumesof.dev"
_MISSING = "service:ghost@33333333-3333-3333-3333-333333333333-workloads.lumesof.dev"
_GONE = "service:retired@33333333-3333-3333-3333-333333333333-workloads.lumesof.dev"
_LIVE_UUID = uuid.UUID("44444444-5555-6666-7777-888888888888")


def _incarnationsBody(*entries: dict[str, Any]) -> dict[str, Any]:
    return {"incarnations": list(entries)}


def _liveEntry(principal: str = _LIVE) -> dict[str, Any]:
    return {"workload_principal": principal, "state": "LIVE", "identity_uuid": str(_LIVE_UUID)}


class ResolveWorkloadIncarnationsClientTest(IsolatedAsyncioTestCase):
    """`HttpxSimApiClient.async_resolveWorkloadIncarnations` (SIM design §5):
    the route, the body, the answer, and the certify routes' status mapping."""

    def setUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

    def _clientFor(
        self, responder: Callable[[httpx.Request], httpx.Response]
    ) -> tuple[HttpxSimApiClient, _Recorder]:
        recorder = _Recorder(responder)
        httpxClient = httpx.AsyncClient(
            base_url=_BASE_URL, transport=httpx.MockTransport(recorder)
        )
        self.addAsyncCleanup(httpxClient.aclose)
        return HttpxSimApiClient(base_url=_BASE_URL, client=httpxClient), recorder

    def _answering(self, status: int, body: Any = None) -> HttpxSimApiClient:
        client, _ = self._clientFor(
            lambda request: (
                httpx.Response(status) if body is None else httpx.Response(status, json=body)
            )
        )
        return client

    async def _async_resolve(
        self, client: HttpxSimApiClient, *principals: str
    ) -> list[WorkloadIncarnation]:
        return await client.async_resolveWorkloadIncarnations(
            bearer_token=_TOKEN,
            request=ResolveWorkloadIncarnationsRequest(
                workload_principals=principals or (_LIVE,)
            ),
        )

    async def test_postsThePrincipalsInOrderAsTokenBasic(self) -> None:
        body = _incarnationsBody(
            _liveEntry(),
            {"workload_principal": _MISSING, "state": "NOT_FOUND"},
            _liveEntry(),
        )
        client, recorder = self._clientFor(lambda request: httpx.Response(200, json=body))

        await self._async_resolve(client, _LIVE, _MISSING, _LIVE)

        request = recorder.only
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, "/v1/workload-incarnations/resolve")
        self.assertEqual(request.path, RESOLVE_WORKLOAD_INCARNATIONS_PATH)
        self.assertEqual(request.authorization, [_tokenBasic(_TOKEN)])
        self.assertEqual(request.body, {"workload_principals": [_LIVE, _MISSING, _LIVE]})

    async def test_twoHundredParsesEachStateAndTheLiveUuid(self) -> None:
        client = self._answering(
            200,
            _incarnationsBody(
                {"workload_principal": _GONE, "state": "NOT_ACTIVE"},
                _liveEntry(),
                {"workload_principal": _MISSING, "state": "NOT_FOUND"},
            ),
        )

        answered = await self._async_resolve(client, _GONE, _LIVE, _MISSING)

        self.assertEqual(
            answered,
            [
                WorkloadIncarnation(_GONE, WorkloadIncarnationState.NOT_ACTIVE),
                WorkloadIncarnation(_LIVE, WorkloadIncarnationState.LIVE, _LIVE_UUID),
                WorkloadIncarnation(_MISSING, WorkloadIncarnationState.NOT_FOUND),
            ],
        )

    async def test_aMalformedTwoHundredIsAPlainSimApiError(self) -> None:
        """Any `200` that is not one well-formed answer per requested
        principal, in request order, is refused rather than half-read: the
        Security Controller pins what it reads here."""
        malformed = {
            "not JSON": None,
            "not an object": [_liveEntry()],
            "no incarnations": {},
            "incarnations not a list": {"incarnations": _liveEntry()},
            "an entry not an object": _incarnationsBody("LIVE"),
            "no principal": _incarnationsBody({"state": "NOT_FOUND"}),
            "an unknown state": _incarnationsBody({"workload_principal": _LIVE, "state": "ACTIVE"}),
            "LIVE without a uuid": _incarnationsBody({"workload_principal": _LIVE, "state": "LIVE"}),
            "LIVE with a bad uuid": _incarnationsBody(
                {"workload_principal": _LIVE, "state": "LIVE", "identity_uuid": "nope"}
            ),
            "NOT_FOUND with a uuid": _incarnationsBody(
                {"workload_principal": _LIVE, "state": "NOT_FOUND", "identity_uuid": str(_LIVE_UUID)}
            ),
            "too few answers": _incarnationsBody(),
            "too many answers": _incarnationsBody(_liveEntry(), _liveEntry()),
            "another principal": _incarnationsBody(_liveEntry(_MISSING)),
        }
        for name, body in malformed.items():
            with self.subTest(body=name):
                if body is None:
                    client, _ = self._clientFor(
                        lambda request: httpx.Response(200, content=b"not json")
                    )
                else:
                    client = self._answering(200, body)
                with self.assertRaises(SimApiError) as caught:
                    await self._async_resolve(client)
                self.assertIs(type(caught.exception), SimApiError)

    async def test_answersInAnotherOrderAreRefused(self) -> None:
        client = self._answering(
            200,
            _incarnationsBody({"workload_principal": _MISSING, "state": "NOT_FOUND"}, _liveEntry()),
        )
        with self.assertRaises(SimApiError):
            await self._async_resolve(client, _LIVE, _MISSING)

    async def test_refusalsMapAsTheCertifyRoutes(self) -> None:
        """401 and 403 are `Unauthorized` (a whole-request `workload.mintTokens`
        denial is a 403), whatever the body code: the incarnation codes are the
        workload certify route's alone. `NOT_ENROLLED` is `NotEnrolled`; any
        other 409 and a 400 are the plain `SimApiError`; 5xx, 408 and 429 are
        transient."""
        cases = (
            (401, {"code": "UNAUTHORIZED"}, Unauthorized),
            (403, {"code": "FORBIDDEN", "message": "may not workload.mintTokens"}, Unauthorized),
            (403, {"code": "WORKLOAD_NOT_ACTIVE", "message": "m"}, Unauthorized),
            (409, {"code": "NOT_ENROLLED"}, NotEnrolled),
            (409, {"code": "IDENTITY_UUID_MISMATCH", "message": "m"}, SimApiError),
            (400, {"code": "BAD_REQUEST", "message": "not a WORKLOAD"}, SimApiError),
            (404, None, SimApiError),
            (500, None, TransientSimApiError),
            (503, {"code": "UNAVAILABLE"}, TransientSimApiError),
            (408, None, TransientSimApiError),
            (429, None, TransientSimApiError),
        )
        for status, body, expected in cases:
            with self.subTest(status=status, body=body):
                with self.assertRaises(SimApiError) as caught:
                    await self._async_resolve(self._answering(status, body))
                self.assertIs(type(caught.exception), expected)
                if expected is Unauthorized:
                    # The resolver maps a 403 and a 401 differently.
                    self.assertEqual(caught.exception.status, status)

    async def test_aConnectionFailureIsTransient(self) -> None:
        def _refuse(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        client, _ = self._clientFor(_refuse)
        with self.assertRaises(TransientSimApiError):
            await self._async_resolve(client)


if __name__ == "__main__":
    unittest.main()
