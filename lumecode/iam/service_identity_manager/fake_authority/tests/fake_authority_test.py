"""The fake identity authority, driven the way a cluster drives it.

Nothing is stubbed. A real uvicorn server binds a real UNIX domain socket, the
real `HttpxSimApiClient` the Security Controller uses in production dials it,
and the real `FakeSimApi` behind it parses real CSRs and issues real X.509
certificates under a real Ed25519 root key this test generates.

The Service Identity Manager behaviour is not restated here: it lives in
`//lumecode/iam/service_identity_manager/api/tests/authority_scenarios.py` and
is run by both this suite and the in-process one, so a scenario that answers
differently over HTTP -- a status mapped to the wrong exception, a body the
client cannot read -- fails here and nowhere else.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest import IsolatedAsyncioTestCase
import asyncio
import base64
import logging
import os
import tempfile
import unittest
import uuid

import httpx
import uvicorn
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_public_key,
)

from lumecode.iam.service_identity_manager.api.client import (
    CERTIFY_INFRASTRUCTURE_PATH,
    CERTIFY_WORKLOAD_PATH,
    ENROLL_PATH,
    RESOLVE_WORKLOAD_INCARNATIONS_PATH,
    HttpxSimApiClient,
)
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    CertifyWorkloadKeyRequest,
    IssuedCertificate,
    NotEnrolled,
    ResolveWorkloadIncarnationsRequest,
    RotateSecurityControllerRequest,
    Unauthorized,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
    WorkloadIncarnationState,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_manager.api.tests import authority_scenarios
from lumecode.iam.service_identity_manager.api.tests.identity_audience_fixture import (
    TEST_SERVICES_AUDIENCE,
)
from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.iam.service_identity_manager.fake_authority import fake_authority_main
from lumecode.iam.service_identity_manager.fake_authority.server import (
    ANCHORS_PATH,
    BAD_REQUEST_CODE,
    FakeAuthorityConfig,
    HEALTH_PATH,
    createApp,
)

logger = logging.getLogger(__name__)

# The three variables the authority reads, from the shared test environment,
# whose SIM issuer the shared scenarios mint under (unified design §4.5).
_TOKEN_ENV = testTokenEnv(simIssuer=True, ordinary=True, services=True)
_STARTUP_TIMEOUT_S = 30.0
_POLL_S = 0.02
# Any origin will do over a UDS transport: the socket decides where the request
# goes, and the URL only supplies the path and the Host header.
_ORIGIN = "http://fake-authority.invalid"


_SERVER_LOGGER = "lumecode.iam.service_identity_manager.fake_authority.server"


def _basic(username: str, token: str) -> str:
    """An `Authorization: Basic` value for `username:token`."""
    return "Basic " + base64.b64encode(f"{username}:{token}".encode()).decode()


def _tokenBasic(token: str) -> str:
    """The `_token` Basic value of HTTP token transport design §2."""
    return "Basic " + base64.b64encode(b"_token:" + token.encode()).decode()


def _decoded(basicValue: str) -> str:
    """The `username:token` a well-formed Basic value carries, or "" if it is not one."""
    try:
        return base64.b64decode(basicValue.removeprefix("Basic "), validate=True).decode()
    except ValueError:
        return ""


class ServedAuthorityTest(IsolatedAsyncioTestCase):
    """One server per test, because a restart is what clears the fake's state."""

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._tmpDir = tempfile.TemporaryDirectory(prefix="fake_authority_test_")
        self._socketPath = os.path.join(self._tmpDir.name, "authority.sock")
        self._rootKey = ed25519.Ed25519PrivateKey.generate()
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._server: uvicorn.Server | None = None
        self._serverTask: asyncio.Task | None = None
        self._httpClient: httpx.AsyncClient | None = None
        self._simClient: HttpxSimApiClient | None = None
        await self._async_startServer()

    async def asyncTearDown(self) -> None:
        await self._async_stopServer()
        self._tmpDir.cleanup()

    # ------------------------------------------------------- fixture plumbing

    def _config(self) -> FakeAuthorityConfig:
        """The config the binary builds from its own argv, flags and key file.

        Parsed rather than constructed, so the token environment (SIM's
        issuer and the ordinary and services audiences, the shared test
        environment's) reaches the served `FakeSimApi` by the path a deployed
        pod takes.
        """
        rootKeyPath = os.path.join(self._tmpDir.name, "root.pem")
        with open(rootKeyPath, "wb") as handle:
            handle.write(
                self._rootKey.private_bytes(
                    Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
                )
            )
        return fake_authority_main.buildConfig(
            fake_authority_main.buildParser().parse_args(
                [
                    f"--root-key-path={rootKeyPath}",
                    f"--cluster-id={self._clusterId}",
                    f"--organization-id={self._organizationId}",
                ]
            ),
            environ=_TOKEN_ENV.asEnvironment(),
        )

    async def _async_startServer(self) -> None:
        """Bind a real uvicorn server on this test's socket and dial it."""
        server = uvicorn.Server(
            uvicorn.Config(
                app=createApp(config=self._config()),
                uds=self._socketPath,
                log_level="info",
                access_log=False,
            )
        )
        self._server = server
        self._serverTask = asyncio.create_task(server.serve())

        deadline = asyncio.get_running_loop().time() + _STARTUP_TIMEOUT_S
        while asyncio.get_running_loop().time() < deadline:
            if server.started and os.path.exists(self._socketPath):
                break
            if self._serverTask.done():
                # Surface the startup exception rather than time out on it.
                self._serverTask.result()
                raise RuntimeError("the fake authority exited during startup")
            await asyncio.sleep(_POLL_S)
        else:
            raise RuntimeError("the fake authority did not bind its socket in time")

        self._httpClient = httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=self._socketPath),
            base_url=_ORIGIN,
        )
        self._simClient = HttpxSimApiClient(
            base_url=_ORIGIN, client=self._httpClient
        )

    async def _async_stopServer(self) -> None:
        if self._httpClient is not None:
            await self._httpClient.aclose()
            self._httpClient = None
            self._simClient = None
        if self._server is not None and self._serverTask is not None:
            self._server.should_exit = True
            await asyncio.wait_for(self._serverTask, timeout=10)
            self._server = None
            self._serverTask = None
        if os.path.exists(self._socketPath):
            os.unlink(self._socketPath)

    @property
    def simClient(self) -> HttpxSimApiClient:
        assert self._simClient is not None
        return self._simClient

    @property
    def httpClient(self) -> httpx.AsyncClient:
        assert self._httpClient is not None
        return self._httpClient

    def _now(self) -> datetime:
        return datetime.now(timezone.utc)

    def _harness(self) -> authority_scenarios.SimApiScenarioHarness:
        return authority_scenarios.SimApiScenarioHarness(
            api=self.simClient,
            root_key=self._rootKey,
            cluster_id=self._clusterId,
            organization_id=self._organizationId,
            now=self._now,
            audience=TEST_SERVICES_AUDIENCE,
            # `createApp` builds its `FakeSimApi` with restart recovery on;
            # the scenarios have to be told which authority they are driving.
            recovers_enrollment_from_operational_tokens=True,
        )

    # --------------------------------------------------------- shared scenarios

    def test_everySharedScenarioHasAMethodHere(self) -> None:
        """A scenario the served suite skips is drift this file cannot catch."""
        expected = {f"test_{name}" for name, _ in authority_scenarios.SCENARIOS}
        self.assertTrue(expected)
        self.assertEqual(expected - set(dir(self)), set())

    async def test_freshEnrollCertifiesTheCsrKeyForSeventyTwoHours(self) -> None:
        await authority_scenarios.async_freshEnrollCertifiesTheCsrKeyForSeventyTwoHours(
            self, self._harness()
        )

    async def test_sameCsrReplayReturnsByteIdenticalCertificate(self) -> None:
        await authority_scenarios.async_sameCsrReplayReturnsByteIdenticalCertificate(
            self, self._harness()
        )

    async def test_differentCsrIsRejectedAndLeavesTheStoredCertificate(self) -> None:
        await authority_scenarios.async_differentCsrIsRejectedAndLeavesTheStoredCertificate(
            self, self._harness()
        )

    async def test_csrWithBadSignatureIsAPlainBadRequest(self) -> None:
        await authority_scenarios.async_csrWithBadSignatureIsAPlainBadRequest(
            self, self._harness()
        )

    async def test_aTokenForAnotherClusterCannotEnrollThisOne(self) -> None:
        await authority_scenarios.async_aTokenForAnotherClusterCannotEnrollThisOne(
            self, self._harness()
        )

    async def test_enrollWithNoCredentialIsUnauthorized(self) -> None:
        await authority_scenarios.async_enrollWithNoCredentialIsUnauthorized(
            self, self._harness()
        )

    async def test_rotationBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        await authority_scenarios.async_rotationBeforeEnrollmentRaisesNotEnrolled(
            self, self._harness()
        )

    async def test_rotationWithABootstrapScopedTokenIsUnauthorized(self) -> None:
        await authority_scenarios.async_rotationWithABootstrapScopedTokenIsUnauthorized(
            self, self._harness()
        )

    async def test_rotationAfterEnrollmentCertifiesTheNewKey(self) -> None:
        await authority_scenarios.async_rotationAfterEnrollmentCertifiesTheNewKey(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyIsIdempotentAndSixHours(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyIsIdempotentAndSixHours(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyRefusesABootstrapScopedToken(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyRefusesABootstrapScopedToken(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyRefusesANonWorkloadPrincipal(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyRefusesANonWorkloadPrincipal(
            self, self._harness()
        )

    async def test_certifyInfrastructureKeyRejectsAForeignPrincipal(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRejectsAForeignPrincipal(
            self, self._harness()
        )

    async def test_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled(
        self,
    ) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled(
            self, self._harness()
        )

    async def test_certifyInfrastructureKeyRefusesABootstrapScopedToken(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRefusesABootstrapScopedToken(
            self, self._harness()
        )

    async def test_certifyInfrastructureKeyRefusesANonClusterPrincipal(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRefusesANonClusterPrincipal(
            self, self._harness()
        )

    async def test_certifyInfrastructureKeyRefusesTheClustersOwnSecurityController(
        self,
    ) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRefusesTheClustersOwnSecurityController(
            self, self._harness()
        )

    async def test_certifyInfrastructureKeyAdmitsOnlyNamedPrincipals(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyAdmitsOnlyNamedPrincipals(
            self, self._harness()
        )

    async def test_fleetAudienceTokenIsRefusedOnEveryClusterRoute(self) -> None:
        await authority_scenarios.async_fleetAudienceTokenIsRefusedOnEveryClusterRoute(
            self, self._harness()
        )

    async def test_aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey(self) -> None:
        await authority_scenarios.async_aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey(
            self, self._harness()
        )

    async def test_rotationRefusesAKeyCertifiedBefore(self) -> None:
        await authority_scenarios.async_rotationRefusesAKeyCertifiedBefore(
            self, self._harness()
        )

    async def test_anIdempotencyKeyReusedWithADifferentCsrIsRefused(self) -> None:
        await authority_scenarios.async_anIdempotencyKeyReusedWithADifferentCsrIsRefused(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyNamingItsIncarnationCertifiesIt(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyNamingItsIncarnationCertifiesIt(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive(
            self, self._harness()
        )

    async def test_aLiveIncarnationAfterADeletedOneMustBeNamed(self) -> None:
        await authority_scenarios.async_aLiveIncarnationAfterADeletedOneMustBeNamed(
            self, self._harness()
        )

    async def test_aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive(self) -> None:
        await authority_scenarios.async_aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersTheLiveIncarnation(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersTheLiveIncarnation(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesABootstrapScopedToken(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesABootstrapScopedToken(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersNotActiveForADeletedName(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersNotActiveForADeletedName(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization(
            self, self._harness()
        )

    # --------------------------------------------------------- HTTP-only rules

    async def test_aSimRouteWithNoAuthorizationHeaderIs401(self) -> None:
        """The header, not the token: no `Authorization` at all is still 401.

        The shared scenarios present a credential the authority rejects, which
        exercises the fake's own check. This exercises the server's, which is
        the one thing on the SIM path that has no in-process counterpart: a
        request that never reaches `FakeSimApi`.
        """
        key = ed25519.Ed25519PrivateKey.generate()
        principal = authority_scenarios.securityControllerPrincipal(self._clusterId)
        body = {
            "cluster_id": str(self._clusterId),
            "csr_der": base64.b64encode(
                authority_scenarios.buildCsr(key, principal)
            ).decode("ascii"),
        }

        response = await self.httpClient.post(ENROLL_PATH, json=body)
        self.assertEqual(response.status_code, 401)

        malformed = await self.httpClient.post(
            ENROLL_PATH, json=body, headers={"Authorization": "Basic bm90YmVhcmVy"}
        )
        self.assertEqual(malformed.status_code, 401)

    async def test_aRefusalAnswersTheStatusTheAuthorityRaisedItWith(self) -> None:
        """SIM design §12, over HTTP: a valid bearer `FakeSimApi` refuses by
        policy -- a bootstrap-scoped token off enroll -- is `403 FORBIDDEN`, as
        the real frontend answers it, and a bearer it cannot verify is still
        `401 UNAUTHORIZED`. The Security Controller's resolver reads the two
        differently, so the served authority must not fold them."""
        harness = self._harness()
        await harness.async_enrollThisCluster()
        bootstrap = harness.bootstrapToken()
        principal = harness.servicePrincipal("reporting")

        for path, body in (
            (
                RESOLVE_WORKLOAD_INCARNATIONS_PATH,
                {"workload_principals": [principal]},
            ),
            (
                CERTIFY_WORKLOAD_PATH,
                self._workloadBody(
                    ed25519.Ed25519PrivateKey.generate(), principal, "refusal-1"
                ),
            ),
        ):
            with self.subTest(path=path):
                forbidden = await self._async_post(
                    path, body, [f"Bearer {bootstrap}"]
                )
                self.assertEqual(forbidden.status_code, 403, forbidden.text)
                self.assertEqual(forbidden.json()["code"], "FORBIDDEN")

                unverified = await self._async_post(
                    path, body, ["Bearer not-a-token-this-authority-signed"]
                )
                self.assertEqual(unverified.status_code, 401, unverified.text)
                self.assertEqual(unverified.json()["code"], "UNAUTHORIZED")

    # ------------------------- `_token` Basic (HTTP token transport §9 step 1)

    def _enrollBody(self, key: ed25519.Ed25519PrivateKey) -> dict:
        principal = authority_scenarios.securityControllerPrincipal(self._clusterId)
        return {
            "cluster_id": str(self._clusterId),
            "csr_der": base64.b64encode(
                authority_scenarios.buildCsr(key, principal)
            ).decode("ascii"),
        }

    @staticmethod
    def _workloadBody(
        key: ed25519.Ed25519PrivateKey, principal: str, idempotencyKey: str
    ) -> dict:
        return {
            "workload_principal": principal,
            "csr_der": base64.b64encode(
                authority_scenarios.buildCsr(key, principal)
            ).decode("ascii"),
            "idempotency_key": idempotencyKey,
        }

    async def _async_post(
        self, path: str, body: dict, authorization: list[str]
    ) -> httpx.Response:
        """A cluster route carrying exactly these `Authorization` values, in order."""
        return await self.httpClient.post(
            path,
            json=body,
            headers=[("Authorization", value) for value in authorization],
        )

    async def test_enrollAndCertifyTakeATokenBasicTokenExactlyAsBearer(self) -> None:
        """Enroll and a second cluster route accept `_token` Basic.

        Each answer is checked against the same request under `Bearer`: the
        enroll replay and the idempotent certify return byte-identical
        certificates, so both schemes reached `FakeSimApi` with the same token.
        """
        harness = self._harness()
        key = ed25519.Ed25519PrivateKey.generate()
        bootstrap = harness.bootstrapToken()

        enrolled = await self._async_post(
            ENROLL_PATH, self._enrollBody(key), [_tokenBasic(bootstrap)]
        )

        self.assertEqual(enrolled.status_code, 200, enrolled.text)
        certificate = base64.b64decode(enrolled.json()["certificate_der"])
        self.assertEqual(
            authority_scenarios.certificatePrincipal(certificate), harness.principal
        )
        self.assertEqual(
            authority_scenarios.certifiedPublicKeyRaw(certificate),
            key.public_key().public_bytes_raw(),
        )
        replay = await self._async_post(
            ENROLL_PATH, self._enrollBody(key), [f"Bearer {bootstrap}"]
        )
        self.assertEqual(replay.status_code, 200, replay.text)
        self.assertEqual(replay.json(), enrolled.json())

        operational = harness.accessToken()
        serviceKey = ed25519.Ed25519PrivateKey.generate()
        servicePrincipal = harness.servicePrincipal("reporting")
        body = self._workloadBody(serviceKey, servicePrincipal, "reporting-basic-1")
        certified = await self._async_post(
            CERTIFY_WORKLOAD_PATH, body, [_tokenBasic(operational)]
        )
        self.assertEqual(certified.status_code, 200, certified.text)
        self.assertEqual(
            authority_scenarios.certificatePrincipal(
                base64.b64decode(certified.json()["certificate_der"])
            ),
            servicePrincipal,
        )
        again = await self._async_post(
            CERTIFY_WORKLOAD_PATH, body, [f"Bearer {operational}"]
        )
        self.assertEqual(again.status_code, 200, again.text)
        self.assertEqual(again.json(), certified.json())

    async def test_aRefusedBasicCredentialIs401BeforeTheAuthority(self) -> None:
        """Every credential the strict parser refuses is today's missing-token `401`.

        Each carries a valid token, so a reader that let any through would
        enroll the first CSR (or certify); the server's own log line shows the
        header was refused before `FakeSimApi` saw it, and the later enroll of
        a different key succeeding shows nothing was enrolled.
        """
        harness = self._harness()
        bootstrap = harness.bootstrapToken()
        operational = harness.accessToken()
        servicePrincipal = harness.servicePrincipal("reporting")
        enrollBody = self._enrollBody(ed25519.Ed25519PrivateKey.generate())
        workloadBody = self._workloadBody(
            ed25519.Ed25519PrivateKey.generate(), servicePrincipal, "refused-1"
        )

        def refusals(token: str) -> dict[str, list[str]]:
            return {
                "username token": [_basic("token", token)],
                "malformed base64": ["Basic %%%%"],
                "empty token": [_basic("_token", "")],
                "Basic then Bearer": [_tokenBasic(token), f"Bearer {token}"],
                "Bearer then Basic": [f"Bearer {token}", _tokenBasic(token)],
                "Bearer then bare Basic": [f"Bearer {token}", "Basic"],
                "two _token Basic": [_tokenBasic(token), _tokenBasic(token)],
            }

        async def async_assertRefused(path: str, body: dict, token: str) -> None:
            for name, authorization in refusals(token).items():
                with self.subTest(path=path, case=name):
                    with self.assertLogs(_SERVER_LOGGER, level="INFO") as logs:
                        response = await self._async_post(path, body, authorization)
                    self.assertEqual(response.status_code, 401, response.text)
                    self.assertEqual(response.json(), {"code": "UNAUTHORIZED"})
                    self.assertIn(
                        "no usable token was presented", "\n".join(logs.output)
                    )
                    # Neither the token nor a bare Basic credential carrying
                    # it reached any log line.
                    secrets = [token] + [
                        value.removeprefix("Basic ")
                        for value in authorization
                        if value.startswith("Basic ") and token in _decoded(value)
                    ]
                    for line in logs.output:
                        for secret in secrets:
                            self.assertNotIn(secret, line)

        await async_assertRefused(ENROLL_PATH, enrollBody, bootstrap)

        # A different key enrolls fresh: no refused request enrolled the first.
        otherKey = ed25519.Ed25519PrivateKey.generate()
        enrolled = await self._async_post(
            ENROLL_PATH, self._enrollBody(otherKey), [_tokenBasic(bootstrap)]
        )
        self.assertEqual(enrolled.status_code, 200, enrolled.text)
        self.assertEqual(
            authority_scenarios.certifiedPublicKeyRaw(
                base64.b64decode(enrolled.json()["certificate_der"])
            ),
            otherKey.public_key().public_bytes_raw(),
        )

        await async_assertRefused(CERTIFY_WORKLOAD_PATH, workloadBody, operational)

    async def test_twoBearerHeadersUseTheFirst(self) -> None:
        """Unchanged from before `_token` Basic: of two `Bearer` values the first is read.

        sim-api refuses two `Authorization` headers outright; this is the one
        place the fake still differs from it on `Bearer`, until step 4.
        """
        harness = self._harness()
        bootstrap = harness.bootstrapToken()
        # Valid, but for another cluster: `FakeSimApi` refuses it by policy,
        # which is a `403` (SIM design §12).
        foreign = harness.bootstrapToken(cluster_id=uuid.uuid4())
        key = ed25519.Ed25519PrivateKey.generate()

        foreignFirst = await self._async_post(
            ENROLL_PATH, self._enrollBody(key), [f"Bearer {foreign}", f"Bearer {bootstrap}"]
        )
        self.assertEqual(foreignFirst.status_code, 403, foreignFirst.text)

        ownFirst = await self._async_post(
            ENROLL_PATH, self._enrollBody(key), [f"Bearer {bootstrap}", f"Bearer {foreign}"]
        )
        self.assertEqual(ownFirst.status_code, 200, ownFirst.text)

    async def test_aPrincipalOfTheWrongKindIs400WithACode(self) -> None:
        """The kind refusals on the wire: `400` with `BAD_REQUEST`, not `401`.

        The client folds every unexpected status into a plain `SimApiError`,
        so the shared kind scenarios cannot tell a `400` from, say, a `404`.
        This reads the status and the body the server actually sends.
        """
        harness = self._harness()
        await harness.async_enrollThisCluster()
        operational = harness.accessToken()
        key = ed25519.Ed25519PrivateKey.generate()
        cases = (
            (
                CERTIFY_WORKLOAD_PATH,
                "workload_principal",
                harness.infrastructurePrincipal("reporting"),
            ),
            (
                CERTIFY_WORKLOAD_PATH,
                "workload_principal",
                f"service:impersonator@{uuid.uuid4()}-connection.lumesof.dev",
            ),
            (
                CERTIFY_INFRASTRUCTURE_PATH,
                "target_principal",
                f"service:flow-server@{self._organizationId}-workloads.lumesof.dev",
            ),
        )

        for path, field, principal in cases:
            with self.subTest(path=path, principal=principal):
                response = await self.httpClient.post(
                    path,
                    json={
                        field: principal,
                        "csr_der": base64.b64encode(
                            authority_scenarios.buildCsr(key, principal)
                        ).decode("ascii"),
                        "idempotency_key": "kind-refusal-1",
                    },
                    headers={"Authorization": f"Bearer {operational}"},
                )
                self.assertEqual(response.status_code, 400)
                self.assertEqual(response.json()["code"], BAD_REQUEST_CODE)

    async def test_aNonCanonicalSelectorIs400WithACode(self) -> None:
        """`expected_identity_uuid` must be canonical, as SIM requires (SIM
        design §4): an upper-cased UUID is `400 BAD_REQUEST`, as other
        malformed input is; the same UUID lower-cased is read, and, not the
        incarnation this authority holds, is the `409` mismatch. The principal
        is certified once first, so the authority holds its UUID: one it holds
        none for would adopt the selector instead."""
        harness = self._harness()
        await harness.async_enrollThisCluster()
        operational = harness.accessToken()
        principal = harness.servicePrincipal("reporting")
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=authority_scenarios.buildCsr(
                    ed25519.Ed25519PrivateKey.generate(), principal
                ),
                idempotency_key="selector-canonical-0",
            ),
        )
        selector = str(uuid.uuid4())

        def body(value: str) -> dict:
            return {
                "workload_principal": principal,
                "csr_der": base64.b64encode(
                    authority_scenarios.buildCsr(ed25519.Ed25519PrivateKey.generate(), principal)
                ).decode("ascii"),
                "idempotency_key": "selector-canonical-1",
                "expected_identity_uuid": value,
            }

        upper = await self.httpClient.post(
            CERTIFY_WORKLOAD_PATH,
            json=body(selector.upper()),
            headers={"Authorization": f"Bearer {operational}"},
        )
        self.assertEqual(upper.status_code, 400, upper.text)
        self.assertEqual(upper.json()["code"], BAD_REQUEST_CODE)
        self.assertIn("expected_identity_uuid", upper.json()["message"])

        lower = await self.httpClient.post(
            CERTIFY_WORKLOAD_PATH,
            json=body(selector),
            headers={"Authorization": f"Bearer {operational}"},
        )
        self.assertEqual(lower.status_code, 409, lower.text)
        self.assertEqual(lower.json()["code"], "IDENTITY_UUID_MISMATCH")

    async def test_theResolveRouteReadsItsBodyAndTokenAsTheCertifyRoutes(self) -> None:
        """Security Controller design §8.7: the resolve route answers as
        `api/client.py` reads it -- `LIVE` for any canonical WORKLOAD
        principal, with the UUID this authority certifies it with -- takes
        `_token` Basic, and refuses a missing token `401` and a body that is
        not a list of non-empty strings `400 BAD_REQUEST`."""
        harness = self._harness()
        await harness.async_enrollThisCluster()
        operational = harness.accessToken()
        live = harness.servicePrincipal("reporting")
        uncertified = harness.servicePrincipal("never-certified")
        certified = await self._async_post(
            CERTIFY_WORKLOAD_PATH,
            self._workloadBody(ed25519.Ed25519PrivateKey.generate(), live, "resolve-route-1"),
            [_tokenBasic(operational)],
        )
        self.assertEqual(certified.status_code, 200, certified.text)
        identityUuid = authority_scenarios.certifiedIdentityUuid(
            base64.b64decode(certified.json()["certificate_der"])
        )

        answered = await self._async_post(
            RESOLVE_WORKLOAD_INCARNATIONS_PATH,
            {"workload_principals": [live, uncertified]},
            [_tokenBasic(operational)],
        )

        self.assertEqual(answered.status_code, 200, answered.text)
        liveAnswer, uncertifiedAnswer = answered.json()["incarnations"]
        self.assertEqual(
            liveAnswer,
            {"workload_principal": live, "state": "LIVE", "identity_uuid": str(identityUuid)},
        )
        # Trusted although never certified; the UUID answered is the one a
        # certification then carries.
        self.assertEqual(
            set(uncertifiedAnswer), {"workload_principal", "state", "identity_uuid"}
        )
        self.assertEqual(uncertifiedAnswer["state"], "LIVE")
        later = await self._async_post(
            CERTIFY_WORKLOAD_PATH,
            self._workloadBody(
                ed25519.Ed25519PrivateKey.generate(), uncertified, "resolve-route-2"
            ),
            [_tokenBasic(operational)],
        )
        self.assertEqual(later.status_code, 200, later.text)
        self.assertEqual(
            str(
                authority_scenarios.certifiedIdentityUuid(
                    base64.b64decode(later.json()["certificate_der"])
                )
            ),
            uncertifiedAnswer["identity_uuid"],
        )
        unauthenticated = await self.httpClient.post(
            RESOLVE_WORKLOAD_INCARNATIONS_PATH, json={"workload_principals": [live]}
        )
        self.assertEqual(unauthenticated.status_code, 401, unauthenticated.text)
        for body in (
            {},
            {"workload_principals": live},
            {"workload_principals": [live, 7]},
            {"workload_principals": [""]},
        ):
            with self.subTest(body=body):
                refused = await self._async_post(
                    RESOLVE_WORKLOAD_INCARNATIONS_PATH, body, [f"Bearer {operational}"]
                )
                self.assertEqual(refused.status_code, 400, refused.text)
                self.assertEqual(refused.json()["code"], BAD_REQUEST_CODE)

    async def test_healthAnswersWithoutAnyCredential(self) -> None:
        response = await self.httpClient.get(HEALTH_PATH)
        self.assertEqual(response.status_code, 200)

    async def test_anchorsServeTheRootPublicKeyAsPem(self) -> None:
        """`lumectl` writes this body into `sim-anchors.pem` verbatim."""
        response = await self.httpClient.get(ANCHORS_PATH)
        self.assertEqual(response.status_code, 200)

        anchor = load_pem_public_key(response.text.encode("ascii"))
        self.assertIsInstance(anchor, ed25519.Ed25519PublicKey)
        self.assertEqual(
            anchor.public_bytes_raw(),
            self._rootKey.public_key().public_bytes_raw(),
        )

    # ------------------------------------------------------ restart semantics

    async def test_aRestartKeepsTheAnchorsAndRotatesOnItsOwnOperationalToken(
        self,
    ) -> None:
        """The behaviour the README promises: state is forgotten, identity is not.

        A restarted authority holds the same root key, so the anchors a cluster
        pinned at deploy still verify what it issues. It holds none of the
        state, so on its own it does not know this cluster ever enrolled -- and
        the Security Controller never re-enrolls, because `enrollment.py`
        short-circuits to `ALREADY_ENROLLED` once a certificate is on disk. The
        operational token the Security Controller still holds is what closes
        that gap: it is signed under this root, over a delegation certificate
        this root issued, so the restarted authority recognises it as its own
        work and restores the enrollment from it. Rotation then succeeds, over
        the *new* CSR, which is the whole point -- a rescheduled pod must not
        leave the cluster unable to renew.
        """
        key = ed25519.Ed25519PrivateKey.generate()
        harness = self._harness()
        csrDer = authority_scenarios.buildCsr(key, harness.principal)
        before = await harness.async_enroll(
            token=harness.bootstrapToken(), csr_der=csrDer
        )
        # Minted before the restart, exactly as the Security Controller's is.
        operationalToken = harness.accessToken()

        await self._async_stopServer()
        await self._async_startServer()
        restarted = self._harness()

        replacementKey = ed25519.Ed25519PrivateKey.generate()
        rotated = await restarted.api.async_rotateSecurityController(
            bearer_token=operationalToken,
            request=RotateSecurityControllerRequest(
                cluster_id=self._clusterId,
                csr_der=authority_scenarios.buildCsr(
                    replacementKey, harness.principal
                ),
            ),
        )

        self.assertEqual(
            authority_scenarios.certifiedPublicKeyRaw(rotated.certificate_der),
            replacementKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(
            authority_scenarios.certificatePrincipal(rotated.certificate_der),
            harness.principal,
        )
        self.assertEqual(rotated.expires_at - rotated.issued_at, timedelta(hours=72))
        self.assertGreaterEqual(rotated.issued_at, before.issued_at)
        # Same root key, so the anchors a cluster already pinned still hold.
        anchors = await self.httpClient.get(ANCHORS_PATH)
        self.assertEqual(
            load_pem_public_key(anchors.text.encode("ascii")).public_bytes_raw(),
            self._rootKey.public_key().public_bytes_raw(),
        )

    async def test_aRestartCertifiesAServiceKeyOnItsOwnOperationalToken(
        self,
    ) -> None:
        """Certification recovers the same way rotation does.

        Renewal is not the only thing a forgotten enrollment would break: every
        workload the Security Controller certifies goes through the same
        `NOT_ENROLLED` gate, so a restart that recovered only for `rotate`
        would still stop new jobs from getting certificates.
        """
        harness = self._harness()
        await harness.async_enrollThisCluster()
        operationalToken = harness.accessToken()

        await self._async_stopServer()
        await self._async_startServer()
        restarted = self._harness()

        serviceKey = ed25519.Ed25519PrivateKey.generate()
        servicePrincipal = restarted.servicePrincipal("reporting")
        issued = await restarted.api.async_certifyWorkloadKey(
            bearer_token=operationalToken,
            request=CertifyWorkloadKeyRequest(
                workload_principal=servicePrincipal,
                csr_der=authority_scenarios.buildCsr(serviceKey, servicePrincipal),
                idempotency_key="reporting-generation-1",
            ),
        )

        self.assertEqual(
            authority_scenarios.certificatePrincipal(issued.certificate_der),
            servicePrincipal,
        )
        self.assertEqual(issued.expires_at - issued.issued_at, timedelta(hours=6))

    async def test_aRestartKeepsAPinnedWorkloadsIdentityUuid(self) -> None:
        """A workload's renewal after a restart certifies the UUID it was pinned to.

        The Security Controller names the UUID it pinned on every
        certification and ends the row for good on `IDENTITY_UUID_MISMATCH`
        (Security Controller design §8.3, *Pin* and *End*). The restarted
        authority holds no UUID for the workload, so it adopts the one named,
        certifies it, answers it on resolve, and refuses any other from then
        on -- rather than drawing a fresh UUID and ending every running job's
        identity.
        """
        harness = self._harness()
        await harness.async_enrollThisCluster()
        operationalToken = harness.accessToken()
        servicePrincipal = harness.servicePrincipal("reporting")
        before = await harness.api.async_certifyWorkloadKey(
            bearer_token=operationalToken,
            request=CertifyWorkloadKeyRequest(
                workload_principal=servicePrincipal,
                csr_der=authority_scenarios.buildCsr(
                    ed25519.Ed25519PrivateKey.generate(), servicePrincipal
                ),
                idempotency_key="reporting-generation-1",
            ),
        )
        pinned = authority_scenarios.certifiedIdentityUuid(before.certificate_der)

        await self._async_stopServer()
        await self._async_startServer()
        restarted = self._harness()

        renewed = await restarted.api.async_certifyWorkloadKey(
            bearer_token=operationalToken,
            request=CertifyWorkloadKeyRequest(
                workload_principal=servicePrincipal,
                csr_der=authority_scenarios.buildCsr(
                    ed25519.Ed25519PrivateKey.generate(), servicePrincipal
                ),
                idempotency_key="reporting-generation-2",
                expected_identity_uuid=pinned,
            ),
        )
        self.assertEqual(
            authority_scenarios.certifiedIdentityUuid(renewed.certificate_der), pinned
        )
        self.assertEqual(
            authority_scenarios.certificatePrincipal(renewed.certificate_der),
            servicePrincipal,
        )

        with self.assertRaises(WorkloadIncarnationEnded) as caught:
            await restarted.api.async_certifyWorkloadKey(
                bearer_token=operationalToken,
                request=CertifyWorkloadKeyRequest(
                    workload_principal=servicePrincipal,
                    csr_der=authority_scenarios.buildCsr(
                        ed25519.Ed25519PrivateKey.generate(), servicePrincipal
                    ),
                    idempotency_key="reporting-generation-3",
                    expected_identity_uuid=uuid.uuid4(),
                ),
            )
        self.assertEqual(
            caught.exception.code, WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH
        )

        resolved = await restarted.api.async_resolveWorkloadIncarnations(
            bearer_token=operationalToken,
            request=ResolveWorkloadIncarnationsRequest(
                workload_principals=(servicePrincipal,)
            ),
        )
        self.assertEqual(
            resolved,
            [
                WorkloadIncarnation(
                    workload_principal=servicePrincipal,
                    state=WorkloadIncarnationState.LIVE,
                    identity_uuid=pinned,
                )
            ],
        )

    async def test_aRestartWithoutRecoveryLeavesTheClusterNotEnrolled(self) -> None:
        """What the recovery is worth, stated as the failure it prevents.

        The same server, the same restart, the same pre-restart operational
        token -- with `recover_enrollment_from_operational_tokens` off, which
        is what `FakeSimApi` does for every in-process caller. Rotation is
        refused, and since the Security Controller never re-enrolls, that
        refusal is permanent. This is the falsification of the two tests above
        kept as a test, because the interesting half of a flag is the half that
        is not shipped.
        """
        key = ed25519.Ed25519PrivateKey.generate()
        harness = self._harness()
        await harness.async_enroll(
            token=harness.bootstrapToken(),
            csr_der=authority_scenarios.buildCsr(key, harness.principal),
        )
        operationalToken = harness.accessToken()

        # A restart *is* a fresh `FakeSimApi` over the same root key with the
        # cluster registered again -- which is what `createApp` builds. The
        # only difference here is the flag, so this isolates it.
        strictSim = FakeSimApi(
            clock=self._now, issuer_key=self._rootKey, token_env=_TOKEN_ENV
        )
        strictSim.registerCluster(self._clusterId, self._organizationId)

        with self.assertRaises(NotEnrolled):
            await strictSim.async_rotateSecurityController(
                bearer_token=operationalToken,
                request=RotateSecurityControllerRequest(
                    cluster_id=self._clusterId,
                    csr_der=authority_scenarios.buildCsr(key, harness.principal),
                ),
            )

    async def test_aTokenUnderAnotherRootIsStillRejectedAfterARestart(self) -> None:
        """Recovery is not a hole: the signature is still the whole of trust.

        A token minted under a root this authority never held names the right
        principal and the right cluster and carries a structurally perfect
        delegation certificate. It is refused, because `_verifyMintedToken`
        runs before any recovery does and checks the leaf against this
        authority's anchor. Nothing about a restart relaxes that.
        """
        foreignRoot = ed25519.Ed25519PrivateKey.generate()
        foreignToken = authority_scenarios.mintAuthorityAccessToken(
            root_key=foreignRoot,
            cluster_id=self._clusterId,
            organization_id=self._organizationId,
            now=self._now(),
            audience=TEST_SERVICES_AUDIENCE,
        )

        await self._async_stopServer()
        await self._async_startServer()

        with self.assertRaises(Unauthorized):
            await self.simClient.async_rotateSecurityController(
                bearer_token=foreignToken,
                request=RotateSecurityControllerRequest(
                    cluster_id=self._clusterId,
                    csr_der=authority_scenarios.buildCsr(
                        ed25519.Ed25519PrivateKey.generate(),
                        authority_scenarios.securityControllerPrincipal(
                            self._clusterId
                        ),
                    ),
                ),
            )
        # And the cluster is still un-enrolled, which a bootstrap enroll with a
        # brand-new key proves: had the foreign token recovered anything, this
        # would be `AlreadyCertifiedDifferentCsr` instead.
        harness = self._harness()
        enrollmentKey = ed25519.Ed25519PrivateKey.generate()
        issued = await harness.async_enroll(
            token=harness.bootstrapToken(),
            csr_der=authority_scenarios.buildCsr(enrollmentKey, harness.principal),
        )
        self.assertEqual(
            authority_scenarios.certifiedPublicKeyRaw(issued.certificate_der),
            enrollmentKey.public_key().public_bytes_raw(),
        )

    async def test_aTokenMintedBeforeARestartStillAuthenticatesAfterIt(self) -> None:
        """The point of a file-backed root: credentials outlive the process."""
        token = self._harness().bootstrapToken()
        key = ed25519.Ed25519PrivateKey.generate()

        await self._async_stopServer()
        await self._async_startServer()

        harness = self._harness()
        issued = await harness.async_enroll(
            token=token,
            csr_der=authority_scenarios.buildCsr(key, harness.principal),
        )
        self.assertEqual(
            authority_scenarios.certifiedPublicKeyRaw(issued.certificate_der),
            key.public_key().public_bytes_raw(),
        )
        self.assertEqual(
            issued.expires_at - issued.issued_at, timedelta(hours=72)
        )

    async def _async_restartAndRotate(
        self,
    ) -> tuple[
        authority_scenarios.SimApiScenarioHarness,
        ed25519.Ed25519PrivateKey,
        IssuedCertificate,
    ]:
        """Reach the state a rescheduled pod is actually in.

        Enroll, mint the operational token the Security Controller holds,
        restart the server, and rotate on that token so the authority recovers
        the enrollment. What comes back is the harness for the restarted
        server, the key the recovered certificate now carries, and that
        certificate.
        """
        harness = self._harness()
        await harness.async_enroll(
            token=harness.bootstrapToken(),
            csr_der=authority_scenarios.buildCsr(
                ed25519.Ed25519PrivateKey.generate(), harness.principal
            ),
        )
        operationalToken = harness.accessToken()

        await self._async_stopServer()
        await self._async_startServer()
        restarted = self._harness()

        replacementKey = ed25519.Ed25519PrivateKey.generate()
        rotated = await restarted.api.async_rotateSecurityController(
            bearer_token=operationalToken,
            request=RotateSecurityControllerRequest(
                cluster_id=self._clusterId,
                csr_der=authority_scenarios.buildCsr(
                    replacementKey, restarted.principal
                ),
            ),
        )
        return restarted, replacementKey, rotated

    async def test_enrollReplayAfterRecoveryReturnsTheStoredCertificate(
        self,
    ) -> None:
        """A recovered enrollment keeps the idempotent-replay promise.

        Recovery restores the certificate but not the hash of the CSR that
        produced it -- that hash was never in the token. Without the key
        comparison in `async_enrollSecurityController` the hash-only branch
        would call this replay a second key and answer
        `409 ALREADY_CERTIFIED_DIFFERENT_CSR`, so an `enroll` retried across a
        restart, which the client contract says is safe, would fail. The
        recovered certificate carries the public key, so the CSR asking for
        that same key is the replay and gets the stored certificate back,
        byte for byte.
        """
        restarted, replacementKey, rotated = await self._async_restartAndRotate()

        replayed = await restarted.async_enroll(
            token=restarted.accessToken(),
            csr_der=authority_scenarios.buildCsr(
                replacementKey, restarted.principal
            ),
        )

        self.assertEqual(replayed.certificate_der, rotated.certificate_der)
        self.assertEqual(replayed.issued_at, rotated.issued_at)
        self.assertEqual(replayed.expires_at, rotated.expires_at)
        self.assertEqual(
            authority_scenarios.certifiedPublicKeyRaw(replayed.certificate_der),
            replacementKey.public_key().public_bytes_raw(),
        )

    async def test_enrollWithAnotherKeyAfterRecoveryIsStillRefused(self) -> None:
        """The other half: recovery does not open the commitment back up.

        The cluster really is certified after a recovery, so an `enroll` for a
        key the recovered certificate does not carry must still be refused --
        the key comparison decides a replay, it does not weaken the
        already-certified rule.
        """
        restarted, _replacementKey, _rotated = await self._async_restartAndRotate()

        with self.assertRaises(AlreadyCertifiedDifferentCsr):
            await restarted.async_enroll(
                token=restarted.accessToken(),
                csr_der=authority_scenarios.buildCsr(
                    ed25519.Ed25519PrivateKey.generate(), restarted.principal
                ),
            )


if __name__ == "__main__":
    unittest.main()
