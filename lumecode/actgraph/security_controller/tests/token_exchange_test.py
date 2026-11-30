"""Tests for the token exchange, over a real channel on a UDS.

Everything on the path is real, and the fixture is PR 11's with one thing
added. The security schema's own in-memory PostgreSQL over a UNIX domain
socket; the generated ORM; the real `WorkloadStore`, `SecurityStore`,
`JobAdmitter`, `IdentityObjectManager` and `WorkloadCertifier`; real Ed25519
keys, real PKCS#10 CSRs, real AES-GCM wrapping; a real `Enroller` run and a real
`FlowServerIdentityManager` run, so both the Security Controller's own
certificate and Flow Server's are ones the fake Service Identity Manager
actually issued; a real grpclib server on a UNIX socket and a real client
dialling it; and the real `ServiceIdentityTokenMinter`, whose output is checked
with the real `verifyServiceAccessToken` against the fake SIM's issuer anchor.

The two allowed fakes do the work no local object can: `FakeSimApi` enforces the
Service Identity Manager's state machine, and `FakeKubernetesApi` is the only
way a projected ServiceAccount token exists at all in this suite. A test cannot
assert a token into being reviewable -- `issueProjectedToken` is the only
source, and every TokenReview is answered from that table against the namespace
and ServiceAccount that are still there. That is what makes the audience,
mapping, and invalidation refusals below real refusals rather than asserted
ones. The clock and the sleep are injected. There is no `unittest.mock` here.

Three properties are asserted here and nowhere else:

- the minted `sub` follows the ServiceAccount the API server reported, for two
  identities admitted side by side, and never the other's;
- `FAILED_PRECONDITION` and `PERMISSION_DENIED` are not interchangeable: the
  first says "retry", and the identity that gets it is exactly the one the
  issuance loop has not reached;
- neither the projected token nor the minted token reaches a log record, and
  the success record carries the `jti` of the token the verifier read back,
  plus the Pod name and UID the fake bound the projected token to.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import logging
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from python.runfiles import Runfiles
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabTokenIdentityReferences,
)
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.job_capability_tokens.verifier import readJobCapabilityKeyReference
from lumecode.iam.service_identity_manager.api.contract import (
    CertifyWorkloadKeyRequest,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    DEFAULT_SCOPE,
    InvalidServiceTokenError,
    AudiencePolicy,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.namespace_posture import (
    FLOW_SERVER_SERVICE_ACCOUNT_NAME,
    IDENTITY_TOKEN_AUDIENCE,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    FakeKubernetesApi,
)
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.security_controller import (
    security_controller_api_grpc,
    security_controller_api_pb2,
)
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    flowServerPrincipal,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    FlowServerIdentityConfig,
    FlowServerIdentityManager,
    InfrastructureOutcome,
)
from lumecode.actgraph.security_controller.health_report import (
    OPERATIONAL_TOKEN_LIFETIME,
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.tests.capability_keys_fixture import (
    InProcessCapabilityKeys,
)
from lumecode.actgraph.security_controller.workload.admission import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    AdmissionConfig,
    JobAdmitter,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.certification import (
    CertificationOutcome,
    WorkloadCertifier,
    WorkloadCertifierConfig,
)
from lumecode.actgraph.security_controller.workload.flow_server_api import (
    FlowServerApi,
    SecurityControllerApiService,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.kubernetes_objects import (
    IdentityObjectManager,
)
from lumecode.actgraph.security_controller.workload.store import WorkloadStore
from lumecode.actgraph.security_controller.workload.token_exchange import (
    TOKEN_EXCHANGED_EVENT,
    TOKEN_EXCHANGE_REFUSED_EVENT,
    TokenExchange,
    UnsupportedAudience,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE_TOKEN_REVIEW,
)
from lumecode.actgraph.security_controller.workload.trust import (
    SIM_ANCHORS_FILE_NAME,
    loadTrustMaterial,
)

logger = logging.getLogger(__name__)

_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_CONTROL_NAMESPACE = "lumeflow"
_START = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
_ONE_HOUR_SECONDS = 3600
# The fake Service Identity Manager issues six-hour service certificates, so
# seven hours is past the expiry of every workload certificate this suite
# obtains and short of nothing else the tests depend on.
_PAST_CERTIFICATE_EXPIRY = datetime.timedelta(hours=7)


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[logging.LogRecord] = []
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)
        self.lines.append(f"{self.format(record)} {record.__dict__}")

    def recordForEvent(self, event: str) -> logging.LogRecord | None:
        for record in list(self.records):
            if record.__dict__.get("event") == event:
                return record
        return None


async def _async_noSleep(_seconds: float) -> None:
    return None


class _NextSchemeKeyWrapper:
    """A real wrapper announcing a scheme the rows on disk were not written under.

    The crypto is the real one -- both methods delegate -- so the only reason
    an unwrap through it fails is the scheme name. That is what a Security
    Controller rolled forward onto a second wrap scheme is to rows an older one
    wrote, and it is the only way to produce the mismatch honestly: the
    schema's CHECK constraint permits exactly one scheme name, so no such row
    can be written.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        return self._delegate.unwrap(wrapped)


class _CountingKeyWrapper:
    """The real wrapper, counting every unwrap it is asked for.

    The crypto is the real one; the count is how a test proves a refused
    request never reached a private key.
    """

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate
        self.scheme = delegate.scheme
        self.unwraps = 0

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        self.unwraps += 1
        return self._delegate.unwrap(wrapped)


class TokenExchangeTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="token_exchange_test_")
        self._socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self._socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverOutput: list[str] = []
        self._serverProcess = self._startDbServer()

        self._dbUrl = (
            f"postgresql+asyncpg://postgres@/security_controller?"
            f"host={self._socketDir}&port={self._sqlPort}"
        )
        self._engine = create_async_engine(
            self._dbUrl,
            pool_pre_ping=True,
            poolclass=NullPool,
            connect_args={"ssl": False},
        )
        self._sessionMaker = async_sessionmaker(
            self._engine, expire_on_commit=False, class_=AsyncSession
        )

        self._clock = _MutableClock(_START)
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._userId = uuid.uuid4()
        self._sim = FakeSimApi(
            clock=self._clock, token_env=FAKE_TOKEN_ENV
        )
        self._sim.registerCluster(self._clusterId, self._organizationId)
        self._minter = ServiceIdentityTokenMinter(self._clock, issuer=FAKE_TOKEN_ENV.simIssuer)

        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self._securityStore = SecurityStore(session_maker=self._sessionMaker)
        # Admission pins each identity (design §8.3) through the same SIM, with
        # the credential `async_enrollForReal` obtains.
        self._incarnationResolver = IncarnationResolver(
            sim_api=self._sim,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            minter=self._minter,
            cluster_id=self._clusterId,
            clock=self._clock,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
        )
        self._store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName(
                _CONTROL_NAMESPACE
            ),
        )

        self._signingKey = ed25519.Ed25519PrivateKey.generate()

        self._bootstrapTokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._bootstrapTokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")

        self._logHandler = _CollectingHandler()
        packageLogger = logging.getLogger("lumecode.actgraph.security_controller")
        packageLogger.addHandler(self._logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self._logHandler)

        await self.async_waitForDbReady()
        await self.async_enrollForReal()
        await self.async_certifyFlowServerForReal()

        self._trustDir = self.writeTrustDir()
        self._trustMaterial = loadTrustMaterial(pathlib.Path(self._trustDir))

        self._kubernetes = FakeKubernetesApi()
        self._objectManager = IdentityObjectManager(
            api=self._kubernetes,
            store=self._store,
            control_namespace=_CONTROL_NAMESPACE,
            clock=self._clock,
            sleep=_async_noSleep,
        )
        # The keys the Capability Token Service publishes, behind the real CTS
        # key cache and verifier admission runs through (design §8.6).
        self._capabilityKeys = InProcessCapabilityKeys(
            clock=self._clock,
            published={self.capabilityKeyId(): self._signingKey.public_key()},
        )
        await self._capabilityKeys.async_start()
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._incarnationResolver,
            verifier=self._capabilityKeys.verifier,
            clock=self._clock,
            object_manager=self._objectManager,
        )
        self._certifier = WorkloadCertifier(
            config=WorkloadCertifierConfig(),
            store=self._store,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            minter=self._minter,
            cluster_id=self._clusterId,
            clock=self._clock,
            sleep=_async_noSleep,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            incarnation_resolver=self._incarnationResolver,
        )
        self._exchange = TokenExchange(
            api=self._kubernetes,
            store=self._store,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            minter=self._minter,
            cluster_id=self._clusterId,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            clock=self._clock,
            identity_audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        self._api = FlowServerApi(
            admitter=self._admitter,
            store=self._store,
            kubernetes_api=self._kubernetes,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            exchange=self._exchange,
        )

        self._apiSocketPath = os.path.join(self._socketDir, "api.sock")
        self._apiServer = Server([SecurityControllerApiService(api=self._api)])
        await self._apiServer.start(path=self._apiSocketPath)

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_apiServer"):
            self._apiServer.close()
            await self._apiServer.wait_closed()
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    # ------------------------------------------------------------- the mapping

    async def test_anAdmittedIdentityMintsATokenForItsOwnPrincipal(self) -> None:
        principal, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")

        response = await self.async_mintAccessToken(bearer=projected)

        verified = self.verify(response.token)
        self.assertEqual(str(verified.principal), principal)
        self.assertEqual(verified.audience, frozenset({FAKE_TOKEN_ENV.ordinaryAudience}))
        self.assertEqual(verified.scopes, frozenset({DEFAULT_SCOPE}))
        # Design §8.3: the exchange mints one hour, and the response says when
        # rather than making the caller decode an unverified token to find out.
        self.assertEqual(
            verified.expiresAtUnix - verified.issuedAtUnix, _ONE_HOUR_SECONDS
        )
        self.assertEqual(response.expires_at_unix, verified.expiresAtUnix)

    async def test_flowServersServiceAccountMintsTheFlowServerPrincipal(self) -> None:
        # The second and last branch: Flow Server's own pod, in the control
        # namespace, obtaining the Lumesof token it then presents on admission.
        projected = self.projectToken(
            namespace=_CONTROL_NAMESPACE,
            service_account=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            pod_name="flow-server-0",
        )

        response = await self.async_mintAccessToken(bearer=projected)

        verified = self.verify(response.token)
        self.assertEqual(str(verified.principal), flowServerPrincipal(self._clusterId))
        # And it is minted under the key the stored Flow Server certificate
        # certifies, not under some other row that happens to exist.
        record = await self._securityStore.async_loadInfrastructureIdentity(
            principal=flowServerPrincipal(self._clusterId)
        )
        assert record is not None and record.certificate_der is not None
        expected = self._minter.mintAccessToken(
            private_key=self._wrapper.unwrap(record.wrapped_private_key),
            certificate_der=record.certificate_der,
            subject=flowServerPrincipal(self._clusterId),
            audience=FAKE_TOKEN_ENV.ordinaryAudience,
            lifetime=datetime.timedelta(hours=1),
        )
        self.assertEqual(verified.keyId, self.verify(expected.token).keyId)

    async def test_theMintedSubjectFollowsTheServiceAccount(self) -> None:
        # Two identities admitted side by side. The exchange has no request
        # field with which to name a principal, so the only thing that can
        # decide the subject is the ServiceAccount the API server reported --
        # and each token must come back as its own identity, never the other's.
        firstPrincipal, firstNamespace = await self.async_admitAndCertify("payments")
        secondPrincipal, secondNamespace = await self.async_admitAndCertify("ledger")
        self.assertNotEqual(firstNamespace, secondNamespace)

        first = await self.async_mintAccessToken(
            bearer=self.projectToken(namespace=firstNamespace, pod_name="a-0")
        )
        second = await self.async_mintAccessToken(
            bearer=self.projectToken(namespace=secondNamespace, pod_name="b-0")
        )

        self.assertEqual(str(self.verify(first.token).principal), firstPrincipal)
        self.assertEqual(str(self.verify(second.token).principal), secondPrincipal)
        self.assertNotEqual(firstPrincipal, secondPrincipal)

    # -------------------------------------------------------------- audience

    async def test_anEmptyAudienceMintsTheFleetAudience(self) -> None:
        # Empty is what every caller sent before the field existed, so it must
        # mint exactly what it did: `lumesof.dev`, and nothing else in `aud`.
        # Asking for `lumesof.dev` by name is the same request.
        principal, namespace = await self.async_admitAndCertify("payments")

        for audience in ("", FAKE_TOKEN_ENV.ordinaryAudience):
            response = await self.async_mintAccessToken(
                bearer=self.projectToken(namespace=namespace, pod_name="op-0"),
                audience=audience,
            )
            verified = self.verify(response.token)
            self.assertEqual(str(verified.principal), principal)
            self.assertEqual(verified.audience, frozenset({FAKE_TOKEN_ENV.ordinaryAudience}))
            with self.assertRaises(InvalidServiceTokenError):
                self.verify(
                    response.token,
                    config=ServiceTokenVerifierConfig(
                        audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
                        audience_policy=AudiencePolicy(
                            ordinary=FAKE_TOKEN_ENV.ordinaryAudience,
                            identity=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
                        ),
                        issuer=FAKE_TOKEN_ENV.simIssuer,
                    ),
                )

    async def test_theIdentityAudienceMintsATokenOnlyItsVerifierAccepts(
        self,
    ) -> None:
        # What a workload presents to oidc-grpc to federate outbound (OIDC
        # design §18): the same principal, the identity audience in `aud`, and
        # a token a fleet-audience verifier refuses -- so it cannot be replayed
        # at any ordinary Lumesof service.
        principal, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")

        response = await self.async_mintAccessToken(
            bearer=projected, audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE
        )

        verified = self.verify(
            response.token,
            config=ServiceTokenVerifierConfig(
                audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=FAKE_TOKEN_ENV.ordinaryAudience,
                    identity=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
                ),
                issuer=FAKE_TOKEN_ENV.simIssuer,
            ),
        )
        self.assertEqual(str(verified.principal), principal)
        self.assertEqual(
            verified.audience, frozenset({FAKE_AUTHORITY_IDENTITY_AUDIENCE})
        )
        self.assertEqual(response.expires_at_unix, verified.expiresAtUnix)
        with self.assertRaises(InvalidServiceTokenError):
            self.verify(response.token)
        record = self._logHandler.recordForEvent(TOKEN_EXCHANGED_EVENT)
        assert record is not None
        self.assertEqual(
            record.__dict__.get("audience"), FAKE_AUTHORITY_IDENTITY_AUDIENCE
        )

    async def test_aThirdAudienceIsInvalidArgumentBeforeAnyTokenReview(
        self,
    ) -> None:
        # A perfectly good pod asking for an audience the exchange does not
        # mint. The refusal is about the request, so it must not cost the API
        # server a TokenReview -- the fake records every one it answers.
        # The value is the caller's and arrives unauthenticated, so neither
        # the log nor the gRPC message may carry it back: only its length is
        # recorded. A distinctive value, so a stray echo cannot hide.
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")
        reviewsBefore = self.tokenReviewCount()
        sent = "evil-" + "x" * 64

        message = await self.async_expectStatus(
            bearer=projected,
            status=Status.INVALID_ARGUMENT,
            audience=sent,
        )

        self.assertNotIn(sent, message)
        self.assertIn(FAKE_TOKEN_ENV.ordinaryAudience, message)
        self.assertIn(FAKE_AUTHORITY_IDENTITY_AUDIENCE, message)
        self.assertEqual(self.tokenReviewCount(), reviewsBefore)
        record = self._logHandler.recordForEvent(TOKEN_EXCHANGE_REFUSED_EVENT)
        assert record is not None
        self.assertEqual(record.__dict__.get("reason"), "unsupported_audience")
        self.assertEqual(record.__dict__.get("audience_length"), len(sent))
        self.assertNotIn("audience", record.__dict__)
        self.assertNotIn(sent, repr(record.__dict__))
        # The same pod, the same projected token, a supported audience: minted.
        # So the refusal above was the audience's and nothing else's.
        response = await self.async_mintAccessToken(bearer=projected)
        self.assertEqual(
            self.verify(response.token).audience, frozenset({FAKE_TOKEN_ENV.ordinaryAudience})
        )
        self.assertEqual(self.tokenReviewCount(), reviewsBefore + 1)

    async def test_aThirdAudienceUnwrapsNoKey(self) -> None:
        # Driven on the exchange itself, with the real wrapper counting, so the
        # claim "refused before any key is unwrapped" is measured rather than
        # inferred from the order of the code. Flow Server's own projected
        # token, whose identity is fully certified in the fixture.
        wrapper = _CountingKeyWrapper(delegate=self._wrapper)
        exchange = TokenExchange(
            api=self._kubernetes,
            store=self._store,
            security_store=self._securityStore,
            wrapper=wrapper,
            minter=self._minter,
            cluster_id=self._clusterId,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            clock=self._clock,
            identity_audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        projected = self.projectToken(
            namespace=_CONTROL_NAMESPACE,
            service_account=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            pod_name="flow-server-0",
        )
        reviewsBefore = self.tokenReviewCount()
        sent = "evil-" + "x" * 64

        with self.assertRaises(UnsupportedAudience) as caught:
            await exchange.async_mintForProjectedToken(projected, audience=sent)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertNotIn(sent, str(caught.exception))
        self.assertEqual(wrapper.unwraps, 0)
        self.assertEqual(self.tokenReviewCount(), reviewsBefore)
        record = self._logHandler.recordForEvent(TOKEN_EXCHANGE_REFUSED_EVENT)
        assert record is not None
        self.assertEqual(record.__dict__.get("audience_length"), len(sent))
        self.assertNotIn("audience", record.__dict__)
        self.assertNotIn(sent, repr(record.__dict__))
        # And the same exchange, asked properly, does unwrap and mint. The
        # fleet audience: Flow Server is refused the identity audience.
        minted = await exchange.async_mintForProjectedToken(projected, audience="")
        self.assertEqual(wrapper.unwraps, 1)
        self.assertEqual(
            str(self.verify(minted.token).principal),
            flowServerPrincipal(self._clusterId),
        )

    # ------------------------------------------------- API server outages

    async def async_expectReviewOutage(self, error: Exception) -> dict:
        """Mint while the TokenReview fails with `error`; return the record."""
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")
        self._kubernetes.queueFailure(OPERATION_CREATE_TOKEN_REVIEW, error)
        await self.async_expectStatus(bearer=projected, status=Status.UNAVAILABLE)
        record = self._logHandler.recordForEvent(TOKEN_EXCHANGE_REFUSED_EVENT)
        assert record is not None
        self.assertEqual(record.__dict__.get("reason"), "token_review_unavailable")
        return record.__dict__

    async def test_aReviewAnsweredWithAnErrorStatusRecordsTheStatus(self) -> None:
        record = await self.async_expectReviewOutage(
            KubernetesApiError(
                status=503,
                reason="Unavailable",
                operation=OPERATION_CREATE_TOKEN_REVIEW,
            )
        )
        self.assertEqual(record.get("failure"), "status")
        self.assertEqual(record.get("status"), 503)

    async def test_aReviewThatTimedOutIsRecordedAsATimeout(self) -> None:
        record = await self.async_expectReviewOutage(
            KubernetesApiTimeoutError(
                operation=OPERATION_CREATE_TOKEN_REVIEW, timeoutSeconds=30.0
            )
        )
        self.assertEqual(record.get("failure"), "timeout")
        self.assertIsNone(record.get("status"))

    async def test_aReviewWhoseConnectionFailedIsNotRecordedAsATimeout(
        self,
    ) -> None:
        # The connection failure carries no HTTP status either, so the status
        # alone cannot tell it from a timeout: the record must say which.
        record = await self.async_expectReviewOutage(
            KubernetesApiConnectionError(operation=OPERATION_CREATE_TOKEN_REVIEW)
        )
        self.assertEqual(record.get("failure"), "connection")
        self.assertIsNone(record.get("status"))

    # -------------------------------------------------------------- refusals

    async def test_aProjectedTokenForAnotherAudienceIsRefused(self) -> None:
        _, namespace = await self.async_admitAndCertify("payments")
        # A perfectly good token the cluster projected for something else. If
        # the exchange did not ask for its own audience, this is the token that
        # would let another service's token-taking endpoint mint Lumesof
        # credentials through it.
        projected = self._kubernetes.issueProjectedToken(
            namespace=namespace,
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName="payments-op-0",
            podUid=str(uuid.uuid4()),
            audiences=("some-other-service",),
        )

        await self.async_expectStatus(
            bearer=projected, status=Status.PERMISSION_DENIED
        )

    async def test_aReviewThatDoesNotConfirmTheAudienceIsRefused(self) -> None:
        # An authenticator that is not audience-aware answers `authenticated`
        # true with no audiences: "valid for the API server itself", which is
        # not the `security-controller` audience the exchange asked for.
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")
        answerReview = self._kubernetes.async_createTokenReview

        async def _async_audienceUnawareReview(*, token, audiences):
            review = await answerReview(token=token, audiences=audiences)
            return dataclasses.replace(review, audiences=())

        self._kubernetes.async_createTokenReview = _async_audienceUnawareReview

        await self.async_expectStatus(
            bearer=projected, status=Status.PERMISSION_DENIED
        )

    async def test_aTokenBoundToARemovedIdentityIsRefused(self) -> None:
        # Design §8.3 removal: deleting the namespace invalidates every
        # projected token bound to it, and the API server then answers the
        # review as unauthenticated. The identity row still exists here, so a
        # mapping that trusted the row rather than the review would still mint.
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")
        await self._kubernetes.async_deleteNamespace(name=namespace)

        await self.async_expectStatus(
            bearer=projected, status=Status.PERMISSION_DENIED
        )

    async def test_aControlNamespaceServiceAccountThatIsNotFlowServersIsRefused(
        self,
    ) -> None:
        # The Security Controller's own pod. It sits in the control namespace
        # beside Flow Server, and mapping the namespace rather than the pair
        # would hand it the credential that admits jobs.
        projected = self.projectToken(
            namespace=_CONTROL_NAMESPACE,
            service_account="security-controller",
            pod_name="security-controller-0",
        )

        await self.async_expectStatus(
            bearer=projected, status=Status.PERMISSION_DENIED
        )

    async def test_tokensMintedAfterEachRenewalVerifyAgainstTheNewCertificate(
        self,
    ) -> None:
        """Issuance plus two renewals: three keys, and the exchange follows each swap.

        Every renewal certifies a fresh key (design section 6); after each swap
        a pod's token is minted under the new key and certificate, and a token
        minted before the swap still verifies, since it carries its certificate.
        """
        principal, namespace = await self.async_admitAndCertify("payments")
        midpoint = datetime.timedelta(hours=3)
        keyIds: list[str] = []
        for renewal in range(3):
            if renewal:
                self._clock.advance(midpoint)
                beforeSwap = await self.async_mintAccessToken(
                    bearer=self.projectToken(
                        namespace=namespace, pod_name=f"payments-pre-{renewal}"
                    )
                )
                self.assertEqual(
                    await self._certifier.async_renewOnce(),
                    [(principal, CertificationOutcome.RENEWED)],
                )
                # Minted under the discarded key, and still verifiable.
                self.assertEqual(self.verify(beforeSwap.token).keyId, keyIds[-1])
            row = await self._store.async_loadIdentity(principal=principal)
            assert row is not None and row.certificate_der is not None
            response = await self.async_mintAccessToken(
                bearer=self.projectToken(
                    namespace=namespace, pod_name=f"payments-op-{renewal}"
                )
            )
            verified = self.verify(response.token)
            self.assertEqual(str(verified.principal), principal)
            self.assertEqual(
                verified.keyId, parseDelegationCertificate(row.certificate_der).keyId
            )
            keyIds.append(verified.keyId)

        self.assertEqual(len(set(keyIds)), 3)

    async def test_anIdentityWithoutACertificateIsRetryable(self) -> None:
        # Admitted, namespace created, key committed -- and the issuance loop
        # has not run. The first pod of a cold identity, which §8.3 says must
        # retry rather than fail.
        _, namespace = await self.async_admitJobFor("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")

        message = await self.async_expectStatus(
            bearer=projected, status=Status.FAILED_PRECONDITION
        )
        self.assertIn("retry", message)

    async def test_anExpiredCertificateIsRetryable(self) -> None:
        _, namespace = await self.async_admitAndCertify("payments")
        # The certificate the issuance loop stored is a real six-hour one; past
        # its expiry a token minted under it verifies nowhere, so the exchange
        # must refuse rather than hand out something already dead.
        self._clock.advance(_PAST_CERTIFICATE_EXPIRY)
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")

        message = await self.async_expectStatus(
            bearer=projected, status=Status.FAILED_PRECONDITION
        )
        self.assertIn("retry", message)

    async def test_aStoredCertificateWithoutTheLeafProfileIsRetryable(
        self,
    ) -> None:
        """A row written before the persist sites checked the leaf profile.

        Nothing can write one now -- every persist site refuses -- but rows
        written by an earlier binary are still in the table, and the exchange
        reads them. Before this check the refusal came out of the minter as a
        bare `ValueError`, which reaches the pod as gRPC `UNKNOWN`: a status the
        identity client library has no rule for, over a condition the next
        certification pass clears on its own.

        So it is refused with the same retryable `FAILED_PRECONDITION` an
        identity with no certificate yet gets. The row here is written through
        the real store with a certificate the real fake really issued, with its
        leaf profile knob on -- which is exactly what an old binary would have
        stored.
        """
        principal, namespace = await self.async_admitJobFor("payments")
        await self.async_storeLegacyNonLeafCertificate(principal)
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")

        message = await self.async_expectStatus(
            bearer=projected, status=Status.FAILED_PRECONDITION
        )
        self.assertIn("retry", message)

    async def async_storeLegacyNonLeafCertificate(self, principal: str) -> None:
        """Persist a certificate SIM issued without the leaf profile.

        Every component is the real one -- the real workload store, the real
        `buildCsr` over the identity's own committed key, the real minter for
        the bearer, and `FakeSimApi` issuing under `issueWithoutLeafProfile`.
        Only the certifier is bypassed, because the certifier is now the thing
        that refuses to write this, and the row under test is one written before
        it did.
        """
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        assert identity is not None and identity.certificate_der is not None
        csrDer = buildCsr(
            private_key=self._wrapper.unwrap(record.wrapped_private_key),
            subject_principal=principal,
        )
        minted = self._minter.mintAccessToken(
            private_key=self._wrapper.unwrap(identity.wrapped_private_key),
            certificate_der=identity.certificate_der,
            subject=securityControllerPrincipal(self._clusterId),
            # A SIM cluster route: the services audience (SIM design §5).
            audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            lifetime=OPERATIONAL_TOKEN_LIFETIME,
        )
        self._sim.issueWithoutLeafProfile = True
        try:
            issued = await self._sim.async_certifyWorkloadKey(
                bearer_token=minted.token,
                request=CertifyWorkloadKeyRequest(
                    workload_principal=principal,
                    csr_der=csrDer,
                    idempotency_key=uuid.uuid4().hex,
                ),
            )
        finally:
            self._sim.issueWithoutLeafProfile = False
        await self._store.async_storeCertificate(
            principal=principal,
            certificate_der=issued.certificate_der,
            issued_at=issued.issued_at,
            expires_at=issued.expires_at,
        )

    async def test_aMissingAuthorizationHeaderIsUnauthenticated(self) -> None:
        await self.async_expectStatus(bearer=None, status=Status.UNAUTHENTICATED)

    async def test_aLumesofServiceAccessTokenIsNotAProjectedToken(self) -> None:
        # A Lumesof token is nothing the API server has ever issued, so the
        # exchange refuses it -- as the four admission calls now do too.
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        assert identity is not None and identity.certificate_der is not None
        lumesofToken = self._minter.mintAccessToken(
            private_key=self._wrapper.unwrap(identity.wrapped_private_key),
            certificate_der=identity.certificate_der,
            subject=securityControllerPrincipal(self._clusterId),
            audience=FAKE_TOKEN_ENV.ordinaryAudience,
            lifetime=datetime.timedelta(hours=1),
        ).token

        await self.async_expectStatus(
            bearer=lumesofToken, status=Status.PERMISSION_DENIED
        )

    async def test_theExchangeIsUnimplementedWithoutAKubernetesClient(self) -> None:
        # `--kubernetes-mode=disabled`: there is no TokenReview to make, and
        # refusing every pod as if its token were bad would be a lie about why.
        api = FlowServerApi(
            admitter=self._admitter,
            store=self._store,
            kubernetes_api=None,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        with self.assertRaises(GRPCError) as caught:
            await api.async_mintAccessToken(
                security_controller_api_pb2.MintAccessTokenRequest(),
                authorization="Bearer anything",
            )
        self.assertEqual(caught.exception.status, Status.UNIMPLEMENTED)
        self.assertIn("--kubernetes-mode", str(caught.exception.message))

    # ------------------------------------------------------------------- logs

    async def test_noTokenReachesALogRecordAndTheSuccessRecordCarriesTheJti(
        self,
    ) -> None:
        principal, namespace = await self.async_admitAndCertify("payments")
        podUid = str(uuid.uuid4())
        projected = self._kubernetes.issueProjectedToken(
            namespace=namespace,
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName="payments-op-0",
            podUid=podUid,
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

        response = await self.async_mintAccessToken(bearer=projected)

        verified = self.verify(response.token)
        record = self._logHandler.recordForEvent(TOKEN_EXCHANGED_EVENT)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(record.__dict__.get("principal"), principal)
        self.assertEqual(record.__dict__.get("jti"), str(verified.tokenId))
        self.assertEqual(record.__dict__.get("pod_name"), "payments-op-0")
        self.assertEqual(record.__dict__.get("pod_uid"), podUid)

        haystack = "\n".join(self._logHandler.lines)
        for secret in (projected, response.token, *response.token.split(".")):
            self.assertNotIn(secret, haystack)

    # ------------------------------------------------------- production helpers

    async def async_admitJobFor(self, name: str) -> tuple[str, str]:
        """Admit a job for one identity through the real admission path."""
        principal = self._principal(name)
        tokenId = uuid.uuid4()
        result = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self.mintToken(
                token_id=tokenId, service_principals=[principal]
            ),
        )
        self.assertEqual(len(result.identities), 1)
        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        return principal, result.identities[0].namespace_name

    async def async_admitAndCertify(self, name: str) -> tuple[str, str]:
        """Admit, then run one real issuance pass so the identity is usable."""
        principal, namespace = await self.async_admitJobFor(name)
        self.assertEqual(
            await self._certifier.async_certifyOnce(principal),
            CertificationOutcome.CERTIFIED,
        )
        return principal, namespace

    async def async_enrollForReal(self) -> None:
        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self._clusterId,
                bootstrap_token_path=pathlib.Path(self._bootstrapTokenPath),
            ),
            store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=self._clock,
            sleep=_async_noSleep,
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    async def async_certifyFlowServerForReal(self) -> None:
        self._flowServerManager = FlowServerIdentityManager(
            config=FlowServerIdentityConfig(),
            store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            minter=self._minter,
            cluster_id=self._clusterId,
            principal=flowServerPrincipal(self._clusterId),
            clock=self._clock,
            sleep=_async_noSleep,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        outcome = await self._flowServerManager.async_ensureCertified()
        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)

    def projectToken(
        self,
        *,
        namespace: str,
        pod_name: str,
        service_account: str = IDENTITY_SERVICE_ACCOUNT_NAME,
    ) -> str:
        """A projected token the fake API server considers it issued."""
        return self._kubernetes.issueProjectedToken(
            namespace=namespace,
            serviceAccount=service_account,
            podName=pod_name,
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

    def verify(
        self,
        token: str,
        *,
        config: ServiceTokenVerifierConfig = ServiceTokenVerifierConfig(
            issuer=FAKE_TOKEN_ENV.simIssuer,
            audience=FAKE_TOKEN_ENV.ordinaryAudience,
            audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
        ),
    ):
        """The real verifier, anchored on the fake SIM's issuer key."""
        return verifyServiceAccessToken(
            token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=config,
        )

    def tokenReviewCount(self) -> int:
        """How many TokenReviews the fake API server has answered."""
        return sum(
            1
            for call in self._kubernetes.calls
            if call.operation == OPERATION_CREATE_TOKEN_REVIEW
        )

    def writeTrustDir(self) -> str:
        """§8.6's anchors file, the way Cluster Manager's ConfigMap writes it.

        Capability keys are not in it: they are discovered through the CTS
        client, and `self._capabilityKeys` stands in for that discovery.
        """
        directory = tempfile.mkdtemp(dir=self._tmpDir.name, prefix="trust_")
        with open(
            os.path.join(directory, SIM_ANCHORS_FILE_NAME), "w", encoding="ascii"
        ) as handle:
            handle.write(
                self._sim.issuerPublicKey.public_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PublicFormat.SubjectPublicKeyInfo,
                ).decode("ascii")
            )
        return directory

    def capabilityKeyId(self) -> str:
        """The `kid` the real minter stamps into a token signed with this key."""
        probe = mintJobCapabilityToken(
            signing_key=self._signingKey,
            user_id=uuid.uuid4(),
            cluster_id=uuid.uuid4(),
            submission_hash=_SUBMISSION_HASH,
            service_principals=[f"service:probe@{uuid.uuid4()}-workloads.lumesof.dev"],
            now_unix=int(_START.timestamp()),
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        )
        return readJobCapabilityKeyReference(probe.token)

    def mintToken(
        self, *, token_id: uuid.UUID, service_principals: list[str]
    ) -> str:
        return mintJobCapabilityToken(
            signing_key=self._signingKey,
            user_id=self._userId,
            cluster_id=self._clusterId,
            submission_hash=_SUBMISSION_HASH,
            service_principals=service_principals,
            token_id=token_id,
            now_unix=int(self._clock().timestamp()),
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        ).token

    def _principal(self, name: str) -> str:
        return f"service:{name}@{self._organizationId}-workloads.lumesof.dev"

    async def async_mintAccessTokenThrough(self, *, wrapper, bearer: str):
        """Serve `MintAccessToken` from a second server built on `wrapper`.

        Everything but the wrapper is the production wiring the suite already
        uses: the same stores, the same rows, the same Kubernetes fake, the
        same `FlowServerApi` and the same gRPC service. Only the key custody
        differs, which is the whole point -- the status a pod sees is decided
        by how the exchange reacts to a key it cannot read.
        """
        exchange = TokenExchange(
            api=self._kubernetes,
            store=self._store,
            security_store=self._securityStore,
            wrapper=wrapper,
            minter=self._minter,
            cluster_id=self._clusterId,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            clock=self._clock,
            identity_audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        api = FlowServerApi(
            admitter=self._admitter,
            store=self._store,
            kubernetes_api=self._kubernetes,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            exchange=exchange,
        )
        socketPath = os.path.join(self._socketDir, f"api-{uuid.uuid4().hex}.sock")
        server = Server([SecurityControllerApiService(api=api)])
        await server.start(path=socketPath)
        try:
            channel = Channel(path=socketPath)
            try:
                stub = security_controller_api_grpc.SecurityControllerServiceStub(
                    channel
                )
                with self.assertRaises(GRPCError) as caught:
                    await stub.MintAccessToken(
                        security_controller_api_pb2.MintAccessTokenRequest(),
                        metadata={"authorization": f"Bearer {bearer}"},
                    )
            finally:
                channel.close()
        finally:
            server.close()
            await server.wait_closed()
        return caught.exception

    async def test_anUnreadableWrapSchemeFailsTheExchangeLikeAnUnreadableKey(
        self,
    ) -> None:
        # The exchange has no skip: a pod asking for its own credential either
        # gets one or gets an error, so the guard must not change what the pod
        # sees. This pins the mismatch to exactly the status a key that will
        # not decrypt produces today -- the failure mode the guard is there to
        # describe more accurately in the logs, not to reclassify on the wire.
        principal, namespace = await self.async_admitAndCertify("payments")
        projected = self.projectToken(namespace=namespace, pod_name="payments-op-0")

        mismatch = await self.async_mintAccessTokenThrough(
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper), bearer=projected
        )
        # A real wrapper of the *same* scheme holding the wrong cluster secret:
        # the pre-existing failure this one is being compared against.
        wrongSecret = await self.async_mintAccessTokenThrough(
            wrapper=ClusterSecretKeyWrapper(cluster_secret=os.urandom(32)),
            bearer=self.projectToken(namespace=namespace, pod_name="payments-op-0"),
        )

        self.assertEqual(mismatch.status, wrongSecret.status)
        # And the row is untouched: the readable exchange still mints for it.
        response = await self.async_mintAccessToken(bearer=projected)
        self.assertEqual(str(self.verify(response.token).principal), principal)

    # ------------------------------------------------------------ client calls

    async def async_mintAccessToken(self, *, bearer: str | None, audience: str = ""):
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.MintAccessToken(
                security_controller_api_pb2.MintAccessTokenRequest(audience=audience),
                metadata=(
                    {} if bearer is None else {"authorization": f"Bearer {bearer}"}
                ),
            )
        finally:
            channel.close()

    async def async_expectStatus(
        self, *, bearer: str | None, status: Status, audience: str = ""
    ) -> str:
        with self.assertRaises(GRPCError) as caught:
            await self.async_mintAccessToken(bearer=bearer, audience=audience)
        self.assertEqual(caught.exception.status, status)
        return str(caught.exception.message)

    # ------------------------------------------------------- fixture plumbing

    def _allocateFreePort(self) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    def _resolveDbServerBinary(self) -> str:
        relpath = (
            "_main/lumecode/crdb/schemas/security_controller/"
            "security_controller_inmemory_db_server"
        )
        r = Runfiles.Create()
        if r is not None:
            resolved = r.Rlocation(relpath)
            if resolved and os.path.exists(resolved):
                return resolved

        testSrcDir = os.environ.get("TEST_SRCDIR")
        testWorkspace = os.environ.get("TEST_WORKSPACE", "_main")
        if testSrcDir:
            candidate = os.path.join(
                testSrcDir,
                testWorkspace,
                "lumecode/crdb/schemas/security_controller/"
                "security_controller_inmemory_db_server",
            )
            if os.path.exists(candidate):
                return candidate

        raise RuntimeError(
            "could not resolve security_controller_inmemory_db_server from runfiles"
        )

    def _startDbServer(self) -> "subprocess.Popen[str]":
        binaryPath = self._resolveDbServerBinary()
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"

        command = [
            binaryPath,
            f"--bind=unix://{self._socketDir}",
            "--database",
            "security_controller",
            "--sql-port",
            str(self._sqlPort),
            "--store-size",
            "1GiB",
        ]
        logger.info(
            "starting security_controller_inmemory_db_server: %s", " ".join(command)
        )

        proc = subprocess.Popen(
            command,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )

        def _readOutput() -> None:
            if proc.stdout is None:
                return
            for line in proc.stdout:
                self._serverOutput.append(line)
                logger.info(
                    "security_controller_inmemory_db_server: %s", line.rstrip()
                )

        threading.Thread(target=_readOutput, daemon=True).start()
        return proc

    def _stopDbServer(self) -> None:
        if self._serverProcess.poll() is None:
            self._serverProcess.terminate()
            try:
                self._serverProcess.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._serverProcess.kill()
                self._serverProcess.wait(timeout=5)

    async def async_waitForDbReady(self) -> None:
        deadline = time.monotonic() + self._startupTimeoutS
        socketPath = os.path.join(self._socketDir, f".s.PGSQL.{self._sqlPort}")
        lastError: Exception | None = None

        while time.monotonic() < deadline:
            if self._serverProcess.poll() is not None:
                outputTail = "".join(self._serverOutput[-120:])
                raise RuntimeError(
                    f"security_controller_inmemory_db_server exited early with code "
                    f"{self._serverProcess.returncode}\nRecent output:\n{outputTail}"
                )

            if not os.path.exists(socketPath):
                await asyncio.sleep(self._startupPollS)
                continue

            try:
                async with self._sessionMaker() as session:
                    await session.execute(
                        select(TabTokenIdentityReferences.token_id).limit(1)
                    )
                return
            except Exception as exc:
                lastError = exc

            await asyncio.sleep(self._startupPollS)

        outputTail = "".join(self._serverOutput[-120:])
        raise RuntimeError(
            f"timed out waiting for the security_controller in-memory DB over UDS. "
            f"Last error: {lastError}\nRecent output:\n{outputTail}"
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
