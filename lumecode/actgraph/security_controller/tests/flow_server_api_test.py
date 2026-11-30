"""Tests for the Flow Server admission API, over a real channel on a UDS.

Everything on the path is real. The security schema's own in-memory PostgreSQL,
started per test and reached over a UNIX domain socket; the generated ORM; the
real `WorkloadStore` and the real `JobAdmitter`; real Ed25519 keys, real PKCS#10
CSRs and real AES-GCM wrapping; a real `Enroller` run so the cluster holds a
genuine operational certificate, and a real `FlowServerIdentityManager` run so
Flow Server holds a certified key -- whose Lumesof access token the admission
calls must now refuse; a real grpclib server bound to a UNIX socket and a real
grpclib client dialling it. Flow Server's bearer on the admission calls is a
projected token the fake API server issued for the control namespace's
`flow-server` ServiceAccount, reviewed through the real TokenReview path the
token exchange shares. The capability tokens are minted by
`//lumecode/iam/job_capability_tokens:minter` under a test signing key whose
public half is published to the real CTS key cache and verifier admission runs
through (design §8.6); one test serves it over the real CTS client and a Unix
socket, to pin that a cache with no keys yet answers `UNAVAILABLE`.

Fakes are the two the design fixes: `FakeSimApi`, which enforces the real state
machine and verifies bearers the way the frontend does, and `FakeKubernetesApi`
through `IdentityObjectManager`, which enforces the API server's invariants and
can be made to fail on demand -- which is how the `kubernetes_objects_ready`
false path, and so `ResolveServiceAccount`'s retryable refusal, is reached. The
clock and the sleep are injected. There is no `unittest.mock` in this file.

Four properties are asserted here that are not asserted anywhere else:

- before the first successful fetch of the capability keys, `AdmitJob` answers
  the retryable `UNAVAILABLE` over the wire, never `REJECTED_TOKEN`;
- the admission calls admit the projected token of the control namespace's
  `flow-server` ServiceAccount and nothing else -- not another ServiceAccount's,
  and not a Lumesof access token, Flow Server's own included;
- no token of any kind reaches a log record;
- no non-test source of the Security Controller calls
  `verifyServiceAccessToken`, so the self-verifier cannot come back silently.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import dataclasses
import datetime
import json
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
import httpx
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabTokenIdentityReferences,
    TabWorkloadIdentities,
)
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.key_cache import CapabilityKeyCache
from lumecode.iam.capability_token_service.api.verifier import (
    CachedCapabilityTokenVerifier,
)
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.contract import JOBS_READ
from lumecode.iam.job_capability_tokens.minter import (
    mintClusterCapabilityToken,
    mintJobCapabilityToken,
)
from lumecode.iam.job_capability_tokens.verifier import readJobCapabilityKeyReference
from lumecode.iam.service_identity_manager.api.client import HttpxSimApiClient
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    InvalidServiceTokenError,
    AudiencePolicy,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.namespace_posture import (
    FLOW_SERVER_SERVICE_ACCOUNT_NAME,
    IDENTITY_TOKEN_AUDIENCE,
    SERVICE_PRINCIPAL_ANNOTATION_KEY,
)
from kubernetes import client as kubernetes_client
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApiConnectionError,
    NamespaceSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_client_adapter import (
    KubernetesClientAdapter,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE_NETWORK_POLICY,
    OPERATION_CREATE_TOKEN_REVIEW,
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
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.tests.capability_jwks_server import (
    CapabilityJwksServer,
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
    RECONCILIATION_GRACE_SECONDS,
    FlowServerApi,
    SecurityControllerApiService,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.job_artifact_fetch import (
    FetchOutcome,
    FetchResult,
    JobArtifactFetcher,
)
from lumecode.actgraph.security_controller.workload.kubernetes_objects import (
    IdentityObjectManager,
)
from lumecode.actgraph.security_controller.workload.lore_token import (
    LoreTokenProvider,
)
from lumecode.actgraph.security_controller.workload.store import WorkloadStore
from lumecode.actgraph.security_controller.workload.token_exchange import (
    TOKEN_EXCHANGE_REFUSED_EVENT,
    TokenExchange,
)
from lumecode.actgraph.security_controller.workload.trust import (
    SIM_ANCHORS_FILE_NAME,
    TrustMaterialError,
    loadTrustMaterial,
)

logger = logging.getLogger(__name__)

_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_CONTROL_NAMESPACE = "lumeflow"
_START = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
_ONE_MINUTE = datetime.timedelta(minutes=1)
#: Far enough behind `as_of` that the grace window no longer spares a
#: reference. Written in terms of the constant rather than as a literal: the
#: tests that need an admission to actually be released are about the snapshot,
#: not about the window's size, and should follow it if it changes.
_PAST_THE_GRACE_WINDOW = datetime.timedelta(
    seconds=RECONCILIATION_GRACE_SECONDS + 60
)
_TOKEN_LIFETIME = datetime.timedelta(hours=1)
_FETCH = security_controller_api_pb2.FetchJobArtifactResponse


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
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(f"{self.format(record)} {record.__dict__}")


async def _async_noSleep(_seconds: float) -> None:
    return None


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


class _RecordingFetcher(JobArtifactFetcher):
    """The real fetcher's type, answering a fixed result and recording each call.

    The wire tests are about what `FetchJobArtifact` does *before* LORe is asked;
    the fetch itself runs against a real LORe in `job_artifact_fetch_test`. Its
    token provider's source fails if ever called, so an answer from it proves
    nothing reached a LORe credential either.
    """

    def __init__(self, result: FetchResult) -> None:
        async def _async_neverMinted():
            raise AssertionError("the wire tests never mint an image-puller token")

        super().__init__(
            lore_registry_host="lore.invalid",
            lore_token=LoreTokenProvider(
                token_source=_async_neverMinted,
                clock=lambda: datetime.datetime.now(datetime.timezone.utc),
            ),
        )
        self.result = result
        self.calls: list[tuple[str, str, str]] = []

    async def async_fetch(
        self, *, lore_instance: str, job_name: str, manifest_digest: str
    ) -> FetchResult:
        self.calls.append((lore_instance, job_name, manifest_digest))
        return self.result


_JOB_BYTES = b"\x0a\x08payments-job"
_JOB_DIGEST = f"sha256:{'b' * 64}"
_MANIFEST_DIGEST = f"sha256:{'c' * 64}"


class FlowServerApiTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="flow_server_api_test_")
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
        self._drawnNamespaceNames: list[str] = []
        # A name a test forces the next draw to return, so it can place a
        # namespace on the fake API server before the draw happens: a 100-bit
        # random name cannot be guessed.
        self._forcedNamespaceNames: list[str] = []
        self._store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )

        # The Capability Token Service's signing key, and a second key nothing
        # is ever provisioned with.
        self._signingKey = ed25519.Ed25519PrivateKey.generate()
        self._foreignKey = ed25519.Ed25519PrivateKey.generate()

        self._bootstrapTokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._bootstrapTokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")

        self._logHandler = _CollectingHandler()
        packageLogger = logging.getLogger(
            "lumecode.actgraph.security_controller"
        )
        packageLogger.addHandler(self._logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self._logHandler)

        await self.async_waitForDbReady()
        await self.async_enrollForReal()
        await self.async_certifyFlowServerForReal()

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
            published={self.capabilityKeyId(self._signingKey): self._signingKey.public_key()},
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
        # One real issuance pass is what makes an admitted identity able to
        # mint; the `MintAccessToken` tests run it, the admission tests do not.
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
        # The real exchange on the same service, so `MintAccessToken` crosses
        # the wire through the adapter the admission RPCs share. The admission
        # tests never call it. Its wrapper counts unwraps, so a refusal can be
        # shown to have reached no private key.
        self._exchangeWrapper = _CountingKeyWrapper(delegate=self._wrapper)
        self._exchange = TokenExchange(
            api=self._kubernetes,
            store=self._store,
            security_store=self._securityStore,
            wrapper=self._exchangeWrapper,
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

        # What the deployed Flow Server presents on every admission call: its
        # own pod's projected token, never a Lumesof access token.
        self._bearer = self.projectFlowServerToken()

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

    def _newNamespaceName(self) -> str:
        """One draw, forced when a test has queued a name to force."""
        if self._forcedNamespaceNames:
            name = self._forcedNamespaceNames.pop(0)
        else:
            name = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._drawnNamespaceNames.append(name)
        return name

    async def _async_namespaceOf(self, principal: str) -> str:
        """The namespace this cluster drew for `principal`, from its own row."""
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None, f"no identity was admitted for {principal}"
        return record.namespace_name

    # --------------------------------------------------------------- admission

    async def test_admitJobAdmitsAndResolveReturnsTheSamePair(self) -> None:
        tokenId = uuid.uuid4()
        principal = self._principal("payments")

        response = await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )

        self.assertEqual(
            response.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(response.reason, "")
        self.assertEqual(len(response.identities), 1)
        identity = response.identities[0]
        self.assertEqual(identity.service_principal, principal)
        # The namespace is a random draw held on the identity's row, so the row
        # is the only thing it can be checked against.
        namespace = await self._async_namespaceOf(principal)
        self.assertEqual(identity.namespace, namespace)
        self.assertEqual(
            identity.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )
        self.assertTrue(identity.kubernetes_objects_ready)
        # The response is where Flow Server learns the key: the request named
        # no job and the token was never parsed on that side.
        self.assertEqual(response.capability_token_id, str(tokenId))

        resolved = await self.async_resolveServiceAccount(
            capability_token_id=str(tokenId), service_principal=principal
        )
        self.assertEqual(resolved.namespace, namespace)
        self.assertEqual(
            resolved.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )

    async def test_admitJobIsUnavailableUntilTheFirstCapabilityKeyFetch(
        self,
    ) -> None:
        """Design §8.6: no keys yet is retryable, and says nothing of the token.

        The keys come over the real CTS client from a JWKS endpoint on a Unix
        socket that answers `503` at first, so the cache starts with nothing.
        A good token must then come back `UNAVAILABLE` -- a status Flow Server
        retries -- and must burn nothing; once the endpoint recovers and the
        cache refreshes, the very same token is admitted.
        """
        jwksServer = CapabilityJwksServer(socket_dir=self._socketDir)
        jwksServer.unavailable = True
        await jwksServer.async_start()
        self.addAsyncCleanup(jwksServer.async_stop)
        ctsClient = HttpxCtsApiClient(base_url=jwksServer.base_url)
        self.addAsyncCleanup(ctsClient.async_close)
        cache = CapabilityKeyCache(fetch_keys=ctsClient.async_getVerificationKeys)
        self.addAsyncCleanup(cache.async_close)
        self.assertFalse(await cache.async_start())
        admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId, control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._incarnationResolver,
            verifier=CachedCapabilityTokenVerifier(
                cache=cache, clock=lambda: int(self._clock().timestamp())
            ),
            clock=self._clock,
        )
        api = FlowServerApi(
            admitter=admitter,
            store=self._store,
            kubernetes_api=self._kubernetes,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        socketPath = os.path.join(self._socketDir, "api-no-keys.sock")
        server = Server([SecurityControllerApiService(api=api)])
        await server.start(path=socketPath)

        async def _async_closeServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_closeServer)

        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self.mintToken(service_principals=[principal], token_id=tokenId)
        request = security_controller_api_pb2.AdmitJobRequest(
            service_principals=[principal], capability_token=token
        )

        channel = Channel(path=socketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            with self.assertRaises(GRPCError) as caught:
                await stub.AdmitJob(request, metadata=self._metadata(self._bearer))
            self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
            self.assertEqual(
                caught.exception.message,
                "capability verification keys are not available; retry",
            )
            self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))

            jwksServer.unavailable = False
            jwksServer.setKeys([self._signingKey.public_key()])
            self.assertTrue(await cache.async_refresh())
            admitted = await stub.AdmitJob(
                request, metadata=self._metadata(self._bearer)
            )
        finally:
            channel.close()

        self.assertEqual(
            admitted.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(admitted.capability_token_id, str(tokenId))
        self.assertEqual(jwksServer.requestCount, 2)

    async def test_admitJobAnswersUnavailableOrInternalWhenIncarnationsCannotBeResolved(
        self,
    ) -> None:
        """The adapter's half of design §8.3 *Admission* step 2.

        SIM is the real SIM client over a transport that answers what this
        test sets. A `503` is a retryable `UNAVAILABLE` and a `400` a
        non-retryable `INTERNAL`; neither burns the `jti`, so once SIM answers
        `LIVE` the very same token, over the very same wire, is admitted.
        """
        answer: dict[str, object] = {"status": 503}
        principal = self._principal("payments")
        incarnation = uuid.uuid4()

        def _handler(request: httpx.Request) -> httpx.Response:
            if answer["status"] != 200:
                return httpx.Response(int(answer["status"]), json={})
            requested = json.loads(request.content)["workload_principals"]
            return httpx.Response(
                200,
                json={
                    "incarnations": [
                        {
                            "workload_principal": name,
                            "state": "LIVE",
                            "identity_uuid": str(incarnation),
                        }
                        for name in requested
                    ]
                },
            )

        simClient = HttpxSimApiClient(
            base_url="http://sim.invalid",
            client=httpx.AsyncClient(
                base_url="http://sim.invalid", transport=httpx.MockTransport(_handler)
            ),
        )
        self.addAsyncCleanup(simClient.async_close)
        admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId, control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            clock=self._clock,
            incarnation_resolver=IncarnationResolver(
                sim_api=simClient,
                security_store=self._securityStore,
                wrapper=self._wrapper,
                minter=self._minter,
                cluster_id=self._clusterId,
                clock=self._clock,
                services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            ),
        )
        api = FlowServerApi(
            admitter=admitter,
            store=self._store,
            kubernetes_api=self._kubernetes,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        socketPath = os.path.join(self._socketDir, "api-no-sim.sock")
        server = Server([SecurityControllerApiService(api=api)])
        await server.start(path=socketPath)

        async def _async_closeServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_closeServer)
        tokenId = uuid.uuid4()
        request = security_controller_api_pb2.AdmitJobRequest(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[f"service:{incarnation}"], token_id=tokenId
            ),
        )

        channel = Channel(path=socketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            for status, expected in ((503, Status.UNAVAILABLE), (400, Status.INTERNAL)):
                with self.subTest(sim_status=status):
                    answer["status"] = status
                    with self.assertRaises(GRPCError) as caught:
                        await stub.AdmitJob(
                            request, metadata=self._metadata(self._bearer)
                        )
                    self.assertEqual(caught.exception.status, expected)
                    self.assertFalse(
                        await self._store.async_isTokenAdmitted(token_id=tokenId)
                    )
                    self.assertIsNone(
                        await self._store.async_loadIdentity(principal=principal)
                    )

            answer["status"] = 200
            admitted = await stub.AdmitJob(
                request, metadata=self._metadata(self._bearer)
            )
        finally:
            channel.close()

        self.assertEqual(
            admitted.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(admitted.capability_token_id, str(tokenId))
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.identity_uuid, incarnation)

    async def test_admitJobAnswersUnavailableWhenAnIdentityIsRemovedMidAdmission(
        self,
    ) -> None:
        """A row removed between admission's read and its transaction (§8.3).

        The job names an existing, unreferenced identity and a new one. The
        idle-removal pass deletes the existing row after admission read it and
        before the admission transaction opened -- done by the real store,
        inside `async_admitJob`, once -- so its reference fails its foreign
        key and the store raises `IdentityMissing`. Over the real socket that
        is a retryable `UNAVAILABLE`, nothing is burnt, and the very same
        request is then admitted.
        """
        existing = self._principal("payments")
        new = self._principal("ledger")
        await self._store.async_createIdentity(
            principal=existing,
            namespace_name=self._newNamespaceName(),
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=self._wrapper.wrap(ed25519.Ed25519PrivateKey.generate()),
            wrap_scheme=self._wrapper.scheme,
        )
        sessionMaker = self._sessionMaker
        removals: list[str] = []

        class _RemovedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                if not removals:
                    async with sessionMaker() as session:
                        async with session.begin():
                            await session.execute(
                                delete(TabWorkloadIdentities).where(
                                    TabWorkloadIdentities.principal == existing
                                )
                            )
                    removals.append(existing)
                return await super().async_admitJob(**kwargs)

        store = _RemovedConcurrentlyStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )
        api = FlowServerApi(
            admitter=JobAdmitter(
                config=AdmissionConfig(
                    cluster_id=self._clusterId,
                    control_namespace=_CONTROL_NAMESPACE,
                    capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                ),
                store=store,
                wrapper=self._wrapper,
                verifier=self._capabilityKeys.verifier,
                clock=self._clock,
                incarnation_resolver=self._incarnationResolver,
            ),
            store=store,
            kubernetes_api=self._kubernetes,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        socketPath = os.path.join(self._socketDir, "api-removed.sock")
        server = Server([SecurityControllerApiService(api=api)])
        await server.start(path=socketPath)

        async def _async_closeServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_closeServer)
        tokenId = uuid.uuid4()
        request = security_controller_api_pb2.AdmitJobRequest(
            service_principals=[existing, new],
            capability_token=self.mintToken(
                service_principals=[existing, new], token_id=tokenId
            ),
        )

        channel = Channel(path=socketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            with self.assertRaises(GRPCError) as caught:
                await stub.AdmitJob(request, metadata=self._metadata(self._bearer))
            self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
            self.assertIn("retried", caught.exception.message or "")
            self.assertEqual(removals, [existing])
            self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))
            self.assertIsNone(await self._store.async_loadIdentity(principal=new))

            admitted = await stub.AdmitJob(
                request, metadata=self._metadata(self._bearer)
            )
        finally:
            channel.close()

        self.assertEqual(
            admitted.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(admitted.capability_token_id, str(tokenId))

    async def test_resolveServiceAccountRefusesAnUnadmittedPrincipal(self) -> None:
        tokenId = uuid.uuid4()
        admitted = self._principal("payments")
        other = self._principal("ledger")
        await self.async_admitJob(
            service_principals=[admitted],
            capability_token=self.mintToken(
                service_principals=[admitted, other], token_id=tokenId
            ),
        )

        # Granted by the token, but the job was not admitted *for* it, so no
        # pod of this job may ever run as it.
        with self.assertRaises(GRPCError) as caught:
            await self.async_resolveServiceAccount(
                capability_token_id=str(tokenId), service_principal=other
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)

    async def test_resolveServiceAccountIsRetryableUntilTheObjectsAreReady(
        self,
    ) -> None:
        tokenId = uuid.uuid4()
        principal = self._principal("payments")
        # A 403 rather than a 409: "already exists" is the only status object
        # creation may swallow, and a permission failure must not be.
        self._kubernetes.queueApiError(
            OPERATION_CREATE_NETWORK_POLICY, status=403, reason="Forbidden"
        )

        response = await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )

        # Admitted regardless: the capability token is burned by now and a
        # Kubernetes fault must not cost the job a token it cannot re-present.
        self.assertEqual(
            response.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertFalse(response.identities[0].kubernetes_objects_ready)

        with self.assertRaises(GRPCError) as caught:
            await self.async_resolveServiceAccount(
                capability_token_id=str(tokenId), service_principal=principal
            )
        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("retry", str(caught.exception.message))

        self.assertEqual(await self._objectManager.async_retryPendingObjects(), 1)

        resolved = await self.async_resolveServiceAccount(
            capability_token_id=str(tokenId), service_principal=principal
        )
        self.assertEqual(
            resolved.namespace, await self._async_namespaceOf(principal)
        )

    async def test_resolveAnswersTheNewNameAfterAStaleNamespaceIsRefused(
        self,
    ) -> None:
        """The end of the adoption-recovery path, over the real RPC.

        A namespace already sits at the name this admission draws and is
        annotated for a different principal, so the Security Controller refuses
        to adopt it, redraws, and builds the posture at the new name.
        `ResolveServiceAccount` -- the call Flow Server makes immediately before
        every `Launch` -- must answer with the name the identity actually ended
        up at. Answering the abandoned one is the failure this whole check
        exists to stop: a Pod launched into a namespace whose policies and
        contents somebody else wrote.
        """
        tokenId = uuid.uuid4()
        principal = self._principal("payments")
        stranger = self._principal("ledger")
        stale = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._kubernetes.putNamespace(
            NamespaceSpec(
                name=stale,
                annotations={SERVICE_PRINCIPAL_ANNOTATION_KEY: stranger},
            )
        )
        self._forcedNamespaceNames = [stale]

        response = await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )

        self.assertEqual(
            response.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertTrue(response.identities[0].kubernetes_objects_ready)
        self.assertNotEqual(response.identities[0].namespace, stale)

        resolved = await self.async_resolveServiceAccount(
            capability_token_id=str(tokenId), service_principal=principal
        )

        self.assertEqual(resolved.namespace, await self._async_namespaceOf(principal))
        self.assertNotEqual(resolved.namespace, stale)
        self.assertEqual(resolved.namespace, response.identities[0].namespace)
        # The posture is at the new name, and nothing of ours went into the
        # namespace that was refused.
        self.assertIn(
            (resolved.namespace, IDENTITY_SERVICE_ACCOUNT_NAME),
            self._kubernetes.serviceAccounts,
        )
        self.assertFalse(
            [key for key in self._kubernetes.serviceAccounts if key[0] == stale]
        )

    async def test_everyRejectionSurfacesAsAnOutcomeRatherThanAnError(self) -> None:
        principal = self._principal("payments")
        outcomes = security_controller_api_pb2.AdmitJobResponse

        # A token this Security Controller was never provisioned to verify.
        rejectedToken = await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal],
                signing_key=self._foreignKey,
            ),
        )
        self.assertEqual(rejectedToken.outcome, outcomes.REJECTED_TOKEN)
        self.assertNotEqual(rejectedToken.reason, "")
        self.assertEqual(len(rejectedToken.identities), 0)
        self.assertEqual(
            rejectedToken.capability_token_id,
            "",
            "no claim of an unverifiable token may be echoed, `jti` included",
        )

        # A good token that does not grant the identity the job resolved to.
        notGranted = await self.async_admitJob(
            service_principals=[self._principal("ledger")],
            capability_token=self.mintToken(service_principals=[principal]),
        )
        self.assertEqual(notGranted.outcome, outcomes.REJECTED_IDENTITY_NOT_GRANTED)

        # The same token presented twice.
        replayTokenId = uuid.uuid4()
        replayToken = self.mintToken(
            service_principals=[principal], token_id=replayTokenId
        )
        first = await self.async_admitJob(
            service_principals=[principal],
            capability_token=replayToken,
        )
        self.assertEqual(first.outcome, outcomes.ADMITTED)
        replay = await self.async_admitJob(
            service_principals=[principal],
            capability_token=replayToken,
        )
        self.assertEqual(replay.outcome, outcomes.ALREADY_ADMITTED)
        self.assertEqual(
            replay.capability_token_id,
            str(replayTokenId),
            "the retry path needs the token id to find the job that exists",
        )

        # The identity the first job runs as ends (design section 8.3,
        # *Incarnation pinning*) -- the certifier's end, written through the
        # real store -- while that job is still admitted: outcome 7, with the
        # reason Flow Server shows the user.
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None and record.identity_uuid is not None
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=record.identity_uuid
            )
        )
        endedTokenId = uuid.uuid4()
        ended = await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=endedTokenId
            ),
        )
        self.assertEqual(ended.outcome, outcomes.REJECTED_IDENTITY_ENDED)
        self.assertEqual(ended.outcome, 7)
        self.assertIn(principal, ended.reason)
        self.assertEqual(len(ended.identities), 0)
        self.assertEqual(ended.capability_token_id, str(endedTokenId))

    async def test_aMalformedCapabilityTokenIdIsInvalidArgument(self) -> None:
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )
        with self.assertRaises(GRPCError) as caught:
            await self.async_resolveServiceAccount(
                capability_token_id="not-a-uuid", service_principal=principal
            )
        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        with self.assertRaises(GRPCError) as caught:
            await self.async_releaseJob(capability_token_id="not-a-uuid")
        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)

    # ---------------------------------------------------------- authentication

    async def test_flowServersProjectedTokenIsAdmittedOnEveryRpc(self) -> None:
        """Each of the four calls accepts it, and each asked the API server.

        One TokenReview per call, with the `security-controller` audience the
        projected volume carries: the bearer is authenticated per RPC, not per
        connection, and by Kubernetes, not by this process.
        """
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        reviewsBefore = self.tokenReviewAudiences()

        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )
        await self.async_resolveServiceAccount(
            capability_token_id=str(tokenId), service_principal=principal
        )
        await self.async_reportLiveJobs(
            live_capability_token_ids=[str(tokenId)], as_of=self._clock()
        )
        await self.async_releaseJob(capability_token_id=str(tokenId))

        reviews = self.tokenReviewAudiences()[len(reviewsBefore) :]
        self.assertEqual(reviews, [(IDENTITY_TOKEN_AUDIENCE,)] * 4)

    async def test_flowServersOwnLumesofAccessTokenIsRefused(self) -> None:
        # A genuine, unexpired service access token for exactly this cluster's
        # Flow Server principal, minted under the certificate the fake SIM
        # issued. It is still refused: nothing in the cluster attests to the
        # Security Controller with a token the Security Controller issued.
        lumesofToken = await self.async_mintFlowServerBearer()
        self.assertEqual(
            str(self.verifyAccessToken(lumesofToken).principal),
            flowServerPrincipal(self._clusterId),
        )

        await self.async_expectUnauthenticated(bearer=lumesofToken)

    async def test_anotherServiceAccountsProjectedTokenIsRefused(self) -> None:
        # Every one of these is a token the API server genuinely accepts. Only
        # the ServiceAccount is wrong, and the ServiceAccount is the whole
        # check: every pod on the cluster holds a token like these.
        principal = self._principal("payments")
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(service_principals=[principal]),
        )
        operatorToken = self._kubernetes.issueProjectedToken(
            namespace=await self._async_namespaceOf(principal),
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName="payments-op-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )
        # The control namespace is not a branch: the Security Controller's own
        # ServiceAccount lives there.
        controlPlaneToken = self._kubernetes.issueProjectedToken(
            namespace=_CONTROL_NAMESPACE,
            serviceAccount="security-controller",
            podName="security-controller-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )
        # And the name alone is not enough: a `flow-server` account anywhere
        # but the control namespace is someone else's.
        lookalikeToken = self._kubernetes.issueProjectedToken(
            namespace=await self._async_namespaceOf(principal),
            serviceAccount=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            podName="lookalike-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

        for bearer in (operatorToken, controlPlaneToken, lookalikeToken):
            await self.async_expectUnauthenticated(bearer=bearer)

    async def test_flowServersTokenForAnotherAudienceIsRefused(self) -> None:
        # The right ServiceAccount, projected for some other consumer. The API
        # server refuses the review for the `security-controller` audience, so
        # a token Flow Server holds for anything else cannot be replayed here.
        otherAudience = self._kubernetes.issueProjectedToken(
            namespace=_CONTROL_NAMESPACE,
            serviceAccount=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            podName="flow-server-0",
            podUid=str(uuid.uuid4()),
            audiences=("vault",),
        )
        await self.async_expectUnauthenticated(bearer=otherAudience)

    async def test_aTokenReviewThatCannotBeMadeIsUnavailable(self) -> None:
        """The API server is down, not the token bad: retryable, every RPC.

        An error status, a timeout and a connection that failed are all "could
        not ask". Answering any as `UNAUTHENTICATED` would tell Flow Server its
        own identity is misconfigured over an API-server blip.
        """
        for queue in (
            lambda: self._kubernetes.queueApiError(
                OPERATION_CREATE_TOKEN_REVIEW, status=503, reason="Unavailable"
            ),
            lambda: self._kubernetes.queueTimeout(OPERATION_CREATE_TOKEN_REVIEW),
            lambda: self._kubernetes.queueFailure(
                OPERATION_CREATE_TOKEN_REVIEW,
                KubernetesApiConnectionError(
                    operation=OPERATION_CREATE_TOKEN_REVIEW,
                    reason="connection failed (MaxRetryError)",
                ),
            ),
        ):
            for call in self.everyAdmissionRpc(self._metadata(self._bearer)):
                queue()
                with self.assertRaises(GRPCError) as caught:
                    await call()
                self.assertEqual(caught.exception.status, Status.UNAVAILABLE)

        # And the same bearer is admitted the moment the API server answers.
        await self.async_releaseJob(capability_token_id=str(uuid.uuid4()))

    async def test_anApiServerThatRefusesConnectionsIsUnavailable(self) -> None:
        """The real client and adapter against a port nothing listens on.

        What an API server mid-restart looks like from the pod: `urllib3`
        spends its retries on a refused connection and raises `MaxRetryError`,
        which the client does not wrap. Each of the four calls must still say
        "retry", or Flow Server fails a job it should have left startable.
        """
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        configuration = kubernetes_client.Configuration()
        configuration.host = f"http://127.0.0.1:{port}"
        apiClient = kubernetes_client.ApiClient(configuration)
        adapter = KubernetesClientAdapter(
            appsApi=kubernetes_client.AppsV1Api(api_client=apiClient),
            coreApi=kubernetes_client.CoreV1Api(api_client=apiClient),
            authenticationApi=kubernetes_client.AuthenticationV1Api(
                api_client=apiClient
            ),
            apiClient=apiClient,
        )
        self.addAsyncCleanup(adapter.async_close)
        api = FlowServerApi(
            admitter=self._admitter,
            store=self._store,
            kubernetes_api=adapter,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        authorization = f"Bearer {self._bearer}"
        asOf = security_controller_api_pb2.ReportLiveJobsRequest()
        asOf.as_of.FromDatetime(self._clock().astimezone(datetime.timezone.utc))
        for name, call in (
            (
                "AdmitJob",
                lambda: api.async_admitJob(
                    security_controller_api_pb2.AdmitJobRequest(),
                    authorization=authorization,
                ),
            ),
            (
                "ResolveServiceAccount",
                lambda: api.async_resolveServiceAccount(
                    security_controller_api_pb2.ResolveServiceAccountRequest(
                        capability_token_id=str(uuid.uuid4())
                    ),
                    authorization=authorization,
                ),
            ),
            (
                "ReleaseJob",
                lambda: api.async_releaseJob(
                    security_controller_api_pb2.ReleaseJobRequest(
                        capability_token_id=str(uuid.uuid4())
                    ),
                    authorization=authorization,
                ),
            ),
            (
                "ReportLiveJobs",
                lambda: api.async_reportLiveJobs(asOf, authorization=authorization),
            ),
        ):
            with self.subTest(rpc=name):
                with self.assertRaises(GRPCError) as caught:
                    await call()
                self.assertEqual(caught.exception.status, Status.UNAVAILABLE)

    async def test_aReviewThatDoesNotConfirmTheAudienceIsRefused(self) -> None:
        # An authenticator that is not audience-aware answers `authenticated`
        # true with no audiences, meaning "valid for the API server itself".
        # Flow Server's own, otherwise admissible, token is then refused.
        answerReview = self._kubernetes.async_createTokenReview

        async def _async_audienceUnawareReview(*, token, audiences):
            review = await answerReview(token=token, audiences=audiences)
            return dataclasses.replace(review, audiences=())

        self._kubernetes.async_createTokenReview = _async_audienceUnawareReview
        await self.async_expectUnauthenticated(bearer=self._bearer)

    async def test_admissionIsUnimplementedWithoutAKubernetesClient(self) -> None:
        # `--kubernetes-mode=disabled`: there is no TokenReview to make, so no
        # admission call can be authenticated, and refusing Flow Server as if
        # its token were bad would be a lie about why.
        api = FlowServerApi(
            admitter=self._admitter,
            store=self._store,
            kubernetes_api=None,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        with self.assertRaises(GRPCError) as caught:
            await api.async_releaseJob(
                security_controller_api_pb2.ReleaseJobRequest(
                    capability_token_id=str(uuid.uuid4())
                ),
                authorization=f"Bearer {self._bearer}",
            )
        self.assertEqual(caught.exception.status, Status.UNIMPLEMENTED)
        self.assertIn("--kubernetes-mode", str(caught.exception.message))

    async def test_theSecurityControllersOwnTokenIsRefused(self) -> None:
        # A Lumesof service access token, valid against the SIM anchor, for
        # the Security Controller's own principal. Nothing the API server ever
        # issued, so the review refuses it.
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        assert identity is not None
        assert identity.certificate_der is not None
        ownToken = self._minter.mintAccessToken(
            private_key=self._wrapper.unwrap(identity.wrapped_private_key),
            certificate_der=identity.certificate_der,
            subject=securityControllerPrincipal(self._clusterId),
            audience=FAKE_TOKEN_ENV.ordinaryAudience,
            lifetime=_TOKEN_LIFETIME,
        ).token

        await self.async_expectUnauthenticated(bearer=ownToken)

    async def test_aProjectedTokenShapedStringIsRefused(self) -> None:
        # Three dot-separated base64url segments the API server never issued.
        shaped = ".".join(
            base64.urlsafe_b64encode(os.urandom(48)).rstrip(b"=").decode("ascii")
            for _ in range(3)
        )
        await self.async_expectUnauthenticated(bearer=shaped)

    async def test_aMissingAuthorizationHeaderIsRefused(self) -> None:
        await self.async_expectUnauthenticated(bearer=None)

    async def test_aFlowServerTokenTheApiServerNoLongerAcceptsIsRefused(
        self,
    ) -> None:
        # Accepted a moment ago; then its Pod went away or it expired, which
        # the API server reports the same way. The review is made per call, so
        # the next call is refused.
        await self.async_releaseJob(capability_token_id=str(uuid.uuid4()))
        self._kubernetes.projectedTokens[self._bearer].invalidated = True
        await self.async_expectUnauthenticated(bearer=self._bearer)

    async def test_noTokenEverReachesALogRecord(self) -> None:
        principal = self._principal("payments")
        capabilityToken = self.mintToken(service_principals=[principal])
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=capabilityToken,
        )
        await self.async_expectUnauthenticated(bearer=self._bearer + "x")

        haystack = "\n".join(self._logHandler.lines)
        for secret in (
            capabilityToken,
            self._bearer,
            *capabilityToken.split("."),
            *self._bearer.split("."),
        ):
            self.assertNotIn(secret, haystack)

    # ------------------------------------------------------- MintAccessToken

    async def test_mintAccessTokenCarriesTheRequestedAudienceAcrossTheWire(
        self,
    ) -> None:
        # The adapter forwards `audience` rather than dropping the request:
        # asked for the identity audience, an admitted workload's operator pod
        # gets a token whose `aud` is exactly that, and which a fleet-audience
        # verifier refuses. Left empty, the same pod gets `lumesof.dev`.
        principal = await self.async_admitAndCertify("payments")
        projected = self._kubernetes.issueProjectedToken(
            namespace=await self._async_namespaceOf(principal),
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName="payments-op-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

        federated = await self.async_mintAccessToken(
            bearer=projected, audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE
        )
        fleet = await self.async_mintAccessToken(bearer=projected, audience="")

        verified = self.verifyAccessToken(
            federated.token,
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
        with self.assertRaises(InvalidServiceTokenError):
            self.verifyAccessToken(federated.token)
        self.assertEqual(
            self.verifyAccessToken(fleet.token).audience,
            frozenset({FAKE_TOKEN_ENV.ordinaryAudience}),
        )

    async def test_mintAccessTokenReturnsTheOrdinaryAudienceForEitherAudience(
        self,
    ) -> None:
        # Every successful mint carries the environment's ordinary audience,
        # whichever audience was asked for: it is the Lumesof domain a workload
        # builds `creds.api.<domain>` from, and the identity-audience token is
        # minted under a different `aud`.
        principal = await self.async_admitAndCertify("payments")
        projected = self._kubernetes.issueProjectedToken(
            namespace=await self._async_namespaceOf(principal),
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName="payments-op-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

        fleet = await self.async_mintAccessToken(bearer=projected, audience="")
        named = await self.async_mintAccessToken(
            bearer=projected, audience=FAKE_TOKEN_ENV.ordinaryAudience
        )
        federated = await self.async_mintAccessToken(
            bearer=projected, audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE
        )

        for response in (fleet, named, federated):
            self.assertTrue(response.token)
            self.assertEqual(
                response.ordinary_audience, FAKE_TOKEN_ENV.ordinaryAudience
            )

    async def test_flowServerIsRefusedTheIdentityAudience(self) -> None:
        # Flow Server's principal is a cluster principal and never federates
        # (OIDC design I2), so the identity audience is a WORKLOAD's only. The
        # refusal comes after the mapping and before any key is unwrapped, and
        # it is about the audience: the same pod is then minted the fleet one.
        projected = self.projectFlowServerToken()

        with self.assertRaises(GRPCError) as caught:
            await self.async_mintAccessToken(
                bearer=projected, audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE
            )

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(self._exchangeWrapper.unwraps, 0)
        refusals = [
            line
            for line in self._logHandler.lines
            if TOKEN_EXCHANGE_REFUSED_EVENT in line
            and "identity_audience_for_cluster_principal" in line
        ]
        self.assertEqual(len(refusals), 1)

        fleet = await self.async_mintAccessToken(bearer=projected, audience="")

        self.assertEqual(self._exchangeWrapper.unwraps, 1)
        verified = self.verifyAccessToken(fleet.token)
        self.assertEqual(str(verified.principal), flowServerPrincipal(self._clusterId))
        self.assertEqual(verified.audience, frozenset({FAKE_TOKEN_ENV.ordinaryAudience}))

    async def test_mintAccessTokenRefusesAThirdAudienceAsInvalidArgument(
        self,
    ) -> None:
        with self.assertRaises(GRPCError) as caught:
            await self.async_mintAccessToken(
                bearer=self.projectFlowServerToken(), audience="example.com"
            )
        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)

    # ------------------------------------------------------- release and reset

    async def test_releaseJobDropsTheReferenceAndIsIdempotent(self) -> None:
        tokenId = uuid.uuid4()
        principal = self._principal("payments")
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )

        await self.async_releaseJob(capability_token_id=str(tokenId))

        with self.assertRaises(GRPCError) as caught:
            await self.async_resolveServiceAccount(
                capability_token_id=str(tokenId), service_principal=principal
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)

        # Flow Server calls this when a job ends for any reason, including
        # after a restart that already released it.
        await self.async_releaseJob(capability_token_id=str(tokenId))
        await self.async_releaseJob(capability_token_id=str(uuid.uuid4()))

    async def test_reportLiveJobsSparesAJobAdmittedAfterTheSnapshot(self) -> None:
        tokenId = uuid.uuid4()
        principal = self._principal("payments")
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )
        # The stamp is written by the database with its own now(), so it is read
        # back rather than assumed to agree with the injected clock.
        admittedAt = await self.async_referenceCreatedAt(capability_token_id=tokenId)

        released = await self.async_reportLiveJobs(
            live_capability_token_ids=[], as_of=admittedAt - _ONE_MINUTE
        )

        self.assertEqual(list(released.released_capability_token_ids), [])
        resolved = await self.async_resolveServiceAccount(
            capability_token_id=str(tokenId), service_principal=principal
        )
        self.assertEqual(
            resolved.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )

    async def test_reportLiveJobsReleasesAJobAdmittedBeforeTheSnapshot(self) -> None:
        staleTokenId = uuid.uuid4()
        liveTokenId = uuid.uuid4()
        principal = self._principal("payments")
        for tokenId in (staleTokenId, liveTokenId):
            await self.async_admitJob(
                service_principals=[principal],
                capability_token=self.mintToken(
                    service_principals=[principal], token_id=tokenId
                ),
            )
        admittedAt = await self.async_referenceCreatedAt(
            capability_token_id=liveTokenId
        )

        released = await self.async_reportLiveJobs(
            live_capability_token_ids=[str(liveTokenId)],
            as_of=admittedAt + _PAST_THE_GRACE_WINDOW,
        )

        self.assertEqual(
            list(released.released_capability_token_ids), [str(staleTokenId)]
        )
        with self.assertRaises(GRPCError) as caught:
            await self.async_resolveServiceAccount(
                capability_token_id=str(staleTokenId), service_principal=principal
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        # The job that was in the set keeps its reference.
        await self.async_resolveServiceAccount(
            capability_token_id=str(liveTokenId), service_principal=principal
        )

    async def test_reportLiveJobsSparesAnAdmissionInsideTheGraceWindow(self) -> None:
        """The bound that survives Flow Server restarting mid-submission.

        Flow Server closes the admit-then-insert window from its side by
        reporting the admissions in flight inside its own process. That set
        dies with the process, so an admission whose Flow Server restarted
        before its insert committed is in no live set and in no table: the
        snapshot cannot spare it and the retry has not finished. This window is
        what does, and design §8.3 states it as the bound the other way round --
        a submission has `RECONCILIATION_GRACE_SECONDS` to persist its job row
        or fail.

        Both halves are asserted, because a window that never expires would
        pass the first one alone and would pin every abandoned admission alive
        forever.
        """
        tokenId = uuid.uuid4()
        principal = self._principal("payments")
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )
        admittedAt = await self.async_referenceCreatedAt(capability_token_id=tokenId)

        # Ten seconds old, absent from the live set, and taken *after* it was
        # admitted: the stamp alone would release it.
        released = await self.async_reportLiveJobs(
            live_capability_token_ids=[],
            as_of=admittedAt + datetime.timedelta(seconds=10),
        )

        self.assertEqual(list(released.released_capability_token_ids), [])
        resolved = await self.async_resolveServiceAccount(
            capability_token_id=str(tokenId), service_principal=principal
        )
        self.assertEqual(
            resolved.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )

        # Past the window, the same call with the same live set releases it.
        released = await self.async_reportLiveJobs(
            live_capability_token_ids=[],
            as_of=admittedAt + _PAST_THE_GRACE_WINDOW,
        )

        self.assertEqual(
            list(released.released_capability_token_ids), [str(tokenId)]
        )

    async def test_reportLiveJobsRequiresAsOf(self) -> None:
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            with self.assertRaises(GRPCError) as caught:
                await stub.ReportLiveJobs(
                    security_controller_api_pb2.ReportLiveJobsRequest(
                        live_capability_token_ids=[]
                    ),
                    metadata=self._metadata(self._bearer),
                )
        finally:
            channel.close()
        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)

    # ------------------------------------------------------------------- trust

    async def test_theTrustLoaderReadsTheAnchorsAndIgnoresAnyOtherFile(
        self,
    ) -> None:
        # Design §8.6: capability keys are discovered, not provisioned, and the
        # ConfigMap carries `sim-anchors.pem` only. A ConfigMap rendered before
        # that, or by anything else, may still project other keys; the loader
        # must ignore them, even unparseable, rather than fail startup or
        # trust anything in them.
        trustDir = self.writeTrustDir()
        with open(
            os.path.join(trustDir, "stale-extra-key.json"), "w", encoding="ascii"
        ) as handle:
            handle.write("not a key set")

        material = loadTrustMaterial(pathlib.Path(trustDir))

        self.assertEqual(
            [anchor.public_bytes_raw() for anchor in material.sim_anchors],
            [self._sim.issuerPublicKey.public_bytes_raw()],
        )
        self.assertEqual(
            [field.name for field in dataclasses.fields(material)], ["sim_anchors"]
        )

    async def test_theTrustLoaderStillRefusesAMissingAnchorsFile(self) -> None:
        trustDir = tempfile.mkdtemp(dir=self._tmpDir.name, prefix="trust_empty_")
        with self.assertRaises(TrustMaterialError) as caught:
            loadTrustMaterial(pathlib.Path(trustDir))
        self.assertIn(SIM_ANCHORS_FILE_NAME, str(caught.exception))

    async def test_theTrustLoaderReadsEverySimAnchorInThePem(self) -> None:
        secondAnchor = ed25519.Ed25519PrivateKey.generate().public_key()
        trustDir = self.writeTrustDir(extra_sim_anchors=[secondAnchor])

        material = loadTrustMaterial(pathlib.Path(trustDir))

        self.assertEqual(len(material.sim_anchors), 2)
        self.assertEqual(
            [anchor.public_bytes_raw() for anchor in material.sim_anchors],
            [
                self._sim.issuerPublicKey.public_bytes_raw(),
                secondAnchor.public_bytes_raw(),
            ],
        )

    # ------------------------------------------------------ job artifact fetch

    async def test_fetchJobArtifactServesOnlyFlowServer(self) -> None:
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")
        await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(service_principals=[principal]),
        )
        lookalikeToken = self._kubernetes.issueProjectedToken(
            namespace=await self._async_namespaceOf(principal),
            serviceAccount=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            podName="lookalike-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )
        token = self.mintToken(service_principals=[principal])

        for bearer in (None, lookalikeToken):
            with self.assertRaises(GRPCError) as caught:
                await self.async_fetchJobArtifact(
                    socketPath, bearer=bearer, capability_token=token
                )
            self.assertEqual(caught.exception.status, Status.UNAUTHENTICATED)
        self.assertEqual(fetcher.calls, [])

        served = await self.async_fetchJobArtifact(
            socketPath, bearer=self._bearer, capability_token=token
        )
        self.assertEqual(served.outcome, _FETCH.FETCHED)
        self.assertEqual(fetcher.calls, [("acme", "nightly", _MANIFEST_DIGEST)])

    async def test_fetchJobArtifactRefusesATagBeforeAnything(self) -> None:
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")

        for digest in ("v1", "latest", f"sha512:{'a' * 128}", f"sha256:{'A' * 64}"):
            with self.subTest(digest), self.assertRaises(GRPCError) as caught:
                await self.async_fetchJobArtifact(
                    socketPath,
                    bearer=self._bearer,
                    capability_token=self.mintToken(service_principals=[principal]),
                    manifest_digest=digest,
                )
            self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
            self.assertIn("manifest_digest", caught.exception.message)
        self.assertEqual(fetcher.calls, [])

    async def test_fetchJobArtifactRefusesAnythingButOnePathComponent(self) -> None:
        # Each is spliced into LORe's `/v2` path; a `/`, `?` or `#` would ask
        # LORe for another path.
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")
        cases = [
            ("lore_instance", {"lore_instance": "a/b"}),
            ("job_name", {"job_name": "x?y"}),
            ("job_name", {"job_name": "x#y"}),
            ("lore_instance", {"lore_instance": ""}),
            ("job_name", {"job_name": "Nightly"}),
        ]
        for field, overrides in cases:
            with self.subTest(**overrides):
                refused: GRPCError | None = None
                try:
                    await self.async_fetchJobArtifact(
                        socketPath,
                        bearer=self._bearer,
                        capability_token=self.mintToken(service_principals=[principal]),
                        **overrides,
                    )
                except GRPCError as error:
                    refused = error
                self.assertEqual(fetcher.calls, [], "the fetcher must not be called")
                self.assertIsNotNone(refused)
                self.assertEqual(refused.status, Status.INVALID_ARGUMENT)
                self.assertIn(field, refused.message)

    async def test_fetchJobArtifactRejectsATokenThatDoesNotVerify(self) -> None:
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        tokens = {
            "a foreign signature": self.mintToken(
                service_principals=[principal],
                signing_key=self._foreignKey,
                token_id=tokenId,
            ),
            "another cluster": self.mintToken(
                service_principals=[principal],
                cluster_id=uuid.uuid4(),
                token_id=tokenId,
            ),
            "expired": self.mintToken(
                service_principals=[principal],
                now_unix=int((self._clock() - 2 * _TOKEN_LIFETIME).timestamp()),
                token_id=tokenId,
            ),
            # The reusable form: `jobs.read`, never `jobs.submit`.
            "reusable": mintClusterCapabilityToken(
                signing_key=self._signingKey,
                user_id=self._userId,
                cluster_id=self._clusterId,
                actions=[JOBS_READ],
                now_unix=int(self._clock().timestamp()),
                not_after_unix=int((self._clock() + _TOKEN_LIFETIME).timestamp()),
                issuer=FAKE_TOKEN_ENV.ctsIssuer,
                token_id=tokenId,
            ).token,
        }
        for name, token in tokens.items():
            with self.subTest(name):
                response = await self.async_fetchJobArtifact(
                    socketPath, bearer=self._bearer, capability_token=token
                )
                self.assertEqual(response.outcome, _FETCH.REJECTED_TOKEN)
                self.assertRegex(response.message, r"^capability token rejected: [A-Z_]+$")
                self.assertNotIn(str(tokenId), response.message)
                self.assertEqual(response.job_bytes, b"")
        self.assertEqual(fetcher.calls, [])

    async def test_anExpiredTokenThatAlreadyAdmittedAJobStillFetches(self) -> None:
        # A lost-response retry after the token expired: as `AdmitJob` answers
        # it ALREADY_ADMITTED, the fetch must let it through to get there.
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self.mintToken(service_principals=[principal], token_id=tokenId)
        admitted = await self.async_admitJob(
            service_principals=[principal], capability_token=token
        )
        self.assertEqual(
            admitted.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        # Past the 15-minute lifetime and the verifier's skew.
        self._clock.advance(datetime.timedelta(minutes=30))

        fetched = await self.async_fetchJobArtifact(
            socketPath, bearer=self._bearer, capability_token=token
        )

        self.assertEqual(fetched.outcome, _FETCH.FETCHED, fetched.message)
        self.assertEqual(len(fetcher.calls), 1)
        replay = await self.async_admitJob(
            service_principals=[principal], capability_token=token
        )
        self.assertEqual(
            replay.outcome, security_controller_api_pb2.AdmitJobResponse.ALREADY_ADMITTED
        )
        self.assertEqual(replay.capability_token_id, str(tokenId))

    async def test_anExpiredTokenThatAdmittedNothingIsRejected(self) -> None:
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")
        token = self.mintToken(service_principals=[principal])
        self._clock.advance(datetime.timedelta(minutes=30))

        response = await self.async_fetchJobArtifact(
            socketPath, bearer=self._bearer, capability_token=token
        )

        self.assertEqual(response.outcome, _FETCH.REJECTED_TOKEN)
        self.assertEqual(response.message, "capability token rejected: INVALID_TIME")
        self.assertEqual(fetcher.calls, [])

    async def test_aFetchDoesNotBurnTheToken(self) -> None:
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self.mintToken(service_principals=[principal], token_id=tokenId)

        fetched = await self.async_fetchJobArtifact(
            socketPath, bearer=self._bearer, capability_token=token
        )
        self.assertEqual(fetched.outcome, _FETCH.FETCHED)
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))

        admitted = await self.async_admitJob(
            service_principals=[principal], capability_token=token
        )
        self.assertEqual(
            admitted.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(admitted.capability_token_id, str(tokenId))

    async def test_fetchJobArtifactIsUnavailableWithoutCapabilityKeys(self) -> None:
        jwksServer = CapabilityJwksServer(socket_dir=self._socketDir)
        jwksServer.unavailable = True
        await jwksServer.async_start()
        self.addAsyncCleanup(jwksServer.async_stop)
        ctsClient = HttpxCtsApiClient(base_url=jwksServer.base_url)
        self.addAsyncCleanup(ctsClient.async_close)
        cache = CapabilityKeyCache(fetch_keys=ctsClient.async_getVerificationKeys)
        self.addAsyncCleanup(cache.async_close)
        self.assertFalse(await cache.async_start())
        admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._incarnationResolver,
            verifier=CachedCapabilityTokenVerifier(
                cache=cache, clock=lambda: int(self._clock().timestamp())
            ),
            clock=self._clock,
        )
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher, admitter=admitter)
        principal = self._principal("payments")

        with self.assertRaises(GRPCError) as caught:
            await self.async_fetchJobArtifact(
                socketPath,
                bearer=self._bearer,
                capability_token=self.mintToken(service_principals=[principal]),
            )
        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertEqual(
            caught.exception.message,
            "capability verification keys are not available; retry",
        )
        self.assertEqual(fetcher.calls, [])

    async def test_fetchJobArtifactIsNotConfiguredWithoutAFetcher(self) -> None:
        # The fixture's own API has no fetcher. A garbage token answers
        # NOT_CONFIGURED, not REJECTED_TOKEN: nothing was verified.
        response = await self.async_fetchJobArtifact(
            self._apiSocketPath, bearer=self._bearer, capability_token="not-a-token"
        )
        self.assertEqual(response.outcome, _FETCH.NOT_CONFIGURED)
        self.assertEqual(response.job_bytes, b"")

    async def test_fetchJobArtifactCarriesTheFetchedBytes(self) -> None:
        fetcher = self.fetchedFetcher()
        socketPath = await self.async_serveWithFetcher(fetcher)
        principal = self._principal("payments")

        response = await self.async_fetchJobArtifact(
            socketPath,
            bearer=self._bearer,
            capability_token=self.mintToken(service_principals=[principal]),
        )

        self.assertEqual(response.outcome, _FETCH.FETCHED)
        self.assertEqual(response.job_bytes, _JOB_BYTES)
        self.assertEqual(response.layer_digest, _JOB_DIGEST)
        self.assertEqual(response.size_bytes, len(_JOB_BYTES))
        self.assertEqual(response.message, "")

    # ------------------------------------------------------- production helpers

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

    async def async_mintFlowServerBearer(self) -> str:
        minted = await self._flowServerManager.async_mintFlowServerAccessToken(
            lifetime=_TOKEN_LIFETIME
        )
        return minted.token

    def writeTrustDir(
        self,
        *,
        extra_sim_anchors: list[ed25519.Ed25519PublicKey] | None = None,
    ) -> str:
        """Write §8.6's anchors file the way Cluster Manager's ConfigMap does.

        Capability keys are not in it: they are discovered through the CTS
        client, and `self._capabilityKeys` stands in for that discovery.
        """
        directory = tempfile.mkdtemp(dir=self._tmpDir.name, prefix="trust_")
        anchors = [self._sim.issuerPublicKey, *(extra_sim_anchors or [])]
        with open(
            os.path.join(directory, SIM_ANCHORS_FILE_NAME), "w", encoding="ascii"
        ) as handle:
            for anchor in anchors:
                handle.write(
                    anchor.public_bytes(
                        encoding=serialization.Encoding.PEM,
                        format=serialization.PublicFormat.SubjectPublicKeyInfo,
                    ).decode("ascii")
                )
        return directory

    def capabilityKeyId(self, signing_key: ed25519.Ed25519PrivateKey) -> str:
        """The `kid` the minter stamps into a token signed with this key.

        Read off a token the real minter produced rather than recomputed, so
        the JWKS this test writes names its key exactly the way the Capability
        Token Service names it.
        """
        probe = mintJobCapabilityToken(
            signing_key=signing_key,
            user_id=uuid.uuid4(),
            cluster_id=uuid.uuid4(),
            submission_hash=_SUBMISSION_HASH,
            service_principals=[
                f"service:probe@{uuid.uuid4()}-workloads.lumesof.dev"
            ],
            now_unix=int(_START.timestamp()),
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        )
        return readJobCapabilityKeyReference(probe.token)

    def mintToken(
        self,
        *,
        service_principals: list[str],
        token_id: uuid.UUID | None = None,
        signing_key: ed25519.Ed25519PrivateKey | None = None,
        cluster_id: uuid.UUID | None = None,
        now_unix: int | None = None,
    ) -> str:
        return mintJobCapabilityToken(
            signing_key=self._signingKey if signing_key is None else signing_key,
            user_id=self._userId,
            cluster_id=self._clusterId if cluster_id is None else cluster_id,
            submission_hash=_SUBMISSION_HASH,
            service_principals=service_principals,
            now_unix=(
                int(self._clock().timestamp()) if now_unix is None else now_unix
            ),
            token_id=token_id,
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        ).token

    def _principal(self, name: str) -> str:
        return f"service:{name}@{self._organizationId}-workloads.lumesof.dev"

    def _metadata(self, bearer: str | None) -> dict[str, str]:
        return {} if bearer is None else {"authorization": f"Bearer {bearer}"}

    async def async_admitAndCertify(self, name: str) -> str:
        """Admit one identity for real, then run one real issuance pass."""
        principal = self._principal(name)
        response = await self.async_admitJob(
            service_principals=[principal],
            capability_token=self.mintToken(service_principals=[principal]),
        )
        self.assertEqual(
            response.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(
            await self._certifier.async_certifyOnce(principal),
            CertificationOutcome.CERTIFIED,
        )
        return principal

    def projectFlowServerToken(self) -> str:
        """A projected token for Flow Server's own pod, from the fake API server."""
        return self._kubernetes.issueProjectedToken(
            namespace=_CONTROL_NAMESPACE,
            serviceAccount=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            podName="flow-server-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

    def verifyAccessToken(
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

    async def async_mintAccessToken(self, *, bearer: str, audience: str):
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.MintAccessToken(
                security_controller_api_pb2.MintAccessTokenRequest(audience=audience),
                metadata=self._metadata(bearer),
            )
        finally:
            channel.close()

    # ------------------------------------------------------------ client calls

    def fetchedFetcher(self) -> _RecordingFetcher:
        return _RecordingFetcher(
            FetchResult(
                outcome=FetchOutcome.FETCHED,
                job_bytes=_JOB_BYTES,
                layer_digest=_JOB_DIGEST,
                size_bytes=len(_JOB_BYTES),
            )
        )

    async def async_serveWithFetcher(
        self, fetcher: JobArtifactFetcher, *, admitter: JobAdmitter | None = None
    ) -> str:
        """The fixture's API with `fetcher` wired, on its own socket."""
        api = FlowServerApi(
            admitter=self._admitter if admitter is None else admitter,
            store=self._store,
            kubernetes_api=self._kubernetes,
            control_namespace=_CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            job_artifact_fetcher=fetcher,
        )
        socketPath = os.path.join(self._socketDir, f"api-fetch-{uuid.uuid4().hex[:8]}.sock")
        server = Server([SecurityControllerApiService(api=api)])
        await server.start(path=socketPath)

        async def _async_closeServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_closeServer)
        return socketPath

    async def async_fetchJobArtifact(
        self,
        socketPath: str,
        *,
        bearer: str | None,
        capability_token: str,
        manifest_digest: str = _MANIFEST_DIGEST,
        lore_instance: str = "acme",
        job_name: str = "nightly",
    ):
        channel = Channel(path=socketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.FetchJobArtifact(
                security_controller_api_pb2.FetchJobArtifactRequest(
                    lore_instance=lore_instance,
                    job_name=job_name,
                    manifest_digest=manifest_digest,
                    capability_token=capability_token,
                ),
                metadata=self._metadata(bearer),
            )
        finally:
            channel.close()

    async def async_admitJob(
        self, *, service_principals: list[str], capability_token: str
    ):
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.AdmitJob(
                security_controller_api_pb2.AdmitJobRequest(
                    service_principals=service_principals,
                    capability_token=capability_token,
                ),
                metadata=self._metadata(self._bearer),
            )
        finally:
            channel.close()

    async def async_resolveServiceAccount(
        self, *, capability_token_id: str, service_principal: str
    ):
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.ResolveServiceAccount(
                security_controller_api_pb2.ResolveServiceAccountRequest(
                    capability_token_id=capability_token_id,
                    service_principal=service_principal,
                ),
                metadata=self._metadata(self._bearer),
            )
        finally:
            channel.close()

    async def async_releaseJob(self, *, capability_token_id: str):
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.ReleaseJob(
                security_controller_api_pb2.ReleaseJobRequest(
                    capability_token_id=capability_token_id
                ),
                metadata=self._metadata(self._bearer),
            )
        finally:
            channel.close()

    async def async_reportLiveJobs(
        self, *, live_capability_token_ids: list[str], as_of: datetime.datetime
    ):
        request = security_controller_api_pb2.ReportLiveJobsRequest(
            live_capability_token_ids=live_capability_token_ids
        )
        request.as_of.FromDatetime(as_of.astimezone(datetime.timezone.utc))
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.ReportLiveJobs(
                request, metadata=self._metadata(self._bearer)
            )
        finally:
            channel.close()

    def everyAdmissionRpc(self, metadata: dict[str, str]):
        """The four admission calls, each on its own channel, with `metadata`.

        The requests are ones no handler could act on -- no capability token,
        no `as_of` -- so a call that got past authentication would fail with
        some other status rather than succeed.
        """

        async def _async_call(method: str, request):
            channel = Channel(path=self._apiSocketPath)
            try:
                stub = security_controller_api_grpc.SecurityControllerServiceStub(
                    channel
                )
                return await getattr(stub, method)(request, metadata=metadata)
            finally:
                channel.close()

        return (
            lambda: _async_call(
                "AdmitJob", security_controller_api_pb2.AdmitJobRequest()
            ),
            lambda: _async_call(
                "ResolveServiceAccount",
                security_controller_api_pb2.ResolveServiceAccountRequest(
                    capability_token_id=str(uuid.uuid4())
                ),
            ),
            lambda: _async_call(
                "ReleaseJob",
                security_controller_api_pb2.ReleaseJobRequest(
                    capability_token_id=str(uuid.uuid4())
                ),
            ),
            lambda: _async_call(
                "ReportLiveJobs", security_controller_api_pb2.ReportLiveJobsRequest()
            ),
        )

    async def async_expectUnauthenticated(self, *, bearer: str | None) -> None:
        """Every RPC refuses this bearer, and none of them does any work."""
        for call in self.everyAdmissionRpc(self._metadata(bearer)):
            with self.assertRaises(GRPCError) as caught:
                await call()
            self.assertEqual(caught.exception.status, Status.UNAUTHENTICATED)

    def tokenReviewAudiences(self) -> list[tuple[str, ...]]:
        """The audience of every TokenReview the fake API server has answered."""
        return [
            call.audiences
            for call in self._kubernetes.calls
            if call.operation == OPERATION_CREATE_TOKEN_REVIEW
        ]

    async def async_referenceCreatedAt(
        self, *, capability_token_id: uuid.UUID
    ) -> datetime.datetime:
        async with self._sessionMaker() as session:
            createdAt = (
                await session.execute(
                    select(TabTokenIdentityReferences.created_at).where(
                        TabTokenIdentityReferences.token_id == capability_token_id
                    )
                )
            ).scalar_one()
        if createdAt.tzinfo is None:
            createdAt = createdAt.replace(tzinfo=datetime.timezone.utc)
        return createdAt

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


#: The Security Controller's package, relative to the runfiles root.
_PACKAGE = "lumecode/actgraph/security_controller"

#: Files that must be among the scanned sources. Without this a runfiles tree
#: that lost the filegroup would scan nothing and pass.
_REQUIRED_SOURCES = (
    "security_controller_main.py",
    "workload/flow_server_api.py",
    "workload/token_exchange.py",
)


class NoServiceAccessTokenVerifierTest(unittest.TestCase):
    """The Security Controller verifies no service access token anywhere.

    Everything in the cluster attests to it with a Kubernetes ServiceAccount
    token reviewed by the API server (identity design §10.8, D19). A service
    access token verifier in its sources would be a self-verifier -- this
    component accepting tokens it issued itself -- and every test of the
    admission path would still pass with one back in. So the sources are read:
    every non-test `.py` file under the package, parsed, and searched for any
    import of the three modules that verify those tokens
    (`service_identity_tokens.verifier`, `.caller_authenticator`, and
    `.fastapi_adapter`, whose `requireServiceCaller` verifies through the
    caller authenticator), under any name, and for any reference to the verifier functions by their own names,
    import or call, wherever it sits. Docstrings and comments are not code and
    do not count.

    No non-test source of this package imports any of them today, so there
    is no allowance: the mint path (`token_exchange.py`, `health_report.py`)
    uses the minter and the contract, never the verifier.
    """

    def test_noNonTestSourceReferencesAServiceTokenVerifier(self) -> None:
        packageDir = self._packageDir()
        sources = sorted(
            path
            for path in packageDir.rglob("*.py")
            if "tests" not in path.relative_to(packageDir).parts
        )
        relative = {str(path.relative_to(packageDir)) for path in sources}
        for required in _REQUIRED_SOURCES:
            self.assertIn(required, relative)
        logger.info(f"scanned {len(sources)} Security Controller sources")

        offenders = [
            f"{path.relative_to(packageDir)}:{line}"
            for path in sources
            for line in _verifierReferences(path.read_text(encoding="utf-8"))
        ]

        self.assertEqual(offenders, [])

    def test_theScanFindsAReference(self) -> None:
        # The scan itself can fail: a module that imports and calls the
        # verifier is reported at both lines, and the docstring is not.
        source = (
            "from lumecode.iam.service_identity_tokens.verifier import (\n"
            "    verifyServiceAccessToken,\n"
            ")\n"
            "\n"
            "def _check(token):\n"
            '    """verifyServiceAccessToken in a docstring is not a call."""\n'
            "    return verifyServiceAccessToken(token, trust_anchors=())\n"
        )
        self.assertEqual(_verifierReferences(source), [1, 7])

    def test_theScanFindsEveryWayInToAVerifier(self) -> None:
        # Each line is one way to reach a verifier that a by-name scan of the
        # synchronous function alone would miss: the async wrapper a grpclib
        # handler reaches for first, the violation-report spelling, and the
        # verifying modules imported under a name of the importer's choosing.
        cases = {
            "from lumecode.iam.service_identity_tokens.caller_authenticator "
            "import async_verifyServiceAccessToken as check\n": [1],
            "from lumecode.iam.service_identity_tokens.caller_authenticator "
            "import CallerAuthenticator\n": [1],
            "from lumecode.iam.service_identity_tokens.verifier "
            "import verifyServiceAccessTokenForViolationReport as v\n": [1],
            "from lumecode.iam.service_identity_tokens.verifier import Anything\n": [1],
            "from lumecode.iam.service_identity_tokens import verifier as v\n": [1],
            "from lumecode.iam.service_identity_tokens import caller_authenticator\n": [
                1
            ],
            "import lumecode.iam.service_identity_tokens.verifier as v\n": [1],
            "import lumecode.iam.service_identity_tokens.caller_authenticator\n": [1],
            "from lumecode.iam.service_identity_tokens.fastapi_adapter "
            "import requireServiceCaller\n": [1],
            "from lumecode.iam.service_identity_tokens import fastapi_adapter\n": [1],
            "x = 1\nawait module.async_verifyServiceAccessToken(token)\n": [2],
            "x = 1\nverifyServiceAccessTokenForViolationReport(token)\n": [2],
        }
        for source, lines in cases.items():
            with self.subTest(source=source):
                self.assertEqual(_verifierReferences(source), lines)
        # And the modules the mint path does use are not caught.
        self.assertEqual(
            _verifierReferences(
                "from lumecode.iam.service_identity_tokens.minter import (\n"
                "    mintServiceAccessToken,\n"
                ")\n"
                "from lumecode.iam.service_identity_tokens import contract\n"
            ),
            [],
        )

    @staticmethod
    def _packageDir() -> pathlib.Path:
        workspace = os.environ.get("TEST_WORKSPACE", "_main")
        runfiles = Runfiles.Create()
        if runfiles is not None:
            resolved = runfiles.Rlocation(
                f"{workspace}/{_PACKAGE}/security_controller_main.py"
            )
            if resolved and os.path.exists(resolved):
                return pathlib.Path(resolved).parent
        testSrcDir = os.environ.get("TEST_SRCDIR", "")
        candidate = pathlib.Path(testSrcDir, workspace, _PACKAGE)
        if testSrcDir and candidate.is_dir():
            return candidate
        raise RuntimeError("could not resolve the Security Controller sources")


#: The modules that verify a service access token. Importing any of them,
#: under any name, is a reference. `fastapi_adapter` verifies through
#: `caller_authenticator` without naming a verifier function.
_VERIFIER_MODULES = frozenset(
    {
        "lumecode.iam.service_identity_tokens.verifier",
        "lumecode.iam.service_identity_tokens.caller_authenticator",
        "lumecode.iam.service_identity_tokens.fastapi_adapter",
    }
)

#: The verifier functions by their own names, for a reference that reaches
#: them through some other module.
_VERIFIER_NAMES = frozenset(
    {
        "verifyServiceAccessToken",
        "async_verifyServiceAccessToken",
        "verifyServiceAccessTokenForViolationReport",
    }
)


def _isVerifierModule(name: str | None) -> bool:
    return name is not None and any(
        name == module or name.startswith(f"{module}.")
        for module in _VERIFIER_MODULES
    )


def _verifierReferences(source: str) -> list[int]:
    """Line numbers at which code imports a verifier module or names a verifier."""
    lines = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Name) and node.id in _VERIFIER_NAMES:
            lines.append(node.lineno)
        elif isinstance(node, ast.Attribute) and node.attr in _VERIFIER_NAMES:
            lines.append(node.lineno)
        elif isinstance(node, ast.Import) and any(
            _isVerifierModule(alias.name) for alias in node.names
        ):
            lines.append(node.lineno)
        elif isinstance(node, ast.ImportFrom) and (
            _isVerifierModule(node.module)
            or any(
                alias.name in _VERIFIER_NAMES
                or _isVerifierModule(f"{node.module}.{alias.name}")
                for alias in node.names
            )
        ):
            lines.append(node.lineno)
    return sorted(set(lines))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
