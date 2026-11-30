"""A real Security Controller on a UNIX socket, for Flow Server's tests.

Everything Flow Server talks to across the admission API is real here: the
security schema's own in-memory PostgreSQL, the generated ORM, the real
`WorkloadStore`, the real `JobAdmitter`, a real `Enroller` run so the cluster
holds a genuine operational certificate, a real `FlowServerIdentityManager` and
`WorkloadCertifier`, real Ed25519 keys and real PKCS#10 CSRs, the real
`TokenExchange`, and a real grpclib server. The only fakes are the two this
stack fixes: `FakeSimApi`, which enforces the Service Identity Manager's real
state machine, and `FakeKubernetesApi`, which enforces the API server's
invariants -- unique names, 404 on a missing namespace, projected tokens bound
to a Pod -- and can be made to fail on demand.

It lives here rather than in the Security Controller's own tests because it is
Flow Server's fixture: both `security_controller_client_test` and the job
admission integration test need the same server behind the same socket, and a
second copy of four hundred lines of bootstrapping is a second thing to keep
correct. It is a plain object rather than a base class so a test can own one
without inheriting a lifecycle.

There is no `unittest.mock` here and nothing is stubbed. In particular the
capability tokens are minted by the real minter under a test signing key that
reaches the Security Controller the way the real one does -- discovered through
the CTS client (design §8.6): a JWKS endpoint on a Unix socket publishes its
public half, and the real `HttpxCtsApiClient`, `CapabilityKeyCache` and
`CachedCapabilityTokenVerifier` fetch and verify against it -- so a token this
harness mints is admitted for the same reasons a real one would be, and refused
for the same reasons a bad one would be. In `fake` mode there is no endpoint and
no verifier, exactly as the binary runs with no `--cts-base-url`.
"""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import logging
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import uuid

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from grpclib.server import Server
from python.runfiles import Runfiles
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabTokenIdentityReferences,
)
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.key_cache import CapabilityKeyCache
from lumecode.iam.capability_token_service.api.verifier import (
    CachedCapabilityTokenVerifier,
)
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.actgraph.cluster.namespace_posture import (
    FLOW_SERVER_SERVICE_ACCOUNT_NAME,
    IDENTITY_TOKEN_AUDIENCE,
)
# The owner-to-subject mapping Flow Server refuses on. Imported rather than
# restated: a harness that minted for some other subject would mint tokens the
# real server rejects, and every test here would be testing the refusal path.
from lumecode.actgraph.runtime.v1.flow_server.owner_subject import ownerSubject, ownerUserId
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    FakeKubernetesApi,
)
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    flowServerPrincipal,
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
from lumecode.actgraph.security_controller.workload.admission import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    AdmissionConfig,
    JobAdmitter,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.certification import (
    WorkloadCertifier,
    WorkloadCertifierConfig,
)
from lumecode.actgraph.security_controller import security_controller_api_pb2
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
from lumecode.actgraph.security_controller.workload.store import WorkloadStore
from lumecode.actgraph.security_controller.workload.token_exchange import (
    TokenExchange,
)
from lumecode.actgraph.security_controller.tests.capability_jwks_server import (
    CapabilityJwksServer,
)
from lumecode.actgraph.security_controller.workload.trust import (
    SIM_ANCHORS_FILE_NAME,
    loadTrustMaterial,
)

logger = logging.getLogger(__name__)

__all__ = [
    "CONTROL_NAMESPACE",
    "DEFAULT_OWNER",
    "FLOW_SERVER_SERVICE_ACCOUNT_NAME",
    "IDENTITY_SERVICE_ACCOUNT_NAME",
    "MutableClock",
    "SecurityControllerHarness",
]

CONTROL_NAMESPACE = "lumeflow"

#: The owner every submission in these tests carries. A token's `sub` must be
#: `ownerUserId` of the request's owner or Flow Server refuses it before
#: admission, so the two are named once here and never spelled apart.
DEFAULT_OWNER = "owner@example.com"

_START = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
_STARTUP_TIMEOUT_S = 270.0
_STARTUP_POLL_S = 0.25


class _ScriptedJobArtifactFetcher:
    """LORe's side of `FetchJobArtifact`, answering a scripted result per reference.

    The one thing this harness fakes for the fetch, and only the LORe side of
    it: the Security Controller in front of it -- Flow Server's authentication,
    the request's shape, the capability token verified without being burnt --
    is the real `FlowServerApi`, and the fetch against a real LORe is unit 4's
    `job_artifact_fetch_test`. It has the exact keyword signature
    `FlowServerApi` calls `JobArtifactFetcher.async_fetch` with and answers the
    real `FetchResult`, so a renamed argument or field fails here instead of
    passing against a stand-in that accepts anything.

    An unscripted reference raises `KeyError`, which the real server turns into
    a failed RPC: a test can never be answered by a default it did not choose.
    """

    def __init__(self) -> None:
        self._results: dict[tuple[str, str, str], FetchResult] = {}
        self.calls: list[tuple[str, str, str]] = []

    def script(
        self,
        *,
        lore_instance: str,
        job_name: str,
        manifest_digest: str,
        result: FetchResult,
    ) -> None:
        self._results[(lore_instance, job_name, manifest_digest)] = result

    def scriptFetched(
        self,
        *,
        lore_instance: str,
        job_name: str,
        manifest_digest: str,
        job_bytes: bytes,
    ) -> None:
        """A `FETCHED` answer carrying `job_bytes`, as the real fetcher builds it."""
        self.script(
            lore_instance=lore_instance,
            job_name=job_name,
            manifest_digest=manifest_digest,
            result=FetchResult(
                outcome=FetchOutcome.FETCHED,
                job_bytes=job_bytes,
                layer_digest=f"sha256:{hashlib.sha256(job_bytes).hexdigest()}",
                size_bytes=len(job_bytes),
            ),
        )

    async def async_fetch(
        self, *, lore_instance: str, job_name: str, manifest_digest: str
    ) -> FetchResult:
        key = (lore_instance, job_name, manifest_digest)
        self.calls.append(key)
        return self._results[key]


class _UnknownOutcomeApiService(SecurityControllerApiService):
    """The real service, answering `FetchJobArtifact` with outcome number 99.

    What a Security Controller newer than this Flow Server sends for an
    outcome added after it: a number on the wire that this client's enum does
    not name, which proto3 preserves rather than drops.
    """

    async def FetchJobArtifact(self, stream) -> None:
        await stream.recv_message()
        response = security_controller_api_pb2.FetchJobArtifactResponse(
            message="a newer refusal"
        )
        response.outcome = 99
        await stream.send_message(response)


class MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime | None = None) -> None:
        self.now = _START if now is None else now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


async def _async_noSleep(_seconds: float) -> None:
    return None


class _ConnectionTrackingServer(Server):
    """A grpclib server that can drop the connections it has accepted.

    `Server.close()` stops the listener and cancels running handlers; it does
    not touch connections that are already established, so a client holding one
    keeps being served by a "stopped" server. A Pod that is deleted does not
    behave that way, and neither does this: the protocol object grpclib builds
    per connection is kept, and its transport is aborted -- a reset, not a
    graceful close, which is what a process disappearing looks like on the
    wire.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._protocols: list[object] = []

    def _protocol_factory(self):
        protocol = super()._protocol_factory()
        self._protocols.append(protocol)
        return protocol

    def abortConnections(self) -> None:
        for protocol in self._protocols:
            connection = getattr(protocol, "connection", None)
            transport = getattr(connection, "_transport", None)
            if transport is not None and not transport.is_closing():
                transport.abort()
        self._protocols.clear()


class SecurityControllerHarness:
    """A running Security Controller admission API, and the keys behind it."""

    def __init__(
        self,
        *,
        clock: MutableClock | None = None,
        fixed_capability_token: bytes | None = None,
        reconciliation_grace_seconds: float = RECONCILIATION_GRACE_SECONDS,
        job_artifact_fetcher: JobArtifactFetcher | None = None,
    ) -> None:
        """`fixed_capability_token` puts the controller in `fake` mode (§8.7).

        It is the whole difference: no CTS JWKS endpoint is started and the
        admitter has no verifier, exactly as the binary runs with no
        `--cts-base-url`, and it is configured with the token. Everything else -- the enrolled cluster, the real store, the
        real object manager, the real exchange -- is unchanged, because nothing
        else about the Security Controller differs between the modes.
        """
        self.clock = MutableClock() if clock is None else clock
        self.fixedCapabilityToken = fixed_capability_token
        # The real `FlowServerApi` default, overridable because the window is
        # measured against the database's own clock and no injected clock can
        # move it: a test about what reconciliation releases has to shorten it
        # or wait five real minutes.
        self.reconciliationGraceSeconds = reconciliation_grace_seconds
        # The real `FlowServerApi` seam for `FetchJobArtifact` (§8.3, "Job
        # artifact fetch"). `None` is what the binary runs with no
        # `--lore-registry-host`: every fetch is `NOT_CONFIGURED`. A Flow Server
        # test passes a fetcher that answers for LORe; the controller in front
        # of it -- authentication, request shape, capability verification --
        # is the real one.
        self.jobArtifactFetcher = job_artifact_fetcher
        self.clusterId = uuid.uuid4()
        self.organizationId = uuid.uuid4()
        self.userId = ownerUserId(DEFAULT_OWNER)
        self.socketPath = ""
        self.kubernetes = FakeKubernetesApi()
        self.signingKey = ed25519.Ed25519PrivateKey.generate()
        # The one issuer the admitting Security Controller accepts on a
        # capability token: the fake set's `LUMESOF_CTS_ISSUER`.
        self.capabilityIssuer = FAKE_TOKEN_ENV.ctsIssuer
        # A second key nothing is ever provisioned with, for the tests that need
        # a token that is perfectly well formed and verifies against nothing.
        self.foreignKey = ed25519.Ed25519PrivateKey.generate()
        self._serverOutput: list[str] = []

    # ------------------------------------------------------------- lifecycle

    async def async_start(self) -> None:
        self._tmpDir = tempfile.TemporaryDirectory(prefix="sc_harness_")
        self.socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self.socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverProcess = self._startDbServer()

        self._engine = create_async_engine(
            f"postgresql+asyncpg://postgres@/security_controller?"
            f"host={self.socketDir}&port={self._sqlPort}",
            pool_pre_ping=True,
            poolclass=NullPool,
            connect_args={"ssl": False},
        )
        self.sessionMaker = async_sessionmaker(
            self._engine, expire_on_commit=False, class_=AsyncSession
        )

        self.sim = FakeSimApi(
            clock=self.clock, token_env=FAKE_TOKEN_ENV
        )
        self.sim.registerCluster(self.clusterId, self.organizationId)
        self.minter = ServiceIdentityTokenMinter(self.clock, issuer=FAKE_TOKEN_ENV.simIssuer)
        self.wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self.securityStore = SecurityStore(session_maker=self.sessionMaker)
        self.store = WorkloadStore(
            session_maker=self.sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName(
                CONTROL_NAMESPACE
            ),
        )

        self._bootstrapTokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._bootstrapTokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self.sim.mintBootstrapToken(self.clusterId)}\n")

        await self._async_waitForDbReady()
        await self._async_enrollForReal()
        await self._async_certifyFlowServerForReal()

        self.trustDir = self._writeTrustDir()
        self.trustMaterial = loadTrustMaterial(pathlib.Path(self.trustDir))
        verifier = await self._async_startCapabilityKeyDiscovery()

        self.objectManager = IdentityObjectManager(
            api=self.kubernetes,
            store=self.store,
            control_namespace=CONTROL_NAMESPACE,
            clock=self.clock,
            sleep=_async_noSleep,
        )
        # Admission pins each identity to an incarnation (Security Controller
        # design section 8.3) through the same `FakeSimApi`, with the
        # credential the enrollment above obtained, and the certifier pins a
        # row admitted unpinned through the same instance, as the binary wires
        # it.
        self.incarnationResolver = IncarnationResolver(
            sim_api=self.sim,
            security_store=self.securityStore,
            wrapper=self.wrapper,
            minter=self.minter,
            cluster_id=self.clusterId,
            clock=self.clock,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
        )
        self.admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self.clusterId,
                control_namespace=CONTROL_NAMESPACE,
                capability_issuer=self.capabilityIssuer,
                fixed_capability_token=self.fixedCapabilityToken,
            ),
            store=self.store,
            wrapper=self.wrapper,
            clock=self.clock,
            verifier=verifier,
            incarnation_resolver=self.incarnationResolver,
            object_manager=self.objectManager,
        )
        self.certifier = WorkloadCertifier(
            config=WorkloadCertifierConfig(),
            store=self.store,
            security_store=self.securityStore,
            wrapper=self.wrapper,
            sim_api=self.sim,
            minter=self.minter,
            cluster_id=self.clusterId,
            clock=self.clock,
            sleep=_async_noSleep,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            incarnation_resolver=self.incarnationResolver,
        )
        self.exchange = TokenExchange(
            api=self.kubernetes,
            store=self.store,
            security_store=self.securityStore,
            wrapper=self.wrapper,
            minter=self.minter,
            cluster_id=self.clusterId,
            control_namespace=CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            clock=self.clock,
            identity_audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        self.api = FlowServerApi(
            admitter=self.admitter,
            store=self.store,
            kubernetes_api=self.kubernetes,
            control_namespace=CONTROL_NAMESPACE,
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            exchange=self.exchange,
            reconciliation_grace_seconds=self.reconciliationGraceSeconds,
            job_artifact_fetcher=self.jobArtifactFetcher,
        )
        self.socketPath = os.path.join(self.socketDir, "api.sock")
        self.server = None
        await self.async_startServer()

    async def async_startServer(self) -> None:
        """Serve the API on the socket, or serve it again after a stop.

        Split out of `async_start` so a test can take the Security Controller
        away and bring it back on the same address, which is what a rolling
        restart looks like to Flow Server. Everything behind the API -- the
        database, the store, the enrolled identity -- survives, because a
        restarted controller's does.
        """
        if self.server is not None:
            return
        self.server = _ConnectionTrackingServer(
            [SecurityControllerApiService(api=self.api)]
        )
        await self.server.start(path=self.socketPath)

    async def async_stopServer(self) -> None:
        """Take the Security Controller away, the way a deleted Pod goes away.

        Three things happen, and all three are needed to be that rather than
        something weaker. The listening socket stops accepting, the socket file
        is unlinked -- a stale one on disk is dialled successfully and then
        fails on read, a different failure from the one a stopped server
        produces -- and the connections already open are aborted.

        The last is the one that is easy to miss. `grpclib.server.Server.close`
        cancels in-flight handlers and stops accepting, but leaves established
        connections up, so a client that dialled earlier keeps making
        successful calls over a server that is supposedly gone. A test that
        skipped it would pass against a Flow Server that handles no outage at
        all.
        """
        if self.server is None:
            return
        self.server.close()
        await self.server.wait_closed()
        self.server.abortConnections()
        self.server = None
        if os.path.exists(self.socketPath):
            os.unlink(self.socketPath)

    async def async_close(self) -> None:
        if getattr(self, "server", None) is not None:
            self.server.close()
            await self.server.wait_closed()
        # The binary's shutdown order: the cache waits for a fetch in flight,
        # then its client closes.
        if getattr(self, "capabilityKeyCache", None) is not None:
            await self.capabilityKeyCache.async_close()
        if getattr(self, "_ctsClient", None) is not None:
            await self._ctsClient.async_close()
        if getattr(self, "ctsServer", None) is not None:
            await self.ctsServer.async_stop()
        if getattr(self, "_engine", None) is not None:
            await self._engine.dispose()
        if getattr(self, "_serverProcess", None) is not None:
            self._stopDbServer()
        if getattr(self, "_tmpDir", None) is not None:
            self._tmpDir.cleanup()

    # ------------------------------------------------------------- the seams

    def target(self) -> str:
        """The Security Controller target, as `parseTarget` accepts it."""
        return f"unix://{self.socketPath}"

    def principal(self, name: str) -> str:
        """A service principal on this harness's organization."""
        return f"service:{name}@{self.organizationId}-workloads.lumesof.dev"

    async def async_namespaceFor(self, principal: str) -> str:
        """The namespace this cluster drew for `principal`, from its own row.

        Read rather than recomputed: the name is 100 random bits the Security
        Controller drew at admission, so the row is the only place it exists. A
        test that computed a name instead would be asserting against its own
        arithmetic, which is exactly what the old `sha256(principal)[:16]` rule
        allowed.
        """
        record = await self.store.async_loadIdentity(principal=principal)
        assert record is not None, f"no identity has been admitted for {principal}"
        return record.namespace_name

    def writeFlowServerProjectedToken(
        self, directory: str, *, service_account: str = ""
    ) -> str:
        """The token the control-namespace manifest mounts into the Flow Server Pod.

        Issued by the fake API server for the control namespace's `flow-server`
        ServiceAccount, which is the one ServiceAccount the admission calls
        admit. Written to a file because that is how the real one arrives: a
        projected volume, re-read on every call.

        `service_account` names a different account, which is how a test reaches
        the admission refusal without substituting anything for it: the token
        is genuinely issued by the fake API server, genuinely reviewed, and
        genuinely not Flow Server's.
        """
        path = os.path.join(directory, "token")
        self.rotateFlowServerProjectedToken(path, service_account=service_account)
        return path

    def rotateFlowServerProjectedToken(
        self, path: str, *, service_account: str = ""
    ) -> str:
        """Write a freshly issued token over `path`, as the kubelet does.

        Returns the new token, so a test can retire the old one at the fake API
        server and show the next call read the file again.
        """
        token = self.kubernetes.issueProjectedToken(
            namespace=CONTROL_NAMESPACE,
            serviceAccount=service_account or FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            podName="flow-server-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )
        with open(path, "w", encoding="ascii") as handle:
            handle.write(token)
        return token

    def issueOperatorProjectedToken(self, *, namespace: str, podName: str) -> str:
        """A projected token for an operator Pod in an identity namespace."""
        return self.kubernetes.issueProjectedToken(
            namespace=namespace,
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName=podName,
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

    def mintCapabilityToken(
        self,
        *,
        submission_hash: str,
        service_principals: list[str],
        owner: str = DEFAULT_OWNER,
        signing_key: ed25519.Ed25519PrivateKey | None = None,
        token_id: uuid.UUID | None = None,
    ) -> str:
        """A real capability token, from the real minter.

        `submission_hash` is the caller's, computed with `jobSubmissionHashHex`
        over the exact DAG bytes and overrides it is about to submit. It is not derived from a `Dag` here on purpose: a helper that
        re-serialized the message would hide the one mistake this binding
        exists to catch -- `Operator.init_args` is a protobuf map, and map
        fields serialize in a per-process random order.

        `owner` becomes the token's subject through the same `ownerSubject` Flow
        Server refuses on -- a user's, or a WORKLOAD's `service:<uuid>` --, so a token minted here is one the real server
        accepts for a request carrying that owner, and a test that wants the
        owner-mismatch refusal asks for it by passing a different one.
        """
        subject = ownerSubject(owner)
        accessor = (
            {"service_identity_uuid": uuid.UUID(subject[len("service:"):])}
            if subject.startswith("service:")
            else {"user_id": ownerUserId(owner)}
        )
        return mintJobCapabilityToken(
            signing_key=self.signingKey if signing_key is None else signing_key,
            **accessor,
            cluster_id=self.clusterId,
            submission_hash=submission_hash,
            service_principals=service_principals,
            now_unix=int(self.clock().timestamp()),
            issuer=self.capabilityIssuer,
            token_id=token_id,
        ).token

    async def async_flowServerBearer(
        self, lifetime: datetime.timedelta = datetime.timedelta(hours=1)
    ) -> str:
        """A Flow Server access token, minted the way the real one is."""
        minted = await self._flowServerManager.async_mintFlowServerAccessToken(
            lifetime=lifetime
        )
        return minted.token

    async def async_hasReference(
        self, *, capability_token_id: uuid.UUID, principal: str
    ) -> bool:
        """Whether the store still holds a (token, identity) reference.

        Read straight out of the security database rather than inferred from an
        RPC answer, so a test asserting that a release happened is asserting
        about the durable state and not about a code path.
        """
        return await self.store.async_hasReference(
            token_id=capability_token_id, principal=principal
        )

    async def async_referenceTokenIds(self) -> set[uuid.UUID]:
        async with self.sessionMaker() as session:
            rows = (
                await session.execute(select(TabTokenIdentityReferences.token_id))
            ).scalars()
            return {row for row in rows}

    # --------------------------------------------------- production helpers

    async def _async_enrollForReal(self) -> None:
        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self.clusterId,
                bootstrap_token_path=pathlib.Path(self._bootstrapTokenPath),
            ),
            store=self.securityStore,
            wrapper=self.wrapper,
            sim_api=self.sim,
            clock=self.clock,
            sleep=_async_noSleep,
        ).async_ensureEnrolled()
        if outcome != EnrollmentOutcome.ENROLLED:
            raise RuntimeError(f"enrollment did not complete: {outcome}")

    async def _async_certifyFlowServerForReal(self) -> None:
        self._flowServerManager = FlowServerIdentityManager(
            config=FlowServerIdentityConfig(),
            store=self.securityStore,
            wrapper=self.wrapper,
            sim_api=self.sim,
            minter=self.minter,
            cluster_id=self.clusterId,
            principal=flowServerPrincipal(self.clusterId),
            clock=self.clock,
            sleep=_async_noSleep,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        outcome = await self._flowServerManager.async_ensureCertified()
        if outcome != InfrastructureOutcome.CERTIFIED:
            raise RuntimeError(f"Flow Server certification did not complete: {outcome}")

    def flowServerPrincipal(self) -> str:
        return flowServerPrincipal(self.clusterId)

    def _writeTrustDir(self) -> str:
        """Design §8.6's anchors file, the way Cluster Manager's ConfigMap writes it."""
        directory = tempfile.mkdtemp(dir=self._tmpDir.name, prefix="trust_")
        with open(
            os.path.join(directory, SIM_ANCHORS_FILE_NAME), "w", encoding="ascii"
        ) as handle:
            handle.write(
                self.sim.issuerPublicKey.public_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PublicFormat.SubjectPublicKeyInfo,
                ).decode("ascii")
            )
        return directory

    async def _async_startCapabilityKeyDiscovery(
        self,
    ) -> CachedCapabilityTokenVerifier | None:
        """The binary's `lumesof`-mode startup of design §8.6, or `None` in `fake`.

        A `cts.api` JWKS endpoint on a Unix socket publishes the signing key's
        public half; the real CTS client, key cache and verifier read it. The
        first fetch must have succeeded before this returns -- checked against
        the endpoint's own request count -- so no test sees the `UNAVAILABLE`
        a cache with no keys answers.
        """
        if self.fixedCapabilityToken is not None:
            return None
        self.ctsServer = CapabilityJwksServer(socket_dir=self.socketDir)
        self.ctsServer.setKeys([self.signingKey.public_key()])
        await self.ctsServer.async_start()
        self._ctsClient = HttpxCtsApiClient(base_url=self.ctsServer.base_url)
        self.capabilityKeyCache = CapabilityKeyCache(
            fetch_keys=self._ctsClient.async_getVerificationKeys
        )
        if not await self.capabilityKeyCache.async_start():
            raise RuntimeError("the first capability key fetch failed")
        if self.ctsServer.requestCount != 1:
            raise RuntimeError(
                f"expected one capability key fetch at startup, the endpoint saw "
                f"{self.ctsServer.requestCount}"
            )
        return CachedCapabilityTokenVerifier(
            cache=self.capabilityKeyCache,
            clock=lambda: int(self.clock().timestamp()),
        )

    # ------------------------------------------------------ fixture plumbing

    @staticmethod
    def _allocateFreePort() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    @staticmethod
    def _resolveDbServerBinary() -> str:
        relpath = (
            "_main/lumecode/crdb/schemas/security_controller/"
            "security_controller_inmemory_db_server"
        )
        runfiles = Runfiles.Create()
        if runfiles is not None:
            resolved = runfiles.Rlocation(relpath)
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
            f"--bind=unix://{self.socketDir}",
            "--database",
            "security_controller",
            "--sql-port",
            str(self._sqlPort),
            "--store-size",
            "1GiB",
        ]
        logger.info("starting security_controller_inmemory_db_server: %s", " ".join(command))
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
                logger.info("security_controller_inmemory_db_server: %s", line.rstrip())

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

    async def _async_waitForDbReady(self) -> None:
        deadline = time.monotonic() + _STARTUP_TIMEOUT_S
        socketPath = os.path.join(self.socketDir, f".s.PGSQL.{self._sqlPort}")
        lastError: Exception | None = None
        while time.monotonic() < deadline:
            if self._serverProcess.poll() is not None:
                raise RuntimeError(
                    f"security_controller_inmemory_db_server exited early with code "
                    f"{self._serverProcess.returncode}\nRecent output:\n"
                    f"{''.join(self._serverOutput[-120:])}"
                )
            if not os.path.exists(socketPath):
                await asyncio.sleep(_STARTUP_POLL_S)
                continue
            try:
                async with self.sessionMaker() as session:
                    await session.execute(
                        select(TabTokenIdentityReferences.token_id).limit(1)
                    )
                return
            except Exception as exc:
                lastError = exc
            await asyncio.sleep(_STARTUP_POLL_S)
        raise RuntimeError(
            f"timed out waiting for the security_controller in-memory DB over UDS. "
            f"Last error: {lastError}\nRecent output:\n"
            f"{''.join(self._serverOutput[-120:])}"
        )
