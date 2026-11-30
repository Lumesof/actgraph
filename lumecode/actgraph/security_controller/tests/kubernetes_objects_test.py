"""Tests for `IdentityObjectManager` against real PostgreSQL and the real fake.

Everything on the path is real: the in-memory PostgreSQL fixture the security
schema owns, reached over a UNIX domain socket; the generated ORM; the real
`WorkloadStore`; the real `JobAdmitter` driving real capability tokens the
capability minter signed; and the real `renderIdentityNamespace` of
`//lumecode/actgraph/cluster:namespace_posture`, so the objects asserted here
are the objects the cluster manifest builder renders for the operator namespace
rather than a shape this test invented.

Kubernetes is faked only through `FakeKubernetesApi`, which is the seam the
Security Controller design fixes: it enforces the API server's invariants --
409 on a duplicate name, 404 on a namespaced create into a namespace that does
not exist, a cascade on namespace delete -- and it can be made to fail on
demand, which is how the `kubernetes_objects_ready` false path is reached. No
`unittest.mock` appears anywhere in this file.

**The fake enforces no RBAC**, and that is worth stating because this file
exercises the pull-Secret copy end to end. Nothing here would notice a
ClusterRole that does not grant a verb the manager calls: a 403 on a real
cluster is a green test here. The grant is pinned separately, against the
rendered manifests, by `//lumecode/actgraph/cluster:foundational_components_test`
and `//lumecode/actgraph/cluster:security_controller_interface_test` -- and the
production code is written so no Secret outside the control namespace is ever
read, which is the property those tests assert.

The clock and the sleep are injected. `unreferenced_since` is stamped by the
database with its own `now()`, so the grace-period tests read the stamp back
and drive the injected clock relative to it rather than assuming the two agree.
"""

from __future__ import annotations

import asyncio
import base64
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
from dataclasses import dataclass
from typing import Awaitable, Callable, Mapping, Optional, Sequence

from cryptography.hazmat.primitives.asymmetric import ed25519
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
    ResolveWorkloadIncarnationsRequest,
    WorkloadIncarnation,
    WorkloadIncarnationState,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.actgraph.cluster.namespace_posture import (
    DEFAULT_SERVICE_ACCOUNT_NAME,
    EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
    EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,
    IDENTITY_NAMESPACE_LABEL_KEY,
    IDENTITY_NAMESPACE_LABEL_VALUE,
    SERVICE_PRINCIPAL_ANNOTATION_KEY,
    IdentityNamespaceSpec,
    renderIdentityNamespace,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    HTTP_CONFLICT,
    ConfigMap,
    KubernetesApi,
    KubernetesApiConnectionError,
    NamespaceInfo,
    NamespaceSpec,
    Secret,
    ServiceAccountSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE_NAMESPACE,
    OPERATION_CREATE_OWNED_SECRET,
    OPERATION_CREATE_NETWORK_POLICY,
    OPERATION_CREATE_OR_REPLACE_SECRET,
    OPERATION_CREATE_SERVICE_ACCOUNT,
    OPERATION_DELETE_NAMESPACE,
    OPERATION_GET_CONFIG_MAP,
    OPERATION_GET_SECRET,
    OPERATION_GET_SERVICE_ACCOUNT,
    OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS,
    FakeKubernetesApi,
    buildPod,
)
from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.security_controller.custody.keys import ClusterSecretKeyWrapper
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    ImagePullerNotCertified,
)
from lumecode.actgraph.security_controller.health_report import (
    MintedAccessToken,
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.tests.capability_keys_fixture import (
    InProcessCapabilityKeys,
)
from lumecode.actgraph.security_controller.workload.admission import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    AdmissionConfig,
    AdmissionOutcome,
    JobAdmitter,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
    ImagePullConnection,
    ImagePullConnectionsReader,
    ReadState,
)
from lumecode.actgraph.security_controller.workload.kubernetes_objects import (
    DEFAULT_GRACE_PERIOD,
    IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT,
    IDENTITY_PULL_SECRET_MISSING_EVENT,
    IDENTITY_REMOVAL_DEFERRED_EVENT,
    IDENTITY_UUID_ANNOTATION_KEY,
    MAX_NAMESPACE_DRAWS,
    PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES,
    PULL_SECRET_SOURCE_UNREADABLE_EVENT,
    IdentityNamespaceConflict,
    IdentityObjectManager,
    UnsupportedIdentityManifestError,
)
from lumecode.actgraph.security_controller.workload.lazy_kubernetes_api import (
    KUBERNETES_CLIENT_UNAVAILABLE_EVENT,
    LazyKubernetesApi,
)
from lumecode.actgraph.security_controller.workload.pull_credential import (
    DOCKERCONFIGJSON_KEY,
    DOCKERCONFIGJSON_SECRET_TYPE,
    LORE_USERNAME,
    PULL_DOCUMENT_EMPTY_EVENT,
    PULL_DOCUMENT_RESIDUAL_EVENT,
    NoRegistryEntries,
    PullCredentialComposer,
    PullEntry,
    RegistryEntryProvider,
)
from lumecode.actgraph.security_controller.workload.store import WorkloadStore

logger = logging.getLogger(__name__)

_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_CONTROL_NAMESPACE = "lumeflow"
# The name the cluster component passes on `--image-pull-secret-name` for a
# Google Artifact Registry cluster. The Security Controller knows it only as a
# flag value, which is why this is a local constant rather than an import: that
# the component passes exactly this name is the cluster suite's assertion.
_PULL_SECRET_NAME = "gar-pull"
_NOW = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
_ONE_MINUTE = datetime.timedelta(minutes=1)
# `--lore-registry-host`: the LORe entry's key.
_LORE_PREFIX = "lore.example.test"
# The prefix of the one mapping Cluster Manager writes into the ConfigMap.
_MAPPED_PREFIX = "us-central1-docker.pkg.dev/example-project/operators"
# A deploy-written entry, `email` and all, which composition copies unchanged.
_COPIED_HOST = "us-docker.pkg.dev"
_COPIED_ENTRY = {
    "username": "oauth2accesstoken",
    "password": "deployer-access-token",
    "auth": base64.b64encode(b"oauth2accesstoken:deployer-access-token").decode(),
    "email": "deployer@example.test",
}
_ROTATED_COPIED_ENTRY = {
    "username": "oauth2accesstoken",
    "password": "rotated-deployer-access-token",
    "auth": base64.b64encode(
        b"oauth2accesstoken:rotated-deployer-access-token"
    ).decode(),
}


class _ImagePullerTokens:
    """The composer's token source: an `async def` minting one-hour tokens.

    Stands in for `FlowServerIdentityManager.async_mintAccessToken`, whose real
    mint path `pull_credential_test` covers against a certified `image-puller`.
    `fixed` answers the same token every time, which is how a restart test
    shows that identical bytes are still rewritten once. `failWith` makes
    every call raise it, as the real manager does before `image-puller` is
    certified.
    """

    def __init__(self, clock: Callable[[], datetime.datetime], *, fixed: bool = False) -> None:
        self._clock = clock
        self._fixed = fixed
        self.mints: list[MintedAccessToken] = []
        self._fixedToken: MintedAccessToken | None = None
        self.failWith: Exception | None = None

    async def __call__(self) -> MintedAccessToken:
        if self.failWith is not None:
            raise self.failWith
        issued = int(self._clock().timestamp())
        minted = MintedAccessToken(
            token=f"image-puller-token-{uuid.uuid4().hex}",
            token_id=uuid.uuid4(),
            issued_at_unix=issued,
            expires_at_unix=issued + 3600,
        )
        if self._fixed:
            if self._fixedToken is None:
                self._fixedToken = minted
            minted = self._fixedToken
        self.mints.append(minted)
        return minted


class _RegistryEntries:
    """A real `RegistryEntryProvider` answering fixed entries.

    Stands in for #7724's acquisition through `scp-api`, an external
    service; records the mappings it is given on every pass.
    """

    def __init__(self, entries: Mapping[str, PullEntry] | None = None) -> None:
        self.entries = dict(entries or {})
        self.calls: list[tuple[ImagePullConnection, ...]] = []

    async def async_entries(
        self, *, mappings: Sequence[ImagePullConnection], now_unix: int
    ) -> Mapping[str, PullEntry]:
        self.calls.append(tuple(mappings))
        return dict(self.entries)


def _registryAuths(password: str) -> dict[str, str]:
    return {
        "username": "oauth2accesstoken",
        "password": password,
        "auth": base64.b64encode(f"oauth2accesstoken:{password}".encode()).decode(),
    }


def _decodedAuths(secret: Secret) -> dict:
    """The `auths` of a written `dockerconfigjson` Secret."""
    return json.loads(
        base64.b64decode(secret.data[DOCKERCONFIGJSON_KEY], validate=True)
    )["auths"]


def _loreAuths(token: str) -> dict[str, str]:
    return {
        "username": LORE_USERNAME,
        "password": token,
        "auth": base64.b64encode(f"{LORE_USERNAME}:{token}".encode()).decode(),
    }


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


class _EventCapturingHandler(logging.Handler):
    """Keeps every record, so a structured `event` can be looked up by name.

    Separate from `_CollectingHandler` above, which keeps formatted lines: the
    structured event and its attributes live on the record, not in the message,
    and asserting on a formatted string would pass for a line that merely
    mentioned the event name.
    """

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def eventNames(self) -> list[str]:
        return [
            str(record.__dict__.get(lumesof_logging.EVENT, ""))
            for record in list(self.records)
        ]

    def recordForEvent(self, event: str) -> logging.LogRecord | None:
        for record in list(self.records):
            if record.__dict__.get(lumesof_logging.EVENT) == event:
                return record
        return None


class _NeverAdoptsWorkloadStore(WorkloadStore):
    """The real store, with the mark-ready compare-and-set always losing.

    `async_markKubernetesObjectsReady` returns `False` when the row moved off
    the namespace the pass built -- another pass redrew the name under it. This
    subclass makes that the answer every time, which is a state the real store
    reaches whenever two passes keep overtaking each other; everything else,
    including the row it reads back, is the real store over the real database.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.markReadyAttempts = 0

    async def async_markKubernetesObjectsReady(
        self, *, principal: str, namespace_name: str
    ) -> bool:
        self.markReadyAttempts += 1
        # A lost compare-and-set writes nothing, so neither does this: the row
        # stays exactly as the real store would have left it.
        return False


class _RecreatedSimApi:
    """`FakeSimApi`, after one workload name was deleted and recreated.

    The real protocol over the real fake: resolving `principal` answers `LIVE`
    with `successor`, as SIM answers once the name is created again as a new
    identity; every other principal and every other call is the fake's own.
    The fake cannot recreate a name itself, which is the reason for the
    wrapper. This file only admits through it; certification of the old
    incarnation, which SIM then refuses, is `admission_test`'s.
    """

    def __init__(
        self, *, delegate: FakeSimApi, principal: str, successor: uuid.UUID
    ) -> None:
        self._delegate = delegate
        self._principal = principal
        self._successor = successor

    async def async_enrollSecurityController(self, *, bearer_token, request):
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_rotateSecurityController(self, *, bearer_token, request):
        return await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(self, *, bearer_token, request):
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(self, *, bearer_token, request):
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        answers = await self._delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )
        return [
            WorkloadIncarnation(
                workload_principal=answer.workload_principal,
                state=WorkloadIncarnationState.LIVE,
                identity_uuid=self._successor,
            )
            if answer.workload_principal == self._principal
            else answer
            for answer in answers
        ]


@dataclass
class _EveryNamespaceTakenKubernetesApi(FakeKubernetesApi):
    """The real fake, on a cluster where every name is already somebody else's.

    Only the read is overridden, and only to answer "this exists and is
    annotated for someone else" -- which is a state the real API server can be
    in and the fake has no other way to be put into for a name drawn at random.
    Every create, every invariant and the cascade are the fake's own.
    """

    foreignPrincipal: str = "service:someone-else@0-workloads.lumesof.dev"

    async def async_getNamespace(self, *, name: str) -> NamespaceInfo | None:
        existing = await super().async_getNamespace(name=name)
        if existing is not None:
            return existing
        return NamespaceInfo(
            name=name,
            annotations={SERVICE_PRINCIPAL_ANNOTATION_KEY: self.foreignPrincipal},
        )


@dataclass
class _RendezvousKubernetesApi(FakeKubernetesApi):
    """The real fake, holding two ensure passes together at one namespace read.

    A subclass rather than a mock: every verb, every invariant and the delete
    cascade are the fake's own. The only addition is a barrier at
    `async_getNamespace` for one name, which is how a test makes two passes
    that would otherwise run to completion one after the other actually
    overlap. Without it a single-threaded event loop would run the first
    `async_ensureObjects` to the end before the second started, and the race
    the guards exist for would never be reached.
    """

    rendezvousOn: str = ""
    rendezvousParties: int = 2
    _barrier: Optional["asyncio.Barrier"] = None

    async def async_getNamespace(self, *, name: str) -> NamespaceInfo | None:
        if name and name == self.rendezvousOn:
            if self._barrier is None:
                self._barrier = asyncio.Barrier(self.rendezvousParties)
            await self._barrier.wait()
        return await super().async_getNamespace(name=name)


@dataclass
class _DeleteHookedKubernetesApi(FakeKubernetesApi):
    """The real fake, with a hook that runs *inside* a namespace delete.

    A subclass rather than a mock: every other verb, every invariant, and the
    delete's own cascade are the fake's. The hook exists so the removal race can
    be driven for real -- a job re-admitted between the idle check and the
    delete -- instead of by calling things in a suggestive order.
    """

    onDeleteNamespace: Optional[Callable[[], Awaitable[None]]] = None

    async def async_deleteNamespace(self, *, name: str) -> None:
        hook = self.onDeleteNamespace
        if hook is not None:
            # Once. A recursive re-entry would be the test racing itself.
            self.onDeleteNamespace = None
            await hook()
        await super().async_deleteNamespace(name=name)


class IdentityObjectManagerTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="kubernetes_objects_test_")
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

        self._signingKey = ed25519.Ed25519PrivateKey.generate()
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._userId = uuid.uuid4()

        self._drawnNamespaceNames: list[str] = []
        # Names a test forces the store to draw, consumed one per draw. Empty
        # for every test that does not care which name an identity gets, which
        # is all but the adoption ones.
        self._forcedNamespaceNames: list[str] = []
        self._store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self._api = _DeleteHookedKubernetesApi()
        # Mutable so a single test can move time without rebuilding the manager.
        self._now = _NOW
        self._sleeps: list[float] = []
        self._manager = IdentityObjectManager(
            api=self._api,
            store=self._store,
            control_namespace=_CONTROL_NAMESPACE,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
        )
        # The keys the Capability Token Service publishes, behind the real CTS
        # key cache and verifier admission runs through (design §8.6).
        self._capabilityKeys = InProcessCapabilityKeys(
            clock=lambda: self._now,
            published={self._keyIdOf(self._signingKey): self._signingKey.public_key()},
        )
        await self._capabilityKeys.async_start()
        # Admission pins each identity to an incarnation (design §8.3), which
        # it resolves through SIM with the Security Controller's own
        # credential: a real `FakeSimApi`, and an enrollment through the real
        # `Enroller` once the database is up.
        self._sim = FakeSimApi(clock=lambda: self._now, token_env=FAKE_TOKEN_ENV)
        self._sim.registerCluster(self._clusterId, self._organizationId)
        self._securityStore = SecurityStore(session_maker=self._sessionMaker)
        self._incarnationResolver = IncarnationResolver(
            sim_api=self._sim,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            minter=ServiceIdentityTokenMinter(
                lambda: self._now, issuer=FAKE_TOKEN_ENV.simIssuer
            ),
            cluster_id=self._clusterId,
            clock=lambda: self._now,
            services_audience=FAKE_TOKEN_ENV.servicesAudience,
        )
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=self._manager,
        )

        await self.async_waitForDbReady()
        await self._async_enrollForReal()

    async def _async_enrollForReal(self) -> None:
        """The operational certificate the resolver authenticates to SIM with."""
        tokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")

        async def _noSleep(seconds: float) -> None:
            return None

        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self._clusterId,
                bootstrap_token_path=pathlib.Path(tokenPath),
            ),
            store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=lambda: self._now,
            sleep=_noSleep,
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    async def _async_pinsOf(self, principal: str) -> dict[str, uuid.UUID]:
        """The `pins` a direct store admission of an admitted principal passes."""
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None and record.identity_uuid is not None
        return {principal: record.identity_uuid}

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    # ------------------------------------------------------- fixture plumbing

    async def _async_recordSleep(self, seconds: float) -> None:
        self._sleeps.append(seconds)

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
                    # Wait for migrations to finish before CRUD begins.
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

    # ------------------------------------------------------ production helpers

    def _keyIdOf(self, signing_key: ed25519.Ed25519PrivateKey) -> str:
        """The `kid` the minter puts in a token's header, read back off a token."""
        probe = mintJobCapabilityToken(
            signing_key=signing_key,
            user_id=uuid.uuid4(),
            cluster_id=uuid.uuid4(),
            submission_hash=_SUBMISSION_HASH,
            service_principals=[
                f"service:probe@{uuid.uuid4()}-workloads.lumesof.dev"
            ],
            now_unix=int(_NOW.timestamp()),
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        )
        return readJobCapabilityKeyReference(probe.token)

    def _newNamespaceName(self) -> str:
        """One draw, forced when a test has queued a name to force.

        The real generator otherwise. Forcing exists because the adoption tests
        have to place a namespace on the fake API server *before* the name is
        drawn, and a 100-bit random draw cannot be guessed.
        """
        if self._forcedNamespaceNames:
            name = self._forcedNamespaceNames.pop(0)
        else:
            name = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._drawnNamespaceNames.append(name)
        return name

    def _principal(self, name: str) -> str:
        return f"service:{name}@{self._organizationId}-workloads.lumesof.dev"

    def _mintToken(
        self, *, token_id: uuid.UUID, service_principals: list[str]
    ) -> str:
        return mintJobCapabilityToken(
            signing_key=self._signingKey,
            user_id=self._userId,
            cluster_id=self._clusterId,
            submission_hash=_SUBMISSION_HASH,
            service_principals=service_principals,
            token_id=token_id,
            now_unix=int(self._now.timestamp()),
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        ).token

    async def _async_admit(
        self, *, principal: str, token_id: uuid.UUID | None = None
    ) -> tuple[uuid.UUID, object]:
        """Admit one job for one identity through the real admitter."""
        tokenId = uuid.uuid4() if token_id is None else token_id
        result = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                token_id=tokenId, service_principals=[principal]
            ),
        )
        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        return tokenId, result

    async def _async_expectedManifests(self, *, principal: str) -> list[dict]:
        """What the renderer emits for this identity, from the renderer itself."""
        return renderIdentityNamespace(
            IdentityNamespaceSpec(
                namespace_name=await self._async_namespaceOf(principal=principal),
                control_namespace=_CONTROL_NAMESPACE,
                service_principal=principal,
                service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            )
        )

    async def _async_namespaceOf(self, *, principal: str) -> str:
        """The namespace this cluster drew for `principal`, read off its row.

        The name is 100 random bits drawn at admission, so the row is the only
        place it exists. A test that recomputed it would be asserting against
        its own copy of a rule the production code no longer has.
        """
        record = await self._async_identityRow(principal=principal)
        return record.namespace_name

    async def _async_identityRow(self, *, principal: str):
        record = await self._store.async_loadIdentity(principal=principal)
        self.assertIsNotNone(record)
        return record

    async def _async_unreferencedSince(
        self, *, principal: str
    ) -> datetime.datetime:
        """The database's own `unreferenced_since` stamp, as UTC-aware."""
        record = await self._async_identityRow(principal=principal)
        stamp = record.unreferenced_since
        self.assertIsNotNone(stamp)
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=datetime.timezone.utc)
        return stamp

    # -------------------------------------------------------------- creation

    async def test_admissionCreatesTheFullNamespacePosture(self) -> None:
        principal = self._principal("payments")

        _, result = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)

        created = self._api.namespaces[namespace]
        self.assertEqual(
            created.labels.get(IDENTITY_NAMESPACE_LABEL_KEY),
            IDENTITY_NAMESPACE_LABEL_VALUE,
        )
        self.assertEqual(
            created.annotations.get(SERVICE_PRINCIPAL_ANNOTATION_KEY), principal
        )

        operatorAccount = self._api.serviceAccounts[
            (namespace, IDENTITY_SERVICE_ACCOUNT_NAME)
        ]
        self.assertFalse(operatorAccount.automount_service_account_token)
        defaultAccount = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertFalse(defaultAccount.automount_service_account_token)

        binding = self._api.roleBindings[
            (namespace, EXECUTOR_CONTROL_OPERATOR_ROLE_NAME)
        ]
        self.assertEqual(binding.cluster_role_name, EXECUTOR_CONTROL_OPERATOR_ROLE_NAME)
        self.assertEqual(
            binding.service_account_name,
            EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
        )
        self.assertEqual(binding.service_account_namespace, _CONTROL_NAMESPACE)

        # Every policy the renderer emits, and no fewer: a namespace missing one
        # of them is default-allow in the direction that policy covered.
        expectedPolicies = [
            manifest
            for manifest in (await self._async_expectedManifests(principal=principal))
            if manifest["kind"] == "NetworkPolicy"
        ]
        storedPolicies = [
            manifest
            for (storedNamespace, _), manifest in self._api.networkPolicies.items()
            if storedNamespace == namespace
        ]
        self.assertEqual(len(storedPolicies), len(expectedPolicies))
        self.assertEqual(
            sorted(manifest["metadata"]["name"] for manifest in storedPolicies),
            sorted(manifest["metadata"]["name"] for manifest in expectedPolicies),
        )
        for expected in expectedPolicies:
            self.assertEqual(
                self._api.networkPolicies[(namespace, expected["metadata"]["name"])],
                expected,
            )

    async def test_ensureObjectsIsIdempotent(self) -> None:
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        namespacesBefore = dict(self._api.namespaces)
        accountsBefore = dict(self._api.serviceAccounts)
        bindingsBefore = dict(self._api.roleBindings)
        policiesBefore = dict(self._api.networkPolicies)

        # Twice more. Every create answers 409 and the pass still completes.
        await self._manager.async_ensureObjects(principal=principal)
        await self._manager.async_ensureObjects(principal=principal)

        self.assertEqual(self._api.namespaces, namespacesBefore)
        self.assertEqual(self._api.serviceAccounts, accountsBefore)
        self.assertEqual(self._api.roleBindings, bindingsBefore)
        self.assertEqual(self._api.networkPolicies, policiesBefore)
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertIn(namespace, self._api.namespaces)

    async def test_networkPolicyFailureLeavesObjectsNotReadyAndRetryCompletes(
        self,
    ) -> None:
        principal = self._principal("payments")
        # A 403 rather than a 409: "already exists" is the one status the
        # manager is allowed to swallow, and a permission failure must not be.
        self._api.queueApiError(
            OPERATION_CREATE_NETWORK_POLICY, status=403, reason="Forbidden"
        )

        _, result = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        self.assertFalse(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        # The job is admitted regardless: its reference is written and its
        # capability token is burned.
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=(await self._async_onlyReferenceTokenId()),
                principal=principal,
            )
        )

        completed = await self._manager.async_retryPendingObjects()

        self.assertEqual(completed, 1)
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)
        expectedPolicies = [
            manifest
            for manifest in (await self._async_expectedManifests(principal=principal))
            if manifest["kind"] == "NetworkPolicy"
        ]
        for expected in expectedPolicies:
            self.assertEqual(
                self._api.networkPolicies[(namespace, expected["metadata"]["name"])],
                expected,
            )

    async def test_conflictOnCreateIsTreatedAsAlreadyPresent(self) -> None:
        """A 409 is the one status `async_ensureObjects` completes through."""
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        self._api.queueApiError(
            OPERATION_CREATE_NETWORK_POLICY,
            status=HTTP_CONFLICT,
            reason="AlreadyExists",
        )

        await self._manager.async_ensureObjects(principal=principal)

        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)

    async def test_unknownManifestKindIsAHardErrorNamingTheKind(self) -> None:
        """A kind with no seam call must fail, never be silently skipped."""
        with self.assertRaises(UnsupportedIdentityManifestError) as caught:
            await self._manager._async_applyManifest(
                namespace="lumeflow-id-0123456789abcdef",
                manifest={
                    "apiVersion": "v1",
                    "kind": "ResourceQuota",
                    "metadata": {"name": "identity-quota"},
                },
                imagePullSecretsTrusted=True,
            )
        self.assertIn("ResourceQuota", str(caught.exception))

    # --------------------------------------------------------------- removal

    async def test_removalAtExactlyTheGracePeriodDeletesNamespaceAndRow(self) -> None:
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)

        # One minute short of the grace period: nothing goes.
        self._now = stamp + DEFAULT_GRACE_PERIOD - _ONE_MINUTE
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        self.assertIn(namespace, self._api.namespaces)
        self.assertIsNotNone(await self._store.async_loadIdentity(principal=principal))

        # Exactly the grace period: both go.
        self._now = stamp + DEFAULT_GRACE_PERIOD
        self.assertEqual(
            await self._manager.async_removeIdleIdentities(), [principal]
        )
        self.assertNotIn(namespace, self._api.namespaces)
        self.assertIsNone(await self._store.async_loadIdentity(principal=principal))
        # The cascade took the namespaced objects with it.
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == namespace]
        )
        self.assertFalse(
            [key for key in self._api.networkPolicies if key[0] == namespace]
        )

    async def test_reAdmissionDuringTheGracePeriodPreventsRemoval(self) -> None:
        principal = self._principal("payments")
        firstToken, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        await self._store.async_releaseJob(token_id=firstToken)
        stamp = await self._async_unreferencedSince(principal=principal)

        # A successor job starts an hour later.
        self._now = stamp + datetime.timedelta(hours=1)
        await self._async_admit(principal=principal)
        record = await self._async_identityRow(principal=principal)
        self.assertIsNone(record.unreferenced_since)

        # Well past the original stamp's grace period: nothing is removed,
        # because the clock on this identity restarted.
        self._now = stamp + DEFAULT_GRACE_PERIOD + datetime.timedelta(hours=2)
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        self.assertIn(namespace, self._api.namespaces)
        self.assertIsNotNone(await self._store.async_loadIdentity(principal=principal))

    async def test_removalIsDeferredWhileTheNamespaceHoldsADeployment(self) -> None:
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)
        self._api.putDeployment(
            _buildPreservedDeployment(namespace=namespace, name="operator-a")
        )

        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        removalLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        removalLogger.addHandler(handler)
        try:
            self._now = stamp + DEFAULT_GRACE_PERIOD
            self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        finally:
            removalLogger.removeHandler(handler)

        self.assertIn(namespace, self._api.namespaces)
        self.assertIsNotNone(await self._store.async_loadIdentity(principal=principal))
        deferred = [
            line
            for line in handler.lines
            if IDENTITY_REMOVAL_DEFERRED_EVENT in line
        ]
        self.assertEqual(len(deferred), 1)
        self.assertIn("INFO", deferred[0])
        self.assertIn(namespace, deferred[0])
        self.assertIn(principal, deferred[0])
        self.assertIn("1 Deployment(s)", deferred[0])

    async def test_removalIsDeferredWhileTheNamespaceHoldsAPod(self) -> None:
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)
        self._api.putPods(
            namespace,
            [
                buildPod(
                    namespace=namespace,
                    name="operator-a-0",
                    labels={},
                    phase="Failed",
                )
            ],
        )

        self._now = stamp + DEFAULT_GRACE_PERIOD
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])

        self.assertIn(namespace, self._api.namespaces)
        self.assertIsNotNone(await self._store.async_loadIdentity(principal=principal))

    async def test_reAdmissionInsideTheDeleteKeepsTheIdentityAndRebuildsIt(
        self,
    ) -> None:
        """The race design §8.3 names: admitted between the idle check and the delete."""
        principal = self._principal("payments")
        firstToken, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        await self._store.async_releaseJob(token_id=firstToken)
        stamp = await self._async_unreferencedSince(principal=principal)

        readinessInsideDelete: list[bool] = []

        async def _async_reAdmitInsideDelete() -> None:
            # What a concurrent admission would observe at this instant: the
            # readiness flag must already be false, or Flow Server would launch
            # an operator into a namespace that is being torn down.
            racing = await self._store.async_loadIdentity(principal=principal)
            readinessInsideDelete.append(bool(racing.kubernetes_objects_ready))
            tokenId = uuid.uuid4()
            await self._store.async_admitJob(
                token_id=uuid.uuid4(),
                token_expires_at=self._now + datetime.timedelta(hours=1),
                principals=[principal],
                pins=await self._async_pinsOf(principal),
            )

        self._api.onDeleteNamespace = _async_reAdmitInsideDelete
        self._now = stamp + DEFAULT_GRACE_PERIOD

        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])

        self.assertEqual(readinessInsideDelete, [False])
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertIsNone(record.unreferenced_since)
        self.assertNotIn(namespace, self._api.namespaces)

        completed = await self._manager.async_retryPendingObjects()

        self.assertEqual(completed, 1)
        self.assertIn(namespace, self._api.namespaces)
        rebuilt = await self._async_identityRow(principal=principal)
        self.assertTrue(rebuilt.kubernetes_objects_ready)
        # The key is untouched: the identity was never deleted and recreated,
        # so every certificate already issued over it is still the right one.
        self.assertEqual(rebuilt.wrapped_private_key, record.wrapped_private_key)

    # ------------------------------------------------------------- the loop

    async def test_runOnceRetriesPendingAndRemovesIdle(self) -> None:
        """One pass does both halves, and neither failure stops the other."""
        pending = self._principal("pending")
        idle = self._principal("idle")
        self._api.queueApiError(
            OPERATION_CREATE_NETWORK_POLICY, status=403, reason="Forbidden"
        )
        await self._async_admit(principal=pending)
        idleToken, _ = await self._async_admit(principal=idle)
        await self._store.async_releaseJob(token_id=idleToken)
        stamp = await self._async_unreferencedSince(principal=idle)
        self._now = stamp + DEFAULT_GRACE_PERIOD

        await self._manager.async_runOnce()

        self.assertTrue(
            (await self._async_identityRow(principal=pending)).kubernetes_objects_ready
        )
        self.assertIsNone(await self._store.async_loadIdentity(principal=idle))

    async def test_logsNameOnlyPrincipalsAndNamespaces(self) -> None:
        """No wrapped key, no capability token, in anything this module logs."""
        principal = self._principal("payments")
        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        try:
            tokenId, _ = await self._async_admit(principal=principal)
            await self._store.async_releaseJob(token_id=tokenId)
            stamp = await self._async_unreferencedSince(principal=principal)
            self._now = stamp + DEFAULT_GRACE_PERIOD
            await self._manager.async_removeIdleIdentities()
        finally:
            moduleLogger.removeHandler(handler)

        self.assertTrue(handler.lines)
        record = await self._store.async_loadIdentity(principal=principal)
        self.assertIsNone(record)
        for line in handler.lines:
            self.assertNotIn("wrapped", line.lower())
            self.assertNotIn("eyJ", line)  # a JWT's first characters

    # ---------------------------------------------------- adoption of a name

    async def test_aNamespaceAnnotatedForThisPrincipalIsAdopted(self) -> None:
        """The idempotent case: the namespace is already ours, so we keep it.

        A pass that created the Namespace and then died before the policies
        finds the namespace there on the next run. It carries this principal's
        annotation, so it is adopted and the rest of the posture is applied into
        it -- no redraw, and the name the row holds does not move.
        """
        principal = self._principal("payments")
        chosen = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api.putNamespace(
            NamespaceSpec(
                name=chosen,
                annotations={SERVICE_PRINCIPAL_ANNOTATION_KEY: principal},
            )
        )
        self._forcedNamespaceNames = [chosen]

        _, result = await self._async_admit(principal=principal)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertEqual(record.namespace_name, chosen)
        self.assertTrue(record.kubernetes_objects_ready)
        # Exactly one draw: the name was never reconsidered.
        self.assertEqual(self._drawnNamespaceNames, [chosen])
        self.assertIn((chosen, IDENTITY_SERVICE_ACCOUNT_NAME), self._api.serviceAccounts)

    async def test_aNamespaceOwnedByAnotherPrincipalIsRefusedAndTheNameIsRedrawn(
        self,
    ) -> None:
        """The recovery this whole check exists for.

        A namespace already sits at the drawn name -- left by an earlier life of
        this cluster, or created by something else -- and it is annotated for a
        different principal. Adopting it would run this identity's operators,
        and project this identity's tokens, inside policies and workloads
        somebody else wrote. So the row moves to a fresh name, the posture is
        built there, and the namespace that was refused is left exactly as it
        was found.
        """
        principal = self._principal("payments")
        stranger = self._principal("ledger")
        stale = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api.putNamespace(
            NamespaceSpec(
                name=stale,
                labels={"someone": "else"},
                annotations={SERVICE_PRINCIPAL_ANNOTATION_KEY: stranger},
            )
        )
        self._forcedNamespaceNames = [stale]

        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        try:
            tokenId, result = await self._async_admit(principal=principal)
        finally:
            moduleLogger.removeHandler(handler)

        # The identity is ready, and it is ready somewhere else.
        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertNotEqual(record.namespace_name, stale)
        self.assertEqual(record.namespace_name, self._drawnNamespaceNames[-1])
        # And the admission response names the namespace the identity actually
        # ended up in, not the one it drew and abandoned. Reporting the stale
        # name beside `kubernetes_objects_ready` true is how a caller would be
        # pointed at a namespace that does not exist.
        self.assertEqual(
            result.identities[0].namespace_name, record.namespace_name
        )

        # The new namespace holds the full posture and this principal's mark.
        created = self._api.namespaces[record.namespace_name]
        self.assertEqual(
            created.annotations.get(SERVICE_PRINCIPAL_ANNOTATION_KEY), principal
        )
        self.assertIn(
            (record.namespace_name, IDENTITY_SERVICE_ACCOUNT_NAME),
            self._api.serviceAccounts,
        )

        # The stale namespace is untouched: same labels, same annotation, and
        # nothing of ours created inside it.
        self.assertEqual(
            self._api.namespaces[stale].annotations.get(
                SERVICE_PRINCIPAL_ANNOTATION_KEY
            ),
            stranger,
        )
        self.assertEqual(dict(self._api.namespaces[stale].labels), {"someone": "else"})
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == stale]
        )
        self.assertFalse(
            [key for key in self._api.networkPolicies if key[0] == stale]
        )

        # The refusal is on the record, naming both principals.
        refusals = [
            line
            for line in handler.lines
            if IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT in line
        ]
        self.assertEqual(len(refusals), 1, handler.lines)
        self.assertTrue(refusals[0].startswith("WARNING "))
        self.assertIn(stale, refusals[0])
        self.assertIn(principal, refusals[0])
        self.assertIn(stranger, refusals[0])

        # And what a caller is told is the name the row now holds.
        resolved = await self._store.async_resolveReferencedIdentity(
            token_id=tokenId, principal=principal
        )
        assert resolved is not None
        self.assertEqual(resolved.namespace_name, record.namespace_name)
        self.assertTrue(resolved.kubernetes_objects_ready)

    # ---------------------------------------------- adoption by incarnation

    def _moduleLogLines(self) -> "_CollectingHandler":
        """Collect this module's log lines until the test ends."""
        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        self.addCleanup(moduleLogger.removeHandler, handler)
        return handler

    async def test_aNewNamespaceForAPinnedRowCarriesItsIdentityUuid(self) -> None:
        """Operator design §17.2: the namespace names the incarnation it serves."""
        principal = self._principal("payments")

        await self._async_admit(principal=principal)

        record = await self._async_identityRow(principal=principal)
        self.assertIsNotNone(record.identity_uuid)
        created = self._api.namespaces[record.namespace_name]
        self.assertEqual(
            created.annotations.get(IDENTITY_UUID_ANNOTATION_KEY),
            str(record.identity_uuid),
        )
        self.assertEqual(
            created.annotations.get(SERVICE_PRINCIPAL_ANNOTATION_KEY), principal
        )

    async def test_anUnannotatedNamespaceOfThisPrincipalIsAdoptedByAPinnedRow(
        self,
    ) -> None:
        """A namespace from before pinning, with this principal's mark, is kept.

        It carries the principal annotation and no incarnation -- what a
        Security Controller that predates pinning created -- so the pinned
        row adopts it: no redraw, the name does not move, and the posture is
        applied into it.
        """
        principal = self._principal("payments")
        chosen = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api.putNamespace(
            NamespaceSpec(
                name=chosen,
                annotations={SERVICE_PRINCIPAL_ANNOTATION_KEY: principal},
            )
        )
        self._forcedNamespaceNames = [chosen]

        _, result = await self._async_admit(principal=principal)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertIsNotNone(record.identity_uuid)
        self.assertEqual(record.namespace_name, chosen)
        self.assertEqual(self._drawnNamespaceNames, [chosen])
        self.assertIn((chosen, IDENTITY_SERVICE_ACCOUNT_NAME), self._api.serviceAccounts)

    async def test_aNamespacePinnedToAnotherIncarnationIsRefusedForAPinnedRow(
        self,
    ) -> None:
        """This principal's mark, another incarnation's UUID: refused, redrawn.

        The namespace a deleted predecessor left behind. The principal
        annotation matches, so only the incarnation tells it apart, and the
        row pinned to B moves to a fresh name; the stale namespace is left as
        it was found.
        """
        principal = self._principal("payments")
        predecessor = uuid.uuid4()
        stale = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api.putNamespace(
            NamespaceSpec(
                name=stale,
                annotations={
                    SERVICE_PRINCIPAL_ANNOTATION_KEY: principal,
                    IDENTITY_UUID_ANNOTATION_KEY: str(predecessor),
                },
            )
        )
        self._forcedNamespaceNames = [stale]
        lines = self._moduleLogLines()

        _, result = await self._async_admit(principal=principal)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertNotEqual(record.identity_uuid, predecessor)
        self.assertNotEqual(record.namespace_name, stale)
        self.assertEqual(result.identities[0].namespace_name, record.namespace_name)
        self.assertEqual(
            self._api.namespaces[stale].annotations.get(IDENTITY_UUID_ANNOTATION_KEY),
            str(predecessor),
        )
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == stale]
        )
        refusals = [
            line
            for line in lines.lines
            if IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT in line
        ]
        self.assertEqual(len(refusals), 1, lines.lines)
        self.assertIn("pinned to another incarnation", refusals[0])
        self.assertIn(stale, refusals[0])
        self.assertIn(str(predecessor), refusals[0])

    async def test_aNamespaceCarryingAnIncarnationIsRefusedForAnUnpinnedRow(
        self,
    ) -> None:
        """An unpinned row never adopts a namespace that names an incarnation.

        The row is unpinned the way a Security Controller that predates
        pinning left it, created through the real store; its ensure pass
        refuses the annotated namespace at its name and redraws.
        """
        principal = self._principal("payments")
        stale = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api.putNamespace(
            NamespaceSpec(
                name=stale,
                annotations={
                    SERVICE_PRINCIPAL_ANNOTATION_KEY: principal,
                    IDENTITY_UUID_ANNOTATION_KEY: str(uuid.uuid4()),
                },
            )
        )
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=stale,
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=self._wrapper.wrap(
                ed25519.Ed25519PrivateKey.generate()
            ),
            wrap_scheme=self._wrapper.scheme,
        )
        lines = self._moduleLogLines()

        await self._manager.async_ensureObjects(principal=principal)

        record = await self._async_identityRow(principal=principal)
        self.assertIsNone(record.identity_uuid)
        self.assertNotEqual(record.namespace_name, stale)
        self.assertTrue(record.kubernetes_objects_ready)
        # Created unpinned, so without an incarnation of its own.
        self.assertNotIn(
            IDENTITY_UUID_ANNOTATION_KEY,
            self._api.namespaces[record.namespace_name].annotations,
        )
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == stale]
        )
        refusals = [
            line
            for line in lines.lines
            if IDENTITY_NAMESPACE_ADOPTION_REFUSED_EVENT in line
        ]
        self.assertEqual(len(refusals), 1, lines.lines)
        self.assertIn("pinned to another incarnation", refusals[0])
        self.assertIn("an unpinned row", refusals[0])

    # ------------------------------------------------ released namespaces

    async def test_aReleasedNamespaceIsKeptWhileItHoldsAPodThenRemoved(
        self,
    ) -> None:
        """Release and drain, and the successor never adopts the old namespace.

        Job 1 runs on X, pinned to A, and leaves a failed operator's Pod
        behind. The row ends and the job is released; the next pass releases
        the row and records its namespace, and the drain keeps both the
        namespace and the record while the Pod is there. X is then admitted
        as recreated (B), with the draw forced onto the old name first: the
        successor lands in a new namespace annotated with B. Once the Pod is
        cleaned up, the next pass deletes the old namespace and forgets the
        record, and the successor's namespace is untouched.
        """
        principal = self._principal("payments")
        job1, _ = await self._async_admit(principal=principal)
        oldRow = await self._async_identityRow(principal=principal)
        oldNamespace = oldRow.namespace_name
        incarnationA = oldRow.identity_uuid
        assert incarnationA is not None
        self._api.putPods(
            oldNamespace,
            [
                buildPod(
                    namespace=oldNamespace,
                    name="operator-a-0",
                    labels={},
                    phase="Failed",
                )
            ],
        )
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=incarnationA
            )
        )
        await self._store.async_releaseJob(token_id=job1)
        lines = self._moduleLogLines()

        await self._manager.async_runOnce()

        self.assertIsNone(await self._store.async_loadIdentity(principal=principal))
        self.assertIn(oldNamespace, self._api.namespaces)
        self.assertEqual(
            [
                (r.namespace_name, r.principal, r.identity_uuid)
                for r in await self._store.async_listReleasedNamespaces()
            ],
            [(oldNamespace, principal, incarnationA)],
        )
        deferred = [
            line for line in lines.lines if IDENTITY_REMOVAL_DEFERRED_EVENT in line
        ]
        self.assertEqual(len(deferred), 1, lines.lines)
        self.assertIn(oldNamespace, deferred[0])
        self.assertIn("1 Pod(s)", deferred[0])

        incarnationB = uuid.uuid4()
        successorAdmitter = self._admitterResolvingThrough(
            _RecreatedSimApi(
                delegate=self._sim, principal=principal, successor=incarnationB
            )
        )
        self._forcedNamespaceNames = [oldNamespace]
        successor = await successorAdmitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                token_id=uuid.uuid4(), service_principals=[principal]
            ),
        )

        self.assertEqual(successor.outcome, AdmissionOutcome.ADMITTED, successor.reason)
        newRow = await self._async_identityRow(principal=principal)
        self.assertEqual(newRow.identity_uuid, incarnationB)
        self.assertNotEqual(newRow.namespace_name, oldNamespace)
        self.assertTrue(newRow.kubernetes_objects_ready)
        self.assertEqual(
            self._api.namespaces[newRow.namespace_name].annotations.get(
                IDENTITY_UUID_ANNOTATION_KEY
            ),
            str(incarnationB),
        )
        self.assertEqual(
            self._api.namespaces[oldNamespace].annotations.get(
                IDENTITY_UUID_ANNOTATION_KEY
            ),
            str(incarnationA),
        )

        self._api.putPods(oldNamespace, [])
        await self._manager.async_runOnce()

        self.assertNotIn(oldNamespace, self._api.namespaces)
        self.assertEqual(await self._store.async_listReleasedNamespaces(), [])
        self.assertIn(newRow.namespace_name, self._api.namespaces)
        self.assertEqual(await self._async_identityRow(principal=principal), newRow)

    async def test_drainingANamespaceAlreadyGoneStillForgetsItsRecord(self) -> None:
        """A not-found on the delete counts as deleted, and the record goes."""
        principal = self._principal("payments")
        job1, _ = await self._async_admit(principal=principal)
        oldRow = await self._async_identityRow(principal=principal)
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=oldRow.identity_uuid
            )
        )
        await self._store.async_releaseJob(token_id=job1)
        await self._store.async_releaseEndedIdentities()
        del self._api.namespaces[oldRow.namespace_name]

        self.assertEqual(
            await self._manager.async_drainReleasedNamespaces(),
            [oldRow.namespace_name],
        )
        self.assertEqual(await self._store.async_listReleasedNamespaces(), [])

    async def _async_releasedIdentity(self, name: str) -> str:
        """Admit `name`, end its row, release its job: returns its namespace.

        The row is ended and unreferenced; nothing has released it yet.
        """
        principal = self._principal(name)
        job, _ = await self._async_admit(principal=principal)
        row = await self._async_identityRow(principal=principal)
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=row.identity_uuid
            )
        )
        await self._store.async_releaseJob(token_id=job)
        return row.namespace_name

    async def _async_idleIdentityAtGrace(self, name: str) -> tuple[str, str]:
        """Admit and release `name`, and move the clock to its grace period.

        Returns `(principal, namespace)`; the next idle-removal pass removes
        it.
        """
        principal = self._principal(name)
        job, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        await self._store.async_releaseJob(token_id=job)
        self._now = (
            await self._async_unreferencedSince(principal=principal)
            + DEFAULT_GRACE_PERIOD
        )
        return principal, namespace

    def _managerOver(
        self, store: WorkloadStore, managerClass=IdentityObjectManager
    ) -> IdentityObjectManager:
        """A manager like the test's own, over `store`, as `managerClass`."""
        return managerClass(
            api=self._api,
            store=store,
            control_namespace=_CONTROL_NAMESPACE,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
        )

    async def test_aFailedReleasedNamespaceDeleteKeepsTheRecordUntilItSucceeds(
        self,
    ) -> None:
        """A delete that fails with anything but not-found forgets nothing.

        The released namespace's delete answers `500`: the namespace stands,
        so its record stays, and with it the guarantee that no draw takes the
        name while the namespace is there. The next pass, with nothing
        queued, deletes the namespace and then forgets the record.
        """
        oldNamespace = await self._async_releasedIdentity("payments")
        released = await self._store.async_releaseEndedIdentities()
        self.assertEqual([r.namespace_name for r in released], [oldNamespace])
        self._api.queueApiError(
            OPERATION_DELETE_NAMESPACE, status=500, reason="InternalError"
        )

        self.assertEqual(await self._manager.async_drainReleasedNamespaces(), [])

        self.assertIn(oldNamespace, self._api.namespaces)
        self.assertEqual(
            [r.namespace_name for r in await self._store.async_listReleasedNamespaces()],
            [oldNamespace],
        )

        self.assertEqual(
            await self._manager.async_drainReleasedNamespaces(), [oldNamespace]
        )

        self.assertNotIn(oldNamespace, self._api.namespaces)
        self.assertEqual(await self._store.async_listReleasedNamespaces(), [])

    async def test_aFailingReleasePassStillLetsTheDrainAndIdleRemovalRun(
        self,
    ) -> None:
        """`async_runOnce`: the release pass raising stops neither later pass.

        One released namespace is already recorded, one identity is idle at
        its grace period, and the store's release raises. The pass still
        drains the recorded namespace and removes the idle identity.
        """
        oldNamespace = await self._async_releasedIdentity("payments")
        await self._store.async_releaseEndedIdentities()
        idle, idleNamespace = await self._async_idleIdentityAtGrace("idle")
        releaseCalls: list[int] = []

        class _ReleaseFailsStore(WorkloadStore):
            async def async_releaseEndedIdentities(self):
                releaseCalls.append(1)
                raise RuntimeError("the release pass lost its database")

        manager = self._managerOver(
            _ReleaseFailsStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )

        await manager.async_runOnce()

        self.assertEqual(releaseCalls, [1])
        self.assertNotIn(oldNamespace, self._api.namespaces)
        self.assertEqual(await self._store.async_listReleasedNamespaces(), [])
        self.assertIsNone(await self._store.async_loadIdentity(principal=idle))
        self.assertNotIn(idleNamespace, self._api.namespaces)

    async def test_aFailingDrainPassStillLetsIdleRemovalRun(self) -> None:
        """`async_runOnce`: the drain raising does not stop idle removal.

        One identity is ended and unreferenced, one is idle at its grace
        period, and the manager's drain raises. The release pass before it
        still releases the ended row and records its namespace, and idle
        removal after it still removes the idle identity.
        """
        ended = self._principal("payments")
        oldNamespace = await self._async_releasedIdentity("payments")
        idle, idleNamespace = await self._async_idleIdentityAtGrace("idle")
        drainCalls: list[int] = []

        class _DrainFailsManager(IdentityObjectManager):
            async def async_drainReleasedNamespaces(self):
                drainCalls.append(1)
                raise RuntimeError("the drain pass lost its database")

        manager = self._managerOver(self._store, managerClass=_DrainFailsManager)

        await manager.async_runOnce()

        self.assertEqual(drainCalls, [1])
        self.assertIsNone(await self._store.async_loadIdentity(principal=ended))
        self.assertEqual(
            [r.namespace_name for r in await self._store.async_listReleasedNamespaces()],
            [oldNamespace],
        )
        self.assertIn(oldNamespace, self._api.namespaces)
        self.assertIsNone(await self._store.async_loadIdentity(principal=idle))
        self.assertNotIn(idleNamespace, self._api.namespaces)

    def _admitterResolvingThrough(self, sim_api) -> JobAdmitter:
        """The production admitter, resolving incarnations through `sim_api`."""
        return JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=IncarnationResolver(
                sim_api=sim_api,
                security_store=self._securityStore,
                wrapper=self._wrapper,
                minter=ServiceIdentityTokenMinter(
                    lambda: self._now, issuer=FAKE_TOKEN_ENV.simIssuer
                ),
                cluster_id=self._clusterId,
                clock=lambda: self._now,
                services_audience=FAKE_TOKEN_ENV.servicesAudience,
            ),
            clock=lambda: self._now,
            object_manager=self._manager,
        )

    async def test_aNamespaceWithNoPrincipalAnnotationIsRefusedTheSameWay(
        self,
    ) -> None:
        """No annotation is not "ours by default".

        The renderer puts `lumesof.dev/service-principal` on every namespace this
        component creates, so a namespace without one came from somewhere else
        and is exactly as unsafe to adopt as one bearing a different principal.
        """
        principal = self._principal("payments")
        stale = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api.putNamespace(NamespaceSpec(name=stale))
        self._forcedNamespaceNames = [stale]

        _, result = await self._async_admit(principal=principal)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertNotEqual(record.namespace_name, stale)
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == stale]
        )

    async def test_twoConcurrentEnsurePassesLeaveOneNamespaceAndNoOrphan(
        self,
    ) -> None:
        """Two passes for one identity must not each redraw a name of their own.

        Two ensure passes for one identity are ordinary: admission calls one
        after its transaction commits, and the retry loop calls one for every
        not-ready row. Both can read the same stranger-owned name and both can
        refuse it -- and, unguarded, both then draw a *different* replacement.
        The row ends up naming C while a fully built namespace sits at B with
        nothing pointing at it, and the pass that finished first has already
        marked "ready" by principal alone. `ResolveServiceAccount` then hands
        Flow Server C, which does not exist, and B leaks for the life of the
        cluster.

        Two `IdentityObjectManager`s, not one: a single manager serializes its
        own passes with a per-principal lock, so one manager could not reach
        this even with the guards removed. Two of them over one store and one
        API server is the shape of a Security Controller restart overlapping
        its predecessor -- and it is the shape the database guards, rather than
        the lock, have to be correct for.
        """
        principal = self._principal("payments")
        stale = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._api = _RendezvousKubernetesApi(rendezvousOn=stale)
        self._api.putNamespace(
            NamespaceSpec(
                name=stale,
                annotations={
                    SERVICE_PRINCIPAL_ANNOTATION_KEY: self._principal("stranger")
                },
            )
        )
        # The identity's row is created the way a Security Controller with no
        # Kubernetes API configured creates it -- the real admitter, with no
        # object manager -- so the two ensure passes below are the first thing
        # to touch Kubernetes for this principal.
        self._forcedNamespaceNames = [stale]
        rowOnlyAdmitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=None,
        )
        result = await rowOnlyAdmitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                token_id=uuid.uuid4(), service_principals=[principal]
            ),
        )
        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        record = await self._async_identityRow(principal=principal)
        self.assertEqual(record.namespace_name, stale)

        managers = [
            IdentityObjectManager(
                api=self._api,
                store=self._store,
                control_namespace=_CONTROL_NAMESPACE,
                clock=lambda: self._now,
                sleep=self._async_recordSleep,
            )
            for _ in range(2)
        ]
        await asyncio.gather(
            *[manager.async_ensureObjects(principal=principal) for manager in managers]
        )

        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertNotEqual(record.namespace_name, stale)
        # Exactly two namespaces exist: the stranger's, untouched, and this
        # identity's one. A second drawn name would be the orphan.
        self.assertEqual(
            sorted(self._api.namespaces),
            sorted([stale, record.namespace_name]),
        )
        # The stranger's namespace was not written into.
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == stale]
        )
        # And the namespace the row names really holds the posture.
        self.assertIn(
            (record.namespace_name, IDENTITY_SERVICE_ACCOUNT_NAME),
            self._api.serviceAccounts,
        )

    async def test_aClusterWhereEveryNameIsTakenLeavesTheIdentityNotReady(
        self,
    ) -> None:
        """Bounded redraws, and the state left behind is the one Flow Server waits on.

        Every name this identity draws comes back owned by someone else, so
        there is nothing to adopt and nothing to create. The pass gives up after
        `MAX_NAMESPACE_DRAWS`, the row stays not ready, and
        `async_resolveReferencedIdentity` -- what `ResolveServiceAccount`
        answers from -- reports an identity whose objects are not there, which
        is the `FAILED_PRECONDITION` Flow Server retries against.
        """
        self._api = _EveryNamespaceTakenKubernetesApi()
        manager = IdentityObjectManager(
            api=self._api,
            store=self._store,
            control_namespace=_CONTROL_NAMESPACE,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
        )
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=manager,
        )
        principal = self._principal("payments")

        # Admission never fails for Kubernetes: the job is admitted, and the
        # identity is simply not ready.
        tokenId, result = await self._async_admit(principal=principal)
        self.assertFalse(result.identities[0].kubernetes_objects_ready)
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertFalse(self._api.namespaces)
        # And the namespace it reports is the one the row now holds. Every draw
        # was refused, so the name this admission started with was redrawn away
        # from and nothing will ever create it; reporting that pre-ensure name
        # would tell Flow Server to wait on a namespace that does not exist and
        # never will, and would disagree with what `ResolveServiceAccount`
        # answers from the same row.
        self.assertEqual(
            result.identities[0].namespace_name, record.namespace_name
        )

        # The pass itself refuses, having drawn exactly the bound.
        drawsBefore = len(self._drawnNamespaceNames)
        with self.assertRaises(IdentityNamespaceConflict):
            await manager.async_ensureObjects(principal=principal)
        self.assertEqual(
            len(self._drawnNamespaceNames) - drawsBefore, MAX_NAMESPACE_DRAWS - 1
        )

        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        resolved = await self._store.async_resolveReferencedIdentity(
            token_id=tokenId, principal=principal
        )
        assert resolved is not None
        self.assertFalse(resolved.kubernetes_objects_ready)

    async def test_anIdentityThatNeverAdoptsItsNamespaceIsReportedNotSilentlyDone(
        self,
    ) -> None:
        """The fourth exit from the draw loop, which used to be a silent success.

        The lost-race branch -- the row moved off the namespace this pass just
        built -- ends in `continue`. When that happens on every draw the `for`
        simply runs out, and a coroutine that falls off the end of a loop
        returns `None`, which is exactly what "the namespace is ready" looks
        like to `async_retryPendingObjects`: it counted the identity as
        completed while the row still said not ready, so the one signal that
        the identity needs another pass was destroyed by the pass that failed.

        Everything is real except the compare-and-set answer: the real store
        over the real PostgreSQL fixture, the real admitter over a real
        capability token, the real object manager and the real fake API server.
        """
        store = _NeverAdoptsWorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )
        manager = IdentityObjectManager(
            api=self._api,
            store=store,
            control_namespace=_CONTROL_NAMESPACE,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
        )
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=manager,
        )
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)

        attemptsBefore = store.markReadyAttempts
        with self.assertRaises(IdentityNamespaceConflict):
            await manager.async_ensureObjects(principal=principal)

        # One mark-ready per draw, and the budget is spent, not overrun.
        self.assertEqual(
            store.markReadyAttempts - attemptsBefore, MAX_NAMESPACE_DRAWS
        )
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        # And the retry pass keeps reporting it rather than counting it done.
        self.assertEqual(await manager.async_retryPendingObjects(), 0)
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)

    # ------------------------------------------- the lazily built API client

    async def test_aTransientClientBuildFailureIsRetriedNotRememberedForever(
        self,
    ) -> None:
        """A client that cannot be built yet must not disable identity objects.

        The whole point of `LazyKubernetesApi`. The build fails twice -- what an
        unmounted kubeconfig or an unprojected ServiceAccount token looks like
        during the first seconds of a pod -- and then succeeds. Before it
        existed the client was built once at startup, the loop returned, the
        supervisor honoured that return, and every identity admitted afterwards
        stayed not-ready for the life of the process.

        Everything but the build is real: the real store over the real
        PostgreSQL fixture, the real admitter over a real capability token, the
        real object manager, and the real fake API server the successful build
        returns.
        """
        attempts: list[int] = []

        def buildApi() -> FakeKubernetesApi:
            attempts.append(len(attempts) + 1)
            if len(attempts) <= 2:
                raise RuntimeError(
                    "the kubeconfig volume is not mounted yet"
                )
            return self._api

        lazyApi = LazyKubernetesApi(factory=buildApi, mode="kubeconfig")
        manager = IdentityObjectManager(
            api=lazyApi,
            store=self._store,
            control_namespace=_CONTROL_NAMESPACE,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
        )
        principal = self._principal("payments")
        # The same admitter the rest of this suite drives, over the lazy client
        # instead of the fake directly. `_async_admit` is reused so this test
        # exercises the real admission path rather than a second spelling of it.
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=manager,
        )

        handler = _EventCapturingHandler()
        lazyLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.lazy_kubernetes_api"
        )
        lazyLogger.addHandler(handler)
        try:
            # First build attempt, inside the admission itself.
            _, result = await self._async_admit(principal=principal)
            namespace = await self._async_namespaceOf(principal=principal)
            self.assertFalse(result.identities[0].kubernetes_objects_ready)
            record = await self._async_identityRow(principal=principal)
            self.assertFalse(record.kubernetes_objects_ready)
            self.assertNotIn(namespace, self._api.namespaces)
            self.assertFalse(lazyApi.isBuilt())

            logged = handler.recordForEvent(KUBERNETES_CLIENT_UNAVAILABLE_EVENT)
            self.assertIsNotNone(
                logged,
                f"never logged event={KUBERNETES_CLIENT_UNAVAILABLE_EVENT}; saw "
                f"{handler.eventNames()}",
            )
            self.assertEqual(logged.levelno, logging.WARNING)
            self.assertEqual(logged.__dict__["exception_type"], "RuntimeError")
            self.assertEqual(logged.__dict__["kubernetes_mode"], "kubeconfig")

            # Second build attempt: the background pass, still too early.
            self.assertEqual(await manager.async_retryPendingObjects(), 0)
            self.assertEqual(attempts, [1, 2])
            record = await self._async_identityRow(principal=principal)
            self.assertFalse(record.kubernetes_objects_ready)

            # Third: the credentials are there now, and the pass finishes the
            # identity that admission could not.
            self.assertEqual(await manager.async_retryPendingObjects(), 1)
        finally:
            lazyLogger.removeHandler(handler)

        self.assertEqual(attempts, [1, 2, 3])
        self.assertTrue(lazyApi.isBuilt())
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertIn(namespace, self._api.namespaces)
        self.assertIn(
            (namespace, IDENTITY_SERVICE_ACCOUNT_NAME), self._api.serviceAccounts
        )

        # And the built client is reused rather than rebuilt per call.
        await manager.async_ensureObjects(principal=principal)
        self.assertEqual(attempts, [1, 2, 3])

    async def test_closingAClientThatWasNeverBuiltDoesNotBuildOne(self) -> None:
        """Shutdown must not turn "no client yet" into a failed exit."""
        attempts: list[int] = []

        def buildApi() -> FakeKubernetesApi:
            attempts.append(len(attempts) + 1)
            return self._api

        lazyApi = LazyKubernetesApi(factory=buildApi, mode="kubeconfig")

        await lazyApi.async_close()

        self.assertEqual(attempts, [])
        self.assertFalse(self._api.closed)

        await lazyApi.async_getNamespace(name="lumeflow")
        await lazyApi.async_close()

        self.assertEqual(attempts, [1])
        self.assertTrue(self._api.closed)


    # ------------------------------------------------- the registry pull Secret

    _PULL_SECRET_DATA = {".dockerconfigjson": "eyJhdXRocyI6IHt9fQ=="}
    _ROTATED_PULL_SECRET_DATA = {".dockerconfigjson": "eyJhdXRocyI6IHsiYiI6IDF9fQ=="}

    def _useImagePullSecret(
        self,
        name: str = _PULL_SECRET_NAME,
        *,
        imagePullConnections: ImagePullConnectionsReader | None = None,
    ) -> None:
        """Rebuild the manager and the admitter with the pull-secret flag set.

        The same store, the same fake API server and the same clock: only the
        flag the cluster component passes changes, which is exactly the
        difference between a private-registry cluster and a public one.
        `imagePullConnections` is the ConfigMap reader the binary always
        passes; most tests here leave it out.
        """
        self._manager = IdentityObjectManager(
            api=self._api,
            store=self._store,
            control_namespace=_CONTROL_NAMESPACE,
            image_pull_secret_name=name,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
            image_pull_connections=imagePullConnections,
        )
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=self._manager,
        )

    def _placeSourcePullSecret(self, data: dict[str, str] | None = None) -> Secret:
        """The Secret the deploy wrote into the control namespace, as it is.

        `kubernetes.io/dockerconfigjson` with a base64 `.dockerconfigjson` key,
        which is what `deploy_orchestration` applies; the fake stores it exactly
        as the API server would return it.
        """
        self._api.putNamespace(NamespaceSpec(name=_CONTROL_NAMESPACE))
        secret = Secret(
            name=_PULL_SECRET_NAME,
            type="kubernetes.io/dockerconfigjson",
            data=dict(self._PULL_SECRET_DATA if data is None else data),
        )
        self._api.secrets[(_CONTROL_NAMESPACE, secret.name)] = secret
        return secret

    def _useComposer(
        self,
        *,
        tokens: _ImagePullerTokens | None = None,
        loreRegistryHost: str = _LORE_PREFIX,
        registryEntries: RegistryEntryProvider | None = None,
    ) -> _ImagePullerTokens:
        """Rebuild the manager the way the binary builds it on every cluster.

        The pull-secret flag set, the real ConfigMap reader, and a real
        `PullCredentialComposer` whose token source stands in for the
        `image-puller` manager. Reader and composer get the same
        `--lore-registry-host`, as `security_controller_main.py` passes it.
        The same store, fake API server and clock. Returns the token source so
        a test can count mints.
        """
        tokenSource = (
            _ImagePullerTokens(lambda: self._now) if tokens is None else tokens
        )
        self._composer = PullCredentialComposer(
            secret_name=_PULL_SECRET_NAME,
            token_source=tokenSource,
            registry_entries=(
                NoRegistryEntries() if registryEntries is None else registryEntries
            ),
            lore_registry_host=loreRegistryHost,
            clock=lambda: self._now,
        )
        self._manager = IdentityObjectManager(
            api=self._api,
            store=self._store,
            control_namespace=_CONTROL_NAMESPACE,
            image_pull_secret_name=_PULL_SECRET_NAME,
            clock=lambda: self._now,
            sleep=self._async_recordSleep,
            image_pull_connections=ImagePullConnectionsReader(
                api=self._api,
                control_namespace=_CONTROL_NAMESPACE,
                lore_registry_host=loreRegistryHost,
            ),
            pull_credential=self._composer,
        )
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._incarnationResolver,
            clock=lambda: self._now,
            object_manager=self._manager,
        )
        return tokenSource

    def _placeMapping(self, prefix: str = _MAPPED_PREFIX) -> None:
        """A ConfigMap with one mapping, in Cluster Manager's three-field shape."""
        self._api.putNamespace(NamespaceSpec(name=_CONTROL_NAMESPACE))
        self._api.putConfigMap(
            _CONTROL_NAMESPACE,
            ConfigMap(
                name=IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
                data={
                    "version": "1",
                    "connections.json": json.dumps(
                        [
                            {
                                "id": "22222222-2222-4222-8222-222222222222",
                                "repository_url_prefix": prefix,
                                "connection_reference": (
                                    "33333333-3333-4333-8333-333333333333"
                                ),
                            }
                        ]
                    ),
                },
            ),
        )

    def _placeSourceWithEntries(self, auths: dict | None = None) -> Secret:
        """The deploy's Secret carrying a real `auths` entry to be copied by key."""
        payload = json.dumps(
            {"auths": {_COPIED_HOST: _COPIED_ENTRY} if auths is None else auths}
        ).encode()
        return self._placeSourcePullSecret(
            data={".dockerconfigjson": base64.b64encode(payload).decode()}
        )

    def _assertComposed(
        self, *, namespace: str, tokens: _ImagePullerTokens, copied: dict | None
    ) -> Secret:
        """The namespace holds the composed document, not a byte copy of the source."""
        written = self._api.secrets[(namespace, _PULL_SECRET_NAME)]
        self.assertEqual(written.type, DOCKERCONFIGJSON_SECRET_TYPE)
        expected = {_LORE_PREFIX: _loreAuths(tokens.mints[-1].token)}
        if copied is not None:
            expected[_COPIED_HOST] = copied
        self.assertEqual(_decodedAuths(written), expected)
        return written

    async def test_thePullSecretIsCopiedAndNamedOnTheIdentityServiceAccounts(
        self,
    ) -> None:
        """The whole point: a Pod in this namespace can pull the operator image.

        Two halves, and neither works alone. The composed document has to exist
        in the identity namespace -- with its `dockerconfigjson` type, because
        one stored as `Opaque` is one the kubelet ignores -- and both
        ServiceAccounts have to name it, because a Pod that does not name a
        pull Secret pulls anonymously and gets ImagePullBackOff from a private
        registry. The document is the LORe entry merged by key with the
        source's entry, not a byte copy of the source.
        """
        tokens = self._useComposer()
        source = self._placeSourceWithEntries()
        self._placeMapping()
        # The pass composes; admission writes the composer's last document.
        await self._manager.async_reconcilePullSecrets()
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        written = self._assertComposed(
            namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY
        )
        self.assertNotEqual(dict(written.data), dict(source.data))
        document = self._composer.lastDocument()
        assert document is not None
        self.assertEqual(dict(written.data), dict(document.secret.data))
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            account = self._api.serviceAccounts[(namespace, accountName)]
            self.assertEqual(
                account.image_pull_secret_names, (_PULL_SECRET_NAME,)
            )
        # And it is written into a namespace that already exists: the fake's
        # namespace guard answers 404 otherwise, so the ordering is enforced
        # rather than asserted.
        allOperations = self._api.callOperations()
        self.assertLess(
            allOperations.index(OPERATION_CREATE_NAMESPACE),
            allOperations.index(OPERATION_CREATE_OR_REPLACE_SECRET),
        )
        self.assertLess(
            allOperations.index(OPERATION_CREATE_OR_REPLACE_SECRET),
            allOperations.index(OPERATION_CREATE_SERVICE_ACCOUNT),
        )
        # The Secret goes with the namespace and needs no cleanup of its own.
        await self._api.async_deleteNamespace(name=namespace)
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        self.assertIn(
            (_CONTROL_NAMESPACE, _PULL_SECRET_NAME), self._api.secrets
        )

    async def test_aMissingSourceSecretIsAbsenceAndStillAdmits(
        self,
    ) -> None:
        """A cluster whose control namespace holds no pull Secret still admits.

        Every cluster is rendered with `--image-pull-secret-name`, and one that
        pulls only from public registries never has the Secret, so a 404 is
        absence (design §8.3, "Bootstrap and availability"): the composed
        document carries the LORe entry alone, the accounts name it, and no
        `IDENTITY_PULL_SECRET_MISSING_EVENT` warning is logged -- not once per
        identity, not at all. The warning is for a read that failed for any
        other reason; see `test_aRefusedSourceSecretReadWarnsOncePerIdentity`.
        """
        tokens = self._useComposer()
        self._placeMapping()
        principal = self._principal("payments")
        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        try:
            await self._manager.async_reconcilePullSecrets()
            _, result = await self._async_admit(principal=principal)
            await self._manager.async_ensureObjects(principal=principal)
        finally:
            moduleLogger.removeHandler(handler)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        namespace = await self._async_namespaceOf(principal=principal)
        self.assertIn(namespace, self._api.namespaces)
        self._assertComposed(namespace=namespace, tokens=tokens, copied=None)
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            account = self._api.serviceAccounts[(namespace, accountName)]
            self.assertEqual(account.image_pull_secret_names, (_PULL_SECRET_NAME,))
        # The Secret was looked for: absence is a read that answered 404, not
        # a read that was skipped.
        self.assertGreater(self._api.operationCount(OPERATION_GET_SECRET), 0)
        warnings = [
            line
            for line in handler.lines
            if IDENTITY_PULL_SECRET_MISSING_EVENT in line
        ]
        self.assertEqual(warnings, [])

    async def test_aRefusedSourceSecretReadWarnsOncePerIdentity(
        self,
    ) -> None:
        """A read that fails for a reason other than absence is warned about.

        Once per identity, not once per ensure: the identity is created
        without the Secret, and the warning names the Secret, the status and
        the principal, so an RBAC drift does not pass silently the way an
        absent Secret does.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        handler = _EventCapturingHandler()
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        try:
            # Both reads -- the admission's and the re-ensure's -- are refused.
            self._api.queueApiError(
                OPERATION_GET_SECRET, status=403, reason="Forbidden"
            )
            _, result = await self._async_admit(principal=principal)
            getsAfterAdmission = self._api.operationCount(OPERATION_GET_SECRET)
            self._api.queueApiError(
                OPERATION_GET_SECRET, status=403, reason="Forbidden"
            )
            await self._manager.async_ensureObjects(principal=principal)
        finally:
            moduleLogger.removeHandler(handler)

        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        # The second ensure really read the Secret again and was refused again;
        # otherwise "once" would be a statement about one read.
        self.assertEqual(
            self._api.operationCount(OPERATION_GET_SECRET) - getsAfterAdmission, 1
        )
        namespace = await self._async_namespaceOf(principal=principal)
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        warned = [
            record
            for record in handler.records
            if IDENTITY_PULL_SECRET_MISSING_EVENT in record.getMessage()
        ]
        self.assertEqual(
            len(warned), 1, f"{[r.getMessage() for r in handler.records]}"
        )
        self.assertEqual(warned[0].levelno, logging.WARNING)
        self.assertIn("status=403", warned[0].getMessage())
        self.assertIn(_PULL_SECRET_NAME, warned[0].getMessage())
        self.assertIn(principal, warned[0].getMessage())

    async def test_anAbsentSourceSecretLogsOnceAndStopsReadingServiceAccounts(
        self,
    ) -> None:
        """A public-registry cluster pays nothing per pass for the flag.

        Every cluster is rendered with `--image-pull-secret-name`, so on one
        that pulls only from public registries every pass reads a Secret that
        is not there. That 404 is absence (design §8.3, "Bootstrap and
        availability"), so:

        1. the first pass logs it once at INFO and no ERROR at all;
        2. the pass reconciles the automount posture and leaves references as
           they are, then records the namespace verified, so the next pass
           logs nothing and reads no ServiceAccount -- the two
           `get serviceaccounts` per ready identity per minute the verified
           set exists to avoid;
        3. the tenth-pass sweep re-reads them, as on any cluster;
        4. once the deploy writes the Secret, the next pass copies it and both
           accounts of every identity name it.
        """
        self._useImagePullSecret()
        self._api.putNamespace(NamespaceSpec(name=_CONTROL_NAMESPACE))
        principals = [self._principal("payments"), self._principal("ledger")]
        for principal in principals:
            await self._async_admit(principal=principal)
        namespaces = [
            await self._async_namespaceOf(principal=principal)
            for principal in principals
        ]
        for principal in principals:
            self.assertTrue(
                (await self._async_identityRow(principal=principal))
                .kubernetes_objects_ready
            )

        def _accountGets() -> int:
            return self._api.operationCount(OPERATION_GET_SERVICE_ACCOUNT)

        handler = _EventCapturingHandler()
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        try:
            # (1) The first pass: one INFO, no ERROR, accounts read.
            before = _accountGets()
            await self._manager.async_runOnce()
            self.assertGreater(_accountGets() - before, 0)
            self.assertEqual(
                [r for r in handler.records if r.levelno >= logging.ERROR], [],
                f"{[r.getMessage() for r in handler.records]}",
            )
            absent = [
                record
                for record in handler.records
                if record.getMessage().startswith(
                    f"no image pull Secret named {_PULL_SECRET_NAME} in "
                    f"{_CONTROL_NAMESPACE}; identity namespaces keep the pull "
                    f"credential they hold and no reference is changed"
                )
            ]
            self.assertEqual(
                len(absent), 1, f"{[r.getMessage() for r in handler.records]}"
            )
            self.assertEqual(absent[0].levelno, logging.INFO)

            # (2) The second pass: nothing logged, no ServiceAccount read.
            recordsBefore = len(handler.records)
            before = _accountGets()
            await self._manager.async_runOnce()
            self.assertEqual(
                _accountGets() - before,
                0,
                "an absent-source pass must not re-read verified accounts",
            )
            self.assertEqual(
                [r.getMessage() for r in handler.records[recordsBefore:]], []
            )

            # (3) Up to the sweep, nothing reads; the sweep pass does.
            passesSoFar = self._manager._pullSecretReconcilePasses
            untilSweep = (
                PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
                - passesSoFar % PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
            )
            for _ in range(untilSweep - 1):
                before = _accountGets()
                await self._manager.async_runOnce()
                self.assertEqual(_accountGets() - before, 0)
            before = _accountGets()
            await self._manager.async_runOnce()
            self.assertEqual(
                self._manager._pullSecretReconcilePasses
                % PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES,
                0,
            )
            self.assertGreater(
                _accountGets() - before,
                0,
                "the sweep must re-verify on an absent-source cluster too",
            )
            # Still one INFO for the whole absence, and still no ERROR.
            self.assertEqual(
                [r for r in handler.records if r.levelno >= logging.ERROR], []
            )
            self.assertEqual(
                sum(
                    1
                    for record in handler.records
                    if record.getMessage().startswith("no image pull Secret named")
                ),
                1,
            )
        finally:
            moduleLogger.removeHandler(handler)

        # (4) The deploy writes the Secret: the next pass copies it and names it.
        source = self._placeSourcePullSecret()
        await self._manager.async_runOnce()
        for namespace in namespaces:
            self.assertEqual(self._api.secrets[(namespace, _PULL_SECRET_NAME)], source)
            for accountName in (
                IDENTITY_SERVICE_ACCOUNT_NAME,
                DEFAULT_SERVICE_ACCOUNT_NAME,
            ):
                self.assertEqual(
                    self._api.serviceAccounts[
                        (namespace, accountName)
                    ].image_pull_secret_names,
                    (_PULL_SECRET_NAME,),
                )

    async def test_aRotatedSourceIsRecopiedByTheLoopAndAnUnchangedOneIsNot(
        self,
    ) -> None:
        """The reconcile half, driven the way the binary drives it.

        Through `async_runOnce`, which is the loop's own pass, and against a
        **ready** identity. That is the whole point: `async_ensureObjects` is
        called at admission and by the pending-object retry, and neither runs
        again once an identity is ready -- so an earlier version of this test
        that called `async_ensureObjects` directly proved nothing the binary
        does. The deploy rewrites the source Secret on every run and rotates
        the credential inside it, so without a pass of its own every existing
        identity namespace holds a dead credential after the next deploy.

        The other half of the property is that the pass is quiet: an unchanged
        source must write nothing, or every identity namespace on the cluster
        is rewritten once a minute forever.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(
            record.kubernetes_objects_ready,
            "the identity must be ready, or the retry pass would reach it",
        )
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), 1
        )

        # An unchanged source: two more full loop passes and still one write.
        await self._manager.async_runOnce()
        await self._manager.async_runOnce()
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), 1
        )

        # The rotation goes through the loop's own pass too, because that is
        # what the docstring above claims and what the binary actually calls.
        rotated = self._placeSourcePullSecret(data=self._ROTATED_PULL_SECRET_DATA)
        await self._manager.async_runOnce()

        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), 2
        )
        copied = self._api.secrets[(namespace, _PULL_SECRET_NAME)]
        self.assertEqual(dict(copied.data), dict(rotated.data))

    async def test_everyIdentityNamespaceGetsTheRotatedSecretNotJustPendingOnes(
        self,
    ) -> None:
        """Rotation reaches every identity, and reaches it through the loop.

        Three identities, all ready, all holding the document composed from
        the old source. One `async_runOnce` after the deploy rewrites the
        source has to leave all three holding the document composed from the
        new one. A pass that only visited the identities the retry pass visits
        -- the not-ready ones -- would visit none of them.
        """
        tokens = self._useComposer()
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        principals = [
            self._principal(name) for name in ("payments", "ledger", "search")
        ]
        namespaces = []
        for principal in principals:
            await self._async_admit(principal=principal)
            namespaces.append(await self._async_namespaceOf(principal=principal))
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), 3
        )

        self._placeSourceWithEntries({_COPIED_HOST: _ROTATED_COPIED_ENTRY})
        getsBeforeThePass = self._api.operationCount(OPERATION_GET_SECRET)
        await self._manager.async_runOnce()

        for namespace in namespaces:
            self._assertComposed(
                namespace=namespace, tokens=tokens, copied=_ROTATED_COPIED_ENTRY
            )
        # One write per identity: three from admission, three from this pass.
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), 6
        )
        # And the source is read once for the whole pass, not once per
        # identity -- asserted rather than described, because the count is the
        # only thing that distinguishes the two.
        self.assertEqual(
            self._api.operationCount(OPERATION_GET_SECRET) - getsBeforeThePass, 1
        )
        self.assertEqual(len(tokens.mints), 1)

    async def test_aServiceAccountMadeBeforeTheSecretExistedGainsThePullSecret(
        self,
    ) -> None:
        """The 409 that used to mean "done", and the pass that now repairs it.

        The order this happens in on a real cluster: the Security Controller
        comes up before `image-puller` is certified and before any mapping or
        `gar-pull` exists, admits a job, and builds an identity namespace whose
        ServiceAccounts name no pull Secret.
        The identity is marked ready -- nothing about it failed -- so
        `async_ensureObjects` is never called for it again. A pass with
        nothing to compose writes nothing and names nothing. Then
        `image-puller` is certified and the source and a mapping appear. Without a pass that revisits ready
        identities, both accounts name nothing forever and every operator Pod
        of that identity sits in `ImagePullBackOff`.

        Driven end to end through `async_runOnce`, because "the next pass" is
        the claim being tested.
        """
        tokens = self._useComposer()
        tokens.failWith = ImagePullerNotCertified(
            "image-puller holds no delegation certificate"
        )
        self._api.putNamespace(NamespaceSpec(name=_CONTROL_NAMESPACE))
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)
        # An empty pass: nothing written, nothing named.
        await self._manager.async_runOnce()
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (),
            )

        tokens.failWith = None
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_runOnce()

        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            account = self._api.serviceAccounts[(namespace, accountName)]
            self.assertEqual(account.image_pull_secret_names, (_PULL_SECRET_NAME,))
            # Patched, not replaced: the rest of the account is untouched.
            self.assertIs(account.automount_service_account_token, False)

        # And a second pass changes nothing, because they already match.
        patchesAfterRepair = self._api.operationCount(
            OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS
        )
        writesAfterRepair = self._api.operationCount(
            OPERATION_CREATE_OR_REPLACE_SECRET
        )
        await self._manager.async_runOnce()
        self.assertEqual(
            self._api.operationCount(OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS),
            patchesAfterRepair,
        )
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET),
            writesAfterRepair,
        )

    async def test_aNamespaceRebuiltAtTheSameNameGetsThePullSecretAgain(
        self,
    ) -> None:
        """The watermark is about a namespace, not about a name.

        The write step skips a namespace whose digest this process already
        wrote, because there is deliberately no read-back of a Secret outside
        the control namespace. A namespace that is deleted and rebuilt under
        the same row keeps its *name* -- the re-admission race of design §8.3
        does exactly that -- so a watermark left behind by the namespace that
        no longer exists makes the write step decide the Secret is already
        there and skip it. The rebuilt namespace then holds no pull Secret at
        all and every operator Pod launched into it sits in `ImagePullBackOff`,
        with nothing in the logs about it.

        Driven through the real race: `async_removeIdleIdentities` deleting the
        namespace, a real admission landing inside the delete, and the real
        retry pass rebuilding it with the composer's last document.
        """
        tokens = self._useComposer()
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        principal = self._principal("payments")
        firstToken, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        self.assertIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        await self._store.async_releaseJob(token_id=firstToken)
        stamp = await self._async_unreferencedSince(principal=principal)

        async def _async_reAdmitInsideDelete() -> None:
            await self._store.async_admitJob(
                token_id=uuid.uuid4(),
                token_expires_at=self._now + datetime.timedelta(hours=1),
                principals=[principal],
                pins=await self._async_pinsOf(principal),
            )

        self._api.onDeleteNamespace = _async_reAdmitInsideDelete
        # Past the grace period on the database's clock; the token itself is
        # re-minted below, at the composer's midpoint.
        self._now = stamp + DEFAULT_GRACE_PERIOD

        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        # The namespace really went, and the Secret went with it.
        self.assertNotIn(namespace, self._api.namespaces)
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)

        # A pass first, so the composer's last document is current at the new
        # clock; then the retry pass rebuilds the namespace from it.
        await self._manager.async_reconcilePullSecrets()
        self.assertEqual(await self._manager.async_retryPendingObjects(), 1)

        # Same name, rebuilt namespace -- and it holds the document again.
        rebuilt = await self._async_identityRow(principal=principal)
        self.assertEqual(rebuilt.namespace_name, namespace)
        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            account = self._api.serviceAccounts[(namespace, accountName)]
            self.assertEqual(account.image_pull_secret_names, (_PULL_SECRET_NAME,))

    async def test_aRefusedSourceReadKeepsTheHeldCopiedEntriesInTheDocument(
        self,
    ) -> None:
        """A 403 on the source uses the copied entries of the last read.

        Design §8.3, "The copied source Secret": a read failing for any reason
        but absence uses the cached copied entries and still reconciles the
        references. The deploy has rotated the source meanwhile; the refused
        read cannot see that, so the document keeps the old copied entry. One
        ERROR names the status; the next readable pass picks up the rotation.
        """
        tokens = self._useComposer()
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        self._placeSourceWithEntries({_COPIED_HOST: _ROTATED_COPIED_ENTRY})
        # Past the token's midpoint, so the refused pass still writes: the
        # LORe entry rotates and the held copied entry stays.
        self._now = self._now + datetime.timedelta(minutes=31)
        self._api.queueApiError(OPERATION_GET_SECRET, status=403, reason="Forbidden")
        with self.assertLogs(level=logging.ERROR) as captured:
            await self._manager.async_runOnce()

        self.assertEqual(len(tokens.mints), 2)
        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)
        unreadable = [
            record
            for record in captured.records
            if record.levelno == logging.ERROR and "status=403" in record.getMessage()
        ]
        self.assertEqual(len(unreadable), 1, f"{[r.getMessage() for r in captured.records]}")
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

        # A second refused pass: the ERROR is per transition, so the event
        # name appears once across both failing passes.
        self._api.queueApiError(OPERATION_GET_SECRET, status=403, reason="Forbidden")
        with self.assertLogs(level=logging.DEBUG) as secondCaptured:
            await self._manager.async_runOnce()
        self.assertEqual(
            sum(
                PULL_SECRET_SOURCE_UNREADABLE_EVENT in record.getMessage()
                for record in captured.records + secondCaptured.records
            ),
            1,
        )
        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)

        await self._manager.async_runOnce()
        self._assertComposed(
            namespace=namespace, tokens=tokens, copied=_ROTATED_COPIED_ENTRY
        )

    async def test_oneComposedDocumentGoesIntoEveryNamespaceWithTheSameBytes(
        self,
    ) -> None:
        """Design §8.3, "Content and publication": the same bytes everywhere."""
        tokens = self._useComposer()
        self._placeSourceWithEntries()
        self._placeMapping()
        principals = [self._principal("payments"), self._principal("ledger")]
        for principal in principals:
            await self._async_admit(principal=principal)
        namespaces = [
            await self._async_namespaceOf(principal=principal) for principal in principals
        ]
        # Admitted before any pass composed: no Secret yet.
        for namespace in namespaces:
            self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)

        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 2)

        first, second = (
            self._api.secrets[(namespace, _PULL_SECRET_NAME)] for namespace in namespaces
        )
        self.assertEqual(first, second)
        self._assertComposed(namespace=namespaces[0], tokens=tokens, copied=_COPIED_ENTRY)
        self.assertEqual(len(tokens.mints), 1)
        for namespace in namespaces:
            for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
                self.assertEqual(
                    self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                    (_PULL_SECRET_NAME,),
                )

    async def test_aRestartRewritesEveryNamespaceOnceAndThenNoMore(self) -> None:
        """Design §8.3, "Rotation": a restart mints and rewrites once, a known cost.

        The token source answers the same token before and after the restart,
        so the document bytes are identical: the rewrite happens because the
        new process holds no digest last written to any namespace, not because
        anything changed.
        """
        originalTokens = self._useComposer(
            tokens=_ImagePullerTokens(lambda: self._now, fixed=True)
        )
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        principals = [self._principal("payments"), self._principal("ledger")]
        for principal in principals:
            await self._async_admit(principal=principal)
        namespaces = [
            await self._async_namespaceOf(principal=principal) for principal in principals
        ]
        before = {
            namespace: self._api.secrets[(namespace, _PULL_SECRET_NAME)]
            for namespace in namespaces
        }
        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 0)

        # The restart: a new manager, reader and composer over the same API
        # server and store, and a token source that answers the same token.
        restartedTokens = _ImagePullerTokens(lambda: self._now, fixed=True)
        restartedTokens._fixedToken = originalTokens.mints[0]
        self._useComposer(tokens=restartedTokens)
        writesBefore = self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET)

        await self._manager.async_runOnce()
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET) - writesBefore,
            len(namespaces),
        )
        self.assertEqual(len(restartedTokens.mints), 1)

        await self._manager.async_runOnce()
        await self._manager.async_runOnce()
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET) - writesBefore,
            len(namespaces),
        )
        self.assertEqual(len(restartedTokens.mints), 1)
        # Byte for byte what the earlier process wrote.
        for namespace in namespaces:
            self.assertEqual(
                self._api.secrets[(namespace, _PULL_SECRET_NAME)], before[namespace]
            )

    async def test_anIdentityAdmittedBetweenPassesGetsTheLastDocumentAtAdmission(
        self,
    ) -> None:
        tokens = self._useComposer()
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        document = self._composer.lastDocument()
        assert document is not None
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        written = self._assertComposed(
            namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY
        )
        self.assertEqual(written, document.secret)
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )
        # The admission's write recorded the digest last written there: the
        # next pass writes nothing.
        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 0)

    async def test_anIdentityAdmittedAfterOneEntryExpiredGetsTheRemainingEntries(
        self,
    ) -> None:
        """Design §8.3, "Each entry fails alone", at admission.

        The LORe token expires an hour after the pass; the registry entry and
        the copied key are still good. A namespace admitted before the next
        pass gets a Secret with those two, not no Secret at all.
        """
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: PullEntry(
                    username="oauth2accesstoken",
                    password="registry-password",
                    expires_at_unix=int(self._now.timestamp()) + 7200,
                )
            }
        )
        tokens = self._useComposer(registryEntries=provider)
        self._placeSourceWithEntries()
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        self.assertEqual(len(tokens.mints), 1)
        self._now = self._now + datetime.timedelta(seconds=3600)
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        self.assertEqual(
            _decodedAuths(self._api.secrets[(namespace, _PULL_SECRET_NAME)]),
            {
                _MAPPED_PREFIX: _registryAuths("registry-password"),
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )
        # The next pass recomposes with a fresh token and rewrites it.
        await self._manager.async_reconcilePullSecrets()
        self.assertEqual(len(tokens.mints), 2)
        self.assertEqual(
            _decodedAuths(self._api.secrets[(namespace, _PULL_SECRET_NAME)]),
            {
                _LORE_PREFIX: _loreAuths(tokens.mints[-1].token),
                _MAPPED_PREFIX: _registryAuths("registry-password"),
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )

    async def test_anEmptyDocumentLeavesTheEarlierSecretAndChangesNoReference(
        self,
    ) -> None:
        """Design §8.3, "Bootstrap and availability": empty writes nothing.

        No LORe host, no source Secret, and one mapping with a registry entry.
        The mapping is then removed, so nothing is left anywhere and the next
        document would be empty. Nothing is written, no account is patched,
        and the earlier Secret stays in every namespace, still named.
        """
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: PullEntry(
                    username="oauth2accesstoken",
                    password="registry-password",
                    expires_at_unix=int(self._now.timestamp()) + 3600,
                )
            }
        )
        tokens = self._useComposer(loreRegistryHost="", registryEntries=provider)
        self._placeMapping()
        principals = [self._principal("payments"), self._principal("ledger")]
        for principal in principals:
            await self._async_admit(principal=principal)
        await self._manager.async_reconcilePullSecrets()
        namespaces = [
            await self._async_namespaceOf(principal=principal) for principal in principals
        ]
        earlier = {
            namespace: self._api.secrets[(namespace, _PULL_SECRET_NAME)]
            for namespace in namespaces
        }
        for secret in earlier.values():
            self.assertEqual(
                _decodedAuths(secret), {_MAPPED_PREFIX: _registryAuths("registry-password")}
            )
        self.assertEqual(tokens.mints, [])
        writesBefore = self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET)
        patchesBefore = self._api.operationCount(
            OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS
        )

        del self._api.configMaps[
            (_CONTROL_NAMESPACE, IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME)
        ]
        handler = _EventCapturingHandler()
        composerLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.pull_credential"
        )
        composerLogger.addHandler(handler)
        try:
            for _ in range(PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES):
                await self._manager.async_runOnce()
        finally:
            composerLogger.removeHandler(handler)

        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), writesBefore
        )
        self.assertEqual(
            self._api.operationCount(OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS),
            patchesBefore,
        )
        for namespace in namespaces:
            self.assertEqual(
                self._api.secrets[(namespace, _PULL_SECRET_NAME)], earlier[namespace]
            )
            for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
                self.assertEqual(
                    self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                    (_PULL_SECRET_NAME,),
                )
        empty = handler.recordForEvent(PULL_DOCUMENT_EMPTY_EVENT)
        assert empty is not None
        self.assertEqual(empty.levelno, logging.WARNING)
        self.assertEqual(handler.eventNames().count(PULL_DOCUMENT_EMPTY_EVENT), 1)
        self.assertEqual(tokens.mints, [])

    async def test_aFailedConfigMapReadAfterAnObservedAbsenceStillRotatesTheCopy(
        self,
    ) -> None:
        """An observed ConfigMap absence is a known set: no attachments.

        Design §8.3, "Read and validation": the ABSENT row is a known fact, and
        a failed read keeps the last known set. A `gcr` cluster with no
        ConfigMap composes the copy-only document; a later 403 on the
        ConfigMap read must not turn the pass into the residual, or the
        deploy's rotated source never reaches an identity namespace.
        """
        self._useComposer(loreRegistryHost="")
        self._placeSourceWithEntries()
        principals = [self._principal("payments"), self._principal("ledger")]
        for principal in principals:
            await self._async_admit(principal=principal)
        namespaces = [
            await self._async_namespaceOf(principal=principal) for principal in principals
        ]
        self.assertEqual(await self._manager.async_reconcilePullSecrets(), len(namespaces))
        for namespace in namespaces:
            self.assertEqual(
                _decodedAuths(self._api.secrets[(namespace, _PULL_SECRET_NAME)]),
                {_COPIED_HOST: _COPIED_ENTRY},
            )

        self._api.queueApiError(OPERATION_GET_CONFIG_MAP, status=403, reason="Forbidden")
        self._placeSourceWithEntries({_COPIED_HOST: _ROTATED_COPIED_ENTRY})
        handler = _EventCapturingHandler()
        composerLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.pull_credential"
        )
        composerLogger.addHandler(handler)
        try:
            self.assertEqual(
                await self._manager.async_reconcilePullSecrets(), len(namespaces)
            )
        finally:
            composerLogger.removeHandler(handler)

        self.assertIs(
            self._manager._lastImagePullConnections.state, ReadState.UNREADABLE
        )
        for namespace in namespaces:
            self.assertEqual(
                _decodedAuths(self._api.secrets[(namespace, _PULL_SECRET_NAME)]),
                {_COPIED_HOST: _ROTATED_COPIED_ENTRY},
            )
        self.assertNotIn(PULL_DOCUMENT_RESIDUAL_EVENT, handler.eventNames())

    async def test_aRegistryEntryWinsOverTheCopiedKeyOfItsPrefixInEveryNamespace(
        self,
    ) -> None:
        """Design §8.3, "Resolution order", through the real reader and manager.

        No LORe host: no LORe entry and no mint. The mapping's registry entry
        from the provider wins over the deploy's copied entry for the same
        prefix; an unmapped copied key is carried.
        """
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: PullEntry(
                    username="oauth2accesstoken",
                    password="registry-password",
                    expires_at_unix=int(self._now.timestamp()) + 3600,
                )
            }
        )
        tokens = self._useComposer(loreRegistryHost="", registryEntries=provider)
        self._placeSourceWithEntries(
            {_MAPPED_PREFIX: _COPIED_ENTRY, _COPIED_HOST: _COPIED_ENTRY}
        )
        self._placeMapping()
        principals = [self._principal("payments"), self._principal("ledger")]
        for principal in principals:
            await self._async_admit(principal=principal)
        namespaces = [
            await self._async_namespaceOf(principal=principal) for principal in principals
        ]

        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 2)

        for namespace in namespaces:
            self.assertEqual(
                _decodedAuths(self._api.secrets[(namespace, _PULL_SECRET_NAME)]),
                {
                    _MAPPED_PREFIX: _registryAuths("registry-password"),
                    _COPIED_HOST: _COPIED_ENTRY,
                },
            )
        self.assertEqual(tokens.mints, [])
        self.assertEqual(
            [[m.repository_url_prefix for m in call] for call in provider.calls],
            [[_MAPPED_PREFIX]],
        )

    async def test_aMappingOnTheLoreHostIsShadowedAndTheLoreEntryWinsItsKey(
        self,
    ) -> None:
        """The composer gets the reader's accepted set, the shadowed one excluded."""
        provider = _RegistryEntries(
            {
                _LORE_PREFIX: PullEntry(
                    username="oauth2accesstoken",
                    password="registry-password",
                    expires_at_unix=int(self._now.timestamp()) + 3600,
                )
            }
        )
        tokens = self._useComposer(registryEntries=provider)
        self._placeSourceWithEntries()
        self._placeMapping(prefix=_LORE_PREFIX)
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        await self._manager.async_reconcilePullSecrets()

        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)
        self.assertEqual(provider.calls, [()])
        self.assertEqual(
            [m.repository_url_prefix for m in self._manager._lastImagePullConnections.shadowed],
            [_LORE_PREFIX],
        )

    async def _async_reEnsureWithNoHeldDocument(self, *, restart: bool) -> None:
        """A composer-mode re-ensure with no held document keeps the references.

        Admission and a pass leave both accounts naming the composed Secret.
        The row then goes not-ready the way production puts it there (an idle
        removal whose namespace delete fails with a 500), which also moves the
        clock past the grace period and so past the held token's expiry. With
        `restart` the manager is rebuilt over the same API server and store
        first, so no document is held because none was composed in this
        process; without it the same composer's document has expired, and
        the source carries no copied key, so with its one produced entry
        expired nothing is left of it to hand out.
        """
        copied = _COPIED_ENTRY if restart else None
        tokens = self._useComposer()
        self._placeSourceWithEntries(None if restart else {})
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        self._assertComposed(namespace=namespace, tokens=tokens, copied=copied)
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )
        self.assertIsNotNone(self._composer.lastDocument())

        if restart:
            tokens = self._useComposer()
        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)
        self._now = stamp + DEFAULT_GRACE_PERIOD
        self._api.queueApiError(
            OPERATION_DELETE_NAMESPACE, status=500, reason="InternalError"
        )
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertIn(namespace, self._api.namespaces)
        self.assertIsNone(self._composer.lastDocument())
        writesBefore = self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET)

        self.assertEqual(await self._manager.async_retryPendingObjects(), 1)

        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
                f"the re-ensure stripped the pull Secret off {accountName}",
            )
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), writesBefore
        )
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)

        # A job arrives for the identity, so the loop's removal half leaves it
        # alone. Admission holds no document either: it writes nothing.
        await self._async_admit(principal=principal)
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET), writesBefore
        )
        await self._manager.async_runOnce()
        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET) - writesBefore,
            1,
        )
        self._assertComposed(namespace=namespace, tokens=tokens, copied=copied)
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

    async def test_aReEnsureWithNoHeldDocumentDoesNotStripTheReference(self) -> None:
        """After a restart, admission's empty rendered set is not asserted."""
        await self._async_reEnsureWithNoHeldDocument(restart=True)

    async def test_aReEnsureAfterTheHeldDocumentExpiredDoesNotStripTheReference(
        self,
    ) -> None:
        """The same, with no restart: the held document's token has expired."""
        await self._async_reEnsureWithNoHeldDocument(restart=False)

    async def test_aReEnsureAfterTheLoreEntryExpiredWritesTheCopiedEntries(
        self,
    ) -> None:
        """Design §8.3, "Each entry fails alone", on the re-ensure path.

        Built like the no-restart re-ensure, but the source carries the copied
        key. The composer has `NoRegistryEntries`, so the mapping produces no
        entry and the one produced entry is the LORe token's, which expires an
        hour after the pass; the copied key never expires. At the grace-period
        clock the LORe entry has expired, so what is left, and what the
        re-ensure writes, is exactly `{_COPIED_HOST: _COPIED_ENTRY}`.
        """
        tokens = self._useComposer()
        self._placeSourceWithEntries(None)
        self._placeMapping()
        await self._manager.async_reconcilePullSecrets()
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)

        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)
        self._now = stamp + DEFAULT_GRACE_PERIOD
        self.assertGreaterEqual(
            int(self._now.timestamp()), tokens.mints[-1].expires_at_unix
        )
        self._api.queueApiError(
            OPERATION_DELETE_NAMESPACE, status=500, reason="InternalError"
        )
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertIn(namespace, self._api.namespaces)
        remaining = {_COPIED_HOST: _COPIED_ENTRY}
        document = self._composer.lastDocument()
        assert document is not None
        self.assertEqual(_decodedAuths(document.secret), remaining)
        self.assertNotIn(_LORE_PREFIX, _decodedAuths(document.secret))
        writesBefore = self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET)

        self.assertEqual(await self._manager.async_retryPendingObjects(), 1)

        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET) - writesBefore,
            1,
        )
        self.assertEqual(
            _decodedAuths(self._api.secrets[(namespace, _PULL_SECRET_NAME)]),
            remaining,
        )
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)

        # A job arrives for the identity, so the loop's removal half leaves it
        # alone; the loop's pass then mints a fresh token and restores the
        # LORe entry.
        await self._async_admit(principal=principal)
        await self._manager.async_runOnce()
        self._assertComposed(namespace=namespace, tokens=tokens, copied=_COPIED_ENTRY)
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            self.assertEqual(
                self._api.serviceAccounts[(namespace, accountName)].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

    async def test_anUnreadableConfigMapSinceRestartWritesNothing(self) -> None:
        """No connections set accepted since restart: the pass writes nothing.

        Design §8.3, "Read and validation": composing then could drop the LORe
        entry an earlier process wrote. The automount half still runs.
        """
        self._useComposer()
        self._placeSourceWithEntries()
        self._placeMapping()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        self._api.queueApiError(OPERATION_GET_CONFIG_MAP, status=403, reason="Forbidden")

        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 0)

        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        self.assertIsNone(self._composer.lastDocument())

    async def test_theDefaultAccountIsRepairedThroughThe409ItAlwaysGets(
        self,
    ) -> None:
        """`automountServiceAccountToken: false` has to survive the 409.

        Kubernetes' ServiceAccount controller creates `default` as soon as a
        namespace exists, before this controller's create can run, so on a real
        cluster the create of `default` *always* returns 409 -- and the account
        that already exists leaves `automountServiceAccountToken` unset, which
        the API server reads as `true`. A repair that patched only
        `imagePullSecrets` therefore never once applied the rendered `false`,
        and every operator Pod that did not opt out carried an ambient
        Kubernetes API token. The design's "the namespace's Pods hold no
        Kubernetes API token" justification for the whole copy scheme rests on
        this.

        `FakeKubernetesApi.async_createNamespace` now creates that `default`
        account the way Kubernetes does, which is what makes the 409 path the
        one this test walks; the assertions below check it was walked, not just
        that the end state is right, because a fake that let the create succeed
        would produce the same end state and prove nothing.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        defaultAccount = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(defaultAccount.automount_service_account_token, False)
        self.assertEqual(
            defaultAccount.image_pull_secret_names, (_PULL_SECRET_NAME,)
        )

        defaultOperations = [
            call.operation
            for call in self._api.calls
            if call.namespace == namespace
            and call.name == DEFAULT_SERVICE_ACCOUNT_NAME
        ]
        self.assertIn(OPERATION_CREATE_SERVICE_ACCOUNT, defaultOperations)
        self.assertIn(
            OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS, defaultOperations
        )
        self.assertLess(
            defaultOperations.index(OPERATION_CREATE_SERVICE_ACCOUNT),
            defaultOperations.index(
                OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS
            ),
            "the patch must be the repair that follows the 409, not a "
            "precondition of the create",
        )

        # The identity's own account did not exist, so it was created outright
        # and never patched. Asserted so the test cannot pass by patching
        # everything unconditionally.
        identityOperations = [
            call.operation
            for call in self._api.calls
            if call.namespace == namespace
            and call.name == IDENTITY_SERVICE_ACCOUNT_NAME
        ]
        self.assertIn(OPERATION_CREATE_SERVICE_ACCOUNT, identityOperations)
        self.assertNotIn(
            OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS, identityOperations
        )

    async def test_theReconcilePassStopsReReadingServiceAccountsItVerified(
        self,
    ) -> None:
        """Steady state costs no ServiceAccount reads, and drift is still repaired.

        The reference reconcile used to issue two unconditional
        `get serviceaccounts` per ready identity every pass -- once a minute,
        for the life of the process, to confirm nothing had changed. This pins
        the four properties that replaced it:

        1. a second pass over an unchanged cluster reads no ServiceAccount;
        2. a rotated source Secret makes it read again, because a rotation that
           renamed the Secret would leave every account naming the old name;
        3. a namespace rebuilt at the same name makes it read again, because
           the accounts in it are brand-new ones;
        4. every `PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES`-th pass reads
           anyway, which bounds the repair of a hand-edited account to about
           ten minutes instead of "until the next restart".
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        def _accountGets() -> int:
            return self._api.operationCount(OPERATION_GET_SERVICE_ACCOUNT)

        # (1) The pass right after admission, and the one after that.
        await self._manager.async_runOnce()
        before = _accountGets()
        await self._manager.async_runOnce()
        self.assertEqual(
            _accountGets() - before,
            0,
            "a steady-state pass must not read the ServiceAccounts again",
        )

        # (2) A rotated source invalidates the verification.
        self._placeSourcePullSecret(data=self._ROTATED_PULL_SECRET_DATA)
        before = _accountGets()
        await self._manager.async_runOnce()
        self.assertGreater(
            _accountGets() - before,
            0,
            "a rotated source must make the pass read the accounts again",
        )

        # (3) A namespace rebuilt at the same name does too. Reached through
        # the real seam that clears the watermark rather than by poking the
        # set: `_forgetPullSecretCopy` is what a delete and a fresh Namespace
        # create both call.
        self._manager._forgetPullSecretCopy(namespace=namespace)
        before = _accountGets()
        await self._manager.async_runOnce()
        self.assertGreater(
            _accountGets() - before,
            0,
            "a rebuilt namespace must make the pass read its accounts again",
        )

        # (4) The periodic sweep. Run passes until the counter reaches the next
        # multiple of the constant; only that pass may read.
        await self._manager.async_runOnce()
        passesSoFar = self._manager._pullSecretReconcilePasses
        untilSweep = (
            PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
            - passesSoFar % PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
        )
        for _ in range(untilSweep - 1):
            before = _accountGets()
            await self._manager.async_runOnce()
            self.assertEqual(
                _accountGets() - before,
                0,
                "only the sweep pass may re-read",
            )
        before = _accountGets()
        await self._manager.async_runOnce()
        self.assertGreater(
            _accountGets() - before,
            0,
            f"every {PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES}th pass must "
            f"re-verify, or a hand-edited account is never repaired",
        )

    async def test_aVerifiedNamespaceIsReCheckedAfterAnOutagePass(self) -> None:
        """An automount-only pass must not claim it verified the references.

        The verified set is what buys steady state: a namespace in it is
        skipped without reading its ServiceAccounts. A pass that could not read
        the source Secret still runs the automount half of the reconcile with
        the reference half suppressed -- it says nothing at all about the
        references -- so recording it as verified would hide a stripped
        reference for another ten passes, and for the life of the process if
        the source stays unreadable across the sweep.

        Seeing the difference needs two things at once: the entry must be
        absent when the outage pass runs, so the pass actually reaches the
        `add`, and the copy must be current on the pass after it, because a
        copy that gets rewritten discards the entry on its own and an
        unconditional `add` looks identical there. Both are reached through
        real seams: the periodic sweep clears the entry, and the source Secret
        never moves, so its digest watermark matches from the first pass on.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        # A pass with the source readable verifies the references, so the
        # namespace goes into the set and the copy's watermark is current.
        await self._manager.async_runOnce()
        self.assertIn(namespace, self._manager._verifiedPullSecretReferences)
        self.assertEqual(
            self._api.serviceAccounts[
                (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
            ].image_pull_secret_names,
            (_PULL_SECRET_NAME,),
        )

        # Somebody strips the reference off the namespace's `default` account.
        # Automount is left as the controller wants it, so the automount half
        # of the outage pass has nothing to repair and cannot mask this.
        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=False,
                image_pull_secret_names=(),
            )
        )

        # Run up to the pass before the sweep. These passes skip the namespace
        # because it is still verified, so the stripped reference survives them.
        untilSweep = (
            PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
            - self._manager._pullSecretReconcilePasses
            % PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
        )
        for _ in range(untilSweep - 1):
            await self._manager.async_runOnce()
        self.assertIn(namespace, self._manager._verifiedPullSecretReferences)

        # The sweep pass is also the outage pass: the entry is cleared, the
        # source read is refused, so the reconcile runs automount-only and
        # leaves the references exactly as they are.
        self._api.queueApiError(
            OPERATION_GET_SECRET, status=403, reason="Forbidden"
        )
        with self.assertLogs(level=logging.ERROR):
            await self._manager.async_runOnce()
        self.assertEqual(
            self._api.serviceAccounts[
                (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
            ].image_pull_secret_names,
            (),
            "an automount-only pass must not touch the references",
        )
        self.assertNotIn(
            namespace,
            self._manager._verifiedPullSecretReferences,
            "a pass that never looked at the references has not verified them",
        )

        # The source is readable again and unchanged, so the copy's watermark
        # matches and nothing is written -- the entry can only be absent
        # because the outage pass declined to add it. That is what lets this
        # pass reach the reconcile and put the reference back.
        copiesBefore = self._api.callOperations().count(
            OPERATION_CREATE_OR_REPLACE_SECRET
        )
        await self._manager.async_runOnce()
        self.assertEqual(
            self._api.callOperations().count(OPERATION_CREATE_OR_REPLACE_SECRET),
            copiesBefore,
            "the copy is current; this pass must not rewrite it",
        )
        self.assertEqual(
            self._api.serviceAccounts[
                (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
            ].image_pull_secret_names,
            (_PULL_SECRET_NAME,),
            "the reference must be repaired on the first pass that can read "
            "the source, not held until the next sweep",
        )
        self.assertIn(namespace, self._manager._verifiedPullSecretReferences)

    async def test_aRefusedNotReadyRowIsNotWrittenIntoByTheReconcilePass(
        self,
    ) -> None:
        """The reconcile pass must not edit a namespace it does not own.

        A row whose draws were all refused still names the last name it drew,
        and that name belongs to another principal -- that is why it was
        refused. The row stays not ready, which is what makes
        `ResolveServiceAccount` refuse it, so nothing is ever launched there.
        A reconcile pass that iterated every row would nonetheless write
        `gar-pull` into that stranger's namespace and patch its ServiceAccounts,
        once a minute, for the life of the cluster.
        """
        # The API server is swapped before the manager is built, so the
        # manager and the admitter are the ones that see every name as taken.
        self._api = _EveryNamespaceTakenKubernetesApi()
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")

        await self._async_admit(principal=principal)
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        refusedNamespace = record.namespace_name

        writesBefore = self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET)
        patchesBefore = self._api.operationCount(
            OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS
        )

        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 0)

        self.assertEqual(
            self._api.operationCount(OPERATION_CREATE_OR_REPLACE_SECRET),
            writesBefore,
        )
        self.assertEqual(
            self._api.operationCount(OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS),
            patchesBefore,
        )
        # Nothing of this identity's was written into the stranger's namespace.
        self.assertNotIn(
            (refusedNamespace, _PULL_SECRET_NAME), self._api.secrets
        )
        self.assertFalse(
            [key for key in self._api.serviceAccounts if key[0] == refusedNamespace]
        )

    async def test_aPassReadsTheImagePullConnectionsOnceAndStillWritesTheCopy(
        self,
    ) -> None:
        """Design §8.3: the ConfigMap is read once per pass beside the source.

        The reader is the real one, over the same fake API server the manager
        writes through, and the ConfigMap is Cluster Manager's three-field
        shape (design §8.3, "Managed credential attachments").
        Nothing composes it into the Secret yet, so the pass still writes the
        rotated source byte for byte.
        """
        reader = ImagePullConnectionsReader(
            api=self._api,
            control_namespace=_CONTROL_NAMESPACE,
            lore_registry_host="lore.example.test",
        )
        self._useImagePullSecret(imagePullConnections=reader)
        self._placeSourcePullSecret()
        self._api.putConfigMap(
            _CONTROL_NAMESPACE,
            ConfigMap(
                name=IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
                data={
                    "version": "1",
                    "connections.json": json.dumps(
                        [
                            {
                                "connection_reference": (
                                    "33333333-3333-4333-8333-333333333333"
                                ),
                                "id": "22222222-2222-4222-8222-222222222222",
                                "repository_url_prefix": (
                                    "us-central1-docker.pkg.dev/example-project/operators"
                                ),
                            }
                        ],
                        sort_keys=True,
                    ),
                },
            ),
        )
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        # Admission builds the namespace and copies the Secret; it does not
        # read the ConfigMap.
        self.assertEqual(self._api.operationCount(OPERATION_GET_CONFIG_MAP), 0)
        rotated = self._placeSourcePullSecret(data=self._ROTATED_PULL_SECRET_DATA)

        self.assertEqual(await self._manager.async_reconcilePullSecrets(), 1)

        self.assertEqual(self._api.operationCount(OPERATION_GET_CONFIG_MAP), 1)
        getConfigMap = [
            call
            for call in self._api.calls
            if call.operation == OPERATION_GET_CONFIG_MAP
        ][0]
        self.assertEqual(getConfigMap.namespace, _CONTROL_NAMESPACE)
        self.assertEqual(getConfigMap.name, IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME)
        copied = self._api.secrets[(namespace, _PULL_SECRET_NAME)]
        self.assertEqual(copied.type, rotated.type)
        self.assertEqual(dict(copied.data), dict(rotated.data))
        outcome = self._manager._lastImagePullConnections
        self.assertIsNotNone(outcome)
        self.assertIs(outcome.state, ReadState.ACCEPTED)
        self.assertEqual(outcome.version, 1)
        self.assertEqual(
            [connection.repository_url_prefix for connection in outcome.accepted],
            ["us-central1-docker.pkg.dev/example-project/operators"],
        )
        self.assertEqual(outcome.shadowed, ())

    async def test_aTransportFailureOnTheConfigMapReadStillRunsTheIdentityLoop(
        self,
    ) -> None:
        """Design §8.3: a read failing for any reason, transport included.

        A reset connection surfaces from the Kubernetes client unmapped -- it
        is neither a `KubernetesApiError` nor a timeout -- and the ConfigMap
        is read above the per-identity loop. Escaping there skipped the copy,
        the reference repair and the automount repair for every identity. The
        reader is the real one over the same fake API server; every pass's
        ConfigMap `get` is reset, and the flipped automount must still be
        repaired and the rotated source still copied.
        """
        reader = ImagePullConnectionsReader(
            api=self._api,
            control_namespace=_CONTROL_NAMESPACE,
            lore_registry_host="lore.example.test",
        )
        self._useImagePullSecret(imagePullConnections=reader)
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        rotated = self._placeSourcePullSecret(data=self._ROTATED_PULL_SECRET_DATA)
        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
                image_pull_secret_names=(),
            )
        )
        passes = PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
        for _ in range(passes):
            self._api.queueFailure(
                OPERATION_GET_CONFIG_MAP,
                ConnectionResetError("connection reset by peer"),
            )

        for _ in range(passes):
            await self._manager.async_runOnce()

        self.assertEqual(self._api.operationCount(OPERATION_GET_CONFIG_MAP), passes)
        outcome = self._manager._lastImagePullConnections
        self.assertIsNotNone(outcome)
        self.assertIs(outcome.state, ReadState.UNREADABLE)
        self.assertIn("ConnectionResetError", outcome.reason)
        self.assertNotIn("reset by peer", outcome.reason)
        repaired = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(repaired.automount_service_account_token, False)
        self.assertEqual(repaired.image_pull_secret_names, (_PULL_SECRET_NAME,))
        copied = self._api.secrets[(namespace, _PULL_SECRET_NAME)]
        self.assertEqual(dict(copied.data), dict(rotated.data))

    async def test_aTransportFailureOnTheSourceSecretReadStillRepairsAutomount(
        self,
    ) -> None:
        """The source-Secret read takes the same treatment as the ConfigMap's.

        A reset connection on `get secrets` is a failed read like a 403: the
        reference half is suppressed, the automount half runs, and one ERROR
        names the failure by type, not by its message.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        copiesBefore = self._api.callOperations().count(
            OPERATION_CREATE_OR_REPLACE_SECRET
        )
        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
                image_pull_secret_names=(_PULL_SECRET_NAME,),
            )
        )
        passes = PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
        for _ in range(passes):
            self._api.queueFailure(
                OPERATION_GET_SECRET,
                ConnectionResetError("connection reset by peer"),
            )

        with self.assertLogs(level=logging.INFO) as captured:
            for _ in range(passes):
                await self._manager.async_runOnce()

        repaired = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(repaired.automount_service_account_token, False)
        self.assertEqual(repaired.image_pull_secret_names, (_PULL_SECRET_NAME,))
        self.assertEqual(
            self._api.serviceAccounts[
                (namespace, IDENTITY_SERVICE_ACCOUNT_NAME)
            ].image_pull_secret_names,
            (_PULL_SECRET_NAME,),
        )
        self.assertEqual(
            self._api.callOperations().count(OPERATION_CREATE_OR_REPLACE_SECRET),
            copiesBefore,
        )
        unreadable = [
            record
            for record in captured.records
            if _PULL_SECRET_NAME in record.getMessage()
            and record.levelno == logging.ERROR
        ]
        self.assertEqual(
            len(unreadable), 1, f"{[r.getMessage() for r in captured.records]}"
        )
        self.assertIn("ConnectionResetError", unreadable[0].getMessage())
        self.assertNotIn("reset by peer", unreadable[0].getMessage())

    async def test_aFailedConnectionOnTheSourceSecretReadQuotesNoStatus(
        self,
    ) -> None:
        # The real adapter's refused or reset connection: a
        # `KubernetesApiError` with status 0. A failed read like any other,
        # and the ERROR says the connection failed, not that the API server
        # answered a status.
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
                image_pull_secret_names=(_PULL_SECRET_NAME,),
            )
        )
        passes = PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
        for _ in range(passes):
            self._api.queueFailure(
                OPERATION_GET_SECRET,
                KubernetesApiConnectionError(
                    operation=OPERATION_GET_SECRET,
                    reason="connection failed (MaxRetryError)",
                ),
            )

        with self.assertLogs(level=logging.INFO) as captured:
            for _ in range(passes):
                await self._manager.async_runOnce()

        repaired = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(repaired.automount_service_account_token, False)
        self.assertEqual(repaired.image_pull_secret_names, (_PULL_SECRET_NAME,))
        unreadable = [
            record
            for record in captured.records
            if _PULL_SECRET_NAME in record.getMessage()
            and record.levelno == logging.ERROR
        ]
        self.assertEqual(
            len(unreadable), 1, f"{[r.getMessage() for r in captured.records]}"
        )
        self.assertIn(
            "the connection to the API server failed", unreadable[0].getMessage()
        )
        self.assertNotIn("status=0", unreadable[0].getMessage())

    async def test_aManagerWithNoReaderReadsNoConfigMap(self) -> None:
        """Without a reader the pass is exactly the copy, with no new verb."""
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)

        await self._manager.async_reconcilePullSecrets()

        self.assertEqual(self._api.operationCount(OPERATION_GET_CONFIG_MAP), 0)
        self.assertIsNone(self._manager._lastImagePullConnections)

    async def test_aClusterWithNoPullSecretConfiguredCallsNoSecretVerb(self) -> None:
        """The public-registry cluster, whose ClusterRole grants nothing on Secrets.

        Every Secret call there is a 403, so "read it and find nothing" is not
        an acceptable implementation of "there is nothing to copy". The default
        manager is the one every other test in this file uses, which is the
        no-flag case.
        """
        principal = self._principal("payments")
        # A source Secret is present and must still be left alone: the flag, not
        # the cluster's contents, is what decides.
        self._placeSourcePullSecret()

        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        self.assertNotIn(OPERATION_GET_SECRET, self._api.callOperations())
        self.assertNotIn(
            OPERATION_CREATE_OR_REPLACE_SECRET, self._api.callOperations()
        )
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        for accountName in (IDENTITY_SERVICE_ACCOUNT_NAME, DEFAULT_SERVICE_ACCOUNT_NAME):
            account = self._api.serviceAccounts[(namespace, accountName)]
            self.assertEqual(account.image_pull_secret_names, ())

    async def test_aFlippedAutomountIsRepairedWithNoPullSecretConfigured(
        self,
    ) -> None:
        """The posture repair is not a private-registry feature.

        `automountServiceAccountToken: false` on the namespace's `default`
        account is what stops an operator Pod that did not opt out from carrying
        an ambient Kubernetes API token, and it is the justification the whole
        identity-namespace posture rests on. The reconcile pass that re-asserts
        it used to sit behind `--image-pull-secret-name`, so on a
        public-registry cluster -- which names no Secret at all -- nothing ever
        re-verified it: `async_ensureObjects` is never called again for a ready
        identity, so an edit that flipped automount back stayed flipped for the
        life of the cluster.

        The flip is made directly on the fake's stored account, which is what an
        edit out of band looks like from here, and the pass is then run through
        `async_runOnce` -- the loop, not the private method, because "the sweep
        repairs it" is the claim. `PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES`
        passes are run so the test does not depend on whether the namespace had
        already been verified.
        """
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        self.assertIs(
            self._api.serviceAccounts[
                (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
            ].automount_service_account_token,
            False,
        )

        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
            )
        )

        for _ in range(PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES):
            await self._manager.async_runOnce()

        repaired = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(repaired.automount_service_account_token, False)
        # And still no pull-secret name: this cluster names no Secret, so the
        # rendered posture carries none and the repair must not invent one.
        self.assertEqual(repaired.image_pull_secret_names, ())
        # The copy half stayed behind the flag. A public-registry cluster's
        # ClusterRole grants nothing on Secrets, so any Secret verb here is a
        # 403 in production.
        self.assertNotIn(OPERATION_GET_SECRET, self._api.callOperations())
        self.assertNotIn(
            OPERATION_CREATE_OR_REPLACE_SECRET, self._api.callOperations()
        )
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)

    async def test_anUnreadableSourceSecretStillRepairsAutomount(self) -> None:
        """One bad read must not disable the token-isolation repair.

        The source Secret is read once per pass, and a pass that cannot read it
        used to return before the per-identity loop. That threw away the half
        of the pass that has nothing to do with a registry: re-asserting
        `automountServiceAccountToken: false` on the namespace's `default`
        account, which is what keeps an operator Pod from carrying an ambient
        Kubernetes API token. A Secret deleted from the control namespace
        therefore left every identity namespace's automount posture unrepaired
        for the life of the cluster. A deleted Secret is a 404, which is absence
        (design §8.3, "Bootstrap and availability"): one INFO for the
        transition and no ERROR. A Role not yet applied does *not* read the
        same way -- it is a 403, which `async_getSecret` raises rather than
        answering `None` -- and is covered by
        `test_aRefusedSourceSecretReadStillRepairsAutomount` below.

        The references are the opposite case and are asserted here too: they
        must be left exactly as they are. The rendered set on a pass with no
        source is empty, and asserting it would *strip* the good reference off
        every account on one unlucky read -- the accounts here already name the
        Secret, and must still name it afterwards.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

        # The deploy's Secret goes away, and somebody flips automount back.
        # The copy already in the identity namespace stays: it is the namespace's
        # own object and nothing here deletes it.
        del self._api.secrets[(_CONTROL_NAMESPACE, _PULL_SECRET_NAME)]
        copiesBefore = self._api.callOperations().count(
            OPERATION_CREATE_OR_REPLACE_SECRET
        )
        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
                image_pull_secret_names=(_PULL_SECRET_NAME,),
            )
        )

        with self.assertLogs(level=logging.INFO) as captured:
            for _ in range(PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES):
                await self._manager.async_runOnce()

        repaired = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(repaired.automount_service_account_token, False)
        # Untouched, not re-asserted from an empty rendered set.
        self.assertEqual(
            repaired.image_pull_secret_names, (_PULL_SECRET_NAME,)
        )
        self.assertEqual(
            self._api.serviceAccounts[
                (namespace, IDENTITY_SERVICE_ACCOUNT_NAME)
            ].image_pull_secret_names,
            (_PULL_SECRET_NAME,),
        )
        # Nothing was copied while the source was unreadable, and the copy that
        # was already there was left alone.
        self.assertEqual(
            self._api.callOperations().count(OPERATION_CREATE_OR_REPLACE_SECRET),
            copiesBefore,
        )
        self.assertIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        # Absence, not a failure: no ERROR, and one INFO for the transition
        # rather than one per pass.
        self.assertEqual(
            [r for r in captured.records if r.levelno >= logging.ERROR], []
        )
        absent = [
            record
            for record in captured.records
            if record.getMessage().startswith(
                f"no image pull Secret named {_PULL_SECRET_NAME} in"
            )
            and record.levelno == logging.INFO
        ]
        self.assertEqual(len(absent), 1)

    async def test_aRefusedSourceSecretReadStillRepairsAutomount(self) -> None:
        """403 is not 404, and only one of the two used to be survivable.

        `async_getSecret` answers `None` for a 404 and *raises*
        `KubernetesApiError` for every other status. The reconcile pass read
        the source above its per-identity loop with a bare call, so a 403 --
        the control-namespace Role not applied yet, or RBAC drifted -- did not
        reach the "unreadable" branch at all. It aborted the whole pass before
        a single identity was looked at, and came out as one generic warning
        from the loop that calls it.

        What that costs is the half of the pass that has nothing to do with a
        registry: `automountServiceAccountToken: false` on the namespace's
        `default` account, which is the thing that keeps an operator Pod from
        carrying an ambient Kubernetes API token. So this is the same assertion
        as the deleted-Secret test above, driven by the status that used to
        skip it, and the ERROR must name the status so that "the Secret is
        gone" and "the controller may not read it" reach different people.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)

        copiesBefore = self._api.callOperations().count(
            OPERATION_CREATE_OR_REPLACE_SECRET
        )
        # Somebody flips automount back on the namespace's `default`.
        self._api.serviceAccounts[(namespace, DEFAULT_SERVICE_ACCOUNT_NAME)] = (
            ServiceAccountSpec(
                name=DEFAULT_SERVICE_ACCOUNT_NAME,
                automount_service_account_token=True,
                image_pull_secret_names=(_PULL_SECRET_NAME,),
            )
        )
        # And every source read this run is refused. The Secret is still there
        # -- this is a permission failure, not a missing object -- which is why
        # the copy in the identity namespace must be left exactly as it is.
        passes = PULL_SECRET_REFERENCE_SWEEP_EVERY_N_PASSES
        for _ in range(passes):
            self._api.queueApiError(
                OPERATION_GET_SECRET, status=403, reason="Forbidden"
            )

        with self.assertLogs(level=logging.ERROR) as captured:
            for _ in range(passes):
                await self._manager.async_runOnce()

        repaired = self._api.serviceAccounts[
            (namespace, DEFAULT_SERVICE_ACCOUNT_NAME)
        ]
        self.assertIs(repaired.automount_service_account_token, False)
        # References untouched, not re-asserted from an empty rendered set.
        self.assertEqual(repaired.image_pull_secret_names, (_PULL_SECRET_NAME,))
        self.assertEqual(
            self._api.serviceAccounts[
                (namespace, IDENTITY_SERVICE_ACCOUNT_NAME)
            ].image_pull_secret_names,
            (_PULL_SECRET_NAME,),
        )
        # Nothing was copied while the source could not be read.
        self.assertEqual(
            self._api.callOperations().count(OPERATION_CREATE_OR_REPLACE_SECRET),
            copiesBefore,
        )
        self.assertIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        # One ERROR for the whole run, naming the Secret and the status.
        unreadable = [
            record
            for record in captured.records
            if _PULL_SECRET_NAME in record.getMessage()
            and record.levelno == logging.ERROR
        ]
        self.assertEqual(len(unreadable), 1, f"{[r.getMessage() for r in captured.records]}")
        self.assertIn("status=403", unreadable[0].getMessage())

    async def test_anIdentityBecomesReadyWhenTheSourceSecretReadIsRefused(
        self,
    ) -> None:
        """A new identity must not be held not-ready by an RBAC drift.

        `_async_applyPosture` reads the source Secret before it renders
        anything, because the rendered ServiceAccounts name it. That read had a
        handler for "there is no such Secret" and none for "the API server
        refused the read", so a 403 travelled out of the whole ensure pass. The
        identity stayed `kubernetes_objects_ready` false, which
        `ResolveServiceAccount` reports to Flow Server as "wait", and every job
        for that identity waited on an RBAC binding rather than on anything the
        job could do.

        The right answer is the missing-Secret one: create the identity without
        the reference, warn once for this principal, and let the reconcile pass
        add the reference when the Secret becomes readable. Which it then does,
        here, on the next pass after the Secret is readable -- so the assertion
        is not only that admission survived but that nothing was permanently
        lost by surviving. A pass that runs *during* the outage sits in
        between, because that is the ordering a real cluster produces: the loop
        ticks once a minute and the drift outlives a tick. That pass reconciles
        the automount posture only, and it must not record the namespace as
        verified -- doing so would defer the reference repair to the
        tenth-pass sweep instead of the next readable pass.
        """
        self._useImagePullSecret()
        source = self._placeSourcePullSecret()
        principal = self._principal("payments")
        # The one read the admission pass takes is refused; the Secret is
        # there, so this is a permission failure and not a missing object.
        self._api.queueApiError(
            OPERATION_GET_SECRET, status=403, reason="Forbidden"
        )

        with self.assertLogs(level=logging.WARNING) as captured:
            await self._async_admit(principal=principal)

        record = await self._async_identityRow(principal=principal)
        self.assertTrue(
            record.kubernetes_objects_ready,
            "a refused Secret read left the identity not ready",
        )
        namespace = record.namespace_name
        # Created without the reference and without a copy, exactly as a
        # missing Secret would have been.
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (),
            )
        self.assertNotIn((namespace, _PULL_SECRET_NAME), self._api.secrets)
        warned = [
            each
            for each in captured.records
            if IDENTITY_PULL_SECRET_MISSING_EVENT in each.getMessage()
        ]
        self.assertEqual(len(warned), 1, f"{[r.getMessage() for r in captured.records]}")
        self.assertIn("status=403", warned[0].getMessage())

        # A pass while the drift is still there. It repairs what it can and
        # leaves the references alone; the identity is still without them.
        self._api.queueApiError(
            OPERATION_GET_SECRET, status=403, reason="Forbidden"
        )
        await self._manager.async_runOnce()
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (),
            )

        # And the drift clears: the next reconcile pass reads the Secret, copies
        # it, and puts the reference on both accounts.
        await self._manager.async_runOnce()
        self.assertEqual(self._api.secrets[(namespace, _PULL_SECRET_NAME)], source)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

    async def test_anUnreadableSourceOnReEnsureDoesNotStripTheReference(
        self,
    ) -> None:
        """A re-ensure over an intact namespace must not un-name the Secret.

        `async_ensureObjects` is called again for an identity whose row is not
        ready, and a row goes not-ready with its namespace still standing on
        the ordinary failure path: `_async_removeOne` marks the row before the
        delete, and a delete that fails with anything other than a 404 leaves
        the namespace exactly where it was. `async_retryPendingObjects` then
        re-ensures over it.

        If the source Secret cannot be read on that pass, the posture is
        rendered with no `imagePullSecrets` -- the same render a cluster with no
        Secret configured produces -- and every object create comes back 409.
        The ServiceAccount 409 is the repair path, and asserting that empty
        rendered set there would strip a good reference off both accounts of a
        working identity over one refused read, leaving its operator Pods in
        `ImagePullBackOff` until a later pass put it back. So the 409 repair
        must leave the references alone whenever the source was unreadable,
        exactly as the reconcile pass does.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

        # The row goes not-ready the way production puts it there: an idle
        # removal whose namespace delete fails with a 500. The fake raises
        # before it deletes, so the namespace and both accounts survive.
        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)
        self._now = stamp + DEFAULT_GRACE_PERIOD
        self._api.queueApiError(
            OPERATION_DELETE_NAMESPACE, status=500, reason="InternalError"
        )
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertIn(namespace, self._api.namespaces)

        # And the retry pass cannot read the source: RBAC drift, an API server
        # rolling, anything. One read per ensure pass.
        patchesBefore = self._api.operationCount(
            OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS
        )
        self._api.queueApiError(
            OPERATION_GET_SECRET, status=403, reason="Forbidden"
        )
        self.assertEqual(await self._manager.async_retryPendingObjects(), 1)

        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
                f"the re-ensure stripped the pull Secret off {accountName}",
            )
        # Nothing was patched at all: the accounts already matched on both
        # fields once the references were left alone.
        self.assertEqual(
            self._api.operationCount(OPERATION_PATCH_SERVICE_ACCOUNT_PULL_SECRETS),
            patchesBefore,
        )

    async def test_anAbsentSourceOnReEnsureDoesNotStripTheReference(
        self,
    ) -> None:
        """A 404 on a re-ensure must not un-name the Secret either.

        The same re-ensure as
        `test_anUnreadableSourceOnReEnsureDoesNotStripTheReference`, except the
        deploy's Secret is gone from the control namespace rather than
        unreadable. Absence is not a fault -- no warning is logged -- but the
        namespace being re-ensured is one that was built while the Secret
        existed: it still holds the copy, and both accounts still name it.
        Asserting the empty rendered set over the ServiceAccount 409 would
        strip those references, so an absent source leaves them alone exactly
        as an unreadable one does (design §8.3, "Bootstrap and availability").

        When the Secret comes back with rotated bytes, one reconcile pass
        rewrites the copy and the accounts still name it.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        tokenId, _ = await self._async_admit(principal=principal)
        namespace = await self._async_namespaceOf(principal=principal)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )
        self.assertEqual(
            self._api.secrets[(namespace, _PULL_SECRET_NAME)].data,
            self._PULL_SECRET_DATA,
        )

        # The row goes not-ready the way production puts it there: an idle
        # removal whose namespace delete fails with a 500, leaving the
        # namespace, its copy and both accounts standing.
        await self._store.async_releaseJob(token_id=tokenId)
        stamp = await self._async_unreferencedSince(principal=principal)
        self._now = stamp + DEFAULT_GRACE_PERIOD
        self._api.queueApiError(
            OPERATION_DELETE_NAMESPACE, status=500, reason="InternalError"
        )
        self.assertEqual(await self._manager.async_removeIdleIdentities(), [])
        record = await self._async_identityRow(principal=principal)
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertIn(namespace, self._api.namespaces)

        # And the deploy's Secret is gone: the source read is a 404.
        del self._api.secrets[(_CONTROL_NAMESPACE, _PULL_SECRET_NAME)]

        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        moduleLogger = logging.getLogger(
            "lumecode.actgraph.security_controller.workload.kubernetes_objects"
        )
        moduleLogger.addHandler(handler)
        try:
            await self._manager.async_ensureObjects(principal=principal)
        finally:
            moduleLogger.removeHandler(handler)

        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
                f"the re-ensure stripped the pull Secret off {accountName}",
            )
        self.assertEqual(
            self._api.secrets[(namespace, _PULL_SECRET_NAME)].data,
            self._PULL_SECRET_DATA,
        )
        self.assertEqual(
            [
                line
                for line in handler.lines
                if IDENTITY_PULL_SECRET_MISSING_EVENT in line
            ],
            [],
        )
        record = await self._async_identityRow(principal=principal)
        self.assertTrue(record.kubernetes_objects_ready)

        # The Secret comes back rotated: one reconcile pass rewrites the copy,
        # and the references that were kept still name it.
        self._placeSourcePullSecret(data=self._ROTATED_PULL_SECRET_DATA)
        await self._manager.async_reconcilePullSecrets()
        self.assertEqual(
            self._api.secrets[(namespace, _PULL_SECRET_NAME)].data,
            self._ROTATED_PULL_SECRET_DATA,
        )
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (_PULL_SECRET_NAME,),
            )

    async def test_aTimedOutSourceReadIsUnreadableNotFatal(self) -> None:
        """A timeout carries no status, and used to escape the read entirely.

        `KubernetesApiTimeoutError` is a sibling of `KubernetesApiError`, not a
        subclass -- the call may or may not have landed, so it cannot be given
        a status -- and the handler on the source read named only the status
        class. A request timeout on `get secrets` therefore travelled out of
        the whole admission, exactly as a 403 used to, and left the new
        identity not ready with every job for it waiting on a slow API server.

        It is the same fact as every other failed read: this pass cannot read
        the Secret. Create the identity without the reference, warn once, and
        let the reconcile pass add it. The warning has to say the read timed
        out, because "no status" is what tells an operator to look at the API
        server rather than at RBAC.
        """
        self._useImagePullSecret()
        self._placeSourcePullSecret()
        principal = self._principal("payments")
        self._api.queueTimeout(OPERATION_GET_SECRET, timeoutSeconds=5.0)

        with self.assertLogs(level=logging.WARNING) as captured:
            await self._async_admit(principal=principal)

        record = await self._async_identityRow(principal=principal)
        self.assertTrue(
            record.kubernetes_objects_ready,
            "a timed-out Secret read left the identity not ready",
        )
        namespace = record.namespace_name
        self.assertIn(namespace, self._api.namespaces)
        for accountName in (
            IDENTITY_SERVICE_ACCOUNT_NAME,
            DEFAULT_SERVICE_ACCOUNT_NAME,
        ):
            self.assertEqual(
                self._api.serviceAccounts[
                    (namespace, accountName)
                ].image_pull_secret_names,
                (),
            )
        warned = [
            each
            for each in captured.records
            if IDENTITY_PULL_SECRET_MISSING_EVENT in each.getMessage()
        ]
        self.assertEqual(
            len(warned), 1, f"{[r.getMessage() for r in captured.records]}"
        )
        self.assertIn("timed out", warned[0].getMessage())

    # ------------------------------------------------------------- internals

    async def _async_onlyReferenceTokenId(self) -> uuid.UUID:
        async with self._sessionMaker() as session:
            rows = (
                (await session.execute(select(TabTokenIdentityReferences.token_id)))
                .scalars()
                .all()
            )
        self.assertEqual(len(rows), 1)
        return rows[0]


def _buildPreservedDeployment(*, namespace: str, name: str):
    """A Deployment the operator design preserved for debugging.

    A real `V1Deployment`, because that is what the fake stores and what the
    real API server returns; only its name matters to the idle check.
    """
    from kubernetes.client.models.v1_deployment import V1Deployment
    from kubernetes.client.models.v1_object_meta import V1ObjectMeta

    return V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=V1ObjectMeta(name=name, namespace=namespace),
    )


class LazyKubernetesApiProtocolTest(unittest.IsolatedAsyncioTestCase):
    """The lazy wrapper implements the whole protocol, each verb written out.

    No database: the wrapper is pure delegation over the failing-capable fake.
    """

    def test_everyProtocolVerbIsDelegatedExplicitly(self) -> None:
        protocolVerbs = {
            name
            for name in vars(KubernetesApi)
            if name.startswith("async_") and callable(getattr(KubernetesApi, name))
        }
        self.assertIn("async_createOwnedSecret", protocolVerbs)
        missing = sorted(verb for verb in protocolVerbs if verb not in vars(LazyKubernetesApi))
        self.assertEqual(missing, [])
        self.assertIsInstance(
            LazyKubernetesApi(factory=FakeKubernetesApi), KubernetesApi
        )

    async def test_createOwnedSecretReachesTheBuiltClient(self) -> None:
        api = FakeKubernetesApi()
        api.putNamespace(NamespaceSpec(name="lumeflow-id-x"))
        lazyApi = LazyKubernetesApi(factory=lambda: api, mode="kubeconfig")
        await lazyApi.async_createOwnedSecret(
            namespace="lumeflow-id-x",
            secret=Secret(name="opnet-node-bind-token-n1", type="Opaque", data={"token": "dA=="}),
            ownerDeploymentName="lf-op-a-b",
            ownerDeploymentUid="uid-1",
        )
        self.assertEqual(api.operationCount(OPERATION_CREATE_OWNED_SECRET), 1)


if __name__ == "__main__":
    unittest.main()
