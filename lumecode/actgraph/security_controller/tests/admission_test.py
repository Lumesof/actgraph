"""Tests for `JobAdmitter` against a real PostgreSQL instance and real tokens.

Everything on the path is real: the in-memory PostgreSQL fixture the security
schema owns, reached over a UNIX domain socket; the generated ORM; the real
`WorkloadStore`; real Ed25519 keys and the real `ClusterSecretKeyWrapper`; and
capability tokens minted by `//lumecode/iam/job_capability_tokens:minter` under
a test signing key, so the verifier under test verifies a token something else
actually signed. Capability keys reach admission the way design §8.6 says:
through the real CTS `CapabilityKeyCache` and `CachedCapabilityTokenVerifier`,
fetched in-process in `JobAdmissionTest` and over the real CTS client on a Unix
socket in `CapabilityKeyDiscoveryTest`. The only injected collaborators are the
clocks, so the expiry, skew and cooldown cases are deterministic.

Incarnations (design §8.3, *Incarnation pinning*) are resolved by the real
`IncarnationResolver`, authenticated with the operational certificate the real
`Enroller` obtained, against `FakeSimApi` -- which answers `LIVE` with the
identity UUID it holds for a principal -- or, where a test needs SIM to answer
`NOT_FOUND`, `NOT_ACTIVE`, a refusal or a fault, against the real
`HttpxSimApiClient` over an `httpx.MockTransport` answering that. Either sits
behind `_RecordingSimApi`, which forwards every call and records the resolves,
so a test can say SIM was not asked.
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

from cryptography.hazmat.primitives.asymmetric import ed25519
from python.runfiles import Runfiles
from sqlalchemy import delete, func, select, text, update
import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabAdmittedCapabilityTokens,
    TabReleasedIdentityNamespaces,
    TabTokenIdentityReferences,
    TabWorkloadIdentities,
)
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.key_cache import (
    CAPABILITY_KEYS_MAX_AGE_SECONDS,
    CapabilityKeyCache,
    CapabilityKeysUnavailableError,
)
from lumecode.iam.capability_token_service.api.verifier import (
    CachedCapabilityTokenVerifier,
)
from lumecode.iam.job_capability_tokens.contract import (
    DEFAULT_LIFETIME,
    VerificationFailureReason,
    jobSubmissionHashHex,
)
from lumecode.iam.job_capability_tokens.minter import (
    mintClusterCapabilityToken,
    mintJobCapabilityToken,
)
from lumecode.iam.job_capability_tokens.verifier import readJobCapabilityKeyReference
from lumecode.iam.service_identity_manager.api.client import HttpxSimApiClient
from lumecode.iam.service_identity_manager.api.contract import (
    RESOLVE_WORKLOAD_INCARNATIONS_PATH,
    CertifyWorkloadKeyRequest,
    IssuedCertificate,
    ResolveWorkloadIncarnationsRequest,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
    WorkloadIncarnationState,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import CertifiedIdentity
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
    parseDelegationCertificate,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.health_report import (
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.cluster.namespace_posture import (
    MAX_CONTROL_NAMESPACE_LENGTH,
    MAX_NAMESPACE_NAME_LENGTH,
)
from lumecode.actgraph.security_controller.tests.capability_jwks_server import (
    CapabilityJwksServer,
)
from lumecode.actgraph.security_controller.tests.capability_keys_fixture import (
    InProcessCapabilityKeys,
)
from lumecode.actgraph.security_controller.workload.admission import (
    AdmissionConfig,
    AdmissionOutcome,
    JobAdmitter,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.certification import (
    CertificationOutcome,
    WorkloadCertifier,
    WorkloadCertifierConfig,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolutionFailed,
    IncarnationResolutionUnavailable,
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.store import (
    MAX_NAMESPACE_NAME_ATTEMPTS,
    IdentityMissing,
    NamespaceNameUnavailable,
    NewIdentity,
    WorkloadStore,
)

logger = logging.getLogger(__name__)

_CONTROL_NAMESPACE = "lumeflow"
# Real serialized-DAG stand-ins: this module never parses a graph, and neither
# does the code it exercises. What matters is that a token names *some* graph
# and that two different graphs hash differently.
_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_OTHER_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x06ledger")
_NOW = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
#: The `fake`-mode fixed cluster capability token of design 8.7, shaped the way
#: lumectl generates it: 32 CSPRNG bytes, base64url, no padding. A literal
#: rather than a random draw so a log assertion has something to search for.
_FIXED_TOKEN = base64.urlsafe_b64encode(bytes(range(32))).rstrip(b"=")


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


class _RecordingSimApi:
    """A `SimApi` that forwards every call to `delegate` and records resolves.

    `delegate` is `FakeSimApi` or the real `HttpxSimApiClient` over an
    `httpx.MockTransport`, and a test may swap it to change what SIM answers
    from then on. `resolveRequests` holds the principals of every resolve
    forwarded, which is how a test says SIM was or was not asked;
    `resolveAnswers` the answers that came back.
    """

    def __init__(self, delegate) -> None:
        self.delegate = delegate
        self.resolveRequests: list[tuple[str, ...]] = []
        self.resolveAnswers: list[list[WorkloadIncarnation]] = []

    async def async_enrollSecurityController(self, *, bearer_token, request):
        return await self.delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_rotateSecurityController(self, *, bearer_token, request):
        return await self.delegate.async_rotateSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(self, *, bearer_token, request):
        return await self.delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(self, *, bearer_token, request):
        return await self.delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        self.resolveRequests.append(request.workload_principals)
        answers = await self.delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )
        self.resolveAnswers.append(list(answers))
        return answers


class _RecreatedSimApi:
    """`FakeSimApi`, after one workload name was deleted and recreated.

    The real protocol over the real fake, as SIM answers once the name
    `principal` -- incarnation A, which the fake holds -- is deleted and created
    again as incarnation `successor` (B): resolving it answers `LIVE` with B,
    and certifying it under any other selector is `IDENTITY_UUID_MISMATCH`
    (SIM design §12). Every other principal and every other call is the
    fake's own. The fake cannot recreate a name itself, which is the whole
    reason for the wrapper.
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

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        if (
            request.workload_principal == self._principal
            and request.expected_identity_uuid != self._successor
        ):
            raise WorkloadIncarnationEnded(
                WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH,
                f"the live incarnation of workload identity {self._principal} "
                f"is not {request.expected_identity_uuid}",
            )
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


class _NextSchemeKeyWrapper:
    """A real wrapper that announces a scheme the rows on disk do not carry.

    `certification_test.py`'s pattern: wrapping and unwrapping delegate to the
    real `ClusterSecretKeyWrapper`, and only `scheme` differs -- what a
    Security Controller rolled forward onto a second wrap scheme looks like to
    the rows an older one wrote. The schema's CHECK constraint admits one
    scheme name today, so the reader is substituted rather than the row.
    Because `unwrap` would succeed, nothing but the scheme comparison in
    `unwrapRecord` stops a resolver holding this from minting.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        return self._delegate.unwrap(wrapped)


class _AdmissionDatabaseCase(unittest.IsolatedAsyncioTestCase):
    """The in-memory PostgreSQL, the real store and wrapper, and real keys.

    Shared by both suites below; it defines no tests of its own.
    """

    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="admission_test_")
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

        # The Capability Token Service's signing key, and a second key the
        # Security Controller has never been provisioned with.
        self._signingKey = ed25519.Ed25519PrivateKey.generate()
        self._foreignKey = ed25519.Ed25519PrivateKey.generate()
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._userId = uuid.uuid4()

        self._drawnNamespaceNames: list[str] = []
        # Names a test forces the store to draw, consumed one per draw. Empty
        # for every test that does not care, which is all but the collision
        # ones.
        self._forcedNamespaceNames: list[str] = []
        self._store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self._config = AdmissionConfig(
            cluster_id=self._clusterId,
            control_namespace=_CONTROL_NAMESPACE,
            capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
        )

        # The identity authority, and the Security Controller's own identity
        # the resolver authenticates to it with, reached through enrollment.
        self._sim = FakeSimApi(clock=lambda: _NOW, token_env=FAKE_TOKEN_ENV)
        self._sim.registerCluster(self._clusterId, self._organizationId)
        self._recordingSim = _RecordingSimApi(self._sim)
        self._securityStore = SecurityStore(session_maker=self._sessionMaker)
        self._minter = ServiceIdentityTokenMinter(
            lambda: _NOW, issuer=FAKE_TOKEN_ENV.simIssuer
        )
        self._resolver = IncarnationResolver(
            sim_api=self._recordingSim,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            minter=self._minter,
            cluster_id=self._clusterId,
            clock=lambda: _NOW,
            services_audience=FAKE_TOKEN_ENV.servicesAudience,
        )

        await self.async_waitForDbReady()
        await self._async_enrollForReal()

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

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

    async def _async_enrollForReal(self, cluster_id: uuid.UUID | None = None) -> None:
        """The Security Controller's operational certificate, through `Enroller`.

        For this test's cluster unless `cluster_id` names another one the
        fake SIM has registered.
        """
        clusterId = self._clusterId if cluster_id is None else cluster_id
        tokenPath = os.path.join(self._tmpDir.name, f"bootstrap-token-{clusterId}")
        with open(tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(clusterId)}\n")

        async def _noSleep(seconds: float) -> None:
            return None

        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=clusterId,
                bootstrap_token_path=pathlib.Path(tokenPath),
            ),
            store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=lambda: _NOW,
            sleep=_noSleep,
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    # ------------------------------------------------------ production helpers

    def _keyIdOf(self, signing_key: ed25519.Ed25519PrivateKey) -> str:
        """The `kid` the minter puts in a token's header, read back off a token.

        Derived from a real minted token rather than recomputed here, so the
        key set the cache is handed is keyed exactly the way the Capability
        Token Service keys it.
        """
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

        The real generator otherwise, so every test but the collision ones sees
        exactly what the deployed store sees. Recorded, because a random name
        can only be asserted against by remembering what was drawn.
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
        self,
        *,
        service_principals: list[str],
        submission_hash: str = _SUBMISSION_HASH,
        cluster_id: uuid.UUID | None = None,
        signing_key: ed25519.Ed25519PrivateKey | None = None,
        now_unix: int | None = None,
        token_id: uuid.UUID | None = None,
        issuer: str = FAKE_TOKEN_ENV.ctsIssuer,
    ) -> str:
        return mintJobCapabilityToken(
            signing_key=self._signingKey if signing_key is None else signing_key,
            user_id=self._userId,
            cluster_id=self._clusterId if cluster_id is None else cluster_id,
            submission_hash=submission_hash,
            service_principals=service_principals,
            now_unix=int(_NOW.timestamp()) if now_unix is None else now_unix,
            token_id=token_id,
            issuer=issuer,
        ).token

    async def _async_countRows(self) -> tuple[int, int, int]:
        """(identities, references, admitted tokens) currently in the database."""
        async with self._sessionMaker() as session:
            counts = []
            for table in (
                TabWorkloadIdentities,
                TabTokenIdentityReferences,
                TabAdmittedCapabilityTokens,
            ):
                counts.append(
                    int(
                        (
                            await session.execute(
                                select(func.count()).select_from(table)
                            )
                        ).scalar_one()
                    )
                )
        return counts[0], counts[1], counts[2]

    async def _async_principalRowCount(self, principal: str) -> int:
        """How many identity rows exist for exactly this principal."""
        async with self._sessionMaker() as session:
            return int(
                (
                    await session.execute(
                        select(func.count())
                        .select_from(TabWorkloadIdentities)
                        .where(TabWorkloadIdentities.principal == principal)
                    )
                ).scalar_one()
            )



class JobAdmissionTest(_AdmissionDatabaseCase):
    """Admission through the real CTS key cache and verifier.

    The cache's fetch is in-process -- it returns `self._publishedKeys`, the
    set the Capability Token Service publishes -- so this suite is about
    admission, not HTTP; `CapabilityKeyDiscoveryTest` covers the wire.
    """

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._capabilityKeys = InProcessCapabilityKeys(
            clock=lambda: _NOW,
            published={
                self._keyIdOf(self._signingKey): self._signingKey.public_key()
            },
        )
        self._publishedKeys = self._capabilityKeys.published
        await self._capabilityKeys.async_start()
        self._admitter = JobAdmitter(
            config=self._config,
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=lambda: _NOW,
            verifier=self._capabilityKeys.verifier,
        )

    # ------------------------------------------------------------- admission

    async def test_validTokenAdmitsAndPersistsEverything(self) -> None:
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal])

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(result.reason, "")
        self.assertEqual(len(result.identities), 1)
        admitted = result.identities[0]
        self.assertEqual(admitted.principal, principal)
        self.assertEqual(admitted.namespace_name, self._drawnNamespaceNames[-1])
        self.assertEqual(admitted.service_account_name, "operator")
        self.assertFalse(
            admitted.kubernetes_objects_ready,
            "Kubernetes object creation is a later PR; admission must not claim it",
        )

        # The admission is keyed by the token id, and the result is where the
        # caller learns it: Flow Server has no other way to, because it never
        # verifies the token itself.
        tokenId = result.capability_token_id
        self.assertIsNotNone(tokenId)
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=tokenId, principal=principal
            )
        )
        identities, references, tokens = await self._async_countRows()
        self.assertEqual((identities, references, tokens), (1, 1, 1))

        async with self._sessionMaker() as session:
            row = (
                await session.execute(select(TabAdmittedCapabilityTokens))
            ).scalar_one()
        self.assertEqual(row.token_id, tokenId)
        self.assertEqual(
            row.expires_at,
            _NOW + DEFAULT_LIFETIME,
            "the admitted token must be forgotten exactly when the token expires",
        )

    async def test_theStoredKeyUnwrapsToAStableKeyAcrossReloads(self) -> None:
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal])
        await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        first = await self._store.async_loadIdentity(principal=principal)
        second = await self._store.async_loadIdentity(principal=principal)
        assert first is not None and second is not None
        firstPublic = (
            self._wrapper.unwrap(first.wrapped_private_key)
            .public_key()
            .public_bytes_raw()
        )
        secondPublic = (
            self._wrapper.unwrap(second.wrapped_private_key)
            .public_key()
            .public_bytes_raw()
        )
        self.assertEqual(firstPublic, secondPublic)
        self.assertEqual(len(firstPublic), 32)

    async def test_twoJobsOnOneIdentityShareItsRowAndNamespace(self) -> None:
        principal = self._principal("payments")
        firstJob, secondJob = uuid.uuid4(), uuid.uuid4()
        firstResult = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal]
            ),
        )
        secondResult = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal]
            ),
        )

        self.assertEqual(firstResult.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(secondResult.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(
            firstResult.identities[0].namespace_name,
            secondResult.identities[0].namespace_name,
        )
        identities, references, _ = await self._async_countRows()
        self.assertEqual((identities, references), (1, 2))

    async def test_aSubsetOfTheGrantedIdentitiesIsAdmitted(self) -> None:
        used = self._principal("payments")
        unused = self._principal("ledger")
        token = self._mintToken(service_principals=[used, unused])

        result = await self._admitter.async_admit(
            requested_principals=[used], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual([entry.principal for entry in result.identities], [used])
        self.assertIsNone(await self._store.async_loadIdentity(principal=unused))

    # ------------------------------------------------------------ rejections

    async def test_aTokenForAnotherClustersSecurityControllerIsRejected(self) -> None:
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal],
            cluster_id=uuid.uuid4(),
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.INVALID_CLAIMS.name, result.reason)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aTokenUnderAnotherIssuerIsRejected(self) -> None:
        """Design section 8.6, "Token configuration": the one issuer a
        capability token may carry is the configured `LUMESOF_CTS_ISSUER`.
        Signed by the right key for this cluster, a token under SIM's issuer
        or the retired single issuer is refused once the signature verifies."""
        principal = self._principal("payments")
        for issuer in (FAKE_TOKEN_ENV.simIssuer, "https://identity.lumesof.dev"):
            with self.subTest(issuer=issuer):
                token = self._mintToken(service_principals=[principal], issuer=issuer)

                result = await self._admitter.async_admit(
                    requested_principals=[principal], capability_token=token
                )

                self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
                self.assertIn(VerificationFailureReason.INVALID_CLAIMS.name, result.reason)
                self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_anExpiredTokenIsRejected(self) -> None:
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal],
            now_unix=int((_NOW - datetime.timedelta(hours=2)).timestamp()),
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.INVALID_TIME.name, result.reason)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aTokenSignedByAnUnpinnedKeyIsRejected(self) -> None:
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal],
            signing_key=self._foreignKey,
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.UNKNOWN_KEY.name, result.reason)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aTamperedSignatureIsRejected(self) -> None:
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal])
        header, payload, signature = token.split(".")
        flipped = ("B" if signature[0] != "B" else "C") + signature[1:]

        result = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=f"{header}.{payload}.{flipped}",
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.INVALID_SIGNATURE.name, result.reason)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aTokenForAnotherGraphIsStillAdmittedHere(self) -> None:
        """The graph comparison is Flow Server's, and this pins that boundary.

        This service never sees a DAG, so it cannot tell one token's graph from
        another's and must not pretend to: it admits on the token alone. Flow
        Server compares the hash against the bytes it is about to store, before
        it calls at all, which is why a mismatch never reaches here.
        """
        principal = self._principal("payments")
        token = self._mintToken(
            service_principals=[principal], submission_hash=_OTHER_SUBMISSION_HASH
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=token,
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(await self._async_countRows(), (1, 1, 1))

    async def test_theVerifiedTokenIdComesBackOnAdmissionAndOnReadmission(
        self,
    ) -> None:
        """Both answers carry the `jti`, because Flow Server keys the row on it.

        On `ALREADY_ADMITTED` especially: that is the retried-submission path,
        and the token id is the only thing Flow Server can look the existing
        job up by.
        """
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self._mintToken(
            service_principals=[principal], token_id=tokenId
        )

        first = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        second = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(first.capability_token_id, tokenId)
        self.assertEqual(second.outcome, AdmissionOutcome.ALREADY_ADMITTED)
        self.assertEqual(second.capability_token_id, tokenId)

    async def test_anUnverifiableTokenReportsNoTokenId(self) -> None:
        """Nothing in a token that did not verify may be repeated back.

        Its `jti` included: the claim is attacker-chosen until the signature
        says otherwise, and handing it to Flow Server would let an unsigned
        token name the row of a job that was genuinely admitted.
        """
        principal = self._principal("payments")
        token = self._mintToken(
            service_principals=[principal],
            signing_key=ed25519.Ed25519PrivateKey.generate(),
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIsNone(result.capability_token_id)

    async def test_aLaunchTokenWithoutJobsSubmitIsRejected(self) -> None:
        """Admission requires `actions == ["jobs.submit"]` (identity design §4.2).

        Each case is a minted launch token whose `actions` claim is changed and
        then re-signed with the pinned CTS key, so the signature verifies and
        the claim alone decides; the unchanged re-signed token is the control.
        """
        principal = self._principal("payments")
        cases = {
            "no actions claim": None,
            "a reusable action": ["jobs.read"],
            "jobs.submit beside another action": ["jobs.submit", "jobs.cancel"],
        }
        for label, actions in cases.items():
            with self.subTest(case=label):
                token = self._resignedWithActions(
                    self._mintToken(service_principals=[principal]), actions
                )
                result = await self._admitter.async_admit(
                    requested_principals=[principal], capability_token=token
                )
                self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
                self.assertIn(
                    VerificationFailureReason.INVALID_CLAIMS.name, result.reason
                )
                self.assertEqual(await self._async_countRows(), (0, 0, 0))

        control = self._resignedWithActions(
            self._mintToken(service_principals=[principal]), ["jobs.submit"]
        )
        admitted = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=control
        )
        self.assertEqual(admitted.outcome, AdmissionOutcome.ADMITTED)

    async def test_aReusableClusterCapabilityDoesNotAdmit(self) -> None:
        principal = self._principal("payments")
        token = mintClusterCapabilityToken(
            signing_key=self._signingKey,
            user_id=self._userId,
            cluster_id=self._clusterId,
            actions=["jobs.read", "jobs.cancel", "cluster.read"],
            now_unix=int(_NOW.timestamp()),
            not_after_unix=int(_NOW.timestamp()) + 3600,
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        ).token

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.INVALID_CLAIMS.name, result.reason)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    def _resignedWithActions(self, token: str, actions: list[str] | None) -> str:
        """`token` with its `actions` claim replaced (removed for None), signed
        again with the pinned key the minter used."""
        header, payload, _ = token.split(".")
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        if actions is None:
            del claims["actions"]
        else:
            claims["actions"] = actions
        newPayload = (
            base64.urlsafe_b64encode(
                json.dumps(claims, separators=(",", ":"), sort_keys=True).encode("utf-8")
            )
            .rstrip(b"=")
            .decode("ascii")
        )
        signature = self._signingKey.sign(f"{header}.{newPayload}".encode("ascii"))
        encodedSignature = base64.urlsafe_b64encode(signature).rstrip(b"=").decode("ascii")
        return f"{header}.{newPayload}.{encodedSignature}"

    async def test_anUngrantedIdentityWritesNoRowOfAnyKind(self) -> None:
        granted = self._principal("payments")
        ungranted = self._principal("ledger")
        token = self._mintToken(service_principals=[granted])

        result = await self._admitter.async_admit(
            requested_principals=[granted, ungranted],
            capability_token=token,
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertIn(ungranted, result.reason)
        self.assertEqual(result.identities, ())
        self.assertEqual(
            await self._async_countRows(),
            (0, 0, 0),
            "a rejected job must leave no identity, no reference, and no burnt jti",
        )

    async def test_aMalformedRequestedPrincipalIsRejected(self) -> None:
        granted = self._principal("payments")
        token = self._mintToken(service_principals=[granted])

        result = await self._admitter.async_admit(
            requested_principals=[granted, "payments@example.com"],
            capability_token=token,
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aReplayedTokenIsRejectedAndChangesNothing(self) -> None:
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self._mintToken(service_principals=[principal], token_id=tokenId
        )

        first = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED)
        before = await self._async_countRows()

        replay = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(replay.outcome, AdmissionOutcome.ALREADY_ADMITTED)
        self.assertIn(str(tokenId), replay.reason)
        self.assertEqual(replay.identities, ())
        self.assertEqual(await self._async_countRows(), before)

    async def test_anExpiredTokenWhoseJtiIsBurntIsAlreadyAdmittedNotRejected(
        self,
    ) -> None:
        """The retry a submitter has no other way to make.

        Flow Server answers a retried SubmitJob with the job the token already
        produced, and it finds that job by the token id this service returns.
        If an expired token came back `REJECTED_TOKEN`, the id would become
        unreachable the moment the token aged out -- fifteen minutes after
        minting -- even though the job exists and is running. So the burnt
        `jti` is consulted before the lifetime check, and the answer is
        `ALREADY_ADMITTED` with the token id set.

        The window this holds for is the store's retention of the burnt `jti`,
        which `async_purgeExpiredAdmittedTokens` bounds.
        """
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self._mintToken(
            service_principals=[principal], token_id=tokenId
        )
        first = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED)
        before = await self._async_countRows()

        # Well past `exp` and past the verifier's skew: this token no longer
        # verifies, which the assertion below on a *different* token proves.
        later = lambda: _NOW + datetime.timedelta(hours=2)  # noqa: E731
        expired = JobAdmitter(
            config=self._config,
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=later,
            verifier=CachedCapabilityTokenVerifier(
                cache=self._capabilityKeys.cache,
                clock=lambda: int(later().timestamp()),
            ),
        )

        retry = await expired.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(retry.outcome, AdmissionOutcome.ALREADY_ADMITTED)
        self.assertEqual(retry.capability_token_id, tokenId)
        self.assertEqual(retry.identities, ())
        self.assertEqual(await self._async_countRows(), before)

        # And an expired token that never admitted anything is still refused,
        # so the branch above is about the burnt `jti` and not about expiry
        # having stopped mattering.
        never = await expired.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal], token_id=uuid.uuid4()
            ),
        )
        self.assertEqual(never.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn("INVALID_TIME", never.reason)
        self.assertEqual(await self._async_countRows(), before)

    async def test_aReplayNamingANewIdentityCreatesNoIdentityRow(self) -> None:
        """The finding: identity rows used to be written before the `jti` was burnt.

        The token grants two identities. The first admission uses one of them
        and burns the `jti`. The replay names the other -- a principal the
        cluster has never seen -- and must be rejected on the burnt `jti`
        without leaving that principal's identity row behind: an identity row
        with a key and no reference is exactly what the issuance loop picks up
        and certifies, so it would have certified an identity for a job that
        was never admitted.
        """
        used = self._principal("payments")
        unseen = self._principal("ledger")
        tokenId = uuid.uuid4()
        token = self._mintToken(service_principals=[used, unseen], token_id=tokenId
        )

        first = await self._admitter.async_admit(
            requested_principals=[used], capability_token=token
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED)

        replay = await self._admitter.async_admit(
            requested_principals=[unseen], capability_token=token
        )

        self.assertEqual(replay.outcome, AdmissionOutcome.ALREADY_ADMITTED)
        self.assertIsNone(
            await self._store.async_loadIdentity(principal=unseen),
            f"the replay must not leave an identity row for {unseen}",
        )
        self.assertEqual(await self._async_principalRowCount(unseen), 0)
        # Only the identity the admitted job actually uses exists.
        self.assertEqual(await self._async_countRows(), (1, 1, 1))

    async def test_twoConcurrentAdmissionsOfOneTokenLeaveExactlyOneAdmission(
        self,
    ) -> None:
        """One winner, one row per identity, and nothing extra from the loser.

        Both attempts read "no identity row" before either writes, so both
        prepare a fresh key. Only the winner's may be persisted; the loser's
        transaction rolls back the identity rows it inserted along with the
        `jti` row it could not reserve.
        """
        principals = [self._principal("payments"), self._principal("ledger")]
        token = self._mintToken(service_principals=principals, token_id=uuid.uuid4()
        )

        outcomes = await asyncio.gather(
            self._admitter.async_admit(
                requested_principals=principals,
                capability_token=token,
            ),
            self._admitter.async_admit(
                requested_principals=principals,
                capability_token=token,
            ),
        )

        admitted = [
            result
            for result in outcomes
            if result.outcome == AdmissionOutcome.ADMITTED
        ]
        replayed = [
            result
            for result in outcomes
            if result.outcome == AdmissionOutcome.ALREADY_ADMITTED
        ]
        self.assertEqual(len(admitted), 1, [result.outcome for result in outcomes])
        self.assertEqual(len(replayed), 1, [result.outcome for result in outcomes])
        for principal in principals:
            self.assertEqual(await self._async_principalRowCount(principal), 1)
        self.assertEqual(await self._async_countRows(), (2, 2, 1))
        # The winner's key is the one that survived, and it unwraps.
        for identity in admitted[0].identities:
            record = await self._store.async_loadIdentity(
                principal=identity.principal
            )
            self.assertIsNotNone(record)
            unwrapped = self._wrapper.unwrap(record.wrapped_private_key)
            self.assertIsInstance(unwrapped, ed25519.Ed25519PrivateKey)

    async def test_aFailureAfterTheIdentityInsertPersistsNothing(self) -> None:
        """The transaction is the unit, not the individual insert.

        A store whose reference insert fails after the identity rows are in the
        same transaction must leave no token row, no identity row and no
        reference. This is the crash case the pre-transaction ordering could
        not survive: there, the identity rows were already committed.
        """

        class _FailingReferenceStore(WorkloadStore):
            async def _async_insertReferences(self, **kwargs) -> None:
                raise RuntimeError("reference insert failed")

        store = _FailingReferenceStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )
        admitter = JobAdmitter(
            config=self._config,
            store=store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=lambda: _NOW,
            verifier=self._capabilityKeys.verifier,
        )
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal])

        with self.assertRaises(RuntimeError):
            await admitter.async_admit(
                requested_principals=[principal],
                capability_token=token,
            )

        self.assertEqual(
            await self._async_countRows(),
            (0, 0, 0),
            "a failed admission transaction must leave nothing behind",
        )

    async def test_theStoreCanStillAdmitAJobWhoseIdentitiesAlreadyExist(self) -> None:
        """`new_identities` is empty when nothing new is needed, and that is fine."""
        principal = self._principal("payments")
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=self._newNamespaceName(),
            service_account_name="operator",
            wrapped_private_key=b"wrapped",
            wrap_scheme=self._wrapper.scheme,
        )

        records = await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_NOW + datetime.timedelta(minutes=15),
            principals=[principal],
            pins={principal: uuid.uuid4()},
            new_identities=(),
        )

        self.assertEqual([record.principal for record in records], [principal])
        # The pre-existing row was kept: its key was not replaced.
        self.assertEqual(records[0].wrapped_private_key, b"wrapped")
        self.assertEqual(await self._async_countRows(), (1, 1, 1))

    async def test_aConcurrentlyCreatedIdentityRowIsKeptAndTheNewKeyDiscarded(
        self,
    ) -> None:
        """`ON CONFLICT DO NOTHING`: the row that got there first wins.

        A principal's key is committed the first time the cluster sees it, so
        an admission that prepared a key for a principal another admission has
        since created must adopt the existing row rather than replace its key.
        """
        principal = self._principal("payments")
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=self._newNamespaceName(),
            service_account_name="operator",
            wrapped_private_key=b"the-row-that-won",
            wrap_scheme=self._wrapper.scheme,
        )

        records = await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_NOW + datetime.timedelta(minutes=15),
            principals=[principal],
            pins={principal: uuid.uuid4()},
            new_identities=[
                NewIdentity(
                    principal=principal,
                    service_account_name="operator",
                    wrapped_private_key=b"the-key-that-lost",
                    wrap_scheme=self._wrapper.scheme,
                )
            ],
        )

        self.assertEqual(records[0].wrapped_private_key, b"the-row-that-won")
        self.assertEqual(await self._async_principalRowCount(principal), 1)

    # ---------------------------------------------------------- naming rule

    def test_everyDrawnNamespaceNameIsFreshAndInsideTheLabelLimit(self) -> None:
        """The shape, the spread, and the bound, over a hundred real draws.

        A hundred rather than two: the property that matters is that names do
        not repeat, and one comparison could not tell a random draw from a
        constant. All hundred distinct is what a 100-bit draw looks like; two
        equal ones would mean the entropy is not there.
        """
        names = [newIdentityNamespaceName(_CONTROL_NAMESPACE) for _ in range(100)]

        self.assertEqual(len(set(names)), len(names))
        for name in names:
            self.assertRegex(name, rf"^{_CONTROL_NAMESPACE}-id-[a-z2-7]{{20}}$")
            self.assertLessEqual(len(name), MAX_NAMESPACE_NAME_LENGTH)

    def test_aNameIsNeverDerivedFromThePrincipal(self) -> None:
        """Two draws for the same identity differ, which is the whole change.

        The rule this replaced was `sha256(principal)[:16]`, so anyone holding
        a principal could compute the namespace it would land in. Nothing may
        be able to now: the mapping is the row.
        """
        self.assertNotEqual(
            newIdentityNamespaceName(_CONTROL_NAMESPACE),
            newIdentityNamespaceName(_CONTROL_NAMESPACE),
        )

    def test_aControlNamespaceOneCharacterTooLongIsRejected(self) -> None:
        """39 fits, 40 does not, and the boundary is where it is claimed to be."""
        longestAllowed = "c" * MAX_CONTROL_NAMESPACE_LENGTH
        name = newIdentityNamespaceName(longestAllowed)
        self.assertEqual(len(name), MAX_NAMESPACE_NAME_LENGTH)

        with self.assertRaises(ValueError):
            newIdentityNamespaceName("c" * (MAX_CONTROL_NAMESPACE_LENGTH + 1))

    def test_aControlNamespaceThatIsNotALabelIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            newIdentityNamespaceName("Lumeflow_Control")

    # --------------------------------------------- namespace name collisions

    async def test_aCollidingNamespaceNameIsRedrawnUntilTheInsertLands(self) -> None:
        """The unique index is the collision check, and a collision is redrawn.

        Two different principals are admitted; the first two draws of the second
        admission return the name the first identity already holds, which the
        `namespace_name` unique index rejects. The third draw lands. Both
        identities end up with distinct namespaces and their own keys, and the
        second job is admitted normally.

        Real from end to end: a real capability token, the real admitter, the
        real transaction, and PostgreSQL's own index doing the rejecting.
        """
        first = self._principal("payments")
        second = self._principal("ledger")

        await self._admitter.async_admit(
            requested_principals=[first],
            capability_token=self._mintToken(service_principals=[first]),
        )
        taken = self._drawnNamespaceNames[-1]

        # The next two draws hand back a name that is already committed.
        self._forcedNamespaceNames = [taken, taken]
        result = await self._admitter.async_admit(
            requested_principals=[second],
            capability_token=self._mintToken(service_principals=[second]),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(self._forcedNamespaceNames, [])
        firstRecord = await self._store.async_loadIdentity(principal=first)
        secondRecord = await self._store.async_loadIdentity(principal=second)
        assert firstRecord is not None and secondRecord is not None
        self.assertEqual(firstRecord.namespace_name, taken)
        self.assertNotEqual(secondRecord.namespace_name, taken)
        self.assertEqual(
            secondRecord.namespace_name, result.identities[0].namespace_name
        )

    async def test_aNameGeneratorThatAlwaysCollidesGivesUpAndWritesNothing(
        self,
    ) -> None:
        """Bounded, not infinite: five attempts and then the admission fails.

        And it fails having written nothing -- the `jti` is not burned, so the
        capability token can still be presented once the cause is fixed.
        """
        first = self._principal("payments")
        second = self._principal("ledger")
        await self._admitter.async_admit(
            requested_principals=[first],
            capability_token=self._mintToken(service_principals=[first]),
        )
        taken = self._drawnNamespaceNames[-1]

        self._forcedNamespaceNames = [taken] * (MAX_NAMESPACE_NAME_ATTEMPTS + 5)
        tokenId = uuid.uuid4()
        with self.assertRaises(NamespaceNameUnavailable):
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_NOW + datetime.timedelta(minutes=15),
                principals=[second],
                pins={second: uuid.uuid4()},
                new_identities=[
                    NewIdentity(
                        principal=second,
                        service_account_name="operator",
                        wrapped_private_key=b"wrapped",
                        wrap_scheme=self._wrapper.scheme,
                    )
                ],
            )

        # Exactly the bound, and no more.
        self.assertEqual(
            len(self._forcedNamespaceNames),
            5,
            "the store must stop drawing after MAX_NAMESPACE_NAME_ATTEMPTS",
        )
        self.assertIsNone(await self._store.async_loadIdentity(principal=second))
        self.assertFalse(
            await self._store.async_hasReference(token_id=tokenId, principal=second)
        )

    # ------------------------------------------------------------ log secrecy

    async def test_admissionLogsNoTokenOrKeyMaterial(self) -> None:
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self._mintToken(
            service_principals=[principal], token_id=tokenId
        )
        rejectedToken = self._mintToken(service_principals=[principal])

        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
        rootLogger = logging.getLogger()
        rootLogger.addHandler(handler)
        try:
            await self._admitter.async_admit(
                requested_principals=[principal], capability_token=token
            )
            await self._admitter.async_admit(
                requested_principals=[principal],
                capability_token=rejectedToken,
            )
        finally:
            rootLogger.removeHandler(handler)

        self.assertTrue(handler.lines, "expected admission to log at INFO")
        self.assertTrue(
            any(str(tokenId) in line for line in handler.lines),
            "expected the capability token id in the admission logs",
        )

        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        privateKey = self._wrapper.unwrap(record.wrapped_private_key)
        secrets: list[bytes] = [
            privateKey.private_bytes_raw(),
            record.wrapped_private_key,
        ]
        for line in handler.lines:
            lineBytes = line.encode("utf-8", "replace")
            self.assertNotIn(token, line)
            self.assertNotIn(rejectedToken, line)
            for segment in token.split("."):
                self.assertNotIn(segment, line)
            for secret in secrets:
                self.assertNotIn(secret, lineBytes)
                self.assertNotIn(secret.hex(), line)
                self.assertNotIn(base64.b64encode(secret).decode(), line)

    # ------------------------------------ the fixed cluster token of design 8.7

    def _fixedTokenAdmitter(self) -> JobAdmitter:
        """An admitter holding the fixed token beside the real verifier.

        The same `WorkloadStore` on the same in-memory PostgreSQL, the same
        real `ClusterSecretKeyWrapper`, the same clock as `self._admitter`. The
        verifier is kept so the fall-through to it stays observable: a bearer
        that is not the fixed token is verified, not special-cased. A deployed
        `fake`-mode Security Controller runs with no verifier at all (design
        §8.6); `CapabilityKeyDiscoveryTest` covers exactly that admitter.
        """
        return JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                fixed_capability_token=_FIXED_TOKEN,
            ),
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=lambda: _NOW,
            verifier=self._capabilityKeys.verifier,
        )

    def test_neitherAVerifierNorAFixedTokenIsRefusedAtConstruction(self) -> None:
        """The one admitter that could only refuse every submission on a cluster."""
        with self.assertRaises(ValueError) as raised:
            JobAdmitter(
                config=self._config,
                store=self._store,
                wrapper=self._wrapper,
                incarnation_resolver=self._resolver,
                clock=lambda: _NOW,
                verifier=None,
            )
        self.assertEqual(
            str(raised.exception),
            "a capability token verifier or a fixed capability token is required",
        )
        # And a fixed token alone is a complete configuration: `fake` mode
        # discovers no keys.
        JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                fixed_capability_token=_FIXED_TOKEN,
            ),
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=lambda: _NOW,
            verifier=None,
        )

    def test_anEmptyFixedTokenIsRefusedAtConstruction(self) -> None:
        """`b""` would make the empty bearer admit; `None` is how you say "none".

        The compare in `async_admit` is over exactly these octets, so an empty
        fixed token would admit an empty capability token from any caller. The
        distinction between "no fixed token" and "the empty one" therefore has
        to be refused where the config is built, not where it is read.
        """
        with self.assertRaises(ValueError):
            AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                fixed_capability_token=b"",
            )

    async def test_theFixedTokenAdmitsTheRequestedPrincipalsUnderAFreshId(
        self,
    ) -> None:
        """Every requested principal is admitted, and the references are written.

        No subset check: the fixed token grants nothing in particular, so what
        is asserted is that both principals -- neither of which any token names
        -- came back with a namespace off the row the admission wrote.
        """
        admitter = self._fixedTokenAdmitter()
        payments = self._principal("payments")
        ledger = self._principal("ledger")

        result = await admitter.async_admit(
            requested_principals=[payments, ledger],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(
            [identity.principal for identity in result.identities],
            [payments, ledger],
        )
        tokenId = result.capability_token_id
        self.assertIsNotNone(tokenId)
        for identity in result.identities:
            record = await self._store.async_loadIdentity(
                principal=identity.principal
            )
            assert record is not None
            self.assertEqual(identity.namespace_name, record.namespace_name)
            self.assertTrue(
                await self._store.async_hasReference(
                    token_id=tokenId, principal=identity.principal
                )
            )
        identities, references, tokens = await self._async_countRows()
        self.assertEqual((identities, references, tokens), (2, 2, 1))
        # The admitted-token row is written already expired: nothing replays a
        # fixed token, so the row exists only to satisfy the foreign key the
        # references hang off, and the purge is what removes it.
        async with self._sessionMaker() as session:
            row = (
                await session.execute(select(TabAdmittedCapabilityTokens))
            ).scalar_one()
        self.assertEqual(row.token_id, tokenId)
        self.assertEqual(row.expires_at, _NOW)

    async def test_aBearerThatIsNotTheFixedTokenFallsThroughToVerification(
        self,
    ) -> None:
        """The compare admits that token and no other.

        A near miss -- one byte longer -- must not be accepted, and it must be
        refused by the *verifier*, which is what makes this a fall-through
        rather than a special case: the outcome is `REJECTED_TOKEN`, the shape
        an unverifiable JWT gets, and nothing is written.
        """
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")

        result = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=f"{_FIXED_TOKEN.decode('ascii')}x",
        )

        self.assertEqual(result.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIsNone(result.capability_token_id)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aRealCapabilityTokenStillWorksBesideTheFixedOne(self) -> None:
        """With a verifier wired, a JWT takes the ordinary path beside the fixed one."""
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")
        tokenId = uuid.uuid4()

        result = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(result.capability_token_id, tokenId)

    async def test_twoAdmissionsOfTheFixedTokenAreTwoIndependentJobs(self) -> None:
        """No replay protection, stated as a test.

        The second admission is not `ALREADY_ADMITTED`: the fixed token is
        never burnt, so it draws a second id with references of its own. That
        is what makes every resubmission under it a new job, and it is the
        property design 8.7 gives up deliberately.
        """
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")
        bearer = _FIXED_TOKEN.decode("ascii")

        first = await admitter.async_admit(
            requested_principals=[principal], capability_token=bearer
        )
        second = await admitter.async_admit(
            requested_principals=[principal], capability_token=bearer
        )

        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED)
        self.assertNotEqual(first.capability_token_id, second.capability_token_id)
        # One identity row -- the principal is the same -- and a reference per
        # admission.
        identities, references, tokens = await self._async_countRows()
        self.assertEqual((identities, references, tokens), (1, 2, 2))

        # Releasing one leaves the other's reference alone: the two admissions
        # are independent everywhere the rest of the system looks.
        await self._store.async_releaseJob(token_id=first.capability_token_id)
        self.assertFalse(
            await self._store.async_hasReference(
                token_id=first.capability_token_id, principal=principal
            )
        )
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=second.capability_token_id, principal=principal
            )
        )
        await self._store.async_releaseJob(token_id=second.capability_token_id)
        self.assertFalse(
            await self._store.async_hasReference(
                token_id=second.capability_token_id, principal=principal
            )
        )

    async def test_aMalformedPrincipalIsRejectedOnTheFixedPathToo(self) -> None:
        """Admitting everything is not admitting anything.

        The principal string is what every later row is keyed by, so a
        non-canonical one is refused here on the fixed path exactly as it is on
        the verified one, and writes nothing.
        """
        admitter = self._fixedTokenAdmitter()

        result = await admitter.async_admit(
            requested_principals=["payments"],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertIsNone(result.capability_token_id)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_theFixedTokenNeverReachesALogRecord(self) -> None:
        """The bearer is the whole authorization in `fake` mode; it stays out."""
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")
        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
        rootLogger = logging.getLogger()
        rootLogger.addHandler(handler)
        try:
            await admitter.async_admit(
                requested_principals=[principal],
                capability_token=_FIXED_TOKEN.decode("ascii"),
            )
        finally:
            rootLogger.removeHandler(handler)

        self.assertTrue(handler.lines, "expected admission to log at INFO")
        for line in handler.lines:
            self.assertNotIn(_FIXED_TOKEN.decode("ascii"), line)


class IncarnationAdmissionTest(_AdmissionDatabaseCase):
    """Admission takes, authorizes and pins each identity's incarnation (§8.3).

    The admitter is the production one over the real verifier, the real store
    and the real `IncarnationResolver`; SIM is `FakeSimApi` unless a test swaps
    `self._recordingSim.delegate` to the real SIM client over a mock transport
    that answers what the test needs. Every refusal is checked for what it must
    not leave behind -- no identity row, no reference, no pin, and a `jti` that
    is not burnt -- and the refused token is then presented again, once SIM
    answers normally, to show it still admits.
    """

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._capabilityKeys = InProcessCapabilityKeys(
            clock=lambda: _NOW,
            published={
                self._keyIdOf(self._signingKey): self._signingKey.public_key()
            },
        )
        await self._capabilityKeys.async_start()
        self._admitter = self._admitterOver(self._store)

    def _admitterOver(self, store: WorkloadStore) -> JobAdmitter:
        return JobAdmitter(
            config=self._config,
            store=store,
            wrapper=self._wrapper,
            clock=lambda: _NOW,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=self._resolver,
        )

    def _simAnswering(self, handler) -> HttpxSimApiClient:
        """The real SIM client over a transport that answers with `handler`."""
        baseUrl = "http://sim.invalid"
        client = HttpxSimApiClient(
            base_url=baseUrl,
            client=httpx.AsyncClient(
                base_url=baseUrl, transport=httpx.MockTransport(handler)
            ),
        )
        self.addAsyncCleanup(client.async_close)
        return client

    def _simAnsweringStatus(self, status: int, body: dict) -> HttpxSimApiClient:
        def _handler(request: httpx.Request) -> httpx.Response:
            self.assertEqual(request.url.path, RESOLVE_WORKLOAD_INCARNATIONS_PATH)
            return httpx.Response(status, json=body)

        return self._simAnswering(_handler)

    def _simAnsweringStates(self, states: dict[str, dict]) -> HttpxSimApiClient:
        """A `200` naming, for each requested principal, the entry in `states`."""

        def _handler(request: httpx.Request) -> httpx.Response:
            self.assertEqual(request.url.path, RESOLVE_WORKLOAD_INCARNATIONS_PATH)
            requested = json.loads(request.content)["workload_principals"]
            return httpx.Response(
                200,
                json={
                    "incarnations": [
                        {"workload_principal": principal, **states[principal]}
                        for principal in requested
                    ]
                },
            )

        return self._simAnswering(_handler)

    async def _async_liveIncarnation(self, principal: str) -> uuid.UUID:
        """What `FakeSimApi` resolves `principal` to, asked the production way.

        Through the resolver itself, so the UUID is the one SIM would answer
        an admission with; the recorded request is then forgotten so a test's
        own assertions about SIM start from nothing.
        """
        resolved = await self._resolver.async_resolve([principal])
        self._recordingSim.resolveRequests.clear()
        self._recordingSim.resolveAnswers.clear()
        return resolved[principal]

    async def _async_pinOf(self, principal: str) -> uuid.UUID | None:
        record = await self._store.async_loadIdentity(principal=principal)
        return None if record is None else record.identity_uuid

    async def _async_assertNothingAdmitted(
        self, *, principal: str, token_id: uuid.UUID
    ) -> None:
        self.assertIsNone(await self._store.async_loadIdentity(principal=principal))
        self.assertFalse(
            await self._store.async_hasReference(token_id=token_id, principal=principal)
        )
        self.assertFalse(
            await self._store.async_isTokenAdmitted(token_id=token_id),
            "a refused admission must not burn the jti",
        )

    async def _async_assertStillAdmits(
        self, *, principal: str, token: str, token_id: uuid.UUID
    ) -> None:
        """The refused token, presented again once SIM answers `LIVE`, admits."""
        self._recordingSim.delegate = self._sim
        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(result.capability_token_id, token_id)

    async def _async_certifiedRowWithoutPin(self, principal: str) -> uuid.UUID:
        """A row as a Security Controller that predates pinning left it.

        Admitted and certified for real, then its pin cleared. Returns the
        identity UUID its certificate certifies; the recorded resolves are
        forgotten, so a test's assertions about SIM start from nothing.
        """
        first = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(service_principals=[principal]),
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        certifier = WorkloadCertifier(
            config=WorkloadCertifierConfig(),
            store=self._store,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            minter=self._minter,
            cluster_id=self._clusterId,
            clock=lambda: _NOW,
            sleep=asyncio.sleep,
            services_audience=FAKE_TOKEN_ENV.servicesAudience,
            incarnation_resolver=self._resolver,
        )
        self.assertEqual(
            await certifier.async_certifyOnce(principal), CertificationOutcome.CERTIFIED
        )
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None and record.certificate_der is not None
        certified = parseDelegationCertificate(
            record.certificate_der
        ).certifiedIdentity
        assert certified is not None
        async with self._sessionMaker() as session:
            async with session.begin():
                await session.execute(
                    update(TabWorkloadIdentities)
                    .where(TabWorkloadIdentities.principal == principal)
                    .values(identity_uuid=None)
                )
        self.assertIsNone(await self._async_pinOf(principal))
        self._recordingSim.resolveRequests.clear()
        self._recordingSim.resolveAnswers.clear()
        return certified.identityUuid

    def _fixedTokenAdmitter(self) -> JobAdmitter:
        """The `fake`-mode admitter of design §8.7: the fixed token, no verifier."""
        return JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                fixed_capability_token=_FIXED_TOKEN,
            ),
            store=self._store,
            wrapper=self._wrapper,
            clock=lambda: _NOW,
            verifier=None,
            incarnation_resolver=self._resolver,
        )

    # ------------------------------------------------- the identity-UUID form

    async def test_aTokenForIncarnationAIsRefusedForAPrincipalSimResolvesToB(
        self,
    ) -> None:
        """The regression of #8880's review: a recreated name is a new identity.

        The token was minted for incarnation A of the name -- the identity a
        user was authorized for, since deleted -- and SIM now resolves the name
        to B. Admitting it would run the job as an identity the token never
        granted; it is refused, and nothing is admitted, pinned or burnt.
        """
        principal = self._principal("payments")
        incarnationA = uuid.uuid4()
        incarnationB = await self._async_liveIncarnation(principal)
        self.assertNotEqual(incarnationA, incarnationB)
        tokenId = uuid.uuid4()
        token = self._mintToken(
            service_principals=[f"service:{incarnationA}"], token_id=tokenId
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertIn(principal, result.reason)
        self.assertIn(str(incarnationB), result.reason)
        self.assertEqual(result.capability_token_id, tokenId)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        await self._async_assertNothingAdmitted(principal=principal, token_id=tokenId)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_aTokenNamingTheResolvedIncarnationAdmitsAndPinsTheNewRow(
        self,
    ) -> None:
        principal = self._principal("payments")
        incarnation = await self._async_liveIncarnation(principal)
        tokenId = uuid.uuid4()

        result = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[f"service:{incarnation}"], token_id=tokenId
            ),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(await self._async_pinOf(principal), incarnation)
        self.assertTrue(
            await self._store.async_hasReference(token_id=tokenId, principal=principal)
        )
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])

    async def test_aReadableTokenIsAdmittedAsBeforeAndItsNewRowsArePinned(
        self,
    ) -> None:
        """The rollout acceptance (unified §15.8): compared by name, still pinned.

        Two principals resolved in one SIM call; each new row carries the
        identity UUID SIM answered for it.
        """
        payments = self._principal("payments")
        ledger = self._principal("ledger")

        result = await self._admitter.async_admit(
            requested_principals=[payments, ledger],
            capability_token=self._mintToken(service_principals=[payments, ledger]),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(payments, ledger)])
        answered = {
            answer.workload_principal: answer.identity_uuid
            for answer in self._recordingSim.resolveAnswers[0]
        }
        self.assertEqual(await self._async_pinOf(payments), answered[payments])
        self.assertEqual(await self._async_pinOf(ledger), answered[ledger])
        self.assertNotEqual(answered[payments], answered[ledger])

    async def test_aReadableTokenStillRefusesAPrincipalItDoesNotNameBeforeAskingSim(
        self,
    ) -> None:
        granted = self._principal("payments")
        ungranted = self._principal("ledger")
        tokenId = uuid.uuid4()

        result = await self._admitter.async_admit(
            requested_principals=[ungranted],
            capability_token=self._mintToken(
                service_principals=[granted], token_id=tokenId
            ),
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertEqual(self._recordingSim.resolveRequests, [])
        await self._async_assertNothingAdmitted(principal=ungranted, token_id=tokenId)

    # ------------------------------------------------- which incarnation

    async def test_aPinnedRowTakesItsPinAndSimIsNotAsked(self) -> None:
        """A pin outranks what SIM would answer now.

        After the row is pinned, SIM is switched to answer a different live
        incarnation. A token for the pin admits without SIM being asked; a
        token for SIM's new answer is refused, because the row serves the
        pinned incarnation.
        """
        principal = self._principal("payments")
        first = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(service_principals=[principal]),
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        pinned = await self._async_pinOf(principal)
        self.assertIsNotNone(pinned)
        successor = uuid.uuid4()
        self._recordingSim.delegate = self._simAnsweringStates(
            {principal: {"state": "LIVE", "identity_uuid": str(successor)}}
        )
        self._recordingSim.resolveRequests.clear()

        again = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[f"service:{pinned}"]
            ),
        )
        forSuccessor = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[f"service:{successor}"]
            ),
        )

        self.assertEqual(again.outcome, AdmissionOutcome.ADMITTED, again.reason)
        self.assertEqual(
            forSuccessor.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertEqual(self._recordingSim.resolveRequests, [])
        self.assertEqual(await self._async_pinOf(principal), pinned)

    async def test_aRowThatPredatesPinningIsPinnedFromItsCertificate(self) -> None:
        """*Rows that predate pinning*: the certificate's SAN, never SIM.

        The row is admitted and certified for real, then its pin is cleared --
        the state a row certified by an older Security Controller is in. SIM
        is switched to answer a successor incarnation. The next admission pins
        the identity UUID the row's certificate certifies, asks SIM nothing,
        and a token for that UUID admits.
        """
        principal = self._principal("payments")
        certified = await self._async_certifiedRowWithoutPin(principal)
        successor = uuid.uuid4()
        self._recordingSim.delegate = self._simAnsweringStates(
            {principal: {"state": "LIVE", "identity_uuid": str(successor)}}
        )

        result = await self._admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[f"service:{certified}"]
            ),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [])
        self.assertEqual(await self._async_pinOf(principal), certified)

    async def test_aPrePinningRowWhoseCertificateNamesNoIncarnationIsRefused(
        self,
    ) -> None:
        """*Rows that predate pinning*, when the certificate cannot say which.

        An unpinned row holding a certificate the legacy profile issued -- a
        single-URI SAN, no identity UUID -- or one certifying another
        principal. Which incarnation the row served is unknown, and resolving
        the live one instead could hand a predecessor's row to a successor, so
        admission refuses with `IncarnationResolutionFailed` before asking SIM
        anything. SIM would answer a successor, and the token names exactly
        that successor: a fallback to resolving would admit it.
        """
        caKey = ed25519.Ed25519PrivateKey.generate()
        cases = {
            "single-uri-san": lambda principal, csr: issueDelegationCertificate(
                csr_der=csr(principal),
                principal=principal,
                issuer_private_key=caKey,
                issuer_common_name="test-service-identity-manager",
                not_before=_NOW,
                lifetime=datetime.timedelta(hours=6),
                serial_number=1,
            ),
            "another-principal": lambda principal, csr: issueDelegationCertificate(
                csr_der=csr(self._principal("ledger")),
                principal=self._principal("ledger"),
                issuer_private_key=caKey,
                issuer_common_name="test-service-identity-manager",
                not_before=_NOW,
                lifetime=datetime.timedelta(hours=6),
                serial_number=2,
                certified_identity=CertifiedIdentity(
                    identityUuid=uuid.uuid4(), organizationId=self._organizationId
                ),
            ),
        }
        for label, issue in cases.items():
            with self.subTest(case=label):
                principal = self._principal(label)
                key = ed25519.Ed25519PrivateKey.generate()
                await self._store.async_createIdentity(
                    principal=principal,
                    namespace_name=self._newNamespaceName(),
                    service_account_name="operator",
                    wrapped_private_key=self._wrapper.wrap(key),
                    wrap_scheme=self._wrapper.scheme,
                )
                certificateDer = issue(
                    principal,
                    lambda subject: buildCsr(private_key=key, subject_principal=subject),
                )
                await self._store.async_storeCertificate(
                    principal=principal,
                    certificate_der=certificateDer,
                    issued_at=_NOW,
                    expires_at=_NOW + datetime.timedelta(hours=6),
                )
                self.assertIsNone(await self._async_pinOf(principal))
                successor = uuid.uuid4()
                self._recordingSim.delegate = self._simAnsweringStates(
                    {principal: {"state": "LIVE", "identity_uuid": str(successor)}}
                )
                self._recordingSim.resolveRequests.clear()
                tokenId = uuid.uuid4()

                with self.assertRaises(IncarnationResolutionFailed):
                    await self._admitter.async_admit(
                        requested_principals=[principal],
                        capability_token=self._mintToken(
                            service_principals=[f"service:{successor}"],
                            token_id=tokenId,
                        ),
                    )

                self.assertEqual(self._recordingSim.resolveRequests, [])
                self.assertIsNone(await self._async_pinOf(principal))
                self.assertFalse(
                    await self._store.async_isTokenAdmitted(token_id=tokenId)
                )
                self.assertFalse(
                    await self._store.async_hasReference(
                        token_id=tokenId, principal=principal
                    )
                )

    # ------------------------------------------------- what SIM can answer

    async def test_simRefusingTheNameIsNotGrantedAndLeavesNothing(self) -> None:
        """`NOT_FOUND`, `NOT_ACTIVE` and `403`: `REJECTED_IDENTITY_NOT_GRANTED`.

        A `401` is not among them: `test_aSim401IsRetryableAndLeavesNothing`.
        """
        cases = {
            "not_found": lambda principal: self._simAnsweringStates(
                {principal: {"state": "NOT_FOUND"}}
            ),
            "not_active": lambda principal: self._simAnsweringStates(
                {principal: {"state": "NOT_ACTIVE"}}
            ),
            "forbidden": lambda principal: self._simAnsweringStatus(
                403, {"code": "FORBIDDEN", "message": "no"}
            ),
        }
        for label, sim in cases.items():
            with self.subTest(case=label):
                principal = self._principal(label.replace("_", "-"))
                self._recordingSim.delegate = sim(principal)
                tokenId = uuid.uuid4()
                token = self._mintToken(
                    service_principals=[principal], token_id=tokenId
                )

                result = await self._admitter.async_admit(
                    requested_principals=[principal], capability_token=token
                )

                self.assertEqual(
                    result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
                )
                self.assertIn(principal, result.reason)
                await self._async_assertNothingAdmitted(
                    principal=principal, token_id=tokenId
                )
                await self._async_assertStillAdmits(
                    principal=principal, token=token, token_id=tokenId
                )

    async def test_simUnreachableIsRetryableAndLeavesNothing(self) -> None:
        """A `5xx`, a `429` or a connection failure: `IncarnationResolutionUnavailable`."""

        def _refuseConnection(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        cases = {
            "unavailable": lambda: self._simAnsweringStatus(503, {}),
            "throttled": lambda: self._simAnsweringStatus(429, {}),
            "refused": lambda: self._simAnswering(_refuseConnection),
        }
        for label, sim in cases.items():
            with self.subTest(case=label):
                principal = self._principal(label)
                self._recordingSim.delegate = sim()
                tokenId = uuid.uuid4()
                token = self._mintToken(
                    service_principals=[principal], token_id=tokenId
                )

                with self.assertRaises(IncarnationResolutionUnavailable):
                    await self._admitter.async_admit(
                        requested_principals=[principal], capability_token=token
                    )

                await self._async_assertNothingAdmitted(
                    principal=principal, token_id=tokenId
                )
                await self._async_assertStillAdmits(
                    principal=principal, token=token, token_id=tokenId
                )

    async def test_aSim401IsRetryableAndLeavesNothing(self) -> None:
        """A `401` refuses this Security Controller's own token, not the job.

        SIM design §12: a `401` on a cluster route is a bearer that did not
        verify, and the bearer here is the operational token the resolver
        minted. It says nothing about the principals, so admission must not
        answer `REJECTED_IDENTITY_NOT_GRANTED`: it is
        `IncarnationResolutionUnavailable`, logged at WARNING with the status,
        and the token admits once SIM accepts the bearer again.
        """
        principal = self._principal("payments")
        self._recordingSim.delegate = self._simAnsweringStatus(
            401, {"code": "UNAUTHENTICATED", "message": "no"}
        )
        tokenId = uuid.uuid4()
        token = self._mintToken(service_principals=[principal], token_id=tokenId)

        with self.assertLogs(
            "lumecode.actgraph.security_controller.workload.incarnations",
            level=logging.WARNING,
        ) as logs:
            with self.assertRaises(IncarnationResolutionUnavailable):
                await self._admitter.async_admit(
                    requested_principals=[principal], capability_token=token
                )

        self.assertTrue(
            any(
                record.levelno == logging.WARNING and "401" in record.getMessage()
                for record in logs.records
            ),
            logs.output,
        )
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        await self._async_assertNothingAdmitted(principal=principal, token_id=tokenId)
        await self._async_assertStillAdmits(
            principal=principal, token=token, token_id=tokenId
        )

    async def test_simRefusingTheRequestIsNotRetryableAndLeavesNothing(self) -> None:
        """A `400`, a `409` or an unparseable answer: `IncarnationResolutionFailed`."""
        cases = {
            "bad-request": lambda principal: self._simAnsweringStatus(
                400, {"code": "BAD_REQUEST", "message": "no"}
            ),
            "conflict": lambda principal: self._simAnsweringStatus(
                409, {"code": "NOT_ENROLLED", "message": "no"}
            ),
            "malformed": lambda principal: self._simAnsweringStates(
                {principal: {"state": "LIVE", "identity_uuid": "not-a-uuid"}}
            ),
        }
        for label, sim in cases.items():
            with self.subTest(case=label):
                principal = self._principal(label)
                self._recordingSim.delegate = sim(principal)
                tokenId = uuid.uuid4()
                token = self._mintToken(
                    service_principals=[principal], token_id=tokenId
                )

                with self.assertRaises(IncarnationResolutionFailed):
                    await self._admitter.async_admit(
                        requested_principals=[principal], capability_token=token
                    )

                await self._async_assertNothingAdmitted(
                    principal=principal, token_id=tokenId
                )
                await self._async_assertStillAdmits(
                    principal=principal, token=token, token_id=tokenId
                )

    # ------------------------------------- nothing to authenticate to SIM with

    async def test_beforeEnrollmentAdmissionIsRetryableUntilEnrolled(self) -> None:
        """No Security Controller identity row: `IncarnationResolutionUnavailable`.

        A second cluster the fake SIM has registered and this database holds
        no identity for -- the state of a Security Controller that has not
        enrolled yet. SIM is not asked, nothing is admitted or burnt, and once
        the real `Enroller` has run the same token admits.
        """
        clusterId = uuid.uuid4()
        self._sim.registerCluster(clusterId, self._organizationId)
        admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            clock=lambda: _NOW,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=IncarnationResolver(
                sim_api=self._recordingSim,
                security_store=self._securityStore,
                wrapper=self._wrapper,
                minter=self._minter,
                cluster_id=clusterId,
                clock=lambda: _NOW,
                services_audience=FAKE_TOKEN_ENV.servicesAudience,
            ),
        )
        self.assertIsNone(await self._securityStore.async_loadIdentity(cluster_id=clusterId))
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self._mintToken(
            service_principals=[principal], cluster_id=clusterId, token_id=tokenId
        )

        with self.assertRaises(IncarnationResolutionUnavailable):
            await admitter.async_admit(
                requested_principals=[principal], capability_token=token
            )

        self.assertEqual(self._recordingSim.resolveRequests, [])
        await self._async_assertNothingAdmitted(principal=principal, token_id=tokenId)

        await self._async_enrollForReal(clusterId)
        result = await admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(result.capability_token_id, tokenId)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])

    async def test_anExpiredOperationalCertificateIsRetryableUntilTheClockAllows(
        self,
    ) -> None:
        """The certificate's expiry at the admitter's clock: unavailable.

        The clock the admitter and its resolver share is moved to the instant
        the Security Controller's operational certificate expires. SIM is not
        asked with an expired credential, nothing is admitted or burnt, and
        with the clock back inside the certificate's life the same token
        admits.
        """
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        assert identity is not None and identity.certificate_expires_at is not None
        now = [identity.certificate_expires_at]
        admitter = JobAdmitter(
            config=self._config,
            store=self._store,
            wrapper=self._wrapper,
            clock=lambda: now[0],
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=IncarnationResolver(
                sim_api=self._recordingSim,
                security_store=self._securityStore,
                wrapper=self._wrapper,
                minter=self._minter,
                cluster_id=self._clusterId,
                clock=lambda: now[0],
                services_audience=FAKE_TOKEN_ENV.servicesAudience,
            ),
        )
        principal = self._principal("payments")
        tokenId = uuid.uuid4()
        token = self._mintToken(service_principals=[principal], token_id=tokenId)

        with self.assertRaises(IncarnationResolutionUnavailable):
            await admitter.async_admit(
                requested_principals=[principal], capability_token=token
            )

        self.assertEqual(self._recordingSim.resolveRequests, [])
        await self._async_assertNothingAdmitted(principal=principal, token_id=tokenId)

        now[0] = _NOW
        result = await admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(result.capability_token_id, tokenId)

    async def test_anOperationalKeyUnderAnUnknownWrapSchemeIsNotRetryable(
        self,
    ) -> None:
        """A key this binary cannot unwrap: `IncarnationResolutionFailed`.

        No retry re-derives it, so admission is not told to try again; SIM is
        not asked, and nothing is admitted or burnt.
        """
        admitter = JobAdmitter(
            config=self._config,
            store=self._store,
            wrapper=self._wrapper,
            clock=lambda: _NOW,
            verifier=self._capabilityKeys.verifier,
            incarnation_resolver=IncarnationResolver(
                sim_api=self._recordingSim,
                security_store=self._securityStore,
                wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
                minter=self._minter,
                cluster_id=self._clusterId,
                clock=lambda: _NOW,
                services_audience=FAKE_TOKEN_ENV.servicesAudience,
            ),
        )
        principal = self._principal("payments")
        tokenId = uuid.uuid4()

        with self.assertRaises(IncarnationResolutionFailed):
            await admitter.async_admit(
                requested_principals=[principal],
                capability_token=self._mintToken(
                    service_principals=[principal], token_id=tokenId
                ),
            )

        self.assertEqual(self._recordingSim.resolveRequests, [])
        await self._async_assertNothingAdmitted(principal=principal, token_id=tokenId)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    # ------------------------------------------------- the admission write

    async def test_aRowPinnedConcurrentlyRollsTheAdmissionBack(self) -> None:
        """A pin is never overwritten; the admission that lost is refused whole.

        The row predates pinning and holds no certificate, so admission
        resolves it through SIM. Between admission's read and its transaction
        a concurrent admission pins the row to another incarnation -- done
        here by the real store, inside `async_admitJob`, just before the
        transaction opens. The admission is rolled back: no `jti` burnt, no
        reference, and the concurrent pin stands.
        """
        principal = self._principal("payments")
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=self._newNamespaceName(),
            service_account_name="operator",
            wrapped_private_key=self._wrapper.wrap(ed25519.Ed25519PrivateKey.generate()),
            wrap_scheme=self._wrapper.scheme,
        )
        concurrentPin = uuid.uuid4()
        sessionMaker = self._sessionMaker

        class _PinnedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                async with sessionMaker() as session:
                    async with session.begin():
                        await session.execute(
                            update(TabWorkloadIdentities)
                            .where(TabWorkloadIdentities.principal == principal)
                            .values(identity_uuid=concurrentPin)
                        )
                return await super().async_admitJob(**kwargs)

        admitter = self._admitterOver(
            _PinnedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )
        tokenId = uuid.uuid4()

        result = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal], token_id=tokenId
            ),
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertIn(str(concurrentPin), result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        self.assertEqual(await self._async_pinOf(principal), concurrentPin)
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))
        self.assertFalse(
            await self._store.async_hasReference(token_id=tokenId, principal=principal)
        )
        self.assertEqual(await self._async_countRows(), (1, 0, 0))

    async def test_aRowRemovedBeforeTheTransactionIsRetryableAndBurnsNothing(
        self,
    ) -> None:
        """An idle row removed between admission's read and its transaction.

        The job names an existing, unreferenced, pinned principal and a new
        one, so admission reads the first row, resolves the second through
        SIM, and prepares a key only for the second. The idle-removal pass
        deletes the first row before the transaction opens -- done here by the
        real store, inside `async_admitJob`, once. Its reference then fails
        its foreign key inside the transaction: `IdentityMissing`, which the
        gRPC adapter answers `UNAVAILABLE`, and the transaction rolls back
        whole, so the same token admits on the next attempt.
        """
        existing = self._principal("payments")
        new = self._principal("ledger")
        await self._store.async_createIdentity(
            principal=existing,
            namespace_name=self._newNamespaceName(),
            service_account_name="operator",
            wrapped_private_key=self._wrapper.wrap(ed25519.Ed25519PrivateKey.generate()),
            wrap_scheme=self._wrapper.scheme,
        )
        incarnation = await self._async_liveIncarnation(existing)
        async with self._sessionMaker() as session:
            async with session.begin():
                await session.execute(
                    update(TabWorkloadIdentities)
                    .where(TabWorkloadIdentities.principal == existing)
                    .values(identity_uuid=incarnation)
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

        admitter = self._admitterOver(
            _RemovedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )
        tokenId = uuid.uuid4()
        token = self._mintToken(service_principals=[existing, new], token_id=tokenId)

        with self.assertRaises(IdentityMissing):
            await admitter.async_admit(
                requested_principals=[existing, new], capability_token=token
            )

        self.assertEqual(removals, [existing])
        self.assertEqual(self._recordingSim.resolveRequests, [(new,)])
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

        again = await admitter.async_admit(
            requested_principals=[existing, new], capability_token=token
        )

        self.assertEqual(again.outcome, AdmissionOutcome.ADMITTED, again.reason)
        self.assertEqual(again.capability_token_id, tokenId)
        self.assertEqual(await self._async_pinOf(existing), incarnation)
        self.assertEqual(await self._async_countRows(), (2, 2, 1))

    async def test_twoInterleavedAdmissionsOfOneIdentityBothAdmit(self) -> None:
        """Two jobs on one live identity, their transactions interleaved.

        Both admissions insert their reference -- each foreign key check
        share-locks the identity row -- before either goes on to the row's
        `unreferenced_since` update and the final re-read. Neither may wait
        on the other's reference: both are admitted, onto the one row.
        """
        principal = self._principal("payments")
        incarnation = await self._async_liveIncarnation(principal)
        _, first = await self._async_admitAs(principal, incarnation)
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        firstReferenced = asyncio.Event()
        secondReferenced = asyncio.Event()

        class _FirstStore(WorkloadStore):
            async def _async_insertReferences(self, **kwargs) -> None:
                await super()._async_insertReferences(**kwargs)
                firstReferenced.set()
                await secondReferenced.wait()

        class _SecondStore(WorkloadStore):
            async def _async_insertReferences(self, **kwargs) -> None:
                await firstReferenced.wait()
                await super()._async_insertReferences(**kwargs)
                secondReferenced.set()

        def _over(storeClass) -> JobAdmitter:
            return self._admitterOver(
                storeClass(
                    session_maker=self._sessionMaker,
                    namespace_name_factory=self._newNamespaceName,
                )
            )

        (job2, second), (job3, third) = await asyncio.wait_for(
            asyncio.gather(
                self._async_admitAs(principal, incarnation, admitter=_over(_FirstStore)),
                self._async_admitAs(
                    principal, incarnation, admitter=_over(_SecondStore)
                ),
            ),
            timeout=60.0,
        )

        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED, second.reason)
        self.assertEqual(third.outcome, AdmissionOutcome.ADMITTED, third.reason)
        self.assertEqual(await self._async_countRows(), (1, 3, 3))

    # ------------------------------------------------- the fixed token (§8.7)

    async def test_theFixedTokenPinsThroughTheFakeIdentityAuthority(self) -> None:
        """`fake` mode admits without a token check, and still pins (§8.7)."""
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")

        result = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        answer = self._recordingSim.resolveAnswers[0][0]
        self.assertEqual(await self._async_pinOf(principal), answer.identity_uuid)
        self.assertIsNotNone(answer.identity_uuid)

    async def test_theFixedTokenPinsAPrePinningRowFromItsCertificate(self) -> None:
        """`fake` mode follows *Rows that predate pinning* too: the SAN, not SIM.

        A `fake`-mode cluster upgraded with certified, unpinned rows: the fake
        identity authority would answer a successor, and is not asked.
        """
        principal = self._principal("payments")
        certified = await self._async_certifiedRowWithoutPin(principal)
        self._recordingSim.delegate = self._simAnsweringStates(
            {principal: {"state": "LIVE", "identity_uuid": str(uuid.uuid4())}}
        )

        result = await self._fixedTokenAdmitter().async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED, result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [])
        self.assertEqual(await self._async_pinOf(principal), certified)

    async def test_theFixedTokenIsRefusedWholeOnAConcurrentPin(self) -> None:
        """The fixed-token path's `IncarnationPinConflict` handler.

        As `test_aRowPinnedConcurrentlyRollsTheAdmissionBack`, on the `fake`
        path: the concurrent pin stands exactly as written, and the admission
        leaves nothing -- no reference, and no admitted-token row for the
        `jti` it drew, which a refusal does not report.
        """
        principal = self._principal("payments")
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=self._newNamespaceName(),
            service_account_name="operator",
            wrapped_private_key=self._wrapper.wrap(ed25519.Ed25519PrivateKey.generate()),
            wrap_scheme=self._wrapper.scheme,
        )
        concurrentPin = uuid.uuid4()
        sessionMaker = self._sessionMaker
        rowsAfterThePin: list = []

        class _PinnedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                async with sessionMaker() as session:
                    async with session.begin():
                        await session.execute(
                            update(TabWorkloadIdentities)
                            .where(TabWorkloadIdentities.principal == principal)
                            .values(identity_uuid=concurrentPin)
                        )
                rowsAfterThePin.append(await self.async_loadIdentity(principal=principal))
                return await super().async_admitJob(**kwargs)

        admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                fixed_capability_token=_FIXED_TOKEN,
            ),
            store=_PinnedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            ),
            wrapper=self._wrapper,
            clock=lambda: _NOW,
            verifier=None,
            incarnation_resolver=self._resolver,
        )

        result = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertIn(str(concurrentPin), result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        self.assertEqual(len(rowsAfterThePin), 1)
        self.assertEqual(
            await self._store.async_loadIdentity(principal=principal),
            rowsAfterThePin[0],
        )
        self.assertEqual(await self._async_countRows(), (1, 0, 0))

    async def test_theFixedTokenIsRefusedWhenTheAuthorityAnswersNotFound(
        self,
    ) -> None:
        """The fixed-token path's `IncarnationNotGranted` handler: nothing written."""
        principal = self._principal("payments")
        self._recordingSim.delegate = self._simAnsweringStates(
            {principal: {"state": "NOT_FOUND"}}
        )

        result = await self._fixedTokenAdmitter().async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(
            result.outcome, AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED
        )
        self.assertIn(principal, result.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        self.assertEqual(await self._async_countRows(), (0, 0, 0))


    # ------------------------------------- ended incarnations (block, release)
    #
    # Design §8.3, *Incarnation pinning*: Block, *Ended, unreferenced, not yet
    # released*, and Release. Where SIM must answer a name as recreated,
    # `_RecreatedSimApi` wraps the same real `FakeSimApi`.

    def _recreate(self, principal: str) -> uuid.UUID:
        """From now on SIM answers `principal` as recreated; returns B."""
        successor = uuid.uuid4()
        self._recordingSim.delegate = _RecreatedSimApi(
            delegate=self._sim, principal=principal, successor=successor
        )
        return successor

    def _certifier(self, *, clock) -> WorkloadCertifier:
        """The production certifier, through the same recording SIM."""
        return WorkloadCertifier(
            config=WorkloadCertifierConfig(),
            store=self._store,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._recordingSim,
            minter=self._minter,
            cluster_id=self._clusterId,
            clock=clock,
            sleep=asyncio.sleep,
            services_audience=FAKE_TOKEN_ENV.servicesAudience,
            incarnation_resolver=self._resolver,
        )

    async def _async_admitAs(
        self, principal: str, incarnation: uuid.UUID, *, admitter=None
    ) -> tuple[uuid.UUID, object]:
        tokenId = uuid.uuid4()
        result = await (admitter or self._admitter).async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[f"service:{incarnation}"], token_id=tokenId
            ),
        )
        return tokenId, result

    async def _async_releasedRecords(self) -> dict[str, tuple[str, uuid.UUID]]:
        async with self._sessionMaker() as session:
            rows = (
                (await session.execute(select(TabReleasedIdentityNamespaces)))
                .scalars()
                .all()
            )
        return {
            row.namespace_name: (row.principal, row.identity_uuid) for row in rows
        }

    async def _async_insertReference(
        self, *, token_id: uuid.UUID, principal: str, session: AsyncSession | None = None
    ) -> None:
        """An admitted-token row and its reference to `principal`, by hand.

        Committed in a transaction of its own unless `session` is given, in
        which case they are flushed into that session's open transaction and
        left for the caller to commit.
        """

        async def _async_write(target: AsyncSession) -> None:
            target.add(
                TabAdmittedCapabilityTokens(
                    token_id=token_id,
                    expires_at=_NOW + datetime.timedelta(hours=1),
                )
            )
            await target.flush()
            target.add(
                TabTokenIdentityReferences(token_id=token_id, principal=principal)
            )
            await target.flush()

        if session is not None:
            await _async_write(session)
            return
        async with self._sessionMaker() as own:
            async with own.begin():
                await _async_write(own)

    async def _async_waitForABlockedBackend(self, *, timeout_s: float = 30.0) -> None:
        """Return once some backend of this database waits on a lock.

        Polls `pg_stat_activity` with a bounded deadline rather than sleeping
        for a guessed interval, so the test proceeds as soon as the admission
        under test is parked on the row lock and fails loudly if it never is.
        """
        deadline = time.monotonic() + timeout_s
        while True:
            async with self._sessionMaker() as session:
                waiting = (
                    await session.execute(
                        text(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE datname = current_database() "
                            "AND wait_event_type = 'Lock'"
                        )
                    )
                ).scalar_one()
            if waiting:
                return
            if time.monotonic() > deadline:
                self.fail(f"no backend waited on a lock within {timeout_s}s")
            await asyncio.sleep(0.05)

    async def _async_endedUnreferencedRow(
        self, principal: str
    ) -> tuple[uuid.UUID, object]:
        """Admit `principal` as A, end the row, release the job: (A, the row)."""
        incarnationA = await self._async_liveIncarnation(principal)
        job1, first = await self._async_admitAs(principal, incarnationA)
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=incarnationA
            )
        )
        await self._store.async_releaseJob(token_id=job1)
        row = await self._store.async_loadIdentity(principal=principal)
        assert row is not None and row.incarnation_ended_at is not None
        return incarnationA, row

    async def test_aRecreatedNameIsBlockedWhileTheOldJobRunsThenAdmittedAfresh(
        self,
    ) -> None:
        """The plan's integration scenario, through the real certifier.

        Job 1 runs on X, pinned to A. SIM then answers X as recreated (B):
        the certifier's renewal is refused with the mismatch and ends the row.
        Job 2, with a token for B, is `REJECTED_IDENTITY_ENDED` while job 1 is
        still admitted -- nothing written, nothing burnt, SIM not asked. Once
        job 1 is released, job 3 with a token for B is admitted onto a fresh
        row in a new namespace, pinned to B, and the old namespace is recorded
        as released under A.
        """
        principal = self._principal("payments")
        incarnationA = await self._async_liveIncarnation(principal)
        job1, first = await self._async_admitAs(principal, incarnationA)
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        self.assertEqual(await self._async_pinOf(principal), incarnationA)
        certifierNow = _NOW
        certifier = self._certifier(clock=lambda: certifierNow)
        self.assertEqual(
            await certifier.async_certifyOnce(principal),
            CertificationOutcome.CERTIFIED,
        )
        oldRow = await self._store.async_loadIdentity(principal=principal)
        assert oldRow is not None and oldRow.certificate_expires_at is not None

        incarnationB = self._recreate(principal)
        certifierNow = oldRow.certificate_expires_at - datetime.timedelta(minutes=1)
        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.INCARNATION_ENDED)],
        )
        endedRow = await self._store.async_loadIdentity(principal=principal)
        assert endedRow is not None
        self.assertIsNotNone(endedRow.incarnation_ended_at)
        self._recordingSim.resolveRequests.clear()
        countsBefore = await self._async_countRows()

        job2, second = await self._async_admitAs(principal, incarnationB)

        self.assertEqual(second.outcome, AdmissionOutcome.REJECTED_IDENTITY_ENDED)
        self.assertEqual(second.capability_token_id, job2)
        self.assertIn(principal, second.reason)
        self.assertIn("still running on this cluster", second.reason)
        self.assertEqual(second.identities, ())
        self.assertEqual(self._recordingSim.resolveRequests, [])
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=job2))
        self.assertEqual(await self._async_countRows(), countsBefore)
        self.assertEqual(
            await self._store.async_loadIdentity(principal=principal), endedRow
        )
        self.assertTrue(
            await self._store.async_hasReference(token_id=job1, principal=principal)
        )
        self.assertEqual(await self._async_releasedRecords(), {})

        await self._store.async_releaseJob(token_id=job1)
        job3, third = await self._async_admitAs(principal, incarnationB)

        self.assertEqual(third.outcome, AdmissionOutcome.ADMITTED, third.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        newRow = await self._store.async_loadIdentity(principal=principal)
        assert newRow is not None
        self.assertEqual(newRow.identity_uuid, incarnationB)
        self.assertIsNone(newRow.incarnation_ended_at)
        self.assertIsNone(newRow.certificate_der)
        self.assertNotEqual(newRow.namespace_name, oldRow.namespace_name)
        self.assertNotEqual(newRow.wrapped_private_key, oldRow.wrapped_private_key)
        self.assertEqual(third.identities[0].namespace_name, newRow.namespace_name)
        self.assertTrue(
            await self._store.async_hasReference(token_id=job3, principal=principal)
        )
        self.assertEqual(
            await self._async_releasedRecords(),
            {oldRow.namespace_name: (principal, incarnationA)},
        )

    async def test_anEndedUnreferencedRowIsReleasedInTheAdmissionTransaction(
        self,
    ) -> None:
        """*Ended, unreferenced, not yet released*: no background pass needed.

        The row ended and its job was released, and no release pass has run.
        The admission naming it releases it in its own transaction -- the old
        row and key are gone and the record is written -- and the principal
        is resolved through SIM and pinned afresh, like one never seen.
        """
        principal = self._principal("payments")
        incarnationA = await self._async_liveIncarnation(principal)
        job1, first = await self._async_admitAs(principal, incarnationA)
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        oldRow = await self._store.async_loadIdentity(principal=principal)
        assert oldRow is not None
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=incarnationA
            )
        )
        await self._store.async_releaseJob(token_id=job1)
        incarnationB = self._recreate(principal)
        self._recordingSim.resolveRequests.clear()

        job2, second = await self._async_admitAs(principal, incarnationB)

        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED, second.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        self.assertEqual(
            await self._async_releasedRecords(),
            {oldRow.namespace_name: (principal, incarnationA)},
        )
        newRow = await self._store.async_loadIdentity(principal=principal)
        assert newRow is not None
        self.assertEqual(newRow.identity_uuid, incarnationB)
        self.assertNotEqual(newRow.namespace_name, oldRow.namespace_name)
        self.assertNotEqual(newRow.wrapped_private_key, oldRow.wrapped_private_key)
        self.assertTrue(await self._store.async_isTokenAdmitted(token_id=job2))
        # One row, one reference (job 2's), two burnt tokens.
        self.assertEqual(await self._async_countRows(), (1, 1, 2))
        # Nothing was left for the background pass.
        self.assertEqual(await self._store.async_releaseEndedIdentities(), [])

    async def test_aReferenceAddedDuringTheInlineReleaseRollsTheAdmissionBack(
        self,
    ) -> None:
        """The release re-checks under its row lock and refuses the whole admission.

        Admission reads the row as ended and unreferenced, and then -- before
        its transaction -- a reference to it is committed. The store itself
        no longer admits onto an ended row, so the reference and its token
        row are written directly, inside `async_admitJob`; the release's own
        re-check is what is under test. It finds the reference: the admission
        is `REJECTED_IDENTITY_ENDED` and rolled back whole -- the ended row is
        still there, the `jti` is not burnt, and nothing is recorded.
        """
        principal = self._principal("payments")
        incarnationA = await self._async_liveIncarnation(principal)
        job1, first = await self._async_admitAs(principal, incarnationA)
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=incarnationA
            )
        )
        await self._store.async_releaseJob(token_id=job1)
        endedRow = await self._store.async_loadIdentity(principal=principal)
        concurrentToken = uuid.uuid4()
        insertReference = self._async_insertReference

        class _ReferencedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                await insertReference(token_id=concurrentToken, principal=principal)
                return await super().async_admitJob(**kwargs)

        admitter = self._admitterOver(
            _ReferencedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )
        incarnationB = self._recreate(principal)

        job2, second = await self._async_admitAs(
            principal, incarnationB, admitter=admitter
        )

        self.assertEqual(second.outcome, AdmissionOutcome.REJECTED_IDENTITY_ENDED)
        self.assertIn(principal, second.reason)
        self.assertIn(str(incarnationA), second.reason)
        self.assertIn("still running on this cluster", second.reason)
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=job2))
        self.assertFalse(
            await self._store.async_hasReference(token_id=job2, principal=principal)
        )
        stillThere = await self._store.async_loadIdentity(principal=principal)
        assert stillThere is not None and endedRow is not None
        self.assertEqual(stillThere.namespace_name, endedRow.namespace_name)
        self.assertEqual(stillThere.identity_uuid, incarnationA)
        self.assertIsNotNone(stillThere.incarnation_ended_at)
        self.assertEqual(
            stillThere.wrapped_private_key, endedRow.wrapped_private_key
        )
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=concurrentToken, principal=principal
            )
        )
        self.assertEqual(await self._async_releasedRecords(), {})

    async def test_theFixedTokenIsBlockedByAnEndedReferencedRow(self) -> None:
        """The fixed token grants every principal, but not an ended incarnation's."""
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")
        first = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        pinned = await self._async_pinOf(principal)
        assert pinned is not None
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=pinned
            )
        )
        self._recordingSim.resolveRequests.clear()
        countsBefore = await self._async_countRows()

        second = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(second.outcome, AdmissionOutcome.REJECTED_IDENTITY_ENDED)
        self.assertIn(principal, second.reason)
        self.assertIsNone(second.capability_token_id)
        self.assertEqual(self._recordingSim.resolveRequests, [])
        self.assertEqual(await self._async_countRows(), countsBefore)
        self.assertEqual(await self._async_releasedRecords(), {})


    async def test_aRowEndedAfterAdmissionsReadIsRefusedInTheTransaction(
        self,
    ) -> None:
        """The block is re-checked in the admission transaction itself.

        Job 1 ran on X, pinned to A, and was released, so the row is live,
        pinned and unreferenced. A second job with a token for A is admitted:
        admission reads the row live and prepares nothing new; then, before
        its transaction opens, the certifier ends the row -- through the real
        `async_endIncarnation`, inside `async_admitJob`. The transaction's
        re-read finds it ended: `REJECTED_IDENTITY_ENDED`, rolled back whole.
        No `jti` burnt, no reference, and `unreferenced_since` as it was, so
        the row is not pulled back out of the release state.
        """
        principal = self._principal("payments")
        incarnationA = await self._async_liveIncarnation(principal)
        job1, first = await self._async_admitAs(principal, incarnationA)
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        await self._store.async_releaseJob(token_id=job1)
        liveRow = await self._store.async_loadIdentity(principal=principal)
        assert liveRow is not None
        self.assertIsNotNone(liveRow.unreferenced_since)
        self.assertIsNone(liveRow.incarnation_ended_at)
        ends: list[bool] = []

        class _EndedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                ends.append(
                    await self.async_endIncarnation(
                        principal=principal, identity_uuid=incarnationA
                    )
                )
                return await super().async_admitJob(**kwargs)

        admitter = self._admitterOver(
            _EndedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )

        job2, second = await self._async_admitAs(
            principal, incarnationA, admitter=admitter
        )

        self.assertEqual(ends, [True])
        self.assertEqual(second.outcome, AdmissionOutcome.REJECTED_IDENTITY_ENDED)
        self.assertEqual(second.capability_token_id, job2)
        self.assertIn(principal, second.reason)
        self.assertIn(str(incarnationA), second.reason)
        # No job references the row, so the reason must not claim one runs.
        self.assertNotIn("still running", second.reason)
        self.assertIn("while this job was being admitted", second.reason)
        self.assertEqual(second.identities, ())
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=job2))
        self.assertFalse(
            await self._store.async_hasReference(token_id=job2, principal=principal)
        )
        endedRow = await self._store.async_loadIdentity(principal=principal)
        assert endedRow is not None
        self.assertIsNotNone(endedRow.incarnation_ended_at)
        self.assertEqual(endedRow.identity_uuid, incarnationA)
        self.assertEqual(endedRow.unreferenced_since, liveRow.unreferenced_since)
        self.assertEqual(endedRow.namespace_name, liveRow.namespace_name)
        # One row, no reference, job 1's token alone burnt.
        self.assertEqual(await self._async_countRows(), (1, 0, 1))
        self.assertEqual(await self._async_releasedRecords(), {})

    async def test_anUncommittedReferenceHoldsTheInlineReleaseUntilItCommits(
        self,
    ) -> None:
        """The release's row lock, against a reference still in flight.

        The row is ended and unreferenced. Another transaction inserts a
        reference to it -- its foreign key check share-locks the row -- and
        does not commit. The admission naming the row reads it unreferenced
        and goes to release it; its `FOR UPDATE` re-read waits on that lock,
        which the test observes in `pg_stat_activity` before committing the
        other transaction. The release then counts the reference: the
        admission is `REJECTED_IDENTITY_ENDED`, the row stands, and nothing
        the admission wrote survives.
        """
        principal = self._principal("payments")
        incarnationA, endedRow = await self._async_endedUnreferencedRow(principal)
        incarnationB = self._recreate(principal)
        concurrentToken = uuid.uuid4()

        async with self._sessionMaker() as held:
            await held.begin()
            await self._async_insertReference(
                token_id=concurrentToken, principal=principal, session=held
            )
            admission = asyncio.create_task(
                self._async_admitAs(principal, incarnationB)
            )
            try:
                await self._async_waitForABlockedBackend()
                self.assertFalse(admission.done())
            finally:
                await held.commit()
            job2, second = await asyncio.wait_for(admission, timeout=60.0)

        self.assertEqual(
            second.outcome, AdmissionOutcome.REJECTED_IDENTITY_ENDED, second.reason
        )
        self.assertIn(str(incarnationA), second.reason)
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=job2))
        self.assertFalse(
            await self._store.async_hasReference(token_id=job2, principal=principal)
        )
        stillThere = await self._store.async_loadIdentity(principal=principal)
        assert stillThere is not None
        self.assertEqual(stillThere.namespace_name, endedRow.namespace_name)
        self.assertEqual(stillThere.identity_uuid, incarnationA)
        self.assertIsNotNone(stillThere.incarnation_ended_at)
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=concurrentToken, principal=principal
            )
        )
        self.assertEqual(await self._async_releasedRecords(), {})

    async def test_twoAdmissionsReleasingOneRowAtOnceShareTheFreshRow(
        self,
    ) -> None:
        """Two admissions both read the same row ended and unreferenced.

        Both reach their transactions only once both have read, so both go
        to release the row. One releases it and inserts the fresh row; the
        other's release finds the row gone and its insert finds the fresh
        row, which it references. Both are admitted onto the one fresh row,
        pinned to B, with one released record and no exception.
        """
        principal = self._principal("payments")
        incarnationA, endedRow = await self._async_endedUnreferencedRow(principal)
        incarnationB = self._recreate(principal)
        arrived: list[str] = []
        bothArrived = asyncio.Event()

        class _RendezvousStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                arrived.append(str(kwargs["token_id"]))
                if len(arrived) == 2:
                    bothArrived.set()
                await bothArrived.wait()
                return await super().async_admitJob(**kwargs)

        def _admitter() -> JobAdmitter:
            return self._admitterOver(
                _RendezvousStore(
                    session_maker=self._sessionMaker,
                    namespace_name_factory=self._newNamespaceName,
                )
            )

        (job2, second), (job3, third) = await asyncio.wait_for(
            asyncio.gather(
                self._async_admitAs(principal, incarnationB, admitter=_admitter()),
                self._async_admitAs(principal, incarnationB, admitter=_admitter()),
            ),
            timeout=60.0,
        )

        self.assertEqual(len(arrived), 2)
        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED, second.reason)
        self.assertEqual(third.outcome, AdmissionOutcome.ADMITTED, third.reason)
        freshRow = await self._store.async_loadIdentity(principal=principal)
        assert freshRow is not None
        self.assertEqual(freshRow.identity_uuid, incarnationB)
        self.assertIsNone(freshRow.incarnation_ended_at)
        self.assertNotEqual(freshRow.namespace_name, endedRow.namespace_name)
        self.assertEqual(second.identities[0].namespace_name, freshRow.namespace_name)
        self.assertEqual(third.identities[0].namespace_name, freshRow.namespace_name)
        for token in (job2, job3):
            self.assertTrue(
                await self._store.async_hasReference(token_id=token, principal=principal)
            )
        self.assertEqual(
            await self._async_releasedRecords(),
            {endedRow.namespace_name: (principal, incarnationA)},
        )
        # One live row, two references, three burnt tokens (job 1's too).
        self.assertEqual(await self._async_countRows(), (1, 2, 3))

    async def test_theFixedTokenReleasesAnEndedUnreferencedRowInline(self) -> None:
        """The fixed-token path's inline release: replaced, and recorded."""
        admitter = self._fixedTokenAdmitter()
        principal = self._principal("payments")
        first = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )
        self.assertEqual(first.outcome, AdmissionOutcome.ADMITTED, first.reason)
        assert first.capability_token_id is not None
        oldRow = await self._store.async_loadIdentity(principal=principal)
        assert oldRow is not None and oldRow.identity_uuid is not None
        incarnationA = oldRow.identity_uuid
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=incarnationA
            )
        )
        await self._store.async_releaseJob(token_id=first.capability_token_id)
        incarnationB = self._recreate(principal)
        self._recordingSim.resolveRequests.clear()

        second = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )

        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED, second.reason)
        self.assertEqual(self._recordingSim.resolveRequests, [(principal,)])
        newRow = await self._store.async_loadIdentity(principal=principal)
        assert newRow is not None
        self.assertEqual(newRow.identity_uuid, incarnationB)
        self.assertIsNone(newRow.incarnation_ended_at)
        self.assertNotEqual(newRow.namespace_name, oldRow.namespace_name)
        self.assertNotEqual(newRow.wrapped_private_key, oldRow.wrapped_private_key)
        self.assertEqual(second.identities[0].namespace_name, newRow.namespace_name)
        self.assertEqual(
            await self._async_releasedRecords(),
            {oldRow.namespace_name: (principal, incarnationA)},
        )
        self.assertEqual(await self._async_countRows(), (1, 1, 2))

    async def test_aRowTheBackgroundPassReleasedFirstIsAdmittedAfresh(
        self,
    ) -> None:
        """The inline release's first `None` exit: the row is already gone.

        Admission reads the row ended and unreferenced; before its
        transaction the background pass -- the real
        `async_releaseEndedIdentities` -- releases it. The inline release
        finds no row and does nothing, and the fresh row is inserted and
        pinned to B as for a principal never seen. One released record, the
        background pass's.
        """
        principal = self._principal("payments")
        incarnationA, endedRow = await self._async_endedUnreferencedRow(principal)
        incarnationB = self._recreate(principal)
        backgroundReleases: list = []

        class _ReleasedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                backgroundReleases.extend(await self.async_releaseEndedIdentities())
                return await super().async_admitJob(**kwargs)

        admitter = self._admitterOver(
            _ReleasedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )

        job2, second = await self._async_admitAs(
            principal, incarnationB, admitter=admitter
        )

        self.assertEqual(
            [(r.namespace_name, r.identity_uuid) for r in backgroundReleases],
            [(endedRow.namespace_name, incarnationA)],
        )
        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED, second.reason)
        newRow = await self._store.async_loadIdentity(principal=principal)
        assert newRow is not None
        self.assertEqual(newRow.identity_uuid, incarnationB)
        self.assertNotEqual(newRow.namespace_name, endedRow.namespace_name)
        self.assertTrue(
            await self._store.async_hasReference(token_id=job2, principal=principal)
        )
        self.assertEqual(
            await self._async_releasedRecords(),
            {endedRow.namespace_name: (principal, incarnationA)},
        )
        self.assertEqual(await self._async_countRows(), (1, 1, 2))

    async def test_aRowAnotherAdmissionReplacedFirstIsReferencedNotReleased(
        self,
    ) -> None:
        """The inline release's second `None` exit: the row is no longer ended.

        Admission reads the row ended and unreferenced; before its
        transaction a concurrent admission -- the real admitter over the
        plain store, inside `async_admitJob` -- releases it and inserts the
        fresh row pinned to B. The inline release finds that row live and
        leaves it, the insert keeps it, and this admission references it:
        both jobs on the one fresh row, and one released record.
        """
        principal = self._principal("payments")
        incarnationA, endedRow = await self._async_endedUnreferencedRow(principal)
        incarnationB = self._recreate(principal)
        admitAs = self._async_admitAs
        concurrent: list = []

        class _ReplacedConcurrentlyStore(WorkloadStore):
            async def async_admitJob(self, **kwargs):
                concurrent.append(await admitAs(principal, incarnationB))
                return await super().async_admitJob(**kwargs)

        admitter = self._admitterOver(
            _ReplacedConcurrentlyStore(
                session_maker=self._sessionMaker,
                namespace_name_factory=self._newNamespaceName,
            )
        )

        job3, third = await self._async_admitAs(
            principal, incarnationB, admitter=admitter
        )

        self.assertEqual(len(concurrent), 1)
        job2, second = concurrent[0]
        self.assertEqual(second.outcome, AdmissionOutcome.ADMITTED, second.reason)
        self.assertEqual(third.outcome, AdmissionOutcome.ADMITTED, third.reason)
        freshRow = await self._store.async_loadIdentity(principal=principal)
        assert freshRow is not None
        self.assertEqual(freshRow.identity_uuid, incarnationB)
        self.assertIsNone(freshRow.incarnation_ended_at)
        self.assertEqual(second.identities[0].namespace_name, freshRow.namespace_name)
        self.assertEqual(third.identities[0].namespace_name, freshRow.namespace_name)
        for token in (job2, job3):
            self.assertTrue(
                await self._store.async_hasReference(token_id=token, principal=principal)
            )
        self.assertEqual(
            await self._async_releasedRecords(),
            {endedRow.namespace_name: (principal, incarnationA)},
        )
        self.assertEqual(await self._async_countRows(), (1, 2, 3))


class CapabilityKeyDiscoveryTest(_AdmissionDatabaseCase):
    """Capability keys discovered over the wire, end to end (design §8.6).

    `CapabilityJwksServer` answers `GET /v1/jwks` on a Unix socket; the real
    `HttpxCtsApiClient` fetches from it over `unix:///`, into the real
    `CapabilityKeyCache` and `CachedCapabilityTokenVerifier`, into a real
    `JobAdmitter` over the in-memory Security database. The server counts the
    fetches it answers, which is how a refresh that did or did not happen is
    observed. The cache's cooldown clock is injected so "within 60 s" is exact.
    """

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._monotonicNow = 1000.0
        self._jwksServer = CapabilityJwksServer(socket_dir=self._socketDir)
        await self._jwksServer.async_start()
        self.addAsyncCleanup(self._jwksServer.async_stop)

    async def _async_startAdmitter(self) -> tuple[CapabilityKeyCache, JobAdmitter]:
        """The process's startup, as `security_controller_main` performs it."""
        client = HttpxCtsApiClient(base_url=self._jwksServer.base_url)
        self.addAsyncCleanup(client.async_close)
        cache = CapabilityKeyCache(
            fetch_keys=client.async_getVerificationKeys,
            monotonic=lambda: self._monotonicNow,
        )
        self.addAsyncCleanup(cache.async_close)
        await cache.async_start()
        admitter = JobAdmitter(
            config=self._config,
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=lambda: _NOW,
            verifier=CachedCapabilityTokenVerifier(
                cache=cache, clock=lambda: int(_NOW.timestamp())
            ),
        )
        return cache, admitter

    async def test_aKeyPublishedAfterTheLastRefreshIsAdmittedAfterOneForcedRefresh(
        self,
    ) -> None:
        # A rotation: CTS publishes a new key after this process last fetched.
        # The first token under it names an unknown `kid`, which must force
        # exactly one refresh and then verify.
        self._jwksServer.setKeys([self._signingKey.public_key()])
        _cache, admitter = await self._async_startAdmitter()
        self.assertEqual(self._jwksServer.requestCount, 1)
        rotatedKey = ed25519.Ed25519PrivateKey.generate()
        self._jwksServer.setKeys(
            [self._signingKey.public_key(), rotatedKey.public_key()]
        )
        principal = self._principal("payments")
        tokenId = uuid.uuid4()

        result = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal],
                signing_key=rotatedKey,
                token_id=tokenId,
            ),
        )

        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(result.capability_token_id, tokenId)
        self.assertEqual(self._jwksServer.requestCount, 2)
        self.assertTrue(
            await self._store.async_hasReference(token_id=tokenId, principal=principal)
        )

    async def test_aKeyNeverPublishedIsRejectedAndASecondCostsNoRequest(
        self,
    ) -> None:
        self._jwksServer.setKeys([self._signingKey.public_key()])
        _cache, admitter = await self._async_startAdmitter()
        principal = self._principal("payments")

        first = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal], signing_key=self._foreignKey
            ),
        )

        self.assertEqual(first.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.UNKNOWN_KEY.name, first.reason)
        self.assertIsNone(first.capability_token_id)
        # The start, and the one forced refresh the unknown `kid` bought.
        self.assertEqual(self._jwksServer.requestCount, 2)

        # Inside the 60 s cooldown a second unknown `kid` costs CTS nothing.
        self._monotonicNow += 59.0
        second = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(
                service_principals=[principal],
                signing_key=ed25519.Ed25519PrivateKey.generate(),
            ),
        )

        self.assertEqual(second.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIn(VerificationFailureReason.UNKNOWN_KEY.name, second.reason)
        self.assertEqual(self._jwksServer.requestCount, 2)
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

    async def test_beforeTheFirstSuccessfulFetchAdmissionIsUnavailable(
        self,
    ) -> None:
        # CTS is down when the process starts. The start is not fatal, and a
        # good token is then neither admitted nor rejected: the retryable
        # error propagates (the gRPC adapter answers it as UNAVAILABLE, pinned
        # over the wire in `flow_server_api_test`).
        self._jwksServer.setKeys([self._signingKey.public_key()])
        self._jwksServer.unavailable = True
        cache, admitter = await self._async_startAdmitter()
        self.assertEqual(self._jwksServer.requestCount, 1)
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal])

        with self.assertRaises(CapabilityKeysUnavailableError):
            await admitter.async_admit(
                requested_principals=[principal], capability_token=token
            )
        self.assertEqual(await self._async_countRows(), (0, 0, 0))

        # Once CTS answers, the refresh loop's next fetch is all it takes.
        self._jwksServer.unavailable = False
        self.assertTrue(await cache.async_refresh())
        result = await admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)

    async def test_staleCapabilityKeysMakeAdmissionUnavailable(self) -> None:
        # The keys were fetched, then CTS went away for the client's whole
        # maximum age. The held set is no longer trusted: a good token is
        # neither admitted nor rejected, the same retryable error as before
        # the first fetch (the gRPC adapter answers it as UNAVAILABLE).
        self._jwksServer.setKeys([self._signingKey.public_key()])
        cache, admitter = await self._async_startAdmitter()
        self.assertEqual(self._jwksServer.requestCount, 1)
        principal = self._principal("payments")
        token = self._mintToken(service_principals=[principal])

        self._jwksServer.unavailable = True
        self.assertFalse(await cache.async_refresh())
        self._monotonicNow += CAPABILITY_KEYS_MAX_AGE_SECONDS
        with self.assertRaises(CapabilityKeysUnavailableError):
            await admitter.async_admit(
                requested_principals=[principal], capability_token=token
            )
        self.assertEqual(await self._async_countRows(), (0, 0, 0))
        # Staleness is not an unknown `kid`: no forced refresh ran for it.
        self.assertEqual(self._jwksServer.requestCount, 2)

        # Once CTS answers again, one successful refresh clears it.
        self._jwksServer.unavailable = False
        self.assertTrue(await cache.async_refresh())
        result = await admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)

    async def test_fakeModeAdmitsTheFixedBearerAndRejectsARealToken(self) -> None:
        # Design §8.6: in `fake` mode no `--cts-base-url` is set, so there is
        # no verifier, and the cluster's fixed bearer is the only admission.
        admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
                fixed_capability_token=_FIXED_TOKEN,
            ),
            store=self._store,
            wrapper=self._wrapper,
            incarnation_resolver=self._resolver,
            clock=lambda: _NOW,
            verifier=None,
        )
        principal = self._principal("payments")

        fixed = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=_FIXED_TOKEN.decode("ascii"),
        )
        real = await admitter.async_admit(
            requested_principals=[principal],
            capability_token=self._mintToken(service_principals=[principal]),
        )

        self.assertEqual(fixed.outcome, AdmissionOutcome.ADMITTED)
        self.assertEqual(real.outcome, AdmissionOutcome.REJECTED_TOKEN)
        self.assertIsNone(real.capability_token_id)
        self.assertEqual(self._jwksServer.requestCount, 0)
        # Only the fixed-token admission wrote anything.
        self.assertEqual(await self._async_countRows(), (1, 1, 1))


if __name__ == "__main__":
    unittest.main()
