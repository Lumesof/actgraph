"""Tests for `Enroller` against a real database and the real SIM API fake.

Everything on the enrollment path is real: the security schema's own in-memory
PostgreSQL started per test and reached over a UNIX domain socket, the
generated ORM, `SecurityStore`, real Ed25519 keys, real PKCS#10 CSRs, real
AES-GCM wrapping, and `FakeSimApi`, which parses those CSRs, verifies proof of
possession, issues real X.509 certificates and enforces the enrollment state
machine of identity design section 6.2.

Only three things are injected, and all three are genuinely external: the
Service Identity Manager (the fake, or a thin `SimApi` that delegates to it),
the clock, and `sleep`. There is no `unittest.mock` here.

Corruption is applied the way a damaged database presents it: a real byte in a
real column, flipped through the generated ORM, on a row the store wrote.
"""

from __future__ import annotations

import asyncio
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

import httpx
import uvicorn
from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from python.runfiles import Runfiles
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabSecurityControllerIdentity,
)
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    EnrollSecurityControllerRequest,
    IssuedCertificate,
    RotateSecurityControllerRequest,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_manager.api.client import HttpxSimApiClient
from lumecode.iam.service_identity_manager.api.tests.authority_scenarios import (
    mintAuthorityAccessToken,
    securityControllerIdentityUuid,
)
from lumecode.iam.service_identity_manager.fake_authority.server import (
    ANCHORS_PATH,
    FakeAuthorityConfig,
    createApp,
)
from lumecode.iam.service_identity_tokens.contract import BOOTSTRAP_SCOPE, CertifiedIdentity
from lumecode.iam.service_identity_tokens.bootstrap import (
    mintBootstrapSecurityControllerToken,
)
from lumecode.actgraph.cluster import fake_authority_bootstrap as fakeAuthorityBootstrap
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    certificateMatchesKey,
    generateOperationalKey,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.renewal import (
    RenewalConfig,
    RenewalOutcome,
    Renewer,
)
from lumecode.actgraph.security_controller.health_report import (
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentCertificateMismatch,
    EnrollmentConfig,
    EnrollmentDifferentCsrCommitted,
    EnrollmentIntegrityError,
    EnrollmentRegenerationExhausted,
    EnrollmentWrapSchemeMismatch,
    EnrollmentOutcome,
    Enroller,
)

logger = logging.getLogger(__name__)

_START = datetime.datetime(2026, 9, 6, 12, 0, 0, tzinfo=datetime.timezone.utc)
_TWO_HOURS = datetime.timedelta(hours=2)


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


class _ProcessKilled(Exception):
    """Stands in for the pod being killed at the point `sleep` is reached."""


class _RecordingSleep:
    """An injected `sleep` that records what it was asked to wait for."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


class _DifferentKeyCertificateSimApi:
    """A `SimApi` that certifies a key the caller never asked about.

    It holds a real `FakeSimApi` and swaps the CSR for one built over a fresh
    key before delegating, which is exactly what a compromised or buggy
    frontend would look like from the Security Controller's side.
    """

    def __init__(self, *, delegate: FakeSimApi, principal: str) -> None:
        self._delegate = delegate
        self._principal = principal
        self.substituted_key = generateOperationalKey()

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token,
            request=EnrollSecurityControllerRequest(
                cluster_id=request.cluster_id,
                csr_der=buildCsr(
                    private_key=self.substituted_key,
                    subject_principal=self._principal,
                ),
            ),
        )


class _RecordingSimApi:
    """A `SimApi` that records every call and can fail the first ones.

    Used to observe which bearer token each attempt presented, which is how the
    "the token file is re-read every attempt" requirement is checked from
    outside the `Enroller`.
    """

    def __init__(self, *, delegate: FakeSimApi, transient_failures: int = 0) -> None:
        self._delegate = delegate
        self._remainingFailures = transient_failures
        self.bearer_tokens: list[str] = []
        self.csrs: list[bytes] = []

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.bearer_tokens.append(bearer_token)
        self.csrs.append(request.csr_der)
        if self._remainingFailures > 0:
            self._remainingFailures -= 1
            raise TransientSimApiError("the frontend is briefly unreachable")
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )


class _RejectingSimApi:
    """A `SimApi` that answers every enrollment with a plain rejection.

    Models the Service Identity Manager returning a bare 400 for a CSR the
    Security Controller has already checked locally. That is a disagreement
    between the two about what a valid request looks like -- a contract bug --
    and it must surface, not be mistaken for local corruption.
    """

    def __init__(self) -> None:
        self.calls = 0

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.calls += 1
        raise SimApiError("the frontend rejected the enrollment request")


class _ExpiredBootstrapTokenSimApi:
    """A `SimApi` that records the CSR and then refuses the bootstrap token.

    The refusal is what leaves the identity row uncertified at the end of an
    attempt, which is the only state a second attempt can find unreadable
    again; and recording first is what makes "how many keys did this cluster
    offer the Service Identity Manager" answerable, since a request that was
    refused still spent a key.
    """

    def __init__(self) -> None:
        self.csrs: list[bytes] = []

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.csrs.append(request.csr_der)
        raise Unauthorized("the bootstrap token has expired")


class _NextSchemeKeyWrapper:
    """A real wrapper announcing a scheme the row on disk was not written under.

    Both methods delegate to the real `ClusterSecretKeyWrapper`, so the crypto
    is untouched and the only thing that differs is the name in `scheme`. That
    is what a Security Controller rolled forward onto a second wrap scheme is
    to a row an older one wrote, and it is the only honest way to produce the
    mismatch: the schema's CHECK constraint permits exactly one scheme name, so
    no row carrying another can be written.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate

    def wrap(self, private_key) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes):
        return self._delegate.unwrap(wrapped)


class _WriteLosingStore(SecurityStore):
    """A real `SecurityStore` whose replacement write never lands.

    Everything else -- every read, every other write -- is the real store
    against the real database. This is the persistently corrupting database of
    design §3: the row read back after a replacement is still the corrupt one.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self.replace_calls = 0

    async def async_replaceUnenrolledIdentity(
        self,
        *,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        enrollment_csr_der: bytes,
    ) -> None:
        self.replace_calls += 1


class _RaceLosingStore(SecurityStore):
    """The real store, with another process's insert landing after our read.

    Only the first `async_loadIdentity` is changed, and only to answer `None`:
    that is exactly what a process sees when it reads a moment before the other
    one commits. Every write, and every later read, is the real store against
    the real database -- so the insert that follows hits the real primary-key
    conflict rather than a simulated one.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self.loads = 0

    async def async_loadIdentity(self, *, cluster_id: uuid.UUID):
        self.loads += 1
        if self.loads == 1:
            return None
        return await super().async_loadIdentity(cluster_id=cluster_id)


def certificatePublicKeyRaw(certificate_der: bytes) -> bytes:
    """The raw Ed25519 public key a certificate certifies."""
    publicKey = x509.load_der_x509_certificate(certificate_der).public_key()
    assert isinstance(publicKey, ed25519.Ed25519PublicKey)
    return publicKey.public_bytes_raw()


class _PostgresBackedEnrollmentFixture(unittest.IsolatedAsyncioTestCase):
    """The database, the store, the wrapper, the clock and the credentials.

    Split out of `EnrollmentTest` so a second suite can reuse it without
    re-running its cases: `ServedFakeAuthorityEnrollmentTest` below swaps the
    in-process `FakeSimApi` for the same fake served over HTTP by the fake
    identity authority binary, and needs every other part of this fixture
    unchanged. It defines no tests of its own."""
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="enrollment_test_")
        self._socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self._socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverOutput: list[str] = []

        self._serverProcess = self._startDbServer()

        # PostgreSQL: the dialect is postgresql+asyncpg and initdb creates the
        # superuser as "postgres". The host is the public proxy socket
        # directory this test owns, not the server's internal one.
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
        self._store = SecurityStore(session_maker=self._sessionMaker)
        # A real 32-byte cluster secret, as Cluster Manager provisions.
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))

        self._clock = _MutableClock(_START)
        self._sim = FakeSimApi(
            clock=self._clock,
            token_env=fakeAuthorityBootstrap.FAKE_TOKEN_ENV,
        )
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._sim.registerCluster(self._clusterId, self._organizationId)
        self._principal = securityControllerPrincipal(self._clusterId)

        self._tokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        self._writeToken(self._sim.mintBootstrapToken(self._clusterId))

        await self.async_waitForDbReady()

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
                        select(TabSecurityControllerIdentity.cluster_id).limit(1)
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

    # ------------------------------------------------------ enrollment helpers

    def _writeToken(self, token: str) -> None:
        """Write the mounted Secret the way Kubernetes presents it: text."""
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{token}\n")

    def _config(self, **overrides) -> EnrollmentConfig:
        values = {
            "cluster_id": self._clusterId,
            "bootstrap_token_path": pathlib.Path(self._tokenPath),
            "initial_backoff_seconds": 1.0,
            "max_backoff_seconds": 60.0,
        }
        values.update(overrides)
        return EnrollmentConfig(**values)

    def _enroller(
        self, *, sim_api=None, sleep=None, config=None, store=None, wrapper=None
    ) -> Enroller:
        return Enroller(
            config=config or self._config(),
            store=store if store is not None else self._store,
            wrapper=wrapper if wrapper is not None else self._wrapper,
            sim_api=sim_api if sim_api is not None else self._sim,
            clock=self._clock,
            sleep=sleep if sleep is not None else _RecordingSleep(),
        )

    async def _async_identity(self):
        record = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert record is not None
        return record

    async def _async_replayEnrollment(self, csr_der: bytes) -> IssuedCertificate:
        """Ask the fake for the same CSR again, as a crashed retry would."""
        return await self._sim.async_enrollSecurityController(
            bearer_token=self._sim.issueOperationalToken(self._clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self._clusterId, csr_der=csr_der
            ),
        )

    async def _async_createUncertifiedIdentity(self) -> bytes:
        """Persist a real key and its real CSR, exactly as enrollment does.

        Returns the wrapped key bytes so a test can prove they were or were not
        replaced. Nothing is certified: this is the state a Security Controller
        is in between "persist before the network call" and its first response.
        """
        key = generateOperationalKey()
        wrapped = self._wrapper.wrap(key)
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=buildCsr(
                private_key=key, subject_principal=self._principal
            ),
        )
        return wrapped

    async def _async_flipAByte(self, column: str) -> None:
        """Corrupt one byte of a bytea column through the generated ORM."""
        record = await self._async_identity()
        original: bytes = getattr(record, column)
        self.assertTrue(original, f"{column} is empty; nothing to corrupt")
        mutated = bytearray(original)
        mutated[len(mutated) // 2] ^= 0xFF
        async with self._sessionMaker() as session:
            await session.execute(
                update(TabSecurityControllerIdentity)
                .where(TabSecurityControllerIdentity.cluster_id == self._clusterId)
                .values(**{column: bytes(mutated)})
            )
            await session.commit()

    async def _async_assertCertificateCertifiesTheStoredKey(self) -> None:
        record = await self._async_identity()
        assert record.certificate_der is not None
        storedKey = self._wrapper.unwrap(record.wrapped_private_key)
        self.assertEqual(
            certificatePublicKeyRaw(record.certificate_der),
            storedKey.public_key().public_bytes_raw(),
        )


class EnrollmentTest(_PostgresBackedEnrollmentFixture):
    """`Enroller` against the in-process fake."""

    # ------------------------------------------------------------ happy path

    async def test_freshClusterEnrollsAndTheCertificateCertifiesTheStoredKey(
        self,
    ) -> None:
        outcome = await self._enroller().async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        record = await self._async_identity()
        assert record.certificate_der is not None
        storedKey = self._wrapper.unwrap(record.wrapped_private_key)
        self.assertEqual(
            certificatePublicKeyRaw(record.certificate_der),
            storedKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertEqual(record.certificate_issued_at, _START)
        self.assertEqual(
            record.certificate_expires_at, _START + datetime.timedelta(hours=72)
        )
        # The CSR the fake certified is the one on the row, byte for byte.
        replayed = await self._async_replayEnrollment(record.enrollment_csr_der)
        self.assertEqual(replayed.certificate_der, record.certificate_der)

    async def test_freshClusterEnrollsWithTheProductionBootstrapTokenShape(
        self,
    ) -> None:
        """The whole enrollment path against the real §6.2 bootstrap credential.

        Every other test here presents `mintBootstrapToken`'s opaque string,
        which the fake resolves from a table. This one presents what Cluster
        Manager will really mount: a two-hour Ed25519-signed service access
        token carrying `BOOTSTRAP_SCOPE`, minted under an ephemeral
        delegation certificate and verified by the fake the way the API
        frontend verifies it. Nothing else about the run changes, so a failure
        here is the token shape and nothing else.
        """
        self._writeToken(self._sim.mintBootstrapAccessToken(self._clusterId))

        outcome = await self._enroller().async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        record = await self._async_identity()
        assert record.certificate_der is not None
        storedKey = self._wrapper.unwrap(record.wrapped_private_key)
        self.assertEqual(
            certificatePublicKeyRaw(record.certificate_der),
            storedKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(record.certificate_issued_at, _START)
        self.assertEqual(
            record.certificate_expires_at, _START + datetime.timedelta(hours=72)
        )

    async def test_aBootstrapTokenMintedForAnotherClusterCannotEnrollThisOne(
        self,
    ) -> None:
        """The token is bound to its cluster's principal, not just to a shape.

        A real bootstrap token for a different cluster verifies perfectly --
        good signature, good anchor, right scope, unexpired -- and is still
        refused, which is what stops one cluster's leaked mount from enrolling
        another. The `Enroller` surfaces that as `BOOTSTRAP_TOKEN_EXPIRED`,
        its terminal "this token will never work" outcome.
        """
        otherCluster = uuid.uuid4()
        self._sim.registerCluster(otherCluster, self._organizationId)
        self._writeToken(self._sim.mintBootstrapAccessToken(otherCluster))

        outcome = await self._enroller().async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.BOOTSTRAP_TOKEN_EXPIRED)
        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)

    async def test_secondRunIsAlreadyEnrolledAndTouchesNothing(self) -> None:
        self.assertEqual(
            await self._enroller().async_ensureEnrolled(), EnrollmentOutcome.ENROLLED
        )
        first = await self._async_identity()

        sleeper = _RecordingSleep()
        recording = _RecordingSimApi(delegate=self._sim)
        outcome = await self._enroller(
            sim_api=recording, sleep=sleeper
        ).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ALREADY_ENROLLED)
        self.assertEqual(recording.bearer_tokens, [])
        self.assertEqual(sleeper.calls, [])
        second = await self._async_identity()
        self.assertEqual(second.certificate_der, first.certificate_der)
        self.assertEqual(second.wrapped_private_key, first.wrapped_private_key)
        self.assertEqual(second.enrollment_csr_der, first.enrollment_csr_der)

    async def test_anIdentityCreatedByAnotherProcessIsAdoptedNotRejected(
        self,
    ) -> None:
        """A rolling update runs two Security Controllers at once.

        Both can reach "no identity row" for the same cluster and both will
        generate a key. The insert decides; the loser has to enroll with the
        winner's key, because the cluster UUID is committed to the winner's CSR
        the moment it reaches the Service Identity Manager. Raising here would
        restart the pod into the same race.
        """
        winnerWrapped = await self._async_createUncertifiedIdentity()
        winner = await self._async_identity()
        recording = _RecordingSimApi(delegate=self._sim)
        # This process read before the winner committed, so it will try to
        # insert a key of its own and lose on the primary key.
        racing = _RaceLosingStore(session_maker=self._sessionMaker)

        outcome = await self._enroller(
            sim_api=recording, store=racing
        ).async_ensureEnrolled()

        self.assertGreaterEqual(racing.loads, 2, "the losing insert was not reached")

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        self.assertEqual(len(recording.csrs), 1, "expected exactly one enroll call")
        record = await self._async_identity()
        # The loser's generated key was discarded, not written.
        self.assertEqual(record.wrapped_private_key, winnerWrapped)
        self.assertEqual(record.enrollment_csr_der, winner.enrollment_csr_der)
        self.assertEqual(recording.csrs, [winner.enrollment_csr_der])
        await self._async_assertCertificateCertifiesTheStoredKey()

    # ------------------------------------ committed but never returned (crash)

    async def test_crashAfterPersistIsRetriedInTheSameProcess(self) -> None:
        self._sim.crashAfterPersist = True
        sleeper = _RecordingSleep()

        async def _recoverThenSleep(seconds: float) -> None:
            await sleeper(seconds)
            # The frontend committed and is now reachable again.
            self._sim.crashAfterPersist = False

        outcome = await self._enroller(sleep=_recoverThenSleep).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        self.assertEqual(sleeper.calls, [1.0])
        record = await self._async_identity()
        assert record.certificate_der is not None
        replayed = await self._async_replayEnrollment(record.enrollment_csr_der)
        self.assertEqual(record.certificate_der, replayed.certificate_der)

    async def test_restartAfterCrashAfterPersistReplaysTheSameCsr(self) -> None:
        self._sim.crashAfterPersist = True

        async def _die(seconds: float) -> None:
            raise _ProcessKilled("the pod was killed before the retry")

        firstRecording = _RecordingSimApi(delegate=self._sim)
        with self.assertRaises(_ProcessKilled):
            await self._enroller(
                sim_api=firstRecording, sleep=_die
            ).async_ensureEnrolled()

        beforeRestart = await self._async_identity()
        self.assertIsNone(beforeRestart.certificate_der)

        # A new process: new Enroller, same store, same fake, same Secret.
        self._sim.crashAfterPersist = False
        secondRecording = _RecordingSimApi(delegate=self._sim)
        outcome = await self._enroller(sim_api=secondRecording).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        afterRestart = await self._async_identity()
        self.assertEqual(
            afterRestart.enrollment_csr_der, beforeRestart.enrollment_csr_der
        )
        self.assertEqual(
            afterRestart.wrapped_private_key, beforeRestart.wrapped_private_key
        )
        self.assertEqual(firstRecording.csrs, [beforeRestart.enrollment_csr_der])
        self.assertEqual(secondRecording.csrs, [beforeRestart.enrollment_csr_der])
        assert afterRestart.certificate_der is not None
        storedKey = self._wrapper.unwrap(afterRestart.wrapped_private_key)
        self.assertEqual(
            certificatePublicKeyRaw(afterRestart.certificate_der),
            storedKey.public_key().public_bytes_raw(),
        )

    # ------------------------------------------------- invariant 2, load-bearing

    async def test_aSecondKeyForAnEnrolledClusterIsRejectedByTheFrontend(self) -> None:
        self.assertEqual(
            await self._enroller().async_ensureEnrolled(), EnrollmentOutcome.ENROLLED
        )

        # What a broken Security Controller would send: a brand new CSR.
        otherCsr = buildCsr(
            private_key=generateOperationalKey(), subject_principal=self._principal
        )
        with self.assertRaises(AlreadyCertifiedDifferentCsr):
            await self._async_replayEnrollment(otherCsr)

    async def test_aRegeneratedCsrAfterACrashIsRejectedPermanently(self) -> None:
        self._sim.crashAfterPersist = True

        async def _die(seconds: float) -> None:
            raise _ProcessKilled("the pod was killed before the retry")

        with self.assertRaises(_ProcessKilled):
            await self._enroller(sleep=_die).async_ensureEnrolled()
        self._sim.crashAfterPersist = False

        # Stand in for a buggy implementation that regenerated the CSR instead
        # of replaying the persisted bytes: rewrite the row underneath it.
        regenerated = buildCsr(
            private_key=generateOperationalKey(), subject_principal=self._principal
        )
        async with self._sessionMaker() as session:
            await session.execute(
                update(TabSecurityControllerIdentity)
                .where(TabSecurityControllerIdentity.cluster_id == self._clusterId)
                .values(enrollment_csr_der=regenerated)
            )
            await session.commit()

        # Terminal, not `REJECTED_DIFFERENT_CSR`: the row is unchanged, still
        # uncertified and still carries the bytes this process sent, so no peer
        # won a race and no later attempt reads anything different.
        with self.assertRaises(EnrollmentDifferentCsrCommitted):
            await self._enroller().async_ensureEnrolled()

        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)

    # -------------------------------------------------------------- the token

    async def test_anExpiredBootstrapTokenStopsAfterTheIdentityIsPersisted(
        self,
    ) -> None:
        self._clock.advance(_TWO_HOURS)

        outcome = await self._enroller().async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.BOOTSTRAP_TOKEN_EXPIRED)
        # Invariant 1: the key and CSR were durable before the network call.
        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_issued_at)
        self.assertIsNone(record.certificate_expires_at)
        self.assertTrue(record.enrollment_csr_der)
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")

    async def test_aRefreshedTokenFileIsPickedUpOnTheNextAttempt(self) -> None:
        staleToken = self._sim.mintBootstrapToken(self._clusterId)
        self._writeToken(staleToken)
        recording = _RecordingSimApi(delegate=self._sim, transient_failures=1)
        refreshedToken = self._sim.mintBootstrapToken(self._clusterId)

        async def _replaceTheSecret(seconds: float) -> None:
            # Cluster Manager replaced the Secret while we were backing off.
            self._writeToken(refreshedToken)

        outcome = await self._enroller(
            sim_api=recording, sleep=_replaceTheSecret
        ).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        self.assertEqual(recording.bearer_tokens, [staleToken, refreshedToken])

    async def test_anEmptyTokenFileIsAnError(self) -> None:
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write("   \n")

        with self.assertRaises(ValueError):
            await self._enroller().async_ensureEnrolled()

        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)

    async def test_aMissingTokenFilePropagates(self) -> None:
        os.remove(self._tokenPath)

        with self.assertRaises(FileNotFoundError):
            await self._enroller().async_ensureEnrolled()

    # ------------------------------------------------- invariant 3, verification

    async def test_aCertificateForADifferentKeyIsRefusedAndNotStored(self) -> None:
        substituting = _DifferentKeyCertificateSimApi(
            delegate=self._sim, principal=self._principal
        )

        # The terminal subclass, not the retryable base: a backend that
        # answers a CSR with a certificate over another key answers the next
        # identical request the same way.
        with self.assertRaises(EnrollmentCertificateMismatch):
            await self._enroller(sim_api=substituting).async_ensureEnrolled()

        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_issued_at)
        self.assertIsNone(record.certificate_expires_at)

    async def test_aCertificateWithoutTheLeafProfileIsRefusedAndNotStored(
        self,
    ) -> None:
        """SIM enrolls the cluster with something that is not a delegation leaf.

        It certifies the right key, so the invariant-3 key check says yes and
        before this gate the bytes were stored. Health reporting is what then
        refused them, one step later and after the row was already written --
        and every other reader of that column, the token exchange included, was
        left holding a certificate nothing can mint with.

        Refused here instead, with nothing persisted, so the column never holds
        a certificate this cluster cannot use.
        """
        self._sim.issueWithoutLeafProfile = True

        with self.assertRaises(EnrollmentCertificateMismatch) as caught:
            await self._enroller().async_ensureEnrolled()

        self.assertIn("INVALID_HEADER", str(caught.exception))
        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_issued_at)
        self.assertIsNone(record.certificate_expires_at)

    # ------------------------------- invariant 2, the corruption carve-out

    async def test_aCorruptCsrColumnIsReplacedOnceAndTheClusterEnrolls(self) -> None:
        """A flipped byte in `enrollment_csr_der` must not be a crash loop.

        Replaying those bytes gets a bare rejection from the Service Identity
        Manager every time, forever. Nothing has been committed for the cluster,
        so replacing the identity once is both safe and the only way out.
        """
        originalWrapped = await self._async_createUncertifiedIdentity()
        await self._async_flipAByte("enrollment_csr_der")
        recording = _RecordingSimApi(delegate=self._sim)

        with self.assertLogs(
            "lumecode.actgraph.security_controller.enrollment", level=logging.ERROR
        ) as captured:
            outcome = await self._enroller(sim_api=recording).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED_AFTER_REGENERATION)
        self.assertTrue(
            any("enrollment_csr_der" in line for line in captured.output),
            f"expected the failing column to be named: {captured.output}",
        )
        self.assertEqual(len(recording.csrs), 1, "expected exactly one enroll call")
        record = await self._async_identity()
        self.assertNotEqual(record.wrapped_private_key, originalWrapped)
        self.assertEqual(recording.csrs, [record.enrollment_csr_der])
        await self._async_assertCertificateCertifiesTheStoredKey()

    async def test_aCorruptWrappedKeyColumnIsReplacedOnceAndTheClusterEnrolls(
        self,
    ) -> None:
        originalWrapped = await self._async_createUncertifiedIdentity()
        await self._async_flipAByte("wrapped_private_key")
        recording = _RecordingSimApi(delegate=self._sim)

        with self.assertLogs(
            "lumecode.actgraph.security_controller.enrollment", level=logging.ERROR
        ) as captured:
            outcome = await self._enroller(sim_api=recording).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED_AFTER_REGENERATION)
        self.assertTrue(
            any("wrapped_private_key" in line for line in captured.output),
            f"expected the failing column to be named: {captured.output}",
        )
        self.assertEqual(len(recording.csrs), 1, "expected exactly one enroll call")
        record = await self._async_identity()
        self.assertNotEqual(record.wrapped_private_key, originalWrapped)
        await self._async_assertCertificateCertifiesTheStoredKey()

    async def test_corruptionAfterTheFrontendCommittedIsTerminalNotRepeated(
        self,
    ) -> None:
        """The lost-response case, then corruption: regenerate once, then stop.

        The Service Identity Manager committed a certificate for the original
        CSR and never delivered it, so the cluster UUID is bound to the original
        key. Recovery still replaces the corrupt row -- it cannot know that from
        here -- and gets the permanent rejection that the destroyed bytes had
        already earned. The second call must not mint yet another key.
        """
        await self._async_createUncertifiedIdentity()
        original = await self._async_identity()

        self._sim.crashAfterPersist = True
        with self.assertRaises(TransientSimApiError):
            await self._async_replayEnrollment(original.enrollment_csr_der)
        self._sim.crashAfterPersist = False

        await self._async_flipAByte("enrollment_csr_der")

        with self.assertRaises(EnrollmentDifferentCsrCommitted):
            await self._enroller().async_ensureEnrolled()
        afterFirst = await self._async_identity()
        self.assertIsNone(afterFirst.certificate_der)
        self.assertNotEqual(
            afterFirst.wrapped_private_key, original.wrapped_private_key
        )

        # A second start: the row is now valid, so there is nothing to recover,
        # and the refusal is the same terminal one for the same reason.
        with self.assertRaises(EnrollmentDifferentCsrCommitted):
            await self._enroller().async_ensureEnrolled()
        afterSecond = await self._async_identity()
        self.assertEqual(
            afterSecond.wrapped_private_key, afterFirst.wrapped_private_key
        )
        self.assertEqual(
            afterSecond.enrollment_csr_der, afterFirst.enrollment_csr_der
        )

    async def test_stillCorruptAfterReplacementRaisesRatherThanChurningKeys(
        self,
    ) -> None:
        """One regeneration per start, and no enrollment request after a failure."""
        await self._async_createUncertifiedIdentity()
        await self._async_flipAByte("wrapped_private_key")
        await self._async_flipAByte("enrollment_csr_der")
        losingStore = _WriteLosingStore(session_maker=self._sessionMaker)
        recording = _RecordingSimApi(delegate=self._sim)

        with self.assertRaises(EnrollmentIntegrityError):
            await self._enroller(
                sim_api=recording, store=losingStore
            ).async_ensureEnrolled()

        self.assertEqual(losingStore.replace_calls, 1)
        self.assertEqual(recording.csrs, [])
        record = await self._async_identity()
        self.assertIsNone(record.certificate_der)

    async def test_regenerationIsBoundedPerProcessNotPerCall(self) -> None:
        """Two pods, two cluster secrets, and only one new key between them.

        The bound used to be one regeneration per *call*, and the caller
        retries enrollment on a backoff with the same `Enroller`. That makes
        the per-call bound no bound at all in the one situation it exists for:
        two Security Controllers for the same cluster holding different cluster
        secrets. Each finds the other's row unreadable, each legitimately
        replaces it once per attempt, and the pair mint a fresh operational key
        every backoff -- forever, each one a key the Service Identity Manager
        may have certified and neither pod can read.

        Everything here is real: two real `ClusterSecretKeyWrapper`s over two
        real secrets, the real store, the real enroller. The peer is modelled
        by writing through the same store the peer would write through, which
        is what makes the row genuinely unreadable rather than merely labelled
        so.
        """
        peerWrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self.assertEqual(peerWrapper.scheme, self._wrapper.scheme)

        async def _async_peerWritesTheRow() -> None:
            """The peer replaces the uncertified row with a key only it can read."""
            peerKey = generateOperationalKey()
            await self._store.async_replaceUnenrolledIdentity(
                cluster_id=self._clusterId,
                wrapped_private_key=peerWrapper.wrap(peerKey),
                wrap_scheme=peerWrapper.scheme,
                enrollment_csr_der=buildCsr(
                    private_key=peerKey,
                    subject_principal=securityControllerPrincipal(self._clusterId),
                ),
            )

        await self._async_createUncertifiedIdentity()
        await _async_peerWritesTheRow()
        peersFirstRow = await self._async_identity()

        # One `Enroller`, as the binary's retry loop uses: the bound is only a
        # bound if it outlives a call.
        simApi = _ExpiredBootstrapTokenSimApi()
        enroller = self._enroller(sim_api=simApi)

        # Attempt one: the row is unreadable, so it is replaced once -- which
        # is correct, and is the behaviour that must survive. The refused
        # bootstrap token leaves the new row uncertified.
        first = await enroller.async_ensureEnrolled()
        self.assertEqual(first, EnrollmentOutcome.BOOTSTRAP_TOKEN_EXPIRED)
        afterFirst = await self._async_identity()
        self.assertNotEqual(
            afterFirst.wrapped_private_key, peersFirstRow.wrapped_private_key
        )
        self.assertEqual(len(simApi.csrs), 1)

        # The peer does exactly what this pod just did, for the same reason.
        await _async_peerWritesTheRow()
        peersSecondRow = await self._async_identity()

        # Attempt two on the same process: unreadable again, and terminal.
        with self.assertRaises(EnrollmentRegenerationExhausted):
            await enroller.async_ensureEnrolled()

        # No second key was minted: the row is byte-for-byte the peer's, and
        # the Service Identity Manager was never offered anything new.
        afterSecond = await self._async_identity()
        self.assertEqual(
            afterSecond.wrapped_private_key, peersSecondRow.wrapped_private_key
        )
        self.assertEqual(
            afterSecond.enrollment_csr_der, peersSecondRow.enrollment_csr_der
        )
        self.assertEqual(len(simApi.csrs), 1)
        self.assertIsNone(afterSecond.certificate_der)

        # A third attempt changes nothing either, so the churn is stopped
        # rather than merely slowed.
        with self.assertRaises(EnrollmentRegenerationExhausted):
            await enroller.async_ensureEnrolled()
        self.assertEqual(
            (await self._async_identity()).wrapped_private_key,
            peersSecondRow.wrapped_private_key,
        )
        self.assertEqual(len(simApi.csrs), 1)

    async def test_aRowWrappedUnderAnUnknownSchemeIsRefusedAndNeverRegenerated(
        self,
    ) -> None:
        """A scheme this binary cannot read must not become a second key.

        This is the rolling-update case, and it is the one place where the
        obvious recovery is the destructive one. `certificate_der` is `NULL`,
        so the row looks exactly like the corrupt row the regeneration path of
        design §3 invariant 2 exists for -- but it is not corrupt. The bytes
        are perfectly good and the peer binary that wrote them can read them.

        Regenerating would mint a second key for a cluster that already has a
        usable one and send its CSR. The peer's own enrollment would then be
        answered `ALREADY_CERTIFIED_DIFFERENT_CSR`, which is terminal: a
        cluster with nothing wrong with it becomes one that must be
        reprovisioned, because the binary that could not read a row decided to
        replace it. Rolling a wrap scheme forward, or rolling one back, is
        precisely when both binaries see one row.

        So nothing is written, nothing is sent, and the error names both
        schemes. `_WriteLosingStore` counts replacement attempts and must see
        zero -- it is here to prove the write never happens, not to swallow it.
        """
        originalWrapped = await self._async_createUncertifiedIdentity()
        original = await self._async_identity()
        self.assertEqual(original.wrap_scheme, "cluster-secret-aes256gcm-v1")
        losingStore = _WriteLosingStore(session_maker=self._sessionMaker)
        recording = _RecordingSimApi(delegate=self._sim)

        with self.assertLogs(
            "lumecode.actgraph.security_controller.enrollment", level=logging.ERROR
        ) as captured:
            with self.assertRaises(EnrollmentWrapSchemeMismatch) as caught:
                await self._enroller(
                    sim_api=recording,
                    store=losingStore,
                    wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
                ).async_ensureEnrolled()

        # Still an `EnrollmentIntegrityError`, which is what `main` catches to
        # hold readiness at NOT_SERVING instead of ending the process.
        self.assertIsInstance(caught.exception, EnrollmentIntegrityError)
        self.assertEqual(caught.exception.found, "cluster-secret-aes256gcm-v1")
        self.assertEqual(caught.exception.expected, "cluster-secret-aes256gcm-v2")

        # No regeneration was even attempted, and nothing was certified.
        self.assertEqual(losingStore.replace_calls, 0)
        self.assertEqual(recording.csrs, [])
        self.assertTrue(
            any(
                "cluster-secret-aes256gcm-v1" in line
                and "cluster-secret-aes256gcm-v2" in line
                for line in captured.output
            ),
            f"expected both scheme names in the log: {captured.output}",
        )

        # The row is exactly as the peer binary left it: same wrapped key, same
        # CSR, same scheme, still uncertified and still enrollable by that peer.
        record = await self._async_identity()
        self.assertEqual(record.wrapped_private_key, originalWrapped)
        self.assertEqual(record.enrollment_csr_der, original.enrollment_csr_der)
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertIsNone(record.certificate_der)

        # And the peer really can still enroll it: the same bytes, certified.
        outcome = await self._enroller().async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        await self._async_assertCertificateCertifiesTheStoredKey()

    async def test_aPlainRejectionForCheckedBytesPropagates(self) -> None:
        """A 400 for bytes that passed the local check is a contract bug.

        It means the Security Controller and the Service Identity Manager
        disagree about what a valid CSR is. Treating it as corruption would
        replace a perfectly good key and hide the disagreement.
        """
        originalWrapped = await self._async_createUncertifiedIdentity()
        original = await self._async_identity()
        rejecting = _RejectingSimApi()

        with self.assertRaises(SimApiError):
            await self._enroller(sim_api=rejecting).async_ensureEnrolled()

        self.assertEqual(rejecting.calls, 1)
        record = await self._async_identity()
        self.assertEqual(record.wrapped_private_key, originalWrapped)
        self.assertEqual(record.enrollment_csr_der, original.enrollment_csr_der)
        self.assertIsNone(record.certificate_der)

    # ---------------------------------------------------------------- backoff

    async def test_backoffDoublesAndIsCapped(self) -> None:
        sleeper = _RecordingSleep()
        recording = _RecordingSimApi(delegate=self._sim, transient_failures=5)

        outcome = await self._enroller(
            sim_api=recording,
            sleep=sleeper,
            config=self._config(initial_backoff_seconds=1.0, max_backoff_seconds=5.0),
        ).async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        self.assertEqual(sleeper.calls, [1.0, 2.0, 4.0, 5.0, 5.0])
        self.assertEqual(len(recording.bearer_tokens), 6)



class ServedFakeAuthorityEnrollmentTest(_PostgresBackedEnrollmentFixture):
    """`Enroller` against the fake identity authority binary, over HTTP.

    This is `fake` mode end to end and with nothing stubbed in the middle: the
    real `Enroller`, the real security database, the real `HttpxSimApiClient`
    the pod dials with, a real uvicorn server on a UNIX domain socket, and
    behind it the same `FakeSimApi` the suite above exercises in process --
    built over a root key this test holds, exactly as `lumectl` will hold it.

    The bootstrap token is minted the way `lumectl` mints it (Security
    Controller design §8.7, identity design §6.2): a delegation certificate
    issued from the root key for this cluster's Security Controller principal,
    and a two-hour access token carrying `BOOTSTRAP_SCOPE` alone. Nothing in
    this test can reach the opaque `mintBootstrapToken` string the in-process
    suite uses, which is the point -- what a real cluster presents is what is
    presented here.

    The authority is given the same injected clock as the rest of the fixture,
    so certificate lifetimes are still asserted against `_START`.
    """

    _AUTHORITY_ORIGIN = "http://fake-authority.invalid"
    _AUTHORITY_STARTUP_TIMEOUT_S = 30.0

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._rootKey = self._authorityKeys()
        self._authoritySocketPath = os.path.join(self._tmpDir.name, "authority.sock")
        self._authorityServer: uvicorn.Server | None = None
        self._authorityTask: "asyncio.Task | None" = None
        self._authorityHttpClient: httpx.AsyncClient | None = None
        await self._async_startAuthority()
        # Everything inherited -- `_enroller`, `_config` -- now runs against the
        # served authority, because `_sim` is what `_enroller` passes through.
        self._sim = self._authorityClient
        self._writeToken(self._bootstrapToken())

    async def asyncTearDown(self) -> None:
        await self._async_stopAuthority()
        await super().asyncTearDown()

    # ------------------------------------------------------ authority plumbing

    def _authorityKeys(self) -> ed25519.Ed25519PrivateKey:
        """The one key the served authority runs on.

        A hook rather than a literal in `asyncSetUp` because
        `LumectlProvisionedAuthorityEnrollmentTest` supplies the key `lumectl`
        generates at deploy, through the same PEM round trip the Secret makes
        it take. There is no second key: `fake` mode signs no capability
        tokens, so the authority holds a root and nothing else.
        """
        return ed25519.Ed25519PrivateKey.generate()

    async def _async_startAuthority(self) -> None:
        server = uvicorn.Server(
            uvicorn.Config(
                app=createApp(
                    config=FakeAuthorityConfig(
                        cluster_id=self._clusterId,
                        organization_id=self._organizationId,
                        root_key=self._rootKey,
                        token_env=fakeAuthorityBootstrap.FAKE_TOKEN_ENV,
                    ),
                    clock=self._clock,
                ),
                uds=self._authoritySocketPath,
                log_level="info",
                access_log=False,
            )
        )
        self._authorityServer = server
        self._authorityTask = asyncio.create_task(server.serve())

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._AUTHORITY_STARTUP_TIMEOUT_S
        while loop.time() < deadline:
            if server.started and os.path.exists(self._authoritySocketPath):
                break
            if self._authorityTask.done():
                self._authorityTask.result()
                raise RuntimeError("the fake identity authority exited at startup")
            await asyncio.sleep(0.02)
        else:
            raise RuntimeError("the fake identity authority never bound its socket")

        self._authorityHttpClient = httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=self._authoritySocketPath),
            base_url=self._AUTHORITY_ORIGIN,
        )
        self._authorityClient = HttpxSimApiClient(
            base_url=self._AUTHORITY_ORIGIN, client=self._authorityHttpClient
        )

    async def _async_stopAuthority(self) -> None:
        if self._authorityHttpClient is not None:
            await self._authorityHttpClient.aclose()
            self._authorityHttpClient = None
        if self._authorityServer is not None and self._authorityTask is not None:
            self._authorityServer.should_exit = True
            await asyncio.wait_for(self._authorityTask, timeout=10)
            self._authorityServer = None
            self._authorityTask = None
        if os.path.exists(self._authoritySocketPath):
            os.unlink(self._authoritySocketPath)

    def _bootstrapToken(self) -> str:
        return mintAuthorityAccessToken(
            root_key=self._rootKey,
            cluster_id=self._clusterId,
            organization_id=self._organizationId,
            now=self._clock.now,
            audience=fakeAuthorityBootstrap.FAKE_AUTHORITY_SERVICES_AUDIENCE,
            issuer=fakeAuthorityBootstrap.FAKE_TOKEN_ENV.simIssuer,
            scopes=(BOOTSTRAP_SCOPE,),
            lifetime=_TWO_HOURS,
        )

    # ------------------------------------------------------------------ tests

    async def test_theEnrollerReachesEnrolledThroughTheServedAuthority(self) -> None:
        outcome = await self._enroller().async_ensureEnrolled()

        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)
        record = await self._async_identity()
        assert record.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=record.certificate_der,
                private_key=self._wrapper.unwrap(record.wrapped_private_key),
            )
        )
        self.assertEqual(record.certificate_issued_at, _START)
        self.assertEqual(
            record.certificate_expires_at, _START + datetime.timedelta(hours=72)
        )

    async def test_aSecondRunAfterAnAuthorityRestartIsStillAlreadyEnrolled(
        self,
    ) -> None:
        """The restart semantics of §8.7, from the Security Controller's side.

        The authority forgets every certificate it issued. The Security
        Controller does not forget anything, and -- this is the part that
        matters -- it does not re-enroll: `async_ensureEnrolled` short-circuits
        to `ALREADY_ENROLLED` the moment a certificate is in the database, and
        nothing in the binary ever asks it to start over. So the restarted
        authority has to accept the credential the Security Controller still
        holds, which it does by recognising its own operational token. Here
        that is asserted at the wire: a rotation with such a token succeeds
        over the persisted CSR, against an authority that was restarted between
        the two calls.
        """
        first = await self._enroller().async_ensureEnrolled()
        self.assertEqual(first, EnrollmentOutcome.ENROLLED)
        record = await self._async_identity()
        storedKey = self._wrapper.unwrap(record.wrapped_private_key)
        persistedCsr = record.enrollment_csr_der
        operationalToken = mintAuthorityAccessToken(
            root_key=self._rootKey,
            cluster_id=self._clusterId,
            organization_id=self._organizationId,
            now=self._clock.now,
            audience=fakeAuthorityBootstrap.FAKE_AUTHORITY_SERVICES_AUDIENCE,
            issuer=fakeAuthorityBootstrap.FAKE_TOKEN_ENV.simIssuer,
        )

        await self._async_stopAuthority()
        await self._async_startAuthority()

        # This is the only thing the binary would do next, and it must not be
        # an enrollment: the certificate is already on disk.
        self.assertEqual(
            await self._enroller().async_ensureEnrolled(),
            EnrollmentOutcome.ALREADY_ENROLLED,
        )

        reissued = await self._authorityClient.async_rotateSecurityController(
            bearer_token=operationalToken,
            request=RotateSecurityControllerRequest(
                cluster_id=self._clusterId, csr_der=persistedCsr
            ),
        )

        self.assertTrue(
            certificateMatchesKey(
                certificate_der=reissued.certificate_der, private_key=storedKey
            )
        )
        self.assertEqual(reissued.issued_at, _START)
        self.assertEqual(
            reissued.expires_at, _START + datetime.timedelta(hours=72)
        )

    async def test_renewalSucceedsAfterTheAuthorityRestarts(self) -> None:
        """The failure this recovery exists to prevent, driven by the real loop.

        `Renewer.async_renewOnce` is the code that runs on a timer in the pod:
        it loads the identity, mints its own token from the stored key and the
        certificate the authority issued, and rotates. Restart the authority
        between enrollment and that tick and the certificate in the token's
        `x5c` is the only record of the enrollment left anywhere -- which is
        exactly what the restarted authority reads it back out of. The outcome
        is `RENEWED`. Without the recovery it is `NOT_ENROLLED`, and the
        renewal loop stops for good.
        """
        await self._enroller().async_ensureEnrolled()

        await self._async_stopAuthority()
        await self._async_startAuthority()

        # Past the midpoint of a 72-hour certificate, so the tick is due.
        self._clock.advance(datetime.timedelta(hours=40))
        renewer = Renewer(
            config=RenewalConfig(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._authorityClient,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=fakeAuthorityBootstrap.FAKE_TOKEN_ENV.simIssuer),
            cluster_id=self._clusterId,
            clock=self._clock,
            sleep=_RecordingSleep(),
            services_audience=fakeAuthorityBootstrap.FAKE_AUTHORITY_SERVICES_AUDIENCE,
        )

        self.assertEqual(await renewer.async_renewOnce(), RenewalOutcome.RENEWED)

        record = await self._async_identity()
        assert record.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=record.certificate_der,
                private_key=self._wrapper.unwrap(record.wrapped_private_key),
            )
        )


class LumectlProvisionedAuthorityEnrollmentTest(ServedFakeAuthorityEnrollmentTest):
    """`fake` mode as `lumectl` actually provisions it (SC design §8.1, §8.7).

    The suite above proves the served authority behaves; this one proves that
    what the deploy path *produces* is what it takes to enroll. Nothing here is
    written by the test: the two keys come from
    `cluster/fake_authority_bootstrap.generateFakeAuthorityKeys`, they take the
    same PEM round trip the `fake-identity-authority-keys` Secret makes them
    take, and the bootstrap token is minted by the same function the deploy
    orchestrator calls -- so a change to either that broke enrollment fails
    here rather than on a developer's cluster.

    Every case of the parent suite runs again against those inputs, which is
    the point: enrollment, restart, and CSR replay all have to hold for the
    material a real `fake`-mode deploy hands over.
    """

    def _authorityKeys(self) -> ed25519.Ed25519PrivateKey:
        keys = fakeAuthorityBootstrap.generateFakeAuthorityKeys()
        # Through PEM and back, exactly as the pod does: the deploy writes this
        # PEM into a Secret and the authority binary loads it from the mounted
        # file. A key that survives generation but not that round trip is a pod
        # that crashes at startup.
        return fakeAuthorityBootstrap.loadPrivateKeyPem(
            fakeAuthorityBootstrap.encodePrivateKeyPem(keys.root)
        )

    def _bootstrapToken(self) -> str:
        return mintBootstrapSecurityControllerToken(
            root_key=self._rootKey,
            cluster_id=self._clusterId,
            issuer_common_name=(
                fakeAuthorityBootstrap.FAKE_AUTHORITY_ISSUER_COMMON_NAME
            ),
            audience=fakeAuthorityBootstrap.FAKE_AUTHORITY_SERVICES_AUDIENCE,
            now=self._clock.now,
            # As the deploy orchestrator does: the root holder draws the
            # Security Controller's identity UUID once and certifies it, and
            # the authority adopts it at enrollment (OIDC design §16.4). The
            # same per-cluster UUID the operational-token helper certifies.
            certified_identity=CertifiedIdentity(
                identityUuid=securityControllerIdentityUuid(self._clusterId),
                organizationId=self._organizationId,
            ),
            issuer=fakeAuthorityBootstrap.FAKE_TOKEN_ENV.simIssuer,
        )

    async def test_theTrustMaterialTheDeployPinsMatchesWhatTheAuthorityServes(
        self,
    ) -> None:
        """The anchors `lumectl` pins are the served authority's own.

        The deploy path derives them from the private key it generated, and the
        authority publishes them from the same key after loading it from the
        Secret. If those two derivations ever disagreed, the Security
        Controller would pin trust material that verifies nothing this
        authority issues -- and it would only be discovered as a cluster that
        never enrolls.
        """
        anchorsResponse = await self._authorityHttpClient.get(ANCHORS_PATH)
        self.assertEqual(anchorsResponse.status_code, 200)
        self.assertEqual(
            anchorsResponse.text,
            fakeAuthorityBootstrap.buildSimAnchorsPem(self._rootKey.public_key()),
        )


if __name__ == "__main__":
    unittest.main()
