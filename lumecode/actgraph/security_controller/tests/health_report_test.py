"""Tests for `async_reportEnrolledHealth` against real everything.

Nothing on the path is stubbed. The security schema's own in-memory PostgreSQL
is started per test and reached over a UNIX domain socket, the ORM is the
generated one, the store is `SecurityStore`, the keys are real Ed25519 keys
wrapped with real AES-GCM, the certificate is a real X.509 certificate issued
by `FakeSimApi` from a real PKCS#10 CSR, and the token is minted by the real
`ServiceIdentityTokenMinter` over the real `mintServiceAccessToken`.

Crucially the token is then *verified* with `verifyServiceAccessToken` against
the fake Service Identity Manager's issuer public key. That is the assertion
that matters: Cluster Manager will verify this token, and a test that only
inspected what the minter was called with would pass for a token no verifier
accepts.

Only two things are injected, and both are genuinely external: the clock, and
the sleep the retry loop backs off with. There is no `unittest.mock` here.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import logging
import os
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid

from python.runfiles import Runfiles
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabSecurityControllerIdentity,
)
from lumecode.iam.service_identity_manager.api.contract import (
    EnrollSecurityControllerRequest,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    DEFAULT_SCOPE,
    parseServicePrincipal,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.security_controller import health_report
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    certificateMatchesKey,
    generateOperationalKey,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import (
    IdentityMissing,
    SecurityStore,
)
from lumecode.actgraph.security_controller.health_report import (
    LoggingHealthReporter,
    MintedAccessToken,
    ServiceIdentityTokenMinter,
    TransientHealthReportError,
    async_reportEnrolledHealth,
)
from lumecode.iam.common.token_contract import AudiencePolicy

logger = logging.getLogger(__name__)

_START = datetime.datetime(2026, 9, 6, 12, 0, 0, tzinfo=datetime.timezone.utc)
_ONE_HOUR_SECONDS = 3600


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


class _RecordingSleep:
    """An injected `sleep` that records what it was asked to wait for."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


class _RecordingReporter:
    """A Cluster Manager stand-in that keeps every token it was handed.

    It stands in for a service that does not exist yet -- Cluster Manager has
    no `on_security_controller_health` endpoint -- which is the one thing the
    repository rules allow to be faked. It fakes delivery only; the tokens it
    records are real and are verified by the tests.
    """

    def __init__(self, *, transient_failures: int = 0, failure: Exception | None = None) -> None:
        self._remainingTransient = transient_failures
        self._failure = failure
        self.tokens: list[str] = []
        self.cluster_ids: list[uuid.UUID] = []

    async def async_reportAuthenticatedHealth(
        self, *, cluster_id: uuid.UUID, operational_token: str
    ) -> None:
        self.tokens.append(operational_token)
        self.cluster_ids.append(cluster_id)
        if self._failure is not None:
            raise self._failure
        if self._remainingTransient > 0:
            self._remainingTransient -= 1
            raise TransientHealthReportError("cluster manager is briefly unreachable")


class _RecordingMinter:
    """The real adapter, plus a record of every `MintedAccessToken` it made.

    Not a fake minter: it holds `ServiceIdentityTokenMinter` and returns
    exactly what it returns. It exists only so a test can compare the metadata
    the minter reported against the token a verifier actually accepted.
    """

    def __init__(self, *, delegate: ServiceIdentityTokenMinter) -> None:
        self._delegate = delegate
        self.minted: list[MintedAccessToken] = []

    def mintAccessToken(self, **kwargs) -> MintedAccessToken:
        minted = self._delegate.mintAccessToken(**kwargs)
        self.minted.append(minted)
        return minted


class _AllRecordsHandler(logging.Handler):
    """Keeps every record emitted anywhere while it is installed."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def haystacks(self) -> list[str]:
        """Everything each record could leak: message and every attribute."""
        result: list[str] = []
        for record in list(self.records):
            parts = [str(record.getMessage())]
            for name, value in record.__dict__.items():
                parts.append(str(name))
                parts.append(str(value))
            result.append(" ".join(parts))
        return result

    def recordForEvent(self, event: str) -> logging.LogRecord | None:
        for record in list(self.records):
            if record.__dict__.get(lumesof_logging.EVENT) == event:
                return record
        return None


class HealthReportTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="health_report_test_")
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
            clock=self._clock, token_env=FAKE_TOKEN_ENV
        )
        self._clusterId = uuid.uuid4()
        self._sim.registerCluster(self._clusterId, uuid.uuid4())
        self._principal = securityControllerPrincipal(self._clusterId)
        self._minter = ServiceIdentityTokenMinter(self._clock, issuer=FAKE_TOKEN_ENV.simIssuer)

        await self.async_waitForDbReady()

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    # ------------------------------------------------------------------ tests

    async def test_reportsATokenClusterManagerCanVerifyAsTheClusterPrincipal(
        self,
    ) -> None:
        privateKey = await self.async_enrollForReal()
        reporter = _RecordingReporter()
        minter = _RecordingMinter(delegate=self._minter)
        sleep = _RecordingSleep()

        await async_reportEnrolledHealth(
            store=self._store,
            wrapper=self._wrapper,
            minter=minter,
            reporter=reporter,
            cluster_id=self._clusterId,
            audience=FAKE_TOKEN_ENV.ordinaryAudience,
            clock=self._clock,
            sleep=sleep,
        )

        self.assertEqual(len(reporter.tokens), 1)
        self.assertEqual(reporter.cluster_ids, [self._clusterId])
        self.assertEqual(sleep.calls, [])

        verified = self._verify(reporter.tokens[0])
        self.assertEqual(verified.principal, parseServicePrincipal(self._principal))
        # The fleet audience: the health report goes to Cluster Manager, not to
        # a cluster route of `sim.api`, so it never carries the identity one.
        self.assertEqual(verified.audience, {FAKE_TOKEN_ENV.ordinaryAudience})
        self.assertEqual(verified.issuer, FAKE_TOKEN_ENV.simIssuer)
        self.assertEqual(
            verified.expiresAtUnix - verified.issuedAtUnix, _ONE_HOUR_SECONDS
        )
        # `kid` is the thumbprint of the key the certificate certifies, and
        # that certificate certifies the unwrapped identity key -- asserted
        # here rather than assumed, because a token signed by any other key is
        # a token for another cluster.
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        assert identity.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=identity.certificate_der, private_key=privateKey
            )
        )
        self.assertEqual(
            verified.keyId,
            parseDelegationCertificate(identity.certificate_der).keyId,
        )
        self.assertEqual(verified.scopes, {DEFAULT_SCOPE})

        # The metadata the minter reported is the metadata a verifier reads
        # back out of the token. Nothing decodes the token to find it out.
        self.assertEqual(len(minter.minted), 1)
        minted = minter.minted[0]
        self.assertEqual(minted.token, reporter.tokens[0])
        self.assertEqual(verified.tokenId, minted.token_id)
        self.assertEqual(verified.issuedAtUnix, minted.issued_at_unix)
        self.assertEqual(verified.expiresAtUnix, minted.expires_at_unix)

    async def test_transientFailuresAreRetriedWithAFreshTokenEachTime(self) -> None:
        await self.async_enrollForReal()
        reporter = _RecordingReporter(transient_failures=2)
        sleep = _RecordingSleep()

        await async_reportEnrolledHealth(
            store=self._store,
            wrapper=self._wrapper,
            minter=self._minter,
            reporter=reporter,
            cluster_id=self._clusterId,
            audience=FAKE_TOKEN_ENV.ordinaryAudience,
            clock=self._clock,
            sleep=sleep,
        )

        self.assertEqual(len(reporter.tokens), 3)
        self.assertEqual(sleep.calls, [1.0, 2.0])
        # A token minted before a long outage could be near expiry by the time
        # the retry lands, so every attempt must mint a new one.
        self.assertEqual(len(set(reporter.tokens)), 3)
        for token in reporter.tokens:
            self._verify(token)

    async def test_aNonTransientFailurePropagatesWithoutRetrying(self) -> None:
        await self.async_enrollForReal()
        failure = RuntimeError("cluster manager rejected the token")
        reporter = _RecordingReporter(failure=failure)
        sleep = _RecordingSleep()

        with self.assertRaises(RuntimeError) as caught:
            await async_reportEnrolledHealth(
                store=self._store,
                wrapper=self._wrapper,
                minter=self._minter,
                reporter=reporter,
                cluster_id=self._clusterId,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                clock=self._clock,
                sleep=sleep,
            )

        self.assertIs(caught.exception, failure)
        self.assertEqual(len(reporter.tokens), 1)
        self.assertEqual(sleep.calls, [])

    async def test_anIdentityWithoutACertificateCannotReportHealth(self) -> None:
        await self.async_createIdentityOnly()
        reporter = _RecordingReporter()

        with self.assertRaises(ValueError):
            await async_reportEnrolledHealth(
                store=self._store,
                wrapper=self._wrapper,
                minter=self._minter,
                reporter=reporter,
                cluster_id=self._clusterId,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                clock=self._clock,
                sleep=_RecordingSleep(),
            )
        self.assertEqual(reporter.tokens, [])

    async def test_aMissingIdentityRaisesIdentityMissing(self) -> None:
        reporter = _RecordingReporter()

        with self.assertRaises(IdentityMissing):
            await async_reportEnrolledHealth(
                store=self._store,
                wrapper=self._wrapper,
                minter=self._minter,
                reporter=reporter,
                cluster_id=self._clusterId,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                clock=self._clock,
                sleep=_RecordingSleep(),
            )
        self.assertEqual(reporter.tokens, [])

    async def test_noLogRecordCarriesTheTokenOrTheKeyAndTheSuccessRecordHasTheJti(
        self,
    ) -> None:
        privateKey = await self.async_enrollForReal()
        # The shipped reporter, not a test double: it is the implementation
        # whose logging this test is about.
        reporter = LoggingHealthReporter()
        capturedTokens: list[str] = []

        class _TokenCapturingReporter:
            async def async_reportAuthenticatedHealth(
                self, *, cluster_id: uuid.UUID, operational_token: str
            ) -> None:
                capturedTokens.append(operational_token)
                await reporter.async_reportAuthenticatedHealth(
                    cluster_id=cluster_id, operational_token=operational_token
                )

        minter = _RecordingMinter(delegate=self._minter)
        handler = _AllRecordsHandler()
        rootLogger = logging.getLogger()
        previousLevel = rootLogger.level
        rootLogger.addHandler(handler)
        rootLogger.setLevel(logging.DEBUG)
        try:
            await async_reportEnrolledHealth(
                store=self._store,
                wrapper=self._wrapper,
                minter=minter,
                reporter=_TokenCapturingReporter(),
                cluster_id=self._clusterId,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                clock=self._clock,
                sleep=_RecordingSleep(),
            )
        finally:
            rootLogger.removeHandler(handler)
            rootLogger.setLevel(previousLevel)

        self.assertEqual(len(capturedTokens), 1)
        token = capturedTokens[0]
        rawPrivateKey = privateKey.private_bytes_raw()
        secrets = [
            token,
            *token.split("."),
            rawPrivateKey.hex(),
            base64.b64encode(rawPrivateKey).decode("ascii"),
            base64.urlsafe_b64encode(rawPrivateKey).decode("ascii").rstrip("="),
        ]
        haystacks = handler.haystacks()
        self.assertTrue(haystacks)
        for haystack in haystacks:
            for secret in secrets:
                self.assertNotIn(secret, haystack)
            self.assertNotIn(str(rawPrivateKey), haystack)

        self.assertIsNotNone(
            handler.recordForEvent(health_report.HEALTH_REPORT_LOGGED_EVENT)
        )
        successRecord = handler.recordForEvent(health_report.HEALTH_REPORTED_EVENT)
        self.assertIsNotNone(successRecord)
        assert successRecord is not None
        self.assertEqual(successRecord.__dict__["cluster_id"], str(self._clusterId))
        self.assertEqual(
            successRecord.__dict__["jti"], str(self._verify(token).tokenId)
        )
        self.assertEqual(
            successRecord.__dict__["expires_at_unix"],
            self._verify(token).expiresAtUnix,
        )

    # ------------------------------------------------------- enrollment helpers

    def _verify(self, token: str):
        """Verify a token the way Cluster Manager would, against the anchor."""
        return verifyServiceAccessToken(
            token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=FAKE_TOKEN_ENV.simIssuer,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
            ),
        )

    async def async_createIdentityOnly(self):
        """Persist a key and its CSR, exactly as `Enroller` does first."""
        privateKey = generateOperationalKey()
        csrDer = buildCsr(
            private_key=privateKey, subject_principal=self._principal
        )
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )
        return privateKey, csrDer

    async def async_enrollForReal(self):
        """Drive the cluster to "certificate persisted" through the fake."""
        privateKey, csrDer = await self.async_createIdentityOnly()
        issued = await self._sim.async_enrollSecurityController(
            bearer_token=self._sim.mintBootstrapToken(self._clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self._clusterId, csr_der=csrDer
            ),
        )
        await self._store.async_storeCertificate(
            cluster_id=self._clusterId,
            certificate_der=issued.certificate_der,
            issued_at=issued.issued_at,
            expires_at=issued.expires_at,
            enrollment_csr_der=csrDer,
        )
        return privateKey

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


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
