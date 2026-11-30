"""Tests for `SecurityStore` against a real PostgreSQL instance.

The database is the security schema's own in-memory PostgreSQL fixture, started
per test from runfiles and reached over a UNIX domain socket. The ORM, the
engine, the transactions, the wrapper, and the keys are all real; nothing here
is mocked. The one substituted collaborator is an `AsyncSession` subclass that
refuses one specific statement, which is how the atomicity of
`async_promoteReplacement` is observed from outside.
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
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.sql.dml import Delete

from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabOriginIdentities,
    TabSecurityControllerReplacement,
)
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    generateOperationalKey,
    securityControllerPrincipal,
    flowServerPrincipal,
)
from lumecode.base.python.sqldb.crdb_async_utils import IntegrityError
from lumecode.actgraph.security_controller.origin_identity import (
    buildOriginCsr,
    generateOriginKey,
    originCsrHash,
    originHostname,
)
from lumecode.actgraph.security_controller.custody.store import (
    OriginIdentityInFlight,
    OriginIdentityMissing,
    EnrollmentRowReplaced,
    IdentityAlreadyExists,
    IdentityMissing,
    IdentityNotReplaceable,
    PendingKeyReplaced,
    ReplacementAlreadyExists,
    ReplacementMissing,
    ReplacementRowReplaced,
    SecurityStore,
)

logger = logging.getLogger(__name__)

_CLUSTER_SECRET = b"a-sixteen-byte-or-longer-cluster-secret"
_ISSUED_AT = datetime.datetime(2026, 9, 6, 12, 0, 0, tzinfo=datetime.timezone.utc)
_EXPIRES_AT = _ISSUED_AT + datetime.timedelta(hours=72)


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


class _ReplacementDeleteRefusingSession(AsyncSession):
    """A real session that fails the delete of the replacement row.

    This models the crash `async_promoteReplacement` must survive: the identity
    row has already been rewritten when the process dies before the replacement
    row is removed. Only that one statement is refused; every other statement
    runs against the real database.
    """

    async def execute(self, statement, *args, **kwargs):  # type: ignore[override]
        if (
            isinstance(statement, Delete)
            and statement.table.name
            == TabSecurityControllerReplacement.__tablename__
        ):
            raise RuntimeError("refusing to delete the replacement row")
        return await super().execute(statement, *args, **kwargs)


class SecurityStoreTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="security_store_test_")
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
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)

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
                        select(TabSecurityControllerReplacement.cluster_id).limit(1)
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

    def _newIdentityMaterial(self, cluster_id: uuid.UUID) -> tuple[bytes, bytes, bytes]:
        """Exactly what the enrollment path produces: raw key, wrapped, CSR."""
        key = generateOperationalKey()
        csrDer = buildCsr(
            private_key=key,
            subject_principal=securityControllerPrincipal(cluster_id),
        )
        return key.private_bytes_raw(), self._wrapper.wrap(key), csrDer

    # ------------------------------------------------------ identity lifecycle

    async def test_createIdentityRoundTripsEveryField(self) -> None:
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)

        self.assertIsNone(await self._store.async_loadIdentity(cluster_id=clusterId))

        await self._store.async_createIdentity(
            cluster_id=clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.cluster_id, clusterId)
        self.assertEqual(record.wrapped_private_key, wrapped)
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertEqual(record.enrollment_csr_der, csrDer)
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_issued_at)
        self.assertIsNone(record.certificate_expires_at)
        self.assertIsNotNone(record.created_at.tzinfo)
        self.assertIsNotNone(record.updated_at.tzinfo)

    async def test_createIdentityTwiceLeavesTheFirstKeyIntact(self) -> None:
        clusterId = uuid.uuid4()
        _, firstWrapped, firstCsr = self._newIdentityMaterial(clusterId)
        _, secondWrapped, secondCsr = self._newIdentityMaterial(clusterId)
        self.assertNotEqual(firstWrapped, secondWrapped)

        await self._store.async_createIdentity(
            cluster_id=clusterId,
            wrapped_private_key=firstWrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=firstCsr,
        )

        with self.assertRaises(IdentityAlreadyExists):
            await self._store.async_createIdentity(
                cluster_id=clusterId,
                wrapped_private_key=secondWrapped,
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=secondCsr,
            )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, firstWrapped)
        self.assertEqual(record.enrollment_csr_der, firstCsr)

    async def test_storeCertificateRecordsTheIssuedCertificate(self) -> None:
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)
        certificateDer = b"a-certificate-in-der-form"

        await self._store.async_createIdentity(
            cluster_id=clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )
        await self._store.async_storeCertificate(
            cluster_id=clusterId,
            certificate_der=certificateDer,
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
            enrollment_csr_der=csrDer,
        )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.certificate_der, certificateDer)
        self.assertEqual(record.certificate_issued_at, _ISSUED_AT)
        self.assertEqual(record.certificate_expires_at, _EXPIRES_AT)
        self.assertGreaterEqual(record.updated_at, record.created_at)

    async def test_replaceUnenrolledIdentitySwapsTheKeyAndCsr(self) -> None:
        clusterId = uuid.uuid4()
        _, firstWrapped, firstCsr = self._newIdentityMaterial(clusterId)
        _, secondWrapped, secondCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_createIdentity(
            cluster_id=clusterId,
            wrapped_private_key=firstWrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=firstCsr,
        )
        before = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert before is not None

        await self._store.async_replaceUnenrolledIdentity(
            cluster_id=clusterId,
            wrapped_private_key=secondWrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=secondCsr,
        )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, secondWrapped)
        self.assertEqual(record.enrollment_csr_der, secondCsr)
        self.assertIsNone(record.certificate_der)
        self.assertEqual(record.created_at, before.created_at)
        self.assertGreaterEqual(record.updated_at, before.updated_at)

    async def test_replaceUnenrolledIdentityRefusesACertifiedRow(self) -> None:
        """The `certificate_der IS NULL` predicate is the whole safety argument.

        Once a certificate exists the cluster UUID is committed to that key at
        the Service Identity Manager, so overwriting the row would destroy the
        only key the cluster can ever authenticate with.
        """
        clusterId = uuid.uuid4()
        wrapped, csrDer = await self._async_enrolledIdentity(clusterId)
        _, replacementWrapped, replacementCsr = self._newIdentityMaterial(clusterId)

        with self.assertRaises(IdentityNotReplaceable):
            await self._store.async_replaceUnenrolledIdentity(
                cluster_id=clusterId,
                wrapped_private_key=replacementWrapped,
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=replacementCsr,
            )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, wrapped)
        self.assertEqual(record.enrollment_csr_der, csrDer)
        self.assertEqual(record.certificate_der, b"the-initial-certificate")

    async def test_replaceUnenrolledIdentityForAnUnknownClusterRaises(self) -> None:
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)
        with self.assertRaises(IdentityNotReplaceable):
            await self._store.async_replaceUnenrolledIdentity(
                cluster_id=clusterId,
                wrapped_private_key=wrapped,
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=csrDer,
            )
        self.assertIsNone(await self._store.async_loadIdentity(cluster_id=clusterId))

    async def test_aCertificateIsRefusedWhenTheRowWasReplacedMidEnrollment(
        self,
    ) -> None:
        """The write is predicated on the CSR, not just on the cluster.

        The race is real and the window is a network round trip wide. A
        Security Controller reads an unenrolled identity, finds the persisted
        bytes unusable, replaces them, and sends the new CSR; meanwhile another
        process for the same cluster does the same and replaces the row again.
        The first certificate then comes back for a CSR the row no longer
        carries.

        Keyed on `cluster_id` alone, that certificate lands on the new row: the
        row records a certificate over a key it does not hold, so it looks
        enrolled and can prove possession of nothing. Every later use fails far
        away from here -- a token that will not verify, a rotation refused --
        with nothing pointing back at this write.

        Predicated on the CSR bytes, the write matches nothing and says so. The
        replacement CSR has never been sent, so the cluster is still perfectly
        enrollable afterwards, which is asserted below.
        """
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)
        await self._store.async_createIdentity(
            cluster_id=clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )

        # The other process replaces the row while the certificate for `csrDer`
        # is in flight. A real replacement through the real store, not a patch.
        _, replacementWrapped, replacementCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_replaceUnenrolledIdentity(
            cluster_id=clusterId,
            wrapped_private_key=replacementWrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=replacementCsr,
        )
        self.assertNotEqual(csrDer, replacementCsr)

        with self.assertRaises(EnrollmentRowReplaced):
            await self._store.async_storeCertificate(
                cluster_id=clusterId,
                certificate_der=b"a-certificate-for-the-superseded-csr",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                enrollment_csr_der=csrDer,
            )

        # Nothing was written: the row still holds the replacement's key and
        # CSR, and is still uncertified.
        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertIsNone(record.certificate_der)
        self.assertEqual(record.wrapped_private_key, replacementWrapped)
        self.assertEqual(record.enrollment_csr_der, replacementCsr)

        # And the certificate for the CSR that *is* on the row still stores.
        await self._store.async_storeCertificate(
            cluster_id=clusterId,
            certificate_der=b"a-certificate-for-the-current-csr",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
            enrollment_csr_der=replacementCsr,
        )
        stored = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert stored is not None
        self.assertEqual(
            stored.certificate_der, b"a-certificate-for-the-current-csr"
        )

    async def test_storeCertificateForAnUnknownClusterRaises(self) -> None:
        with self.assertRaises(IdentityMissing):
            await self._store.async_storeCertificate(
                cluster_id=uuid.uuid4(),
                certificate_der=b"a-certificate-in-der-form",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                enrollment_csr_der=b"a-csr-no-row-carries",
            )

    # --------------------------------------------------------------- renewal

    async def test_replacementRoundTripsAndRejectsASecondRenewal(self) -> None:
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)

        self.assertIsNone(await self._store.async_loadReplacement(cluster_id=clusterId))

        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=csrDer,
        )

        record = await self._store.async_loadReplacement(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.cluster_id, clusterId)
        self.assertEqual(record.wrapped_private_key, wrapped)
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertEqual(record.csr_der, csrDer)
        self.assertIsNotNone(record.created_at.tzinfo)

        _, otherWrapped, otherCsr = self._newIdentityMaterial(clusterId)
        with self.assertRaises(ReplacementAlreadyExists):
            await self._store.async_createReplacement(
                cluster_id=clusterId,
                wrapped_private_key=otherWrapped,
                wrap_scheme=self._wrapper.scheme,
                csr_der=otherCsr,
            )

    async def test_aCheckViolationIsNotReportedAsARenewalRace(self) -> None:
        """A different constraint on the same table must not be misread.

        `ReplacementAlreadyExists` means "another renewal beat me to it", and
        the renewal loop treats it as a benign race. The table also carries a
        check constraint on `wrap_scheme`, so mapping every `IntegrityError` to
        that class would hide a defect that produces an unusable replacement
        row behind a message saying everything is fine.
        """
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)
        with self.assertRaises(IntegrityError) as caught:
            await self._store.async_createReplacement(
                cluster_id=clusterId,
                wrapped_private_key=wrapped,
                wrap_scheme="not-a-scheme-this-schema-allows",
                csr_der=csrDer,
            )
        self.assertNotIsInstance(caught.exception, ReplacementAlreadyExists)
        # And the row really was refused by the database, not by the store.
        self.assertIsNone(
            await self._store.async_loadReplacement(cluster_id=clusterId)
        )

    async def test_promoteReplacementMovesTheKeyOntoTheIdentityRow(self) -> None:
        clusterId = uuid.uuid4()
        await self._async_enrolledIdentity(clusterId)
        _, newWrapped, newCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=newWrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=newCsr,
        )

        renewedIssuedAt = _ISSUED_AT + datetime.timedelta(hours=36)
        renewedExpiresAt = renewedIssuedAt + datetime.timedelta(hours=72)
        await self._store.async_promoteReplacement(
            cluster_id=clusterId,
            certificate_der=b"the-renewed-certificate",
            issued_at=renewedIssuedAt,
            expires_at=renewedExpiresAt,
            csr_der=newCsr,
        )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, newWrapped)
        self.assertEqual(record.enrollment_csr_der, newCsr)
        self.assertEqual(record.certificate_der, b"the-renewed-certificate")
        self.assertEqual(record.certificate_issued_at, renewedIssuedAt)
        self.assertEqual(record.certificate_expires_at, renewedExpiresAt)
        self.assertIsNone(await self._store.async_loadReplacement(cluster_id=clusterId))

    async def test_promoteReplacementRefusesARowSwappedUnderTheRotation(
        self,
    ) -> None:
        """The replacement in flight was discarded and another created.

        Promotion copies the replacement row onto the identity, so keying it on
        the cluster alone would install *this* row's key under a certificate
        issued over the previous one -- an identity that cannot prove
        possession of anything. The CSR the rotation was issued for is part of
        the predicate, so the row that no longer carries it is not written to
        and the identity keeps the key and certificate it already had.
        """
        clusterId = uuid.uuid4()
        oldWrapped, oldCsr = await self._async_enrolledIdentity(clusterId)
        _, rotatingWrapped, rotatingCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=rotatingWrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=rotatingCsr,
        )

        # A peer discards the row in flight and creates its own.
        self.assertTrue(
            await self._store.async_deleteReplacement(cluster_id=clusterId)
        )
        _, peerWrapped, peerCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=peerWrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=peerCsr,
        )

        with self.assertRaises(ReplacementRowReplaced):
            await self._store.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=b"the-renewed-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                csr_der=rotatingCsr,
            )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, oldWrapped)
        self.assertEqual(record.enrollment_csr_der, oldCsr)
        self.assertEqual(record.certificate_der, b"the-initial-certificate")
        # The peer's row is untouched: it is the rotation in flight now.
        replacement = await self._store.async_loadReplacement(cluster_id=clusterId)
        assert replacement is not None
        self.assertEqual(replacement.csr_der, peerCsr)
        self.assertEqual(replacement.wrapped_private_key, peerWrapped)

    async def test_promoteReplacementWithoutAReplacementRaises(self) -> None:
        clusterId = uuid.uuid4()
        await self._async_enrolledIdentity(clusterId)

        with self.assertRaises(ReplacementMissing):
            await self._store.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=b"the-renewed-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                csr_der=b"a-csr-no-replacement-row-ever-carried",
            )

    async def test_promoteReplacementWithoutAnIdentityRaises(self) -> None:
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)
        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=csrDer,
        )

        with self.assertRaises(IdentityMissing):
            await self._store.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=b"the-renewed-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                csr_der=csrDer,
            )

    async def test_promoteReplacementIsAtomic(self) -> None:
        clusterId = uuid.uuid4()
        oldWrapped, oldCsr = await self._async_enrolledIdentity(clusterId)
        _, newWrapped, newCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=newWrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=newCsr,
        )

        failingStore = SecurityStore(
            session_maker=async_sessionmaker(
                self._engine,
                expire_on_commit=False,
                class_=_ReplacementDeleteRefusingSession,
            )
        )

        with self.assertRaises(RuntimeError):
            await failingStore.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=b"the-renewed-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                csr_der=newCsr,
            )

        record = await self._store.async_loadIdentity(cluster_id=clusterId)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, oldWrapped)
        self.assertEqual(record.enrollment_csr_der, oldCsr)
        self.assertEqual(record.certificate_der, b"the-initial-certificate")
        self.assertEqual(record.certificate_issued_at, _ISSUED_AT)

        replacement = await self._store.async_loadReplacement(cluster_id=clusterId)
        assert replacement is not None
        self.assertEqual(replacement.wrapped_private_key, newWrapped)
        self.assertEqual(replacement.csr_der, newCsr)

    # -------------------------------------------------- infrastructure keys

    async def test_infrastructureKeyUpsertAndCertificate(self) -> None:
        clusterId = uuid.uuid4()
        principal = flowServerPrincipal(clusterId)
        firstKey = generateOperationalKey()
        firstWrapped = self._wrapper.wrap(firstKey)

        self.assertIsNone(
            await self._store.async_loadInfrastructureIdentity(principal=principal)
        )

        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=firstWrapped,
            wrap_scheme=self._wrapper.scheme,
        )
        record = await self._store.async_loadInfrastructureIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.principal, principal)
        self.assertEqual(record.wrapped_private_key, firstWrapped)
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertIsNone(record.certificate_der)

        await self._store.async_storeInfrastructureCertificate(
            principal=principal,
            certificate_der=b"the-flow-server-certificate",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
        )
        record = await self._store.async_loadInfrastructureIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.certificate_der, b"the-flow-server-certificate")
        self.assertEqual(record.certificate_issued_at, _ISSUED_AT)
        self.assertEqual(record.certificate_expires_at, _EXPIRES_AT)
        self.assertGreaterEqual(record.updated_at, record.created_at)

    async def test_infrastructureKeyReplacementClearsTheOldCertificate(self) -> None:
        clusterId = uuid.uuid4()
        principal = flowServerPrincipal(clusterId)
        firstWrapped = self._wrapper.wrap(generateOperationalKey())
        secondWrapped = self._wrapper.wrap(generateOperationalKey())
        self.assertNotEqual(firstWrapped, secondWrapped)

        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=firstWrapped,
            wrap_scheme=self._wrapper.scheme,
        )
        await self._store.async_storeInfrastructureCertificate(
            principal=principal,
            certificate_der=b"the-flow-server-certificate",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
        )

        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=secondWrapped,
            wrap_scheme=self._wrapper.scheme,
        )

        record = await self._store.async_loadInfrastructureIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, secondWrapped)
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_issued_at)
        self.assertIsNone(record.certificate_expires_at)

    async def test_thePendingSlotFillsOnceAndSwapsInWithItsCertificate(self) -> None:
        """Design section 6, "Fresh-key renewal", against the real schema."""
        principal = flowServerPrincipal(uuid.uuid4())
        liveWrapped = self._wrapper.wrap(generateOperationalKey())
        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=liveWrapped,
            wrap_scheme=self._wrapper.scheme,
        )
        await self._store.async_storeInfrastructureCertificate(
            principal=principal,
            certificate_der=b"the-live-certificate",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
        )
        pendingWrapped = self._wrapper.wrap(generateOperationalKey())

        self.assertTrue(
            await self._store.async_fillInfrastructurePendingKey(
                principal=principal,
                wrapped_private_key=pendingWrapped,
                wrap_scheme=self._wrapper.scheme,
                csr_der=b"the-pending-csr",
            )
        )
        # A filled slot is a renewal in flight: never overwritten by a fill.
        self.assertFalse(
            await self._store.async_fillInfrastructurePendingKey(
                principal=principal,
                wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
                wrap_scheme=self._wrapper.scheme,
                csr_der=b"another-csr",
            )
        )
        filled = await self._store.async_loadInfrastructureIdentity(principal=principal)
        assert filled is not None
        self.assertEqual(filled.pending_wrapped_private_key, pendingWrapped)
        self.assertEqual(filled.pending_wrap_scheme, self._wrapper.scheme)
        self.assertEqual(filled.pending_csr_der, b"the-pending-csr")
        # The live key and certificate are untouched until the swap.
        self.assertEqual(filled.wrapped_private_key, liveWrapped)
        self.assertEqual(filled.certificate_der, b"the-live-certificate")

        with self.assertRaises(PendingKeyReplaced):
            await self._store.async_promoteInfrastructurePendingKey(
                principal=principal,
                csr_der=b"another-csr",
                certificate_der=b"the-renewed-certificate",
                issued_at=_EXPIRES_AT,
                expires_at=_EXPIRES_AT + datetime.timedelta(hours=72),
            )
        await self._store.async_promoteInfrastructurePendingKey(
            principal=principal,
            csr_der=b"the-pending-csr",
            certificate_der=b"the-renewed-certificate",
            issued_at=_EXPIRES_AT,
            expires_at=_EXPIRES_AT + datetime.timedelta(hours=72),
        )

        swapped = await self._store.async_loadInfrastructureIdentity(principal=principal)
        assert swapped is not None
        self.assertEqual(swapped.wrapped_private_key, pendingWrapped)
        self.assertEqual(swapped.wrap_scheme, self._wrapper.scheme)
        self.assertEqual(swapped.certificate_der, b"the-renewed-certificate")
        self.assertEqual(swapped.certificate_issued_at, _EXPIRES_AT)
        self.assertIsNone(swapped.pending_wrapped_private_key)
        self.assertIsNone(swapped.pending_wrap_scheme)
        self.assertIsNone(swapped.pending_csr_der)

    async def test_replacingThePendingSlotIsPredicatedOnItsCsr(self) -> None:
        principal = flowServerPrincipal(uuid.uuid4())
        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )
        await self._store.async_fillInfrastructurePendingKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
            csr_der=b"the-first-csr",
        )
        regenerated = self._wrapper.wrap(generateOperationalKey())

        self.assertFalse(
            await self._store.async_replaceInfrastructurePendingKey(
                principal=principal,
                previous_csr_der=b"not-the-slot",
                wrapped_private_key=regenerated,
                wrap_scheme=self._wrapper.scheme,
                csr_der=b"the-second-csr",
            )
        )
        self.assertTrue(
            await self._store.async_replaceInfrastructurePendingKey(
                principal=principal,
                previous_csr_der=b"the-first-csr",
                wrapped_private_key=regenerated,
                wrap_scheme=self._wrapper.scheme,
                csr_der=b"the-second-csr",
            )
        )
        record = await self._store.async_loadInfrastructureIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.pending_wrapped_private_key, regenerated)
        self.assertEqual(record.pending_csr_der, b"the-second-csr")

    async def test_infrastructureCertificateForAnUnknownPrincipalRaises(self) -> None:
        with self.assertRaises(IdentityMissing):
            await self._store.async_storeInfrastructureCertificate(
                principal=flowServerPrincipal(uuid.uuid4()),
                certificate_der=b"the-flow-server-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            )

    # ------------------------------------------------------------ log secrecy

    async def test_everyMutatingMethodAdvancesUpdatedAt(self) -> None:
        """`updated_at` must move for every write, or nothing can trust it.

        One test rather than one per method on purpose: the property is that
        *no* mutating path forgets `updated_at=func.now()`, and a per-method
        test proves that only for the methods somebody remembered to write one
        for. Each step reads the row, calls one method, and reads again;
        `func.now()` is the transaction's start time in PostgreSQL, so
        successive transactions are strictly ordered.

        The two inserts are absent because there is no earlier `updated_at` to
        advance from, and `async_deleteReplacement` because the row it touches
        is gone afterwards.
        """
        clusterId = uuid.uuid4()
        _, wrapped, csrDer = self._newIdentityMaterial(clusterId)
        await self._store.async_createIdentity(
            cluster_id=clusterId,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )

        _, replacementWrapped, replacementCsr = self._newIdentityMaterial(clusterId)
        await self._async_assertIdentityAdvances(
            clusterId,
            "async_replaceUnenrolledIdentity",
            lambda: self._store.async_replaceUnenrolledIdentity(
                cluster_id=clusterId,
                wrapped_private_key=replacementWrapped,
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=replacementCsr,
            ),
        )
        await self._async_assertIdentityAdvances(
            clusterId,
            "async_storeCertificate",
            lambda: self._store.async_storeCertificate(
                cluster_id=clusterId,
                certificate_der=b"the-initial-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                enrollment_csr_der=replacementCsr,
            ),
        )

        _, rotationWrapped, rotationCsr = self._newIdentityMaterial(clusterId)
        await self._store.async_createReplacement(
            cluster_id=clusterId,
            wrapped_private_key=rotationWrapped,
            wrap_scheme=self._wrapper.scheme,
            csr_der=rotationCsr,
        )
        await self._async_assertIdentityAdvances(
            clusterId,
            "async_promoteReplacement",
            lambda: self._store.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=b"the-rotated-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                csr_der=rotationCsr,
            ),
        )

        principal = flowServerPrincipal(clusterId)
        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )
        await self._async_assertInfrastructureAdvances(
            principal,
            "async_upsertInfrastructureKey",
            lambda: self._store.async_upsertInfrastructureKey(
                principal=principal,
                wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
                wrap_scheme=self._wrapper.scheme,
            ),
        )
        await self._async_assertInfrastructureAdvances(
            principal,
            "async_storeInfrastructureCertificate",
            lambda: self._store.async_storeInfrastructureCertificate(
                principal=principal,
                certificate_der=b"the-flow-server-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            ),
        )
        await self._async_assertInfrastructureAdvances(
            principal,
            "async_fillInfrastructurePendingKey",
            lambda: self._store.async_fillInfrastructurePendingKey(
                principal=principal,
                wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
                wrap_scheme=self._wrapper.scheme,
                csr_der=b"the-pending-csr",
            ),
        )
        await self._async_assertInfrastructureAdvances(
            principal,
            "async_replaceInfrastructurePendingKey",
            lambda: self._store.async_replaceInfrastructurePendingKey(
                principal=principal,
                previous_csr_der=b"the-pending-csr",
                wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
                wrap_scheme=self._wrapper.scheme,
                csr_der=b"the-regenerated-csr",
            ),
        )
        await self._async_assertInfrastructureAdvances(
            principal,
            "async_promoteInfrastructurePendingKey",
            lambda: self._store.async_promoteInfrastructurePendingKey(
                principal=principal,
                csr_der=b"the-regenerated-csr",
                certificate_der=b"the-renewed-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            ),
        )

    async def _async_assertIdentityAdvances(
        self, cluster_id: uuid.UUID, method_name: str, call
    ) -> None:
        before = await self._store.async_loadIdentity(cluster_id=cluster_id)
        assert before is not None
        await call()
        after = await self._store.async_loadIdentity(cluster_id=cluster_id)
        assert after is not None
        self.assertGreater(
            after.updated_at,
            before.updated_at,
            f"{method_name} left updated_at at {before.updated_at}",
        )

    async def _async_assertInfrastructureAdvances(
        self, principal: str, method_name: str, call
    ) -> None:
        before = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        assert before is not None
        await call()
        after = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        assert after is not None
        self.assertGreater(
            after.updated_at,
            before.updated_at,
            f"{method_name} left updated_at at {before.updated_at}",
        )

    async def test_storeLogsNoKeyMaterial(self) -> None:
        clusterId = uuid.uuid4()
        key = generateOperationalKey()
        wrapped = self._wrapper.wrap(key)
        csrDer = buildCsr(
            private_key=key, subject_principal=securityControllerPrincipal(clusterId)
        )
        replacementKey = generateOperationalKey()
        replacementWrapped = self._wrapper.wrap(replacementKey)
        replacementCsr = buildCsr(
            private_key=replacementKey,
            subject_principal=securityControllerPrincipal(clusterId),
        )

        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
        rootLogger = logging.getLogger()
        rootLogger.addHandler(handler)
        try:
            await self._store.async_createIdentity(
                cluster_id=clusterId,
                wrapped_private_key=wrapped,
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=csrDer,
            )
            await self._store.async_storeCertificate(
                cluster_id=clusterId,
                certificate_der=b"the-initial-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                enrollment_csr_der=csrDer,
            )
            await self._store.async_createReplacement(
                cluster_id=clusterId,
                wrapped_private_key=replacementWrapped,
                wrap_scheme=self._wrapper.scheme,
                csr_der=replacementCsr,
            )
            await self._store.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=b"the-renewed-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
                csr_der=replacementCsr,
            )
            await self._store.async_upsertInfrastructureKey(
                principal=flowServerPrincipal(clusterId),
                wrapped_private_key=replacementWrapped,
                wrap_scheme=self._wrapper.scheme,
            )
        finally:
            rootLogger.removeHandler(handler)

        self.assertTrue(handler.lines, "expected the store to log at INFO")
        self.assertTrue(
            any(str(clusterId) in line for line in handler.lines),
            "expected the cluster id in the store's INFO logs",
        )

        secrets: list[bytes] = [
            key.private_bytes_raw(),
            replacementKey.private_bytes_raw(),
            wrapped,
            replacementWrapped,
            csrDer,
            replacementCsr,
        ]
        for line in handler.lines:
            lineBytes = line.encode("utf-8", "replace")
            for secret in secrets:
                self.assertNotIn(secret, lineBytes)
                self.assertNotIn(secret.hex(), line)
                self.assertNotIn(base64.b64encode(secret).decode(), line)

    # -------------------------------------------------------- origin identity

    async def _async_newOrigin(self, cluster_id: uuid.UUID) -> str:
        """Persist a PENDING origin key exactly as the origin pull does."""
        key = generateOriginKey()
        csrDer = buildOriginCsr(
            private_key=key, hostname=originHostname(cluster_id, "lumesof.dev")
        )
        csrHash = originCsrHash(csrDer)
        await self._store.async_createOriginIdentity(
            csr_hash=csrHash,
            cluster_id=cluster_id,
            wrapped_private_key=self._wrapper.wrapPkcs8(key),
            wrap_scheme=self._wrapper.PKCS8_SCHEME,
            key_algorithm="EC_P256",
            csr_der=csrDer,
        )
        return csrHash

    async def _async_originRow(self, cluster_id: uuid.UUID, csr_hash: str):
        rows = await self._store.async_loadOriginIdentities(cluster_id=cluster_id)
        return next((row for row in rows if row.csr_hash == csr_hash), None)

    async def _async_installOrigin(self, cluster_id: uuid.UUID) -> str:
        csrHash = await self._async_newOrigin(cluster_id)
        await self._store.async_markOriginSubmitted(csr_hash=csrHash, submitted_at=_ISSUED_AT)
        await self._store.async_storeOriginChain(
            csr_hash=csrHash, chain_pem="chain", issued_at=_ISSUED_AT, expires_at=_EXPIRES_AT
        )
        await self._store.async_markOriginInstalled(
            csr_hash=csrHash, installed_at=_ISSUED_AT
        )
        return csrHash

    async def test_originRowsWalkPendingIssuedInstalledRetired(self) -> None:
        clusterId = uuid.uuid4()
        first = await self._async_newOrigin(clusterId)
        row = await self._async_originRow(clusterId, first)
        self.assertEqual(row.state, "PENDING")
        self.assertIsNone(row.submitted_at)
        self.assertEqual(row.wrap_scheme, "cluster-secret-aes256gcm-pkcs8-v1")

        await self._store.async_markOriginSubmitted(csr_hash=first, submitted_at=_ISSUED_AT)
        submitted = await self._async_originRow(clusterId, first)
        self.assertEqual(submitted.submitted_at, _ISSUED_AT)
        self.assertGreater(submitted.updated_at, row.updated_at)

        await self._store.async_storeOriginChain(
            csr_hash=first, chain_pem="chain-1", issued_at=_ISSUED_AT, expires_at=_EXPIRES_AT
        )
        issued = await self._async_originRow(clusterId, first)
        self.assertEqual((issued.state, issued.chain_pem), ("ISSUED", "chain-1"))
        self.assertEqual(issued.certificate_expires_at, _EXPIRES_AT)
        self.assertGreater(issued.updated_at, submitted.updated_at)
        # A chain is stored only on a PENDING row.
        with self.assertRaises(OriginIdentityMissing):
            await self._store.async_storeOriginChain(
                csr_hash=first, chain_pem="again", issued_at=_ISSUED_AT, expires_at=_EXPIRES_AT
            )

        await self._store.async_markOriginInstalled(csr_hash=first, installed_at=_ISSUED_AT)
        installed = await self._async_originRow(clusterId, first)
        self.assertEqual(installed.state, "INSTALLED")
        self.assertEqual(installed.installed_at, _ISSUED_AT)
        self.assertGreater(installed.updated_at, issued.updated_at)
        # An INSTALLED row is not marked installed again.
        with self.assertRaises(OriginIdentityMissing):
            await self._store.async_markOriginInstalled(csr_hash=first, installed_at=_EXPIRES_AT)

        # The renewal: a second key installed retires the first in one step.
        second = await self._async_newOrigin(clusterId)
        await self._store.async_markOriginSubmitted(csr_hash=second, submitted_at=_ISSUED_AT)
        await self._store.async_storeOriginChain(
            csr_hash=second, chain_pem="chain-2", issued_at=_ISSUED_AT, expires_at=_EXPIRES_AT
        )
        await self._store.async_markOriginInstalled(
            csr_hash=second, installed_at=_EXPIRES_AT
        )
        states = {
            row.csr_hash: row.state
            for row in await self._store.async_loadOriginIdentities(cluster_id=clusterId)
        }
        self.assertEqual(states, {first: "RETIRED", second: "INSTALLED"})
        retired = await self._async_originRow(clusterId, first)
        self.assertEqual(retired.chain_pem, "chain-1")
        self.assertGreater(retired.updated_at, installed.updated_at)
        # Neither a PENDING nor a RETIRED row can be marked installed.
        with self.assertRaises(OriginIdentityMissing):
            await self._store.async_markOriginInstalled(csr_hash=first, installed_at=_EXPIRES_AT)

        # Discard deletes in-flight rows only: never the installed or retired.
        self.assertFalse(await self._store.async_discardOriginIdentity(csr_hash=second))
        self.assertFalse(await self._store.async_discardOriginIdentity(csr_hash=first))
        third = await self._async_newOrigin(clusterId)
        self.assertTrue(await self._store.async_discardOriginIdentity(csr_hash=third))
        self.assertIsNone(await self._async_originRow(clusterId, third))

        # Retired rows go once their certificate has expired, and only they.
        self.assertEqual(
            await self._store.async_deleteRetiredOriginIdentities(before=_EXPIRES_AT), 0
        )
        self.assertEqual(
            await self._store.async_deleteRetiredOriginIdentities(
                before=_EXPIRES_AT + datetime.timedelta(seconds=1)
            ),
            1,
        )
        remaining = await self._store.async_loadOriginIdentities(cluster_id=clusterId)
        self.assertEqual([(row.csr_hash, row.state) for row in remaining], [(second, "INSTALLED")])

    async def test_atMostOneOriginKeyInFlightPerCluster(self) -> None:
        clusterId = uuid.uuid4()
        pending = await self._async_newOrigin(clusterId)
        with self.assertRaises(OriginIdentityInFlight):
            await self._async_newOrigin(clusterId)
        # ISSUED is in flight too.
        await self._store.async_storeOriginChain(
            csr_hash=pending, chain_pem="chain", issued_at=_ISSUED_AT, expires_at=_EXPIRES_AT
        )
        with self.assertRaises(OriginIdentityInFlight):
            await self._async_newOrigin(clusterId)
        # Another cluster is unaffected, and an installed key does not count.
        await self._async_newOrigin(uuid.uuid4())
        await self._store.async_markOriginInstalled(
            csr_hash=pending, installed_at=_ISSUED_AT
        )
        await self._async_newOrigin(clusterId)
        self.assertEqual(
            sorted(row.state for row in await self._store.async_loadOriginIdentities(cluster_id=clusterId)),
            ["INSTALLED", "PENDING"],
        )

    async def test_atMostOneInstalledOriginKeyPerCluster(self) -> None:
        """The install retires the previous INSTALLED row first; without that,
        the one-INSTALLED index refuses the promotion and nothing changes."""
        clusterId = uuid.uuid4()
        first = await self._async_installOrigin(clusterId)
        second = await self._async_installOrigin(clusterId)
        rows = await self._store.async_loadOriginIdentities(cluster_id=clusterId)
        self.assertEqual(
            [(row.csr_hash, row.state) for row in rows], [(first, "RETIRED"), (second, "INSTALLED")]
        )
        # The index itself: writing a second INSTALLED row directly is refused.
        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with session.begin():
                    await session.execute(
                        update(TabOriginIdentities)
                        .where(TabOriginIdentities.csr_hash == first)
                        .values(state="INSTALLED")
                    )

    async def test_retireInstalledOriginIdentityRetiresOnlyThatClustersInstalledRow(self) -> None:
        clusterId = uuid.uuid4()
        otherCluster = uuid.uuid4()
        # No INSTALLED row: nothing to retire.
        self.assertFalse(await self._store.async_retireInstalledOriginIdentity(cluster_id=clusterId))

        installed = await self._async_installOrigin(clusterId)
        otherInstalled = await self._async_installOrigin(otherCluster)
        pending = await self._async_newOrigin(clusterId)
        before = await self._async_originRow(clusterId, installed)
        pendingBefore = await self._async_originRow(clusterId, pending)

        self.assertTrue(await self._store.async_retireInstalledOriginIdentity(cluster_id=clusterId))
        retired = await self._async_originRow(clusterId, installed)
        self.assertEqual(retired.state, "RETIRED")
        # It keeps its chain, so the CHECK holds and the expiry reaper finds it.
        self.assertEqual(retired.chain_pem, "chain")
        self.assertEqual(retired.certificate_expires_at, _EXPIRES_AT)
        self.assertGreater(retired.updated_at, before.updated_at)
        # The in-flight row and the other cluster's installed row are untouched.
        self.assertEqual(await self._async_originRow(clusterId, pending), pendingBefore)
        self.assertEqual((await self._async_originRow(otherCluster, otherInstalled)).state, "INSTALLED")
        # Once retired there is no INSTALLED row left to retire.
        self.assertFalse(await self._store.async_retireInstalledOriginIdentity(cluster_id=clusterId))

        self.assertEqual(
            await self._store.async_deleteRetiredOriginIdentities(
                before=_EXPIRES_AT + datetime.timedelta(seconds=1)
            ),
            1,
        )
        self.assertIsNone(await self._async_originRow(clusterId, installed))

    # ----------------------------------------------------------------- helper

    async def _async_enrolledIdentity(
        self, cluster_id: uuid.UUID
    ) -> tuple[bytes, bytes]:
        """Create an identity and certify it. Returns its wrapped key and CSR."""
        _, wrapped, csrDer = self._newIdentityMaterial(cluster_id)
        await self._store.async_createIdentity(
            cluster_id=cluster_id,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )
        await self._store.async_storeCertificate(
            cluster_id=cluster_id,
            certificate_der=b"the-initial-certificate",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
            enrollment_csr_der=csrDer,
        )
        return wrapped, csrDer


if __name__ == "__main__":
    unittest.main()
