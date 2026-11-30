from __future__ import annotations

import asyncio
import datetime
import hashlib
import logging
import os
import secrets
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid

import asyncpg
from python.runfiles import Runfiles
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.security_controller import db_orm_models
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabAdmittedCapabilityTokens,
    TabInfrastructureIdentities,
    TabOriginIdentities,
    TabReleasedIdentityNamespaces,
    TabTokenIdentityReferences,
    TabSecurityControllerIdentity,
    TabSecurityControllerReplacement,
    TabWorkloadIdentities,
)


logger = logging.getLogger(__name__)

WRAP_SCHEME = "cluster-secret-aes256gcm-v1"
#: The origin key is EC P-256, wrapped as PKCS#8 DER (design §5, §6.1).
ORIGIN_WRAP_SCHEME = "cluster-secret-aes256gcm-pkcs8-v1"
ORIGIN_KEY_ALGORITHM = "EC_P256"
_UNIQUE_VIOLATION = "23505"
_CHECK_VIOLATION = "23514"
#: The states whose rows carry a chain and both leaf timestamps.
_CERTIFIED_STATES = ("ISSUED", "INSTALLED", "RETIRED")

#: The migration that renames `tab_service_identities` and its objects in place
#: (renamed in place by #6956).
RENAME_MIGRATION = "20261012210347.sql"

#: The documented rollback of `RENAME_MIGRATION`, for an operator who must
#: return a cluster to pre-rename Security Controller code: the inverse of each
#: RENAME, then the revision row Atlas recorded for it. Kept here so the test
#: below proves the exact statements the operator note gives.
ROLLBACK_STATEMENTS = (
    'ALTER TABLE "public"."tab_workload_identities" RENAME CONSTRAINT '
    '"chk__workload_identities__wrap_scheme" TO "chk__service_identities__wrap_scheme"',
    'ALTER INDEX "public"."tab_workload_identities_namespace_name_uk" '
    'RENAME TO "tab_service_identities_namespace_name_uk"',
    'ALTER INDEX "public"."tab_workload_identities_pkey" RENAME TO "tab_service_identities_pkey"',
    'ALTER TABLE "public"."tab_workload_identities" RENAME TO "tab_service_identities"',
    # The rename migration rewrote the table comment; restore the pre-rename
    # text so a rolled-back database shows no schema drift.
    'COMMENT ON TABLE "public"."tab_service_identities" IS '
    "\'One row per workload service identity the cluster has admitted, holding its wrapped key, certificate, namespace and ServiceAccount names, and idle-since time. Every UPDATE must set updated_at = now(); the store layer is the only writer.\'",
    'DELETE FROM "atlas_schema_revisions"."atlas_schema_revisions" '
    'WHERE "version" = \'20261012210347\'',
)


class SecurityControllerInmemoryDbOrmTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

        self._tmpDir = tempfile.TemporaryDirectory(prefix="security_controller_inmemory_db_orm_test_")
        self._socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self._socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverOutput: list[str] = []

        self._serverProcess = self._startDbServer()

        # PostgreSQL: the dialect is postgresql+asyncpg and initdb creates the
        # superuser as "postgres", not CockroachDB's "root". The host is the
        # public proxy socket directory this test owns, not the server's
        # internal one, so the URL is built here rather than read off the
        # fixture.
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
        self._sessionMaker = async_sessionmaker(self._engine, expire_on_commit=False, class_=AsyncSession)

        await self.async_waitForDbReady()

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    def _allocateFreePort(self) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    def _resolveDbServerBinary(self) -> str:
        relpath = "_main/lumecode/crdb/schemas/security_controller/security_controller_inmemory_db_server"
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
                "lumecode/crdb/schemas/security_controller/security_controller_inmemory_db_server",
            )
            if os.path.exists(candidate):
                return candidate

        raise RuntimeError("could not resolve security_controller_inmemory_db_server binary from runfiles")

    def _startDbServer(self) -> subprocess.Popen[str]:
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
                    await session.execute(select(TabSecurityControllerIdentity.cluster_id).limit(1))
                    await session.execute(select(TabSecurityControllerReplacement.cluster_id).limit(1))
                    await session.execute(select(TabInfrastructureIdentities.principal).limit(1))
                    await session.execute(select(TabWorkloadIdentities.principal).limit(1))
                    await session.execute(select(TabTokenIdentityReferences.token_id).limit(1))
                    await session.execute(select(TabAdmittedCapabilityTokens.token_id).limit(1))
                    await session.execute(select(TabOriginIdentities.csr_hash).limit(1))
                return
            except Exception as exc:
                lastError = exc

            await asyncio.sleep(self._startupPollS)

        outputTail = "".join(self._serverOutput[-120:])
        raise RuntimeError(
            f"timed out waiting for security_controller in-memory DB readiness over UDS. "
            f"Last error: {lastError}\nRecent output:\n{outputTail}"
        )

    async def test_identityRowRoundTripsEveryColumn(self) -> None:
        clusterId = uuid.uuid4()
        wrappedPrivateKey = secrets.token_bytes(64)
        enrollmentCsrDer = secrets.token_bytes(300)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabSecurityControllerIdentity(
                        cluster_id=clusterId,
                        wrapped_private_key=wrappedPrivateKey,
                        wrap_scheme=WRAP_SCHEME,
                        enrollment_csr_der=enrollmentCsrDer,
                        certificate_der=None,
                    )
                )

        async with self._sessionMaker() as session:
            fetched = (
                await session.execute(
                    select(TabSecurityControllerIdentity).where(
                        TabSecurityControllerIdentity.cluster_id == clusterId
                    )
                )
            ).scalar_one()

        self.assertEqual(fetched.cluster_id, clusterId)
        self.assertEqual(fetched.wrapped_private_key, wrappedPrivateKey)
        self.assertEqual(fetched.wrap_scheme, WRAP_SCHEME)
        self.assertEqual(fetched.enrollment_csr_der, enrollmentCsrDer)
        self.assertIsNone(fetched.certificate_der)
        self.assertIsNone(fetched.certificate_issued_at)
        self.assertIsNone(fetched.certificate_expires_at)

        # created_at and updated_at come from the column defaults, not the test.
        self.assertIsNotNone(fetched.created_at)
        self.assertIsNotNone(fetched.updated_at)
        self.assertIsNotNone(fetched.created_at.tzinfo)
        self.assertIsNotNone(fetched.updated_at.tzinfo)

    async def test_duplicateClusterIdIsRejected(self) -> None:
        clusterId = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabSecurityControllerIdentity(
                        cluster_id=clusterId,
                        wrapped_private_key=secrets.token_bytes(64),
                        wrap_scheme=WRAP_SCHEME,
                        enrollment_csr_der=secrets.token_bytes(300),
                        certificate_der=None,
                    )
                )

        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txContext.session.add(
                        TabSecurityControllerIdentity(
                            cluster_id=clusterId,
                            wrapped_private_key=secrets.token_bytes(64),
                            wrap_scheme=WRAP_SCHEME,
                            enrollment_csr_der=secrets.token_bytes(300),
                            certificate_der=None,
                        )
                    )

    async def test_unknownWrapSchemeIsRejected(self) -> None:
        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txContext.session.add(
                        TabSecurityControllerIdentity(
                            cluster_id=uuid.uuid4(),
                            wrapped_private_key=secrets.token_bytes(64),
                            wrap_scheme="not-a-scheme",
                            enrollment_csr_der=secrets.token_bytes(300),
                            certificate_der=None,
                        )
                    )

    async def test_infrastructureIdentityWrapSchemeIsConstrained(self) -> None:
        rejectedPrincipal = "service:flow-server@rejected-cluster.lumesof.dev"
        acceptedPrincipal = "service:flow-server@accepted-cluster.lumesof.dev"

        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txContext.session.add(
                        TabInfrastructureIdentities(
                            principal=rejectedPrincipal,
                            wrapped_private_key=secrets.token_bytes(64),
                            wrap_scheme="other",
                        )
                    )

        async with self._sessionMaker() as session:
            rejected = (
                await session.execute(
                    select(TabInfrastructureIdentities).where(
                        TabInfrastructureIdentities.principal == rejectedPrincipal
                    )
                )
            ).scalar_one_or_none()
        self.assertIsNone(rejected)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabInfrastructureIdentities(
                        principal=acceptedPrincipal,
                        wrapped_private_key=secrets.token_bytes(64),
                        wrap_scheme=WRAP_SCHEME,
                    )
                )

        async with self._sessionMaker() as session:
            accepted = (
                await session.execute(
                    select(TabInfrastructureIdentities).where(
                        TabInfrastructureIdentities.principal == acceptedPrincipal
                    )
                )
            ).scalar_one()
        self.assertEqual(accepted.wrap_scheme, WRAP_SCHEME)

    async def test_replacementWrapSchemeIsConstrained(self) -> None:
        rejectedClusterId = uuid.uuid4()
        acceptedClusterId = uuid.uuid4()

        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txContext.session.add(
                        TabSecurityControllerReplacement(
                            cluster_id=rejectedClusterId,
                            wrapped_private_key=secrets.token_bytes(64),
                            wrap_scheme="other",
                            csr_der=secrets.token_bytes(300),
                        )
                    )

        async with self._sessionMaker() as session:
            rejected = (
                await session.execute(
                    select(TabSecurityControllerReplacement).where(
                        TabSecurityControllerReplacement.cluster_id == rejectedClusterId
                    )
                )
            ).scalar_one_or_none()
        self.assertIsNone(rejected)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabSecurityControllerReplacement(
                        cluster_id=acceptedClusterId,
                        wrapped_private_key=secrets.token_bytes(64),
                        wrap_scheme=WRAP_SCHEME,
                        csr_der=secrets.token_bytes(300),
                    )
                )

        async with self._sessionMaker() as session:
            accepted = (
                await session.execute(
                    select(TabSecurityControllerReplacement).where(
                        TabSecurityControllerReplacement.cluster_id == acceptedClusterId
                    )
                )
            ).scalar_one()
        self.assertEqual(accepted.wrap_scheme, WRAP_SCHEME)

    async def test_replacementAndInfrastructureRowsRoundTrip(self) -> None:
        clusterId = uuid.uuid4()
        replacementKey = secrets.token_bytes(64)
        csrDer = secrets.token_bytes(300)

        principal = f"service:flow-server@{clusterId}-cluster.lumesof.dev"
        infrastructureKey = secrets.token_bytes(64)
        certificateDer = secrets.token_bytes(512)
        issuedAt = datetime.datetime(2026, 9, 6, 12, 0, 0, tzinfo=datetime.timezone.utc)
        expiresAt = issuedAt + datetime.timedelta(hours=72)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(
                    TabSecurityControllerReplacement(
                        cluster_id=clusterId,
                        wrapped_private_key=replacementKey,
                        wrap_scheme=WRAP_SCHEME,
                        csr_der=csrDer,
                    )
                )
                txSession.add(
                    TabInfrastructureIdentities(
                        principal=principal,
                        wrapped_private_key=infrastructureKey,
                        wrap_scheme=WRAP_SCHEME,
                        certificate_der=certificateDer,
                        certificate_issued_at=issuedAt,
                        certificate_expires_at=expiresAt,
                    )
                )

        async with self._sessionMaker() as session:
            fetchedReplacement = (
                await session.execute(
                    select(TabSecurityControllerReplacement).where(
                        TabSecurityControllerReplacement.cluster_id == clusterId
                    )
                )
            ).scalar_one()
            fetchedInfrastructure = (
                await session.execute(
                    select(TabInfrastructureIdentities).where(
                        TabInfrastructureIdentities.principal == principal
                    )
                )
            ).scalar_one()

        self.assertEqual(fetchedReplacement.cluster_id, clusterId)
        self.assertEqual(fetchedReplacement.wrapped_private_key, replacementKey)
        self.assertEqual(fetchedReplacement.wrap_scheme, WRAP_SCHEME)
        self.assertEqual(fetchedReplacement.csr_der, csrDer)
        self.assertIsNotNone(fetchedReplacement.created_at)
        self.assertIsNotNone(fetchedReplacement.created_at.tzinfo)

        self.assertEqual(fetchedInfrastructure.principal, principal)
        self.assertEqual(fetchedInfrastructure.wrapped_private_key, infrastructureKey)
        self.assertEqual(fetchedInfrastructure.wrap_scheme, WRAP_SCHEME)
        self.assertEqual(fetchedInfrastructure.certificate_der, certificateDer)
        self.assertEqual(fetchedInfrastructure.certificate_issued_at, issuedAt)
        self.assertEqual(fetchedInfrastructure.certificate_expires_at, expiresAt)
        self.assertIsNotNone(fetchedInfrastructure.created_at)
        self.assertIsNotNone(fetchedInfrastructure.updated_at)

    async def test_thePendingKeySlotIsEmptyUntilFilledAndClearsAfterTheSwap(self) -> None:
        """Fresh-key renewal (design section 6) on both identity tables: a row
        starts with an empty pending slot; the fresh key, its wrap scheme and its
        CSR are persisted in the slot; the swap moves the pending key into the
        row's key and clears the slot in one write."""
        clusterId = uuid.uuid4()
        infrastructurePrincipal = f"service:image-puller@{clusterId}-cluster.lumesof.dev"
        workloadPrincipal = self._serviceIdentityPrincipal()
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabInfrastructureIdentities(
                        principal=infrastructurePrincipal,
                        wrapped_private_key=secrets.token_bytes(64),
                        wrap_scheme=WRAP_SCHEME,
                    )
                )
        await self._async_addServiceIdentity(
            principal=workloadPrincipal, namespaceName=f"lumesof-id-{uuid.uuid4().hex[:12]}"
        )

        for table, principal in (
            (TabInfrastructureIdentities, infrastructurePrincipal),
            (TabWorkloadIdentities, workloadPrincipal),
        ):
            with self.subTest(table=table.__tablename__):
                async with self._sessionMaker() as session:
                    fresh = (
                        await session.execute(select(table).where(table.principal == principal))
                    ).scalar_one()
                self.assertIsNone(fresh.pending_wrapped_private_key)
                self.assertIsNone(fresh.pending_wrap_scheme)
                self.assertIsNone(fresh.pending_csr_der)

                prefix = "infrastructure_identities" if table is TabInfrastructureIdentities else "workload_identities"
                for refused, values, constraint in (
                    (
                        "unknown pending wrap scheme",
                        {
                            "pending_wrapped_private_key": secrets.token_bytes(64),
                            "pending_wrap_scheme": "not-a-scheme",
                            "pending_csr_der": secrets.token_bytes(300),
                        },
                        f"chk__{prefix}__pending_wrap_scheme",
                    ),
                    (
                        "pending key without scheme or CSR",
                        {"pending_wrapped_private_key": secrets.token_bytes(64)},
                        f"chk__{prefix}__pending_slot_complete",
                    ),
                    (
                        "pending key and scheme without CSR",
                        {
                            "pending_wrapped_private_key": secrets.token_bytes(64),
                            "pending_wrap_scheme": WRAP_SCHEME,
                        },
                        f"chk__{prefix}__pending_slot_complete",
                    ),
                ):
                    with self.subTest(table=table.__tablename__, refused=refused):
                        with self.assertRaises(IntegrityError) as raised:
                            async with self._sessionMaker() as session:
                                async with sqldb_utils.async_transactionContext(
                                    existing_session=session
                                ) as txContext:
                                    await txContext.session.execute(
                                        update(table).where(table.principal == principal).values(**values)
                                    )
                        self._assertRefusedBy(raised.exception, sqlstate=_CHECK_VIOLATION, constraint=constraint)

                pendingKey = secrets.token_bytes(64)
                pendingCsr = secrets.token_bytes(300)
                async with self._sessionMaker() as session:
                    async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                        await txContext.session.execute(
                            update(table)
                            .where(table.principal == principal)
                            .values(
                                pending_wrapped_private_key=pendingKey,
                                pending_wrap_scheme=WRAP_SCHEME,
                                pending_csr_der=pendingCsr,
                                updated_at=func.now(),
                            )
                        )
                async with self._sessionMaker() as session:
                    filled = (
                        await session.execute(select(table).where(table.principal == principal))
                    ).scalar_one()
                logger.info(f"{table.__tablename__}: pending slot filled for {principal}")
                self.assertEqual(filled.pending_wrapped_private_key, pendingKey)
                self.assertEqual(filled.pending_wrap_scheme, WRAP_SCHEME)
                self.assertEqual(filled.pending_csr_der, pendingCsr)
                self.assertNotEqual(filled.wrapped_private_key, pendingKey)

                certificateDer = secrets.token_bytes(512)
                async with self._sessionMaker() as session:
                    async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                        await txContext.session.execute(
                            update(table)
                            .where(table.principal == principal)
                            .values(
                                wrapped_private_key=table.pending_wrapped_private_key,
                                wrap_scheme=table.pending_wrap_scheme,
                                certificate_der=certificateDer,
                                pending_wrapped_private_key=None,
                                pending_wrap_scheme=None,
                                pending_csr_der=None,
                                updated_at=func.now(),
                            )
                        )
                async with self._sessionMaker() as session:
                    swapped = (
                        await session.execute(select(table).where(table.principal == principal))
                    ).scalar_one()
                self.assertEqual(swapped.wrapped_private_key, pendingKey)
                self.assertEqual(swapped.wrap_scheme, WRAP_SCHEME)
                self.assertEqual(swapped.certificate_der, certificateDer)
                self.assertIsNone(swapped.pending_wrapped_private_key)
                self.assertIsNone(swapped.pending_wrap_scheme)
                self.assertIsNone(swapped.pending_csr_der)

    def _serviceIdentityPrincipal(self) -> str:
        return f"service:{uuid.uuid4().hex[:12]}@{uuid.uuid4()}-workloads.lumesof.dev"

    async def _async_addServiceIdentity(
        self,
        *,
        principal: str,
        namespaceName: str,
        serviceAccountName: str = "lumesof-operator",
        wrapScheme: str = WRAP_SCHEME,
    ) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabWorkloadIdentities(
                        principal=principal,
                        namespace_name=namespaceName,
                        service_account_name=serviceAccountName,
                        wrapped_private_key=secrets.token_bytes(64),
                        wrap_scheme=wrapScheme,
                    )
                )

    async def _async_addTokenReference(self, *, tokenId: uuid.UUID, principal: str) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(TabTokenIdentityReferences(token_id=tokenId, principal=principal))

    async def test_serviceIdentityRowRoundTripsEveryColumn(self) -> None:
        principal = self._serviceIdentityPrincipal()
        namespaceName = f"lumesof-id-{uuid.uuid4().hex[:12]}"
        serviceAccountName = "lumesof-operator"
        wrappedPrivateKey = secrets.token_bytes(64)
        certificateDer = secrets.token_bytes(512)
        issuedAt = datetime.datetime(2026, 9, 7, 9, 0, 0, tzinfo=datetime.timezone.utc)
        expiresAt = issuedAt + datetime.timedelta(hours=6)
        unreferencedSince = issuedAt + datetime.timedelta(minutes=30)
        identityUuid = uuid.uuid4()
        incarnationEndedAt = issuedAt + datetime.timedelta(hours=1)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabWorkloadIdentities(
                        principal=principal,
                        namespace_name=namespaceName,
                        service_account_name=serviceAccountName,
                        wrapped_private_key=wrappedPrivateKey,
                        wrap_scheme=WRAP_SCHEME,
                        certificate_der=certificateDer,
                        certificate_issued_at=issuedAt,
                        certificate_expires_at=expiresAt,
                        kubernetes_objects_ready=True,
                        unreferenced_since=unreferencedSince,
                        identity_uuid=identityUuid,
                        incarnation_ended_at=incarnationEndedAt,
                    )
                )

        async with self._sessionMaker() as session:
            fetched = (
                await session.execute(
                    select(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                )
            ).scalar_one()

        self.assertEqual(fetched.principal, principal)
        self.assertEqual(fetched.namespace_name, namespaceName)
        self.assertEqual(fetched.service_account_name, serviceAccountName)
        self.assertEqual(fetched.wrapped_private_key, wrappedPrivateKey)
        self.assertEqual(fetched.wrap_scheme, WRAP_SCHEME)
        self.assertEqual(fetched.certificate_der, certificateDer)
        self.assertEqual(fetched.certificate_issued_at, issuedAt)
        self.assertEqual(fetched.certificate_expires_at, expiresAt)
        self.assertIs(fetched.kubernetes_objects_ready, True)
        self.assertEqual(fetched.unreferenced_since, unreferencedSince)
        self.assertEqual(fetched.identity_uuid, identityUuid)
        self.assertEqual(fetched.incarnation_ended_at, incarnationEndedAt)
        self.assertIsNotNone(fetched.incarnation_ended_at.tzinfo)
        self.assertIsNotNone(fetched.created_at)
        self.assertIsNotNone(fetched.updated_at)
        self.assertIsNotNone(fetched.created_at.tzinfo)
        self.assertIsNotNone(fetched.updated_at.tzinfo)

    async def test_serviceIdentityDefaultsToNotReadyAndReferenced(self) -> None:
        principal = self._serviceIdentityPrincipal()
        namespaceName = f"lumesof-id-{uuid.uuid4().hex[:12]}"

        await self._async_addServiceIdentity(principal=principal, namespaceName=namespaceName)

        async with self._sessionMaker() as session:
            fetched = (
                await session.execute(
                    select(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                )
            ).scalar_one()

        # The column defaults, not the caller: a fresh identity has no Kubernetes
        # objects yet and is not idle.
        self.assertIs(fetched.kubernetes_objects_ready, False)
        self.assertIsNone(fetched.unreferenced_since)
        self.assertIsNone(fetched.certificate_der)
        self.assertIsNone(fetched.certificate_issued_at)
        self.assertIsNone(fetched.certificate_expires_at)
        # Unpinned and live until admission or the first certification pins it.
        self.assertIsNone(fetched.identity_uuid)
        self.assertIsNone(fetched.incarnation_ended_at)

    async def test_endedServiceIdentityWithoutPinIsRejected(self) -> None:
        """A row ends only on a pinned incarnation: incarnation_ended_at set
        with identity_uuid NULL is refused by chk__workload_identities__ended_is_pinned."""
        principal = self._serviceIdentityPrincipal()

        with self.assertRaises(IntegrityError) as raised:
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txContext.session.add(
                        TabWorkloadIdentities(
                            principal=principal,
                            namespace_name=f"lumesof-id-{uuid.uuid4().hex[:12]}",
                            service_account_name="lumesof-operator",
                            wrapped_private_key=secrets.token_bytes(64),
                            wrap_scheme=WRAP_SCHEME,
                            incarnation_ended_at=datetime.datetime.now(datetime.timezone.utc),
                        )
                    )
        self._assertRefusedBy(
            raised.exception,
            sqlstate=_CHECK_VIOLATION,
            constraint="chk__workload_identities__ended_is_pinned",
        )

        async with self._sessionMaker() as session:
            stored = (
                await session.execute(
                    select(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                )
            ).scalar_one_or_none()
        self.assertIsNone(stored)

    async def _async_addReleasedNamespace(
        self, *, namespaceName: str, principal: str, identityUuid: uuid.UUID
    ) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabReleasedIdentityNamespaces(
                        namespace_name=namespaceName,
                        principal=principal,
                        identity_uuid=identityUuid,
                    )
                )

    async def test_releasedIdentityNamespaceRoundTripsAndDefaultsReleasedAt(self) -> None:
        namespaceName = f"lumesof-id-{uuid.uuid4().hex[:12]}"
        principal = self._serviceIdentityPrincipal()
        identityUuid = uuid.uuid4()

        await self._async_addReleasedNamespace(
            namespaceName=namespaceName, principal=principal, identityUuid=identityUuid
        )

        async with self._sessionMaker() as session:
            fetched = (
                await session.execute(
                    select(TabReleasedIdentityNamespaces).where(
                        TabReleasedIdentityNamespaces.namespace_name == namespaceName
                    )
                )
            ).scalar_one()

        self.assertEqual(fetched.namespace_name, namespaceName)
        self.assertEqual(fetched.principal, principal)
        self.assertEqual(fetched.identity_uuid, identityUuid)
        # The column default, not the caller.
        self.assertIsNotNone(fetched.released_at)
        self.assertIsNotNone(fetched.released_at.tzinfo)

    async def test_releasedIdentityNamespaceDuplicateNamespaceIsRejected(self) -> None:
        namespaceName = f"lumesof-id-{uuid.uuid4().hex[:12]}"

        await self._async_addReleasedNamespace(
            namespaceName=namespaceName,
            principal=self._serviceIdentityPrincipal(),
            identityUuid=uuid.uuid4(),
        )

        with self.assertRaises(IntegrityError) as raised:
            await self._async_addReleasedNamespace(
                namespaceName=namespaceName,
                principal=self._serviceIdentityPrincipal(),
                identityUuid=uuid.uuid4(),
            )
        self.assertEqual(raised.exception.orig.sqlstate, _UNIQUE_VIOLATION)

    async def test_duplicateNamespaceNameIsRejected(self) -> None:
        namespaceName = f"lumesof-id-{uuid.uuid4().hex[:12]}"

        await self._async_addServiceIdentity(
            principal=self._serviceIdentityPrincipal(), namespaceName=namespaceName
        )

        with self.assertRaises(IntegrityError):
            await self._async_addServiceIdentity(
                principal=self._serviceIdentityPrincipal(), namespaceName=namespaceName
            )

    async def test_serviceIdentityUnknownWrapSchemeIsRejected(self) -> None:
        with self.assertRaises(IntegrityError):
            await self._async_addServiceIdentity(
                principal=self._serviceIdentityPrincipal(),
                namespaceName=f"lumesof-id-{uuid.uuid4().hex[:12]}",
                wrapScheme="not-a-scheme",
            )

    async def test_tokenIdentityReferenceRowRoundTripsEveryColumn(self) -> None:
        principal = self._serviceIdentityPrincipal()
        tokenId = uuid.uuid4()

        await self._async_addServiceIdentity(
            principal=principal, namespaceName=f"lumesof-id-{uuid.uuid4().hex[:12]}"
        )
        await self._async_addTokenReference(tokenId=tokenId, principal=principal)

        async with self._sessionMaker() as session:
            fetched = (
                await session.execute(
                    select(TabTokenIdentityReferences).where(
                        TabTokenIdentityReferences.token_id == tokenId,
                        TabTokenIdentityReferences.principal == principal,
                    )
                )
            ).scalar_one()

        self.assertEqual(fetched.token_id, tokenId)
        self.assertEqual(fetched.principal, principal)
        self.assertIsNotNone(fetched.created_at)
        self.assertIsNotNone(fetched.created_at.tzinfo)

    async def test_tokenIdentityReferenceToUnknownPrincipalIsRejected(self) -> None:
        with self.assertRaises(IntegrityError):
            await self._async_addTokenReference(
                tokenId=uuid.uuid4(), principal=self._serviceIdentityPrincipal()
            )

    async def test_duplicateTokenIdentityReferenceIsRejected(self) -> None:
        principal = self._serviceIdentityPrincipal()
        tokenId = uuid.uuid4()

        await self._async_addServiceIdentity(
            principal=principal, namespaceName=f"lumesof-id-{uuid.uuid4().hex[:12]}"
        )
        await self._async_addTokenReference(tokenId=tokenId, principal=principal)

        with self.assertRaises(IntegrityError):
            await self._async_addTokenReference(tokenId=tokenId, principal=principal)

    async def test_tokenIdentityReferencesArePrincipalIndexed(self) -> None:
        """A lookup by principal alone must not be a full scan.

        The primary key leads with `token_id`, so it answers nothing about a
        principal on its own. Two hot paths ask exactly that question: the
        RESTRICT foreign key, which the database checks on every delete from
        `tab_workload_identities`, and idle removal, which asks whether any
        admitted token still references an identity.
        """
        async with self._sessionMaker() as session:
            result = await session.execute(
                text(
                    "SELECT indexdef FROM pg_indexes "
                    "WHERE schemaname = 'public' "
                    "AND tablename = 'tab_token_identity_references' "
                    "AND indexname = :indexName"
                ),
                {"indexName": "idx__tab_token_identity_references__principal"},
            )
            definitions = [row[0] for row in result.all()]

        self.assertEqual(len(definitions), 1, definitions)
        # The index must lead with `principal`; an index on (token_id, principal)
        # under this name would satisfy existence and nothing else.
        self.assertIn("(principal)", definitions[0])

    async def test_deletingReferencedIdentityIsRestricted(self) -> None:
        principal = self._serviceIdentityPrincipal()
        tokenId = uuid.uuid4()

        await self._async_addServiceIdentity(
            principal=principal, namespaceName=f"lumesof-id-{uuid.uuid4().hex[:12]}"
        )
        await self._async_addTokenReference(tokenId=tokenId, principal=principal)

        # A DELETE statement, not session.delete(), so the database's RESTRICT is
        # what answers rather than the ORM's relationship cascade.
        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    await txContext.session.execute(
                        delete(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                    )

        async with self._sessionMaker() as session:
            still = (
                await session.execute(
                    select(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                )
            ).scalar_one()
        self.assertEqual(still.principal, principal)

    async def test_deletingReferenceThenIdentitySucceeds(self) -> None:
        principal = self._serviceIdentityPrincipal()
        tokenId = uuid.uuid4()

        await self._async_addServiceIdentity(
            principal=principal, namespaceName=f"lumesof-id-{uuid.uuid4().hex[:12]}"
        )
        await self._async_addTokenReference(tokenId=tokenId, principal=principal)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(
                    delete(TabTokenIdentityReferences).where(
                        TabTokenIdentityReferences.token_id == tokenId,
                        TabTokenIdentityReferences.principal == principal,
                    )
                )

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(
                    delete(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                )

        async with self._sessionMaker() as session:
            remaining = (
                await session.execute(
                    select(TabWorkloadIdentities).where(TabWorkloadIdentities.principal == principal)
                )
            ).scalars().all()
        self.assertEqual(remaining, [])

    async def test_admittedCapabilityTokenRowRoundTripsEveryColumn(self) -> None:
        tokenId = uuid.uuid4()
        expiresAt = datetime.datetime(2026, 9, 7, 10, 30, 0, tzinfo=datetime.timezone.utc)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabAdmittedCapabilityTokens(token_id=tokenId, expires_at=expiresAt)
                )

        async with self._sessionMaker() as session:
            fetched = (
                await session.execute(
                    select(TabAdmittedCapabilityTokens).where(
                        TabAdmittedCapabilityTokens.token_id == tokenId
                    )
                )
            ).scalar_one()

        self.assertEqual(fetched.token_id, tokenId)
        self.assertEqual(fetched.expires_at, expiresAt)
        self.assertIsNotNone(fetched.expires_at.tzinfo)

    async def test_duplicateAdmittedTokenIdIsRejected(self) -> None:
        tokenId = uuid.uuid4()
        expiresAt = datetime.datetime(2026, 9, 7, 10, 30, 0, tzinfo=datetime.timezone.utc)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabAdmittedCapabilityTokens(
                        token_id=tokenId, expires_at=expiresAt
                    )
                )

        # The same jti presented a second time is still a replay.
        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txContext.session.add(
                        TabAdmittedCapabilityTokens(
                            token_id=tokenId, expires_at=expiresAt
                        )
                    )

    async def test_theJobKeyedTableAndColumnAreGone(self) -> None:
        """This PR is the contract half: the old shape must be gone.

        The Security Controller switched to `tab_token_identity_references` and
        stopped writing `tab_admitted_capability_tokens.job_id` one PR down, so
        nothing writes the job-keyed shape any more. The migration drops the
        table and the column; the ORM regenerated from that migration must no
        longer expose either, and the live schema must not carry them.
        """
        self.assertFalse(hasattr(db_orm_models, "TabJobIdentityReferences"))
        self.assertFalse(hasattr(TabAdmittedCapabilityTokens, "job_id"))

        async with self._sessionMaker() as session:
            result = await session.execute(
                text(
                    "SELECT column_name, is_nullable FROM information_schema.columns "
                    "WHERE table_schema = 'public' "
                    "AND table_name = 'tab_admitted_capability_tokens' "
                    "ORDER BY column_name"
                )
            )
            columns = [(row[0], row[1]) for row in result.all()]

            tableResult = await session.execute(
                text(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'public' "
                    "AND table_name = 'tab_job_identity_references'"
                )
            )
            jobKeyedTables = [row[0] for row in tableResult.all()]

        self.assertEqual(columns, [("expires_at", "NO"), ("token_id", "NO")])
        self.assertEqual(jobKeyedTables, [])


    async def test_theServiceIdentitiesObjectsAreRenamed(self) -> None:
        """The table and every object named for it carry the workload name.

        The rename is metadata-only, so PostgreSQL would happily keep any name
        the migration forgot. Each one is checked by its catalog entry and
        bound to the table it must belong to, and no object may still carry
        the old name.
        """
        self.assertFalse(hasattr(db_orm_models, "TabServiceIdentities"))

        async with self._sessionMaker() as session:
            tables = (
                await session.execute(
                    text(
                        "SELECT to_regclass('public.tab_service_identities')::text, "
                        "to_regclass('public.tab_workload_identities')::text"
                    )
                )
            ).one()
            constraints = {
                row[0]: (row[1], row[2], row[3])
                for row in (
                    await session.execute(
                        text(
                            "SELECT c.conname, c.contype::text, c.conrelid::regclass::text, "
                            "c.confrelid::regclass::text FROM pg_constraint c "
                            "JOIN pg_namespace n ON n.oid = c.connamespace "
                            "WHERE n.nspname = 'public'"
                        )
                    )
                ).all()
            }
            indexes = {
                row[0]: row[1]
                for row in (
                    await session.execute(
                        text(
                            "SELECT indexname, tablename FROM pg_indexes "
                            "WHERE schemaname = 'public'"
                        )
                    )
                ).all()
            }

        self.assertEqual(tables, (None, "tab_workload_identities"))
        self.assertEqual(
            constraints["tab_workload_identities_pkey"][:2],
            ("p", "tab_workload_identities"),
        )
        self.assertEqual(
            constraints["chk__workload_identities__wrap_scheme"][:2],
            ("c", "tab_workload_identities"),
        )
        self.assertEqual(
            constraints["tab_token_identity_references_principal_fkey"],
            ("f", "tab_token_identity_references", "tab_workload_identities"),
        )
        self.assertEqual(
            indexes["tab_workload_identities_namespace_name_uk"], "tab_workload_identities"
        )
        leftovers = [
            name
            for name in [*constraints, *indexes]
            if "service_identities" in name
        ]
        self.assertEqual(leftovers, [])

    async def test_theRenameMigrationKeepsEveryRowAndReference(self) -> None:
        """Replaying the committed migrations keeps an existing identity intact.

        Atlas generates this change as DROP TABLE + CREATE TABLE, which would
        lose every identity a running cluster holds; the committed migration is
        a hand-written RENAME instead. This applies the real migration files --
        the ones the `security-db-migrate` Job applies -- to a fresh database:
        everything before the rename, then a fully populated identity with a
        token still referencing it, then the rename itself. The row must come
        out of the renamed table column for column, and the renamed foreign key
        must still refuse to delete an identity that is referenced.
        """
        migrationsDir = self._resolveMigrationsDir()
        migrationNames = sorted(
            name for name in os.listdir(migrationsDir) if name.endswith(".sql")
        )
        self.assertIn(RENAME_MIGRATION, migrationNames)
        before = migrationNames[: migrationNames.index(RENAME_MIGRATION)]

        database = f"rename_replay_{uuid.uuid4().hex[:12]}"
        admin = await self._async_connectRaw(database="postgres")
        try:
            await admin.execute(f'CREATE DATABASE "{database}"')
        finally:
            await admin.close()

        connection = await self._async_connectRaw(database=database)
        try:
            for name in before:
                await connection.execute(self._readMigration(migrationsDir, name))

            principal = self._serviceIdentityPrincipal()
            tokenId = uuid.uuid4()
            issuedAt = datetime.datetime(2026, 10, 1, 8, 0, tzinfo=datetime.timezone.utc)
            original = {
                "principal": principal,
                "namespace_name": f"lumesof-id-{uuid.uuid4().hex[:12]}",
                "service_account_name": "lumesof-operator",
                "wrapped_private_key": secrets.token_bytes(64),
                "wrap_scheme": WRAP_SCHEME,
                "certificate_der": secrets.token_bytes(128),
                "certificate_issued_at": issuedAt,
                "certificate_expires_at": issuedAt + datetime.timedelta(hours=6),
                "kubernetes_objects_ready": True,
                "unreferenced_since": issuedAt + datetime.timedelta(hours=1),
                "created_at": issuedAt - datetime.timedelta(days=3),
                "updated_at": issuedAt,
            }
            columns = list(original)
            await connection.execute(
                f"INSERT INTO tab_service_identities ({', '.join(columns)}) "
                f"VALUES ({', '.join(f'${i + 1}' for i in range(len(columns)))})",
                *original.values(),
            )
            await connection.execute(
                "INSERT INTO tab_admitted_capability_tokens (token_id, expires_at) "
                "VALUES ($1, $2)",
                tokenId,
                issuedAt + datetime.timedelta(hours=2),
            )
            await connection.execute(
                "INSERT INTO tab_token_identity_references (token_id, principal) "
                "VALUES ($1, $2)",
                tokenId,
                principal,
            )

            await connection.execute(self._readMigration(migrationsDir, RENAME_MIGRATION))

            renamed = await connection.fetchrow(
                f"SELECT {', '.join(columns)} FROM tab_workload_identities "
                "WHERE principal = $1",
                principal,
            )
            self.assertIsNotNone(renamed)
            self.assertEqual(dict(renamed), original)
            referenced = await connection.fetchval(
                "SELECT count(*) FROM tab_token_identity_references WHERE principal = $1",
                principal,
            )
            self.assertEqual(referenced, 1)

            with self.assertRaises(asyncpg.ForeignKeyViolationError) as caught:
                await connection.execute(
                    "DELETE FROM tab_workload_identities WHERE principal = $1", principal
                )
            self.assertEqual(
                caught.exception.constraint_name,
                "tab_token_identity_references_principal_fkey",
            )
        finally:
            await connection.close()

    async def test_thePrePrMigrationDirectoryAgainstARenamedDatabase(self) -> None:
        """What a rollback meets, and the procedure that gets past it.

        The rename is forward-only: once the `security-db-migrate` Job has run,
        pre-rename Security Controller code cannot read its identities. This
        drives the migration runner's exact command (`atlas migrate apply --dir
        ... --url ...`, the pinned PostgreSQL Atlas the runner image ships) with
        the pre-rename migration directory against a renamed database -- what a
        redeploy of the previous release does -- and records Atlas's behaviour
        on a database revision the directory does not have. It then applies the
        documented rollback (the inverse RENAMEs and the revision row deletion)
        and shows the previous release's directory exiting cleanly as a no-op after the rollback over it,
        and the current one re-applying the rename after that.
        """
        migrationsDir = self._resolveMigrationsDir()
        atlas = self._resolveAtlas()
        workDir = tempfile.mkdtemp(dir=self._tmpDir.name)
        currentDir = os.path.join(workDir, "current")
        previousDir = os.path.join(workDir, "previous")
        os.makedirs(currentDir)
        os.makedirs(previousDir)
        for name in os.listdir(migrationsDir):
            # The rename's release and the one before it. Later migrations
            # belong to later releases and would make the rename's re-apply
            # below out of order.
            if not name.endswith(".sql") or name > RENAME_MIGRATION:
                continue
            body = self._readMigration(migrationsDir, name)
            with open(os.path.join(currentDir, name), "w", encoding="utf-8") as handle:
                handle.write(body)
            if name != RENAME_MIGRATION:
                with open(os.path.join(previousDir, name), "w", encoding="utf-8") as handle:
                    handle.write(body)
        for directory in (currentDir, previousDir):
            self._runAtlas(atlas, "migrate", "hash", "--dir", f"file://{directory}", check=True)

        database = f"rollback_{uuid.uuid4().hex[:12]}"
        admin = await self._async_connectRaw(database="postgres")
        try:
            await admin.execute(f'CREATE DATABASE "{database}"')
        finally:
            await admin.close()
        url = (
            f"postgresql://postgres@/{database}"
            f"?host={self._socketDir}&port={self._sqlPort}&sslmode=disable"
        )

        self._runAtlas(atlas, "migrate", "apply", "--dir", f"file://{currentDir}", "--url", url, check=True)

        # The previous release's directory against the renamed database.
        rc, out, err = self._runAtlas(
            atlas, "migrate", "apply", "--dir", f"file://{previousDir}", "--url", url
        )
        logger.info(
            "pre-rename directory against the renamed database: rc=%s stdout=%r stderr=%r",
            rc,
            out,
            err,
        )
        # Observed: Atlas v1.0.0 does not object to a database revision the
        # directory lacks. It reports nothing to do and exits 0, so a redeploy
        # of the previous release's Job *succeeds* and its Security Controller
        # then starts against the renamed table. Nothing in the deploy stops a
        # rollback; only the procedure below makes one work.
        self.assertEqual((rc, out.strip(), err.strip()), (0, "No migration files to execute", ""))
        connection = await self._async_connectRaw(database=database)
        try:
            self.assertEqual(
                await connection.fetchval(
                    'SELECT count(*) FROM "atlas_schema_revisions"."atlas_schema_revisions" '
                    "WHERE version = $1",
                    RENAME_MIGRATION.removesuffix(".sql"),
                ),
                1,
            )
            self.assertIsNone(
                await connection.fetchval(
                    "SELECT to_regclass('public.tab_service_identities')::text"
                )
            )
        finally:
            await connection.close()

        # The documented rollback: the inverse RENAMEs, then the revision row.
        connection = await self._async_connectRaw(database=database)
        try:
            for statement in ROLLBACK_STATEMENTS:
                await connection.execute(statement)
            self.assertEqual(
                await connection.fetchval(
                    "SELECT to_regclass('public.tab_service_identities')::text"
                ),
                "tab_service_identities",
            )
            # The one thing the DELETE changes: the rename's revision row is
            # gone, so dropping that statement turns this step red.
            self.assertEqual(
                await connection.fetchval(
                    'SELECT count(*) FROM "atlas_schema_revisions"'
                    '."atlas_schema_revisions" WHERE "version" = $1',
                    "20261012210347",
                ),
                0,
            )
            # And the comment is restored to the pre-rename text.
            self.assertIn(
                "workload service identity",
                await connection.fetchval(
                    "SELECT obj_description('public.tab_service_identities'::regclass)"
                ),
            )
        finally:
            await connection.close()

        rc, out, err = self._runAtlas(
            atlas, "migrate", "apply", "--dir", f"file://{previousDir}", "--url", url
        )
        logger.info("pre-rename directory after the rollback: rc=%s stdout=%r stderr=%r", rc, out, err)
        self.assertEqual(rc, 0, f"{out}\n{err}")

        # And deploying forward again re-applies the rename.
        self._runAtlas(atlas, "migrate", "apply", "--dir", f"file://{currentDir}", "--url", url, check=True)
        connection = await self._async_connectRaw(database=database)
        try:
            self.assertEqual(
                await connection.fetchval(
                    "SELECT to_regclass('public.tab_workload_identities')::text"
                ),
                "tab_workload_identities",
            )
        finally:
            await connection.close()

    # -- tab_origin_identities ------------------------------------------------

    def _newOriginIdentity(
        self,
        *,
        clusterId: uuid.UUID,
        state: str = "PENDING",
        wrapScheme: str = ORIGIN_WRAP_SCHEME,
        keyAlgorithm: str = ORIGIN_KEY_ALGORITHM,
        certificate: dict[str, object] | None = None,
    ) -> TabOriginIdentities:
        """A row in `state`. A certified state gets `_certificateValues()`
        unless `certificate` overrides it."""
        # The key and CSR are opaque to the schema; any bytes do.
        csrDer = secrets.token_bytes(300)
        if certificate is None:
            certificate = self._certificateValues() if state in _CERTIFIED_STATES else {}
        return TabOriginIdentities(
            csr_hash=hashlib.sha256(csrDer).hexdigest(),
            cluster_id=clusterId,
            wrapped_private_key=secrets.token_bytes(150),
            wrap_scheme=wrapScheme,
            key_algorithm=keyAlgorithm,
            csr_der=csrDer,
            state=state,
            **certificate,
        )

    @staticmethod
    def _certificateValues() -> dict[str, object]:
        """The chain and leaf timestamps a row takes when it becomes ISSUED."""
        issuedAt = datetime.datetime(2026, 11, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
        return {
            "chain_pem": "-----BEGIN CERTIFICATE-----\nleaf\n-----END CERTIFICATE-----\n",
            "certificate_issued_at": issuedAt,
            "certificate_expires_at": issuedAt + datetime.timedelta(days=30),
        }

    async def _async_addOriginIdentity(self, row: TabOriginIdentities) -> str:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(row)
        return row.csr_hash

    async def _async_updateOriginIdentity(self, csrHash: str, **values: object) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                result = await txContext.session.execute(
                    update(TabOriginIdentities)
                    .where(TabOriginIdentities.csr_hash == csrHash)
                    .values(**values, updated_at=func.now())
                )
                self.assertEqual(result.rowcount, 1)

    async def _async_fetchOriginIdentity(self, csrHash: str) -> TabOriginIdentities:
        async with self._sessionMaker() as session:
            return (
                await session.execute(
                    select(TabOriginIdentities).where(TabOriginIdentities.csr_hash == csrHash)
                )
            ).scalar_one()

    async def _async_originStates(self, clusterId: uuid.UUID) -> dict[str, str]:
        async with self._sessionMaker() as session:
            rows = (
                await session.execute(
                    select(TabOriginIdentities.csr_hash, TabOriginIdentities.state).where(
                        TabOriginIdentities.cluster_id == clusterId
                    )
                )
            ).all()
        return {row.csr_hash: row.state for row in rows}

    def _assertRefusedBy(self, raised: IntegrityError, *, sqlstate: str, constraint: str) -> None:
        driverError = raised.orig.__cause__
        logger.info(
            "refused: sqlstate=%s constraint_name=%s %s",
            raised.orig.sqlstate,
            getattr(driverError, "constraint_name", None),
            raised,
        )
        self.assertEqual(raised.orig.sqlstate, sqlstate)
        self.assertEqual(getattr(driverError, "constraint_name", None), constraint)

    async def test_originIdentityWalksPendingIssuedInstalled(self) -> None:
        """A PENDING row takes its chain as ISSUED and its Secret write as
        INSTALLED; every column round-trips and the defaults are the database's."""
        clusterId = uuid.uuid4()
        row = self._newOriginIdentity(clusterId=clusterId)
        wrappedPrivateKey = row.wrapped_private_key
        csrDer = row.csr_der
        csrHash = await self._async_addOriginIdentity(row)

        pending = await self._async_fetchOriginIdentity(csrHash)
        self.assertEqual(pending.csr_hash, hashlib.sha256(csrDer).hexdigest())
        self.assertEqual(pending.cluster_id, clusterId)
        self.assertEqual(pending.wrapped_private_key, wrappedPrivateKey)
        self.assertEqual(pending.wrap_scheme, ORIGIN_WRAP_SCHEME)
        self.assertEqual(pending.key_algorithm, ORIGIN_KEY_ALGORITHM)
        self.assertEqual(pending.csr_der, csrDer)
        self.assertEqual(pending.state, "PENDING")
        for nullColumn in (
            "chain_pem",
            "certificate_issued_at",
            "certificate_expires_at",
            "submitted_at",
            "last_polled_at",
            "installed_at",
        ):
            self.assertIsNone(getattr(pending, nullColumn), nullColumn)
        self.assertIsNotNone(pending.created_at.tzinfo)
        self.assertIsNotNone(pending.updated_at.tzinfo)

        submittedAt = datetime.datetime(2026, 11, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
        await self._async_updateOriginIdentity(
            csrHash, submitted_at=submittedAt, last_polled_at=submittedAt
        )

        chainPem = "-----BEGIN CERTIFICATE-----\nleaf\n-----END CERTIFICATE-----\n" * 2
        issuedAt = submittedAt + datetime.timedelta(minutes=1)
        expiresAt = issuedAt + datetime.timedelta(days=30)
        await self._async_updateOriginIdentity(
            csrHash,
            state="ISSUED",
            chain_pem=chainPem,
            certificate_issued_at=issuedAt,
            certificate_expires_at=expiresAt,
        )
        self.assertEqual((await self._async_fetchOriginIdentity(csrHash)).state, "ISSUED")

        installedAt = issuedAt + datetime.timedelta(seconds=5)
        await self._async_updateOriginIdentity(
            csrHash,
            state="INSTALLED",
            installed_at=installedAt,
        )

        installed = await self._async_fetchOriginIdentity(csrHash)
        self.assertEqual(installed.state, "INSTALLED")
        self.assertEqual(installed.chain_pem, chainPem)
        self.assertEqual(installed.certificate_issued_at, issuedAt)
        self.assertEqual(installed.certificate_expires_at, expiresAt)
        self.assertEqual(installed.submitted_at, submittedAt)
        self.assertEqual(installed.last_polled_at, submittedAt)
        self.assertEqual(installed.installed_at, installedAt)
        self.assertEqual(installed.created_at, pending.created_at)

    async def test_retiredClientCaBundleColumnIsGone(self) -> None:
        # The client CA retired with the Worker; the migration drops the column
        # that recorded the bundle version the origin Secret held.
        async with self._sessionMaker() as session:
            result = await session.execute(
                text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = 'tab_origin_identities'"
                )
            )
            columnNames = {row[0] for row in result}
        logger.info(f"tab_origin_identities columns after migrating: {sorted(columnNames)}")
        self.assertIn("installed_at", columnNames)
        self.assertNotIn("installed_client_ca_bundle_version", columnNames)

    async def test_originIdentityAllowsOneInstalledAndOneInFlight(self) -> None:
        """A renewal's PENDING row may sit beside the INSTALLED one, but a second
        INSTALLED or a second in-flight row for the cluster is refused by its
        partial unique index, while RETIRED rows accumulate freely and another
        cluster is unaffected."""
        clusterId = uuid.uuid4()
        firstHash = await self._async_addOriginIdentity(
            self._newOriginIdentity(clusterId=clusterId)
        )
        await self._async_updateOriginIdentity(
            firstHash, state="ISSUED", **self._certificateValues()
        )
        await self._async_updateOriginIdentity(firstHash, state="INSTALLED")

        # Allowed: the first row is INSTALLED, so nothing is in flight.
        secondHash = await self._async_addOriginIdentity(
            self._newOriginIdentity(clusterId=clusterId)
        )

        # A second in-flight row (PENDING beside PENDING) is refused.
        with self.assertRaises(IntegrityError) as raised:
            await self._async_addOriginIdentity(self._newOriginIdentity(clusterId=clusterId))
        self._assertRefusedBy(
            raised.exception,
            sqlstate=_UNIQUE_VIOLATION,
            constraint="uq__origin_identities__in_flight",
        )
        # ISSUED counts as in flight too.
        await self._async_updateOriginIdentity(
            secondHash, state="ISSUED", **self._certificateValues()
        )
        with self.assertRaises(IntegrityError) as raised:
            await self._async_addOriginIdentity(self._newOriginIdentity(clusterId=clusterId))
        self._assertRefusedBy(
            raised.exception,
            sqlstate=_UNIQUE_VIOLATION,
            constraint="uq__origin_identities__in_flight",
        )

        # Installing the second while the first is still INSTALLED is refused.
        with self.assertRaises(IntegrityError) as raised:
            await self._async_updateOriginIdentity(secondHash, state="INSTALLED")
        self._assertRefusedBy(
            raised.exception,
            sqlstate=_UNIQUE_VIOLATION,
            constraint="uq__origin_identities__installed",
        )
        self.assertEqual(
            await self._async_originStates(clusterId),
            {firstHash: "INSTALLED", secondHash: "ISSUED"},
        )

        # Another cluster's rows are independent.
        otherHash = await self._async_addOriginIdentity(
            self._newOriginIdentity(clusterId=uuid.uuid4())
        )
        await self._async_updateOriginIdentity(
            otherHash, state="INSTALLED", **self._certificateValues()
        )

        # The replacement: retire the first, install the second; then a third
        # key renews and is retired in turn. RETIRED rows coexist.
        await self._async_updateOriginIdentity(firstHash, state="RETIRED")
        await self._async_updateOriginIdentity(secondHash, state="INSTALLED")
        thirdHash = await self._async_addOriginIdentity(
            self._newOriginIdentity(clusterId=clusterId)
        )
        await self._async_updateOriginIdentity(
            thirdHash, state="ISSUED", **self._certificateValues()
        )
        await self._async_updateOriginIdentity(secondHash, state="RETIRED")
        await self._async_updateOriginIdentity(thirdHash, state="INSTALLED")
        retiredDirectly = await self._async_addOriginIdentity(
            self._newOriginIdentity(clusterId=clusterId, state="RETIRED")
        )

        self.assertEqual(
            await self._async_originStates(clusterId),
            {
                firstHash: "RETIRED",
                secondHash: "RETIRED",
                thirdHash: "INSTALLED",
                retiredDirectly: "RETIRED",
            },
        )

    async def test_originIdentityColumnsAreConstrained(self) -> None:
        """An unknown state, the raw-key v1 wrap scheme, and a non-P-256 key
        algorithm are each refused by their CHECK, and nothing is written."""
        clusterId = uuid.uuid4()
        cases = (
            ({"state": "STALE"}, "chk__origin_identities__state"),
            ({"wrapScheme": WRAP_SCHEME}, "chk__origin_identities__wrap_scheme"),
            ({"keyAlgorithm": "ED25519"}, "chk__origin_identities__key_algorithm"),
        )
        for overrides, constraint in cases:
            with self.subTest(constraint=constraint):
                with self.assertRaises(IntegrityError) as raised:
                    await self._async_addOriginIdentity(
                        self._newOriginIdentity(clusterId=clusterId, **overrides)
                    )
                self._assertRefusedBy(
                    raised.exception, sqlstate=_CHECK_VIOLATION, constraint=constraint
                )

        # An UPDATE into an unknown state is refused the same way.
        csrHash = await self._async_addOriginIdentity(self._newOriginIdentity(clusterId=clusterId))
        with self.assertRaises(IntegrityError) as raised:
            await self._async_updateOriginIdentity(csrHash, state="STALE")
        self._assertRefusedBy(
            raised.exception, sqlstate=_CHECK_VIOLATION, constraint="chk__origin_identities__state"
        )
        self.assertEqual(await self._async_originStates(clusterId), {csrHash: "PENDING"})

    async def test_originIdentityCertifiedStatesRequireTheChain(self) -> None:
        """An ISSUED, INSTALLED or RETIRED row without the chain or either leaf
        timestamp is refused by chk__origin_identities__chain_with_state, on
        INSERT and on UPDATE; a PENDING row needs none of them."""
        constraint = "chk__origin_identities__chain_with_state"
        clusterId = uuid.uuid4()
        cases = (
            ("ISSUED", "chain_pem"),
            ("INSTALLED", "certificate_issued_at"),
            ("RETIRED", "certificate_expires_at"),
        )
        for state, missing in cases:
            with self.subTest(state=state, missing=missing):
                certificate = self._certificateValues()
                certificate[missing] = None
                with self.assertRaises(IntegrityError) as raised:
                    await self._async_addOriginIdentity(
                        self._newOriginIdentity(
                            clusterId=clusterId, state=state, certificate=certificate
                        )
                    )
                self._assertRefusedBy(
                    raised.exception, sqlstate=_CHECK_VIOLATION, constraint=constraint
                )
        self.assertEqual(await self._async_originStates(clusterId), {})

        # A PENDING row promoted to ISSUED without its chain is refused and
        # stays PENDING; with the chain the same promotion succeeds.
        csrHash = await self._async_addOriginIdentity(self._newOriginIdentity(clusterId=clusterId))
        certificate = self._certificateValues()
        certificate["chain_pem"] = None
        with self.assertRaises(IntegrityError) as raised:
            await self._async_updateOriginIdentity(csrHash, state="ISSUED", **certificate)
        self._assertRefusedBy(raised.exception, sqlstate=_CHECK_VIOLATION, constraint=constraint)
        self.assertEqual(await self._async_originStates(clusterId), {csrHash: "PENDING"})
        await self._async_updateOriginIdentity(
            csrHash, state="ISSUED", **self._certificateValues()
        )
        self.assertEqual(await self._async_originStates(clusterId), {csrHash: "ISSUED"})

    def _resolveAtlas(self) -> str:
        relpath = "_main/bazel/sql/sql_runtime_tools_postgres_atlas"
        r = Runfiles.Create()
        if r is not None:
            resolved = r.Rlocation(relpath)
            if resolved and os.path.exists(resolved):
                return resolved
        raise RuntimeError("could not resolve the pinned PostgreSQL atlas from runfiles")

    @staticmethod
    def _runAtlas(atlas: str, *args: str, check: bool = False) -> tuple[int, str, str]:
        env = os.environ.copy()
        env.setdefault("ATLAS_NO_PROMPT", "true")
        result = subprocess.run(
            [atlas, *args], env=env, capture_output=True, text=True, timeout=120
        )
        if check and result.returncode != 0:
            raise AssertionError(
                f"atlas {' '.join(args)} failed ({result.returncode}):\n"
                f"{result.stdout}\n{result.stderr}"
            )
        return result.returncode, result.stdout, result.stderr

    def _resolveMigrationsDir(self) -> str:
        relpath = "_main/lumecode/crdb/schemas/security_controller/migrations/atlas.sum"
        r = Runfiles.Create()
        if r is not None:
            resolved = r.Rlocation(relpath)
            if resolved and os.path.exists(resolved):
                return os.path.dirname(resolved)
        raise RuntimeError("could not resolve the security_controller migrations from runfiles")

    @staticmethod
    def _readMigration(migrationsDir: str, name: str) -> str:
        with open(os.path.join(migrationsDir, name), encoding="utf-8") as handle:
            return handle.read()

    async def _async_connectRaw(self, *, database: str) -> asyncpg.Connection:
        return await asyncpg.connect(
            user="postgres",
            database=database,
            host=self._socketDir,
            port=self._sqlPort,
            ssl=False,
        )

if __name__ == "__main__":
    unittest.main()
