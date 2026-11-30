"""Tests for `WorkloadStore` against a real PostgreSQL instance.

The database is the security schema's own in-memory PostgreSQL fixture, started
per test from runfiles and reached over a UNIX domain socket, exactly as
`security_store_test.py` starts it. The ORM, the engine, the transactions, the
key wrapper, and the keys are all real; nothing here is mocked, and the
foreign key between a reference and its identity is the real one the schema
declares.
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
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

# The same skew the purge is bounded by, and the same one the verifier allows
# past `exp`. Imported so this test cannot pass against a purge that used a
# different margin from the verifier.
from lumecode.iam.job_capability_tokens.contract import MAX_CLOCK_SKEW_SECONDS
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabAdmittedCapabilityTokens,
    TabReleasedIdentityNamespaces,
    TabTokenIdentityReferences,
    TabWorkloadIdentities,
)
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    generateOperationalKey,
)
from lumecode.actgraph.security_controller.workload.admission import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.store import (
    IdentityAlreadyExists,
    IdentityMissing,
    IdentityStillReferenced,
    IncarnationPinConflict,
    NewIdentity,
    PendingKeyReplaced,
    TokenAlreadyAdmitted,
    WorkloadStore,
)

logger = logging.getLogger(__name__)

_CLUSTER_SECRET = b"a-sixteen-byte-or-longer-cluster-secret"
_CONTROL_NAMESPACE = "lumeflow"
_ISSUED_AT = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
_EXPIRES_AT = _ISSUED_AT + datetime.timedelta(hours=6)
#: These tests are about what the `as_of` stamp decides, so they take the grace
#: window out of the way. The window itself is the caller's policy and is
#: tested where the caller sets it, in `flow_server_api_test`.
_NO_GRACE = datetime.timedelta(0)


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


class _CountingSessionMaker:
    """The real session maker, counting how many sessions a call opens.

    The seam `async_resolveReferencedIdentity` is measured through: "one read"
    is a claim about how many snapshots the answer is assembled from, and the
    only place that is observable is where the store asks for a session.
    Everything it hands out is the real `AsyncSession` from the real maker.
    """

    def __init__(self, sessionMaker) -> None:
        self._sessionMaker = sessionMaker
        self.sessions = 0

    def __call__(self, *args, **kwargs):
        self.sessions += 1
        return self._sessionMaker(*args, **kwargs)


class WorkloadStoreTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="workload_store_test_")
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
        self._store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=self._newNamespaceName,
        )
        self._drawnNamespaceNames: list[str] = []
        # Names a test forces the store to draw, consumed one per draw; empty
        # for every test but the released-name ones.
        self._forcedNamespaceNames: list[str] = []
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        self._organizationId = uuid.uuid4()
        # The incarnation each principal is admitted as. One per principal for
        # the whole test, as SIM answers one live incarnation per name: a
        # second admission naming a principal pins what the first pinned.
        self._incarnations: dict[str, uuid.UUID] = {}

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

    def _newNamespaceName(self) -> str:
        """One namespace name, drawn exactly as the deployed store draws them.

        Recorded so a test can assert on what the store actually committed
        rather than recomputing a name -- there is no rule left to recompute.
        A name a test has queued in `_forcedNamespaceNames` is drawn first.
        """
        if self._forcedNamespaceNames:
            name = self._forcedNamespaceNames.pop(0)
        else:
            name = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._drawnNamespaceNames.append(name)
        return name

    def _principal(self, name: str) -> str:
        """A canonical workload service principal, the form admission stores."""
        return f"service:{name}@{self._organizationId}-workloads.lumesof.dev"

    def _pinsFor(self, principals: list[str]) -> dict[str, uuid.UUID]:
        """The `pins` an admission of `principals` passes, stable per principal."""
        return {
            principal: self._incarnations.setdefault(principal, uuid.uuid4())
            for principal in principals
        }

    async def _async_createIdentity(self, principal: str) -> bytes:
        """Create an identity exactly as `JobAdmitter` does. Returns the wrapped key."""
        wrapped = self._wrapper.wrap(generateOperationalKey())
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=self._newNamespaceName(),
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=wrapped,
            wrap_scheme=self._wrapper.scheme,
        )
        return wrapped

    async def _async_markReady(self, principal: str) -> bool:
        """Mark ready at whatever namespace the row currently holds.

        The store guards the update on the namespace name, so every caller has
        to say which one it built. Tests that are not about the guard read it
        off the row rather than restating it.
        """
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        return await self._store.async_markKubernetesObjectsReady(
            principal=principal, namespace_name=record.namespace_name
        )

    async def _async_countReferences(self, principal: str) -> int:
        async with self._sessionMaker() as session:
            return int(
                (
                    await session.execute(
                        select(func.count())
                        .select_from(TabTokenIdentityReferences)
                        .where(TabTokenIdentityReferences.principal == principal)
                    )
                ).scalar_one()
            )

    async def _async_countAdmittedTokens(self) -> int:
        async with self._sessionMaker() as session:
            return int(
                (
                    await session.execute(
                        select(func.count()).select_from(TabAdmittedCapabilityTokens)
                    )
                ).scalar_one()
            )

    # ------------------------------------------------------ identity lifecycle

    async def test_createIdentityRoundTripsEveryField(self) -> None:
        principal = self._principal("payments")
        self.assertIsNone(await self._store.async_loadIdentity(principal=principal))

        wrapped = await self._async_createIdentity(principal)

        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.principal, principal)
        self.assertEqual(record.namespace_name, self._drawnNamespaceNames[-1])
        self.assertEqual(record.service_account_name, "operator")
        self.assertEqual(record.wrapped_private_key, wrapped)
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertFalse(record.kubernetes_objects_ready)
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_issued_at)
        self.assertIsNone(record.certificate_expires_at)
        self.assertIsNone(record.unreferenced_since)
        self.assertIsNotNone(record.created_at.tzinfo)
        self.assertIsNotNone(record.updated_at.tzinfo)

        # The wrapped key is the real key: it unwraps under the real wrapper.
        self.assertEqual(
            self._wrapper.unwrap(record.wrapped_private_key).public_key(
            ).public_bytes_raw(),
            self._wrapper.unwrap(wrapped).public_key().public_bytes_raw(),
        )

    async def test_createIdentityTwiceLeavesTheFirstKeyIntact(self) -> None:
        principal = self._principal("payments")
        firstWrapped = await self._async_createIdentity(principal)

        with self.assertRaises(IdentityAlreadyExists):
            await self._async_createIdentity(principal)

        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertEqual(record.wrapped_private_key, firstWrapped)

    async def test_markKubernetesObjectsReadyAndStoreCertificateRoundTrip(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)

        self.assertEqual(
            [record.principal
             for record in await self._store.async_listIdentitiesNeedingCertificate()],
            [principal],
        )

        await self._async_markReady(principal)
        await self._store.async_storeCertificate(
            principal=principal,
            certificate_der=b"a-workload-certificate-in-der-form",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
        )

        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertEqual(record.certificate_der, b"a-workload-certificate-in-der-form")
        self.assertEqual(record.certificate_issued_at, _ISSUED_AT)
        self.assertEqual(record.certificate_expires_at, _EXPIRES_AT)
        self.assertGreaterEqual(record.updated_at, record.created_at)
        self.assertEqual(await self._store.async_listIdentitiesNeedingCertificate(), [])

    async def test_thePendingSlotFillsOnceSwapsInAndClears(self) -> None:
        """Design section 6, "Fresh-key renewal", against the real schema."""
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        await self._store.async_storeCertificate(
            principal=principal,
            certificate_der=b"the-live-certificate",
            issued_at=_ISSUED_AT,
            expires_at=_EXPIRES_AT,
        )
        live = await self._store.async_loadIdentity(principal=principal)
        assert live is not None

        self.assertTrue(
            await self._store.async_fillPendingKey(
                principal=principal,
                wrapped_private_key=b"pending-wrapped-key",
                wrap_scheme="cluster-secret-aes256gcm-v1",
                csr_der=b"the-pending-csr",
            )
        )
        self.assertFalse(
            await self._store.async_fillPendingKey(
                principal=principal,
                wrapped_private_key=b"another-wrapped-key",
                wrap_scheme="cluster-secret-aes256gcm-v1",
                csr_der=b"another-csr",
            )
        )
        self.assertFalse(
            await self._store.async_clearPendingKey(
                principal=principal, csr_der=b"another-csr"
            )
        )
        self.assertTrue(
            await self._store.async_replacePendingKey(
                principal=principal,
                previous_csr_der=b"the-pending-csr",
                wrapped_private_key=b"regenerated-wrapped-key",
                wrap_scheme="cluster-secret-aes256gcm-v1",
                csr_der=b"the-regenerated-csr",
            )
        )
        filled = await self._store.async_loadIdentity(principal=principal)
        assert filled is not None
        self.assertEqual(filled.pending_wrapped_private_key, b"regenerated-wrapped-key")
        self.assertEqual(filled.pending_csr_der, b"the-regenerated-csr")
        self.assertEqual(filled.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(filled.certificate_der, b"the-live-certificate")

        with self.assertRaises(PendingKeyReplaced):
            await self._store.async_promotePendingKey(
                principal=principal,
                csr_der=b"the-pending-csr",
                certificate_der=b"the-renewed-certificate",
                issued_at=_EXPIRES_AT,
                expires_at=_EXPIRES_AT + datetime.timedelta(hours=6),
            )
        await self._store.async_promotePendingKey(
            principal=principal,
            csr_der=b"the-regenerated-csr",
            certificate_der=b"the-renewed-certificate",
            issued_at=_EXPIRES_AT,
            expires_at=_EXPIRES_AT + datetime.timedelta(hours=6),
        )
        swapped = await self._store.async_loadIdentity(principal=principal)
        assert swapped is not None
        self.assertEqual(swapped.wrapped_private_key, b"regenerated-wrapped-key")
        self.assertEqual(swapped.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertEqual(swapped.certificate_der, b"the-renewed-certificate")
        self.assertIsNone(swapped.pending_wrapped_private_key)
        self.assertIsNone(swapped.pending_wrap_scheme)
        self.assertIsNone(swapped.pending_csr_der)

        await self._store.async_fillPendingKey(
            principal=principal,
            wrapped_private_key=b"a-refused-wrapped-key",
            wrap_scheme="cluster-secret-aes256gcm-v1",
            csr_der=b"a-refused-csr",
        )
        self.assertTrue(
            await self._store.async_clearPendingKey(
                principal=principal, csr_der=b"a-refused-csr"
            )
        )
        cleared = await self._store.async_loadIdentity(principal=principal)
        assert cleared is not None
        self.assertIsNone(cleared.pending_csr_der)
        self.assertEqual(cleared.certificate_der, b"the-renewed-certificate")

    async def test_writesForAnUnknownPrincipalRaiseIdentityMissing(self) -> None:
        principal = self._principal("never-created")
        with self.assertRaises(IdentityMissing):
            # `IdentityMissing`, not the `False` a lost namespace race returns:
            # a principal with no row at all is a different thing from a row
            # that has moved, and collapsing them would let a caller mark a
            # deleted identity ready by ignoring a bool.
            await self._store.async_markKubernetesObjectsReady(
                principal=principal, namespace_name=self._newNamespaceName()
            )
        with self.assertRaises(IdentityMissing):
            await self._store.async_storeCertificate(
                principal=principal,
                certificate_der=b"a-workload-certificate-in-der-form",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            )
        with self.assertRaises(IdentityMissing):
            await self._store.async_deleteIdentity(principal=principal)

    # ----------------------------------------------------- admission behaviour

    async def test_twoJobsOnOneIdentityShareTheRowAndHoldTwoReferences(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        firstToken, secondToken = uuid.uuid4(), uuid.uuid4()

        for tokenId in (firstToken, secondToken):
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
            )

        async with self._sessionMaker() as session:
            identityCount = (
                await session.execute(
                    select(func.count())
                    .select_from(TabWorkloadIdentities)
                    .where(TabWorkloadIdentities.principal == principal)
                )
            ).scalar_one()
        self.assertEqual(identityCount, 1)
        self.assertEqual(await self._async_countReferences(principal), 2)
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=firstToken, principal=principal
            )
        )
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=secondToken, principal=principal
            )
        )
        self.assertFalse(
            await self._store.async_hasReference(
                token_id=uuid.uuid4(), principal=principal
            )
        )

    async def test_admitJobWithTheSameTokenTwiceIsRefused(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        tokenId = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )

        with self.assertRaises(TokenAlreadyAdmitted):
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
            )

        # The refused admission wrote no reference of its own.
        self.assertEqual(await self._async_countReferences(principal), 1)

    async def test_admitJobForAPrincipalWithNoIdentityIsRefused(self) -> None:
        with self.assertRaises(IdentityMissing):
            await self._store.async_admitJob(
                token_id=uuid.uuid4(),
                token_expires_at=_EXPIRES_AT,
                principals=[self._principal("never-created")],
                pins=self._pinsFor([self._principal("never-created")]),
            )
        self.assertEqual(await self._async_countAdmittedTokens(), 0)

    # ------------------------------------------------------ incarnation pins

    async def test_admitJobInsertsANewRowWithItsPin(self) -> None:
        principal = self._principal("payments")
        pin = uuid.uuid4()

        records = await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins={principal: pin},
            new_identities=[
                NewIdentity(
                    principal=principal,
                    service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
                    wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
                    wrap_scheme=self._wrapper.scheme,
                )
            ],
        )

        self.assertEqual(records[0].identity_uuid, pin)
        stored = await self._store.async_loadIdentity(principal=principal)
        assert stored is not None
        self.assertEqual(stored.identity_uuid, pin)

    async def test_admitJobPinsAnUnpinnedRowAndKeepsAMatchingPin(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        loaded = await self._store.async_loadIdentity(principal=principal)
        assert loaded is not None
        self.assertIsNone(loaded.identity_uuid)
        pin = uuid.uuid4()

        for _ in range(2):
            records = await self._store.async_admitJob(
                token_id=uuid.uuid4(),
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins={principal: pin},
            )
            self.assertEqual(records[0].identity_uuid, pin)

        self.assertEqual(await self._async_countReferences(principal), 2)

    async def test_admitJobRefusesARowPinnedToAnotherIncarnationAndWritesNothing(
        self,
    ) -> None:
        """A pin is never overwritten, and the refused admission is rolled back.

        The second admission names an identity already pinned to another
        incarnation -- what a concurrent admission leaves behind between the
        admitter's read and this transaction. Its `jti` is not burnt, it adds
        no reference, and the row keeps the first pin.
        """
        principal = self._principal("payments")
        ledger = self._principal("ledger")
        await self._async_createIdentity(principal)
        firstPin, secondPin = uuid.uuid4(), uuid.uuid4()
        await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins={principal: firstPin},
        )
        refusedToken = uuid.uuid4()

        with self.assertRaises(IncarnationPinConflict) as raised:
            await self._store.async_admitJob(
                token_id=refusedToken,
                token_expires_at=_EXPIRES_AT,
                # A second, new identity in the same admission: rolled back
                # with everything else.
                principals=[ledger, principal],
                pins={ledger: uuid.uuid4(), principal: secondPin},
                new_identities=[
                    NewIdentity(
                        principal=ledger,
                        service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
                        wrapped_private_key=self._wrapper.wrap(
                            generateOperationalKey()
                        ),
                        wrap_scheme=self._wrapper.scheme,
                    )
                ],
            )

        self.assertEqual(raised.exception.principal, principal)
        self.assertEqual(raised.exception.pinned_identity_uuid, firstPin)
        self.assertEqual(raised.exception.admitted_identity_uuid, secondPin)
        stored = await self._store.async_loadIdentity(principal=principal)
        assert stored is not None
        self.assertEqual(stored.identity_uuid, firstPin)
        self.assertIsNone(await self._store.async_loadIdentity(principal=ledger))
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=refusedToken))
        self.assertEqual(await self._async_countReferences(principal), 1)
        self.assertEqual(await self._async_countAdmittedTokens(), 1)

    async def test_admitJobRefusesPinsThatDoNotNameEveryPrincipal(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        for pins in ({}, {principal: uuid.uuid4(), self._principal("x"): uuid.uuid4()}):
            with self.subTest(pins=pins):
                with self.assertRaises(ValueError):
                    await self._store.async_admitJob(
                        token_id=uuid.uuid4(),
                        token_expires_at=_EXPIRES_AT,
                        principals=[principal],
                        pins=pins,
                    )
        self.assertEqual(await self._async_countAdmittedTokens(), 0)

    async def test_pinIdentityPinsAnUnpinnedRowAndNeverOverwrites(self) -> None:
        """The certifier's pin (design §8.3, *Pin*): the first pin sticks, a
        later one answers the stored pin, and a missing row raises."""
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        first = uuid.uuid4()
        second = uuid.uuid4()

        self.assertEqual(
            await self._store.async_pinIdentity(
                principal=principal, identity_uuid=first
            ),
            first,
        )
        self.assertEqual(
            await self._store.async_pinIdentity(
                principal=principal, identity_uuid=second
            ),
            first,
        )
        stored = await self._store.async_loadIdentity(principal=principal)
        assert stored is not None
        self.assertEqual(stored.identity_uuid, first)

        with self.assertRaises(IdentityMissing):
            await self._store.async_pinIdentity(
                principal=self._principal("ghost"), identity_uuid=first
            )

    async def test_endIncarnationEndsOnlyAMatchingPinOnce(self) -> None:
        """*End*: only the pinned incarnation ends, once, and never an unpinned
        row."""
        principal = self._principal("payments")
        unpinned = self._principal("ledger")
        await self._async_createIdentity(principal)
        await self._async_createIdentity(unpinned)
        pin = self._pinsFor([principal])[principal]
        await self._store.async_pinIdentity(principal=principal, identity_uuid=pin)

        self.assertFalse(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=uuid.uuid4()
            )
        )
        notEnded = await self._store.async_loadIdentity(principal=principal)
        assert notEnded is not None
        self.assertIsNone(notEnded.incarnation_ended_at)

        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=pin
            )
        )
        ended = await self._store.async_loadIdentity(principal=principal)
        assert ended is not None
        self.assertIsNotNone(ended.incarnation_ended_at)
        self.assertEqual(ended.identity_uuid, pin)

        self.assertFalse(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=pin
            )
        )
        again = await self._store.async_loadIdentity(principal=principal)
        assert again is not None
        self.assertEqual(again.incarnation_ended_at, ended.incarnation_ended_at)

        self.assertFalse(
            await self._store.async_endIncarnation(
                principal=unpinned, identity_uuid=pin
            )
        )
        stillOpen = await self._store.async_loadIdentity(principal=unpinned)
        assert stillOpen is not None
        self.assertIsNone(stillOpen.incarnation_ended_at)
        self.assertIsNone(stillOpen.identity_uuid)

    async def test_bothCertificationListsExcludeEndedRows(self) -> None:
        """An ended row is never certified or renewed again (*End*)."""
        uncertified = self._principal("fresh")
        uncertifiedEnded = self._principal("fresh-ended")
        certified = self._principal("payments")
        certifiedEnded = self._principal("payments-ended")
        everyone = [uncertified, uncertifiedEnded, certified, certifiedEnded]
        for principal in everyone:
            await self._async_createIdentity(principal)
        for principal in (certified, certifiedEnded):
            await self._store.async_storeCertificate(
                principal=principal,
                certificate_der=b"a-workload-certificate-in-der-form",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            )
        pins = self._pinsFor(everyone)
        await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_EXPIRES_AT,
            principals=everyone,
            pins=pins,
        )
        for principal in (uncertifiedEnded, certifiedEnded):
            self.assertTrue(
                await self._store.async_endIncarnation(
                    principal=principal, identity_uuid=pins[principal]
                )
            )

        needing = await self._store.async_listIdentitiesNeedingCertificate()
        self.assertEqual([record.principal for record in needing], [uncertified])
        due = await self._store.async_listIdentitiesDueForRenewal(
            now=_ISSUED_AT + datetime.timedelta(hours=3, minutes=1), fraction=0.5
        )
        self.assertEqual([record.principal for record in due], [certified])

    async def test_loadIdentitiesAnswersEveryHeldRowInOneRead(self) -> None:
        held = self._principal("payments")
        absent = self._principal("ledger")
        await self._async_createIdentity(held)
        counting = _CountingSessionMaker(self._sessionMaker)
        store = WorkloadStore(
            session_maker=counting, namespace_name_factory=self._newNamespaceName
        )

        loaded = await store.async_loadIdentities(principals=[held, absent, held])

        self.assertEqual(list(loaded), [held])
        self.assertIsNone(loaded[held].identity_uuid)
        self.assertEqual(counting.sessions, 1)

    async def test_resolveReferencedIdentityAnswersFromOneSnapshot(self) -> None:
        """The reference check and the placement in a single read.

        Two reads could be split by a `ReleaseJob`, and the pair would then
        report "admitted, and here is where it runs" about references that no
        longer exist. The session count is what pins that: it is one, so there
        is no instant between the two halves for a release to land in.
        """
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        await self._async_markReady(principal)
        tokenId = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        countingMaker = _CountingSessionMaker(self._sessionMaker)
        store = WorkloadStore(
            session_maker=countingMaker,
            namespace_name_factory=self._newNamespaceName,
        )

        record = await store.async_resolveReferencedIdentity(
            token_id=tokenId, principal=principal
        )

        assert record is not None
        self.assertEqual(record.principal, principal)
        self.assertEqual(record.namespace_name, self._drawnNamespaceNames[-1])
        self.assertEqual(record.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME)
        self.assertTrue(record.kubernetes_objects_ready)
        self.assertEqual(
            countingMaker.sessions,
            1,
            "the reference and the identity must come from one snapshot",
        )

    async def test_resolveReferencedIdentityIsNoneWithoutAReference(self) -> None:
        """No reference is no answer -- before admission and after release."""
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        tokenId = uuid.uuid4()

        # An identity that exists, under a token that never admitted it.
        self.assertIsNone(
            await self._store.async_resolveReferencedIdentity(
                token_id=tokenId, principal=principal
            )
        )

        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        self.assertIsNotNone(
            await self._store.async_resolveReferencedIdentity(
                token_id=tokenId, principal=principal
            )
        )

        await self._store.async_releaseJob(token_id=tokenId)

        # The identity row survives -- another job may admit it again -- but the
        # released token can no longer resolve it.
        self.assertIsNotNone(await self._store.async_loadIdentity(principal=principal))
        self.assertIsNone(
            await self._store.async_resolveReferencedIdentity(
                token_id=tokenId, principal=principal
            )
        )
        # And an identity this cluster has never seen resolves to nothing.
        self.assertIsNone(
            await self._store.async_resolveReferencedIdentity(
                token_id=tokenId, principal=self._principal("never-created")
            )
        )

    async def test_releaseJobStampsOnlyWhenTheLastReferenceGoes(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        firstToken, secondToken, thirdToken = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        for tokenId in (firstToken, secondToken):
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
            )

        await self._store.async_releaseJob(token_id=firstToken)
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertIsNone(
            record.unreferenced_since,
            "an identity another job still references must not be stamped",
        )

        await self._store.async_releaseJob(token_id=secondToken)
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertIsNotNone(record.unreferenced_since)
        self.assertIsNotNone(record.unreferenced_since.tzinfo)
        self.assertEqual(await self._async_countReferences(principal), 0)

        await self._store.async_admitJob(
            token_id=thirdToken,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertIsNone(
            record.unreferenced_since,
            "a third admission must put the identity back into the renewal loop",
        )

    async def test_releaseJobsNotInDropsOnlyAbsentJobsAdmittedBeforeTheStamp(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        liveToken, deadToken = uuid.uuid4(), uuid.uuid4()
        for tokenId in (liveToken, deadToken):
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
            )

        # The snapshot Flow Server took, stamped by the database's own clock so
        # the comparison is against the same time source the rows carry.
        asOf = await self._async_databaseNow()
        await asyncio.sleep(0.05)

        # A job admitted after the snapshot was taken could not have appeared in
        # it, and must survive even though it is absent.
        raceToken = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=raceToken,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )

        released = await self._store.async_releaseJobsNotIn(
            live_token_ids=[liveToken], as_of=asOf, grace=_NO_GRACE
        )

        self.assertEqual(released, [deadToken])
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=liveToken, principal=principal
            )
        )
        self.assertTrue(
            await self._store.async_hasReference(
                token_id=raceToken, principal=principal
            ),
            "a job admitted after the snapshot must not be released",
        )
        self.assertFalse(
            await self._store.async_hasReference(
                token_id=deadToken, principal=principal
            )
        )
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertIsNone(record.unreferenced_since)

    async def test_releaseJobsNotInStampsIdentitiesLeftWithNoReference(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        deadToken = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=deadToken,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        asOf = await self._async_databaseNow()

        released = await self._store.async_releaseJobsNotIn(
            live_token_ids=[], as_of=asOf, grace=_NO_GRACE
        )

        self.assertEqual(released, [deadToken])
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        self.assertIsNotNone(record.unreferenced_since)

    async def test_deleteIdentityRefusesWhileAJobReferencesIt(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        tokenId = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )

        with self.assertRaises(IdentityStillReferenced):
            await self._store.async_deleteIdentity(principal=principal)
        self.assertIsNotNone(await self._store.async_loadIdentity(principal=principal))

        await self._store.async_releaseJob(token_id=tokenId)
        await self._store.async_deleteIdentity(principal=principal)
        self.assertIsNone(await self._store.async_loadIdentity(principal=principal))

    # ------------------------------------------------------- ended release

    async def _async_endedIdentity(
        self, principal: str, *, referenced: bool
    ) -> tuple[uuid.UUID, uuid.UUID]:
        """An identity admitted, pinned and ended the way production does it.

        Admitted through `async_admitJob` with its new identity, as
        `JobAdmitter` admits one, and ended through `async_endIncarnation`, as
        the certifier ends one. Its job is released unless `referenced`.
        Returns `(token id, pin)`.
        """
        tokenId = uuid.uuid4()
        pins = self._pinsFor([principal])
        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=pins,
            new_identities=[self._newIdentity(principal)],
        )
        self.assertTrue(
            await self._store.async_endIncarnation(
                principal=principal, identity_uuid=pins[principal]
            )
        )
        if not referenced:
            await self._store.async_releaseJob(token_id=tokenId)
        return tokenId, pins[principal]

    def _newIdentity(self, principal: str) -> NewIdentity:
        return NewIdentity(
            principal=principal,
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )

    async def _async_releasedRecords(self) -> dict[str, tuple[str, uuid.UUID]]:
        """`tab_released_identity_namespaces`, read straight off the table."""
        async with self._sessionMaker() as session:
            rows = (
                (await session.execute(select(TabReleasedIdentityNamespaces)))
                .scalars()
                .all()
            )
        return {
            row.namespace_name: (row.principal, row.identity_uuid) for row in rows
        }

    async def test_releaseEndedIdentitiesReleasesOnlyEndedRowsWithNoReference(
        self,
    ) -> None:
        """*Release*: an ended row at zero references, and nothing else.

        Four rows: ended and unreferenced, ended and still referenced, live
        and unreferenced, live and referenced. Only the first is deleted --
        key material with it, and no grace period -- and its namespace is
        recorded under its principal and pin. A second pass finds nothing.
        """
        endedFree = self._principal("ended-free")
        endedHeld = self._principal("ended-held")
        liveFree = self._principal("live-free")
        liveHeld = self._principal("live-held")
        _, endedPin = await self._async_endedIdentity(endedFree, referenced=False)
        await self._async_endedIdentity(endedHeld, referenced=True)
        for principal in (liveFree, liveHeld):
            tokenId = uuid.uuid4()
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
                new_identities=[self._newIdentity(principal)],
            )
            if principal == liveFree:
                await self._store.async_releaseJob(token_id=tokenId)
        endedNamespace = (
            await self._store.async_loadIdentity(principal=endedFree)
        ).namespace_name

        released = await self._store.async_releaseEndedIdentities()

        self.assertEqual(
            [(r.namespace_name, r.principal, r.identity_uuid) for r in released],
            [(endedNamespace, endedFree, endedPin)],
        )
        self.assertIsNotNone(released[0].released_at)
        self.assertIsNone(await self._store.async_loadIdentity(principal=endedFree))
        for principal in (endedHeld, liveFree, liveHeld):
            self.assertIsNotNone(
                await self._store.async_loadIdentity(principal=principal), principal
            )
        self.assertEqual(
            await self._async_releasedRecords(),
            {endedNamespace: (endedFree, endedPin)},
        )
        self.assertEqual(
            [
                (r.namespace_name, r.principal, r.identity_uuid)
                for r in await self._store.async_listReleasedNamespaces()
            ],
            [(endedNamespace, endedFree, endedPin)],
        )
        self.assertEqual(await self._store.async_releaseEndedIdentities(), [])

    async def test_referencedPrincipalsAnswersWhichHoldAReference(self) -> None:
        held = self._principal("held")
        released = self._principal("released")
        await self._async_endedIdentity(held, referenced=True)
        await self._async_endedIdentity(released, referenced=False)

        self.assertEqual(
            await self._store.async_referencedPrincipals(
                [held, released, self._principal("unknown")]
            ),
            {held},
        )
        self.assertEqual(await self._store.async_referencedPrincipals([]), set())

    async def test_aReleasedNamespaceNameIsNeverDrawnAgain(self) -> None:
        """A recorded namespace may still be on the cluster; no row takes its name.

        Both draws are forced onto the released name first: an admission's
        insert, and the adoption-refusal redraw. Each redraws instead, and
        the released record is untouched.
        """
        ended = self._principal("ended")
        await self._async_endedIdentity(ended, referenced=False)
        (releasedRecord,) = await self._store.async_releaseEndedIdentities()
        releasedName = releasedRecord.namespace_name

        fresh = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._forcedNamespaceNames = [releasedName, fresh]
        newcomer = self._principal("newcomer")
        records = await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_EXPIRES_AT,
            principals=[newcomer],
            pins=self._pinsFor([newcomer]),
            new_identities=[self._newIdentity(newcomer)],
        )
        self.assertEqual(records[0].namespace_name, fresh)

        redrawn = newIdentityNamespaceName(_CONTROL_NAMESPACE)
        self._forcedNamespaceNames = [releasedName, redrawn]
        moved = await self._store.async_redrawNamespaceName(
            principal=newcomer, refused_namespace_name=fresh
        )
        self.assertEqual(moved.namespace_name, redrawn)
        self.assertEqual(
            (await self._store.async_loadIdentity(principal=newcomer)).namespace_name,
            redrawn,
        )
        self.assertEqual(
            await self._async_releasedRecords(),
            {releasedName: (ended, releasedRecord.identity_uuid)},
        )

    async def test_listIdentitiesUnreferencedSinceExcludesEndedRows(self) -> None:
        """An ended row is released, never idle-removed after 24 hours."""
        ended = self._principal("ended")
        idle = self._principal("idle")
        await self._async_endedIdentity(ended, referenced=False)
        idleToken = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=idleToken,
            token_expires_at=_EXPIRES_AT,
            principals=[idle],
            pins=self._pinsFor([idle]),
            new_identities=[self._newIdentity(idle)],
        )
        await self._store.async_releaseJob(token_id=idleToken)
        endedRow = await self._store.async_loadIdentity(principal=ended)
        self.assertIsNotNone(endedRow.unreferenced_since)

        before = await self._async_databaseNow() + datetime.timedelta(seconds=1)
        stale = await self._store.async_listIdentitiesUnreferencedSince(before=before)

        self.assertEqual([record.principal for record in stale], [idle])

    async def test_deleteReleasedNamespaceForgetsTheRecordOnce(self) -> None:
        first = self._principal("first")
        second = self._principal("second")
        await self._async_endedIdentity(first, referenced=False)
        await self._async_endedIdentity(second, referenced=False)
        released = {
            record.principal: record.namespace_name
            for record in await self._store.async_releaseEndedIdentities()
        }

        self.assertTrue(
            await self._store.async_deleteReleasedNamespace(released[first])
        )
        self.assertFalse(
            await self._store.async_deleteReleasedNamespace(released[first])
        )

        self.assertEqual(
            [r.namespace_name for r in await self._store.async_listReleasedNamespaces()],
            [released[second]],
        )

    # -------------------------------------------------------- the loops' input

    async def test_listIdentitiesDueForRenewalSkipsUnreferencedAndPreMidpoint(
        self,
    ) -> None:
        referenced = self._principal("payments")
        preMidpoint = self._principal("ledger")
        unreferenced = self._principal("archive")
        uncertified = self._principal("fresh")
        for principal in (referenced, preMidpoint, unreferenced, uncertified):
            await self._async_createIdentity(principal)

        for principal in (referenced, preMidpoint, unreferenced):
            await self._store.async_storeCertificate(
                principal=principal,
                certificate_der=b"a-workload-certificate-in-der-form",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            )
        # `referenced` and `preMidpoint` are held by a job; `unreferenced` is
        # released, which is what takes it out of the renewal loop.
        await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_EXPIRES_AT,
            principals=[referenced, preMidpoint],
            pins=self._pinsFor([referenced, preMidpoint]),
        )
        releasedToken = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=releasedToken,
            token_expires_at=_EXPIRES_AT,
            principals=[unreferenced],
            pins=self._pinsFor([unreferenced]),
        )
        await self._store.async_releaseJob(token_id=releasedToken)

        # One minute past the midpoint of a six-hour certificate.
        pastMidpoint = _ISSUED_AT + datetime.timedelta(hours=3, minutes=1)
        due = await self._store.async_listIdentitiesDueForRenewal(
            now=pastMidpoint, fraction=0.5
        )
        self.assertEqual(
            sorted(record.principal for record in due), sorted([referenced, preMidpoint])
        )

        # A moment before the midpoint nothing is due, which is what stops the
        # renewal loop re-certifying on every tick.
        beforeMidpoint = _ISSUED_AT + datetime.timedelta(hours=2, minutes=59)
        self.assertEqual(
            await self._store.async_listIdentitiesDueForRenewal(
                now=beforeMidpoint, fraction=0.5
            ),
            [],
        )

        with self.assertRaises(ValueError):
            await self._store.async_listIdentitiesDueForRenewal(
                now=pastMidpoint, fraction=1.0
            )

    async def test_listIdentitiesUnreferencedSinceSelectsOnlyStampedIdentities(
        self,
    ) -> None:
        released = self._principal("archive")
        held = self._principal("payments")
        for principal in (released, held):
            await self._async_createIdentity(principal)
        releasedToken, heldToken = uuid.uuid4(), uuid.uuid4()
        await self._store.async_admitJob(
            token_id=releasedToken,
            token_expires_at=_EXPIRES_AT,
            principals=[released],
            pins=self._pinsFor([released]),
        )
        await self._store.async_admitJob(
            token_id=heldToken,
            token_expires_at=_EXPIRES_AT,
            principals=[held],
            pins=self._pinsFor([held]),
        )
        await self._store.async_releaseJob(token_id=releasedToken)

        before = await self._async_databaseNow() + datetime.timedelta(seconds=1)
        stale = await self._store.async_listIdentitiesUnreferencedSince(before=before)
        self.assertEqual([record.principal for record in stale], [released])

        # Nothing has been unreferenced since a moment in the past.
        long_ago = _ISSUED_AT - datetime.timedelta(days=1)
        self.assertEqual(
            await self._store.async_listIdentitiesUnreferencedSince(before=long_ago), []
        )

    async def test_purgeExpiredAdmittedTokensRemovesOnlyExpiredRows(self) -> None:
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        expiredToken, liveToken = uuid.uuid4(), uuid.uuid4()
        await self._store.async_admitJob(
            token_id=expiredToken,
            token_expires_at=_ISSUED_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        await self._store.async_admitJob(
            token_id=liveToken,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )

        # Past the last instant the expired token could still verify, which is
        # `exp + MAX_CLOCK_SKEW_SECONDS`; the boundary itself has its own test.
        purged = await self._store.async_purgeExpiredAdmittedTokens(
            now=_ISSUED_AT
            + datetime.timedelta(seconds=MAX_CLOCK_SKEW_SECONDS + 1)
        )

        self.assertEqual(purged, 1)
        async with self._sessionMaker() as session:
            remaining = (
                (
                    await session.execute(
                        select(TabAdmittedCapabilityTokens.token_id)
                    )
                )
                .scalars()
                .all()
            )
        self.assertEqual(list(remaining), [liveToken])

        # A token that is still valid stays, so the replay defence still holds.
        self.assertEqual(
            await self._store.async_purgeExpiredAdmittedTokens(now=_ISSUED_AT), 0
        )

    async def test_purgeKeepsATokenThatStillVerifiesInsideTheClockSkew(self) -> None:
        """The window a purge at `exp` left open.

        The capability token verifier accepts a token until
        `exp + MAX_CLOCK_SKEW_SECONDS`. Forgetting the burnt `jti` at `exp`
        therefore left an interval in which the token still verified and its
        admission was already gone, so a genuine replay would have been
        admitted a second time -- and, on the other side, a submitter retrying
        a lost SubmitJob would have been told `REJECTED_TOKEN` instead of being
        given the job their token produced.
        """
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        tokenId = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_ISSUED_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )

        # One second before the verifier stops accepting it.
        stillVerifies = _ISSUED_AT + datetime.timedelta(
            seconds=MAX_CLOCK_SKEW_SECONDS - 1
        )
        self.assertEqual(
            await self._store.async_purgeExpiredAdmittedTokens(now=stillVerifies), 0
        )
        self.assertTrue(await self._store.async_isTokenAdmitted(token_id=tokenId))

        # And one second after, when nothing can present it any more.
        past = _ISSUED_AT + datetime.timedelta(seconds=MAX_CLOCK_SKEW_SECONDS + 1)
        self.assertEqual(
            await self._store.async_purgeExpiredAdmittedTokens(now=past), 1
        )
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))

    async def test_purgeKeepsATokenForTheWholeLastSecondItVerifies(self) -> None:
        """The one-second window the old `<=` on a full-precision clock left.

        The verifier's rule is `nowUnix > exp + skew` and its `nowUnix` is the
        clock truncated to whole seconds -- `test_verificationAtTheSkewBoundaries
        Succeeds` in `//lumecode/iam/job_capability_tokens` pins that a token is
        still accepted at exactly `exp + skew`. The purge used to run
        `expires_at <= now - skew` against the untruncated clock, so from the
        very instant `now` reached `exp + skew` the row was gone while every
        verifier in the fleet went on accepting the token for the rest of that
        second: a replay would have been admitted twice, and a retry of a lost
        SubmitJob would have been told `REJECTED_TOKEN` instead of being handed
        its job.

        The three instants below are that window's edges: the boundary itself,
        a fraction past it (which is what a real clock actually reads), and the
        first instant the verifier refuses.
        """
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        tokenId = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=tokenId,
            token_expires_at=_ISSUED_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        lastVerifyingSecond = _ISSUED_AT + datetime.timedelta(
            seconds=MAX_CLOCK_SKEW_SECONDS
        )

        for now in (
            lastVerifyingSecond,
            lastVerifyingSecond + datetime.timedelta(microseconds=1),
            lastVerifyingSecond + datetime.timedelta(microseconds=999999),
        ):
            with self.subTest(now=now):
                self.assertEqual(
                    await self._store.async_purgeExpiredAdmittedTokens(now=now), 0
                )
                self.assertTrue(
                    await self._store.async_isTokenAdmitted(token_id=tokenId)
                )

        # `int(now.timestamp())` is now `exp + skew + 1`, which is the first
        # value the verifier refuses, so the `jti` is safe to forget.
        self.assertEqual(
            await self._store.async_purgeExpiredAdmittedTokens(
                now=lastVerifyingSecond + datetime.timedelta(seconds=1)
            ),
            1,
        )
        self.assertFalse(await self._store.async_isTokenAdmitted(token_id=tokenId))

    # ------------------------------------------------------------ log secrecy

    async def test_storeLogsNoKeyMaterial(self) -> None:
        principal = self._principal("payments")
        key = generateOperationalKey()
        wrapped = self._wrapper.wrap(key)

        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
        rootLogger = logging.getLogger()
        rootLogger.addHandler(handler)
        try:
            await self._store.async_createIdentity(
                principal=principal,
                namespace_name=self._newNamespaceName(),
                service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
                wrapped_private_key=wrapped,
                wrap_scheme=self._wrapper.scheme,
            )
            tokenId = uuid.uuid4()
            await self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
            )
            await self._async_markReady(principal)
            await self._store.async_storeCertificate(
                principal=principal,
                certificate_der=b"a-workload-certificate-in-der-form",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            )
            await self._store.async_releaseJob(token_id=tokenId)
            await self._store.async_deleteIdentity(principal=principal)
        finally:
            rootLogger.removeHandler(handler)

        self.assertTrue(handler.lines, "expected the store to log at INFO")
        self.assertTrue(
            any(principal in line for line in handler.lines),
            "expected the principal in the store's INFO logs",
        )
        for line in handler.lines:
            lineBytes = line.encode("utf-8", "replace")
            for secret in (key.private_bytes_raw(), wrapped):
                self.assertNotIn(secret, lineBytes)
                self.assertNotIn(secret.hex(), line)
                self.assertNotIn(base64.b64encode(secret).decode(), line)

    # -------------------------------------------------------- the updated_at

    async def test_everyMutatingMethodAdvancesUpdatedAt(self) -> None:
        """`updated_at` must move for every write, or nothing can trust it.

        One test rather than one per method on purpose: the property is that
        *no* mutating path forgets `updated_at=func.now()`, and a per-method
        test proves that only for the methods somebody remembered to write one
        for. Each step reads the row, calls one method, and reads again;
        `func.now()` is the transaction's start time in PostgreSQL, so
        successive transactions are strictly ordered.
        """
        principal = self._principal("payments")
        await self._async_createIdentity(principal)
        tokenId = uuid.uuid4()

        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_markKubernetesObjectsReady",
            lambda: self._async_markReady(principal),
        )
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_markKubernetesObjectsNotReady",
            lambda: self._store.async_markKubernetesObjectsNotReady(
                principal=principal
            ),
        )
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_storeCertificate",
            lambda: self._store.async_storeCertificate(
                principal=principal,
                certificate_der=b"the-workload-certificate",
                issued_at=_ISSUED_AT,
                expires_at=_EXPIRES_AT,
            ),
        )
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_pinIdentity",
            lambda: self._store.async_pinIdentity(
                principal=principal,
                identity_uuid=self._pinsFor([principal])[principal],
            ),
        )
        # Admission revives the identity, which is a change to the row.
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_admitJob",
            lambda: self._store.async_admitJob(
                token_id=tokenId,
                token_expires_at=_EXPIRES_AT,
                principals=[principal],
                pins=self._pinsFor([principal]),
            ),
        )
        # Release stamps `unreferenced_since` on the identity left with none.
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_releaseJob",
            lambda: self._store.async_releaseJob(token_id=tokenId),
        )

        secondToken = uuid.uuid4()
        await self._store.async_admitJob(
            token_id=secondToken,
            token_expires_at=_EXPIRES_AT,
            principals=[principal],
            pins=self._pinsFor([principal]),
        )
        # `as_of` is the database's own clock, read after the reference was
        # written, which is what the reconciliation caller passes: a snapshot
        # time later than every reference it could have seen.
        asOf = await self._async_databaseNow()
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_releaseJobsNotIn",
            lambda: self._store.async_releaseJobsNotIn(
                live_token_ids=[], as_of=asOf, grace=_NO_GRACE
            ),
        )
        self.assertIsNotNone(
            (await self._store.async_loadIdentity(principal=principal))
            .unreferenced_since
        )
        await self._async_assertAdvancesUpdatedAt(
            principal,
            "async_endIncarnation",
            lambda: self._store.async_endIncarnation(
                principal=principal,
                identity_uuid=self._pinsFor([principal])[principal],
            ),
        )

    async def _async_assertAdvancesUpdatedAt(
        self, principal: str, method_name: str, call
    ) -> None:
        before = await self._store.async_loadIdentity(principal=principal)
        assert before is not None
        await call()
        after = await self._store.async_loadIdentity(principal=principal)
        assert after is not None
        self.assertGreater(
            after.updated_at,
            before.updated_at,
            f"{method_name} left updated_at at {before.updated_at}",
        )

    # ----------------------------------------------------------------- helper

    async def _async_databaseNow(self) -> datetime.datetime:
        """The database's own clock, which is what stamps `created_at`."""
        async with self._sessionMaker() as session:
            return (await session.execute(select(func.now()))).scalar_one()


if __name__ == "__main__":
    unittest.main()
