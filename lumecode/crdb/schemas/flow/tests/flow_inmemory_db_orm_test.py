from __future__ import annotations

import asyncio
import datetime
import hashlib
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
from sqlalchemy import delete, func, insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.flow.db_orm_models import (
    TabClusters,
    TabControllers,
    TabDagLinkEgressEndpoints,
    TabDagLinkGroups,
    TabDagLinks,
    TabDagOperators,
    TabDagScatterGatherGroupBindings,
    TabFlowJobs,
    TabLinks,
    TabNodeLatestHeartbeats,
    TabNodes,
    TabOperatorInstances,
    TabPorts,
    t_join_port_link_bindings,
)


logger = logging.getLogger(__name__)


class FlowInmemoryDbOrmTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

        self._tmpDir = tempfile.TemporaryDirectory(prefix="flow_inmemory_db_orm_test_")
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
            f"postgresql+asyncpg://postgres@/flow?"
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
        relpath = "_main/lumecode/crdb/schemas/flow/flow_inmemory_db_server"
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
                "lumecode/crdb/schemas/flow/flow_inmemory_db_server",
            )
            if os.path.exists(candidate):
                return candidate

        raise RuntimeError("could not resolve flow_inmemory_db_server binary from runfiles")

    def _startDbServer(self) -> subprocess.Popen[str]:
        binaryPath = self._resolveDbServerBinary()
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"

        command = [
            binaryPath,
            f"--bind=unix://{self._socketDir}",
            "--database",
            "flow",
            "--sql-port",
            str(self._sqlPort),
            "--store-size",
            "1GiB",
        ]
        logger.info("starting flow_inmemory_db_server: %s", " ".join(command))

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
                logger.info("flow_inmemory_db_server: %s", line.rstrip())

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
                    f"flow_inmemory_db_server exited early with code {self._serverProcess.returncode}\n"
                    f"Recent output:\n{outputTail}"
                )

            if not os.path.exists(socketPath):
                await asyncio.sleep(self._startupPollS)
                continue

            try:
                async with self._sessionMaker() as session:
                    # Wait for migrations to finish before CRUD begins.
                    await session.execute(select(TabControllers.id).limit(1))
                    await session.execute(select(TabFlowJobs).limit(1))
                return
            except Exception as exc:
                lastError = exc

            await asyncio.sleep(self._startupPollS)

        outputTail = "".join(self._serverOutput[-120:])
        raise RuntimeError(
            f"timed out waiting for flow in-memory DB readiness over UDS. "
            f"Last error: {lastError}\nRecent output:\n{outputTail}"
        )

    async def test_crudThroughOrmModels(self) -> None:
        clusterId = uuid.uuid4()
        controllerId = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(TabClusters(id=clusterId, name=f"cluster-{clusterId.hex[:8]}"))
                txSession.add(
                    TabControllers(
                        id=controllerId,
                        usecase="OPERATORS",
                        name="controller-alpha",
                        cluster_id=clusterId,
                    )
                )

        async with self._sessionMaker() as session:
            fetchedCluster = (
                await session.execute(select(TabClusters).where(TabClusters.id == clusterId))
            ).scalar_one()
            fetchedController = (
                await session.execute(select(TabControllers).where(TabControllers.id == controllerId))
            ).scalar_one()

        self.assertEqual(fetchedCluster.name, f"cluster-{clusterId.hex[:8]}")
        self.assertEqual(fetchedController.name, "controller-alpha")
        self.assertEqual(fetchedController.cluster_id, clusterId)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                controllerToUpdate = (
                    await txSession.execute(select(TabControllers).where(TabControllers.id == controllerId))
                ).scalar_one()
                controllerToUpdate.name = "controller-beta"

        async with self._sessionMaker() as session:
            updatedController = (
                await session.execute(select(TabControllers).where(TabControllers.id == controllerId))
            ).scalar_one()

        self.assertEqual(updatedController.name, "controller-beta")

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                controllerToDelete = (
                    await txSession.execute(select(TabControllers).where(TabControllers.id == controllerId))
                ).scalar_one()
                clusterToDelete = (
                    await txSession.execute(select(TabClusters).where(TabClusters.id == clusterId))
                ).scalar_one()
                await txSession.delete(controllerToDelete)
                await txSession.delete(clusterToDelete)

        async with self._sessionMaker() as session:
            remainingController = (
                await session.execute(select(TabControllers.id).where(TabControllers.id == controllerId))
            ).scalar_one_or_none()
            remainingCluster = (
                await session.execute(select(TabClusters.id).where(TabClusters.id == clusterId))
            ).scalar_one_or_none()

        self.assertIsNone(remainingController)
        self.assertIsNone(remainingCluster)

        async with self._sessionMaker() as session:
            dagLinkColumns = set(
                (
                    await session.execute(
                        text(
                            """
                            SELECT column_name
                            FROM information_schema.columns
                            WHERE table_schema = 'public'
                              AND table_name = 'tab_dag_links'
                              AND column_name IN ('parent_link', 'link_group', 'group_subport')
                            """
                        )
                    )
                ).scalars()
            )
            tableNames = set(
                (
                    await session.execute(
                        text(
                            """
                            SELECT table_name
                            FROM information_schema.tables
                            WHERE table_schema = 'public'
                              AND table_name IN (
                                'tab_dag_link_groups',
                                'tab_dag_link_group_sublinks'
                              )
                            """
                        )
                    )
                ).scalars()
            )

        self.assertEqual(dagLinkColumns, {"parent_link", "link_group", "group_subport"})
        self.assertEqual(tableNames, {"tab_dag_link_groups", "tab_dag_link_group_sublinks"})

        constraintClusterId = uuid.uuid4()
        constraintControllerId = uuid.uuid4()
        rootLinkId = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(TabClusters(id=constraintClusterId, name=f"cluster-{constraintClusterId.hex[:8]}"))
                txSession.add(
                    TabControllers(
                        id=constraintControllerId,
                        usecase="OPERATORS",
                        name=f"controller-{constraintControllerId.hex[:8]}",
                        cluster_id=constraintClusterId,
                    )
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_links (id, link_name, controller_id, payload_type, link_class)
                        VALUES (:id, :link_name, :controller_id, :payload_type, :link_class)
                        """
                    ),
                    {
                        "id": rootLinkId,
                        "link_name": "root-link",
                        "controller_id": constraintControllerId,
                        "payload_type": b"root",
                        "link_class": "REGULAR",
                    },
                )

        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txSession = txContext.session
                    await txSession.execute(
                        text(
                            """
                            INSERT INTO tab_links
                                (id, link_name, controller_id, payload_type, link_class, parent_link_id, group_subport)
                            VALUES
                                (:id, :link_name, :controller_id, :payload_type, :link_class, :parent_link_id, :group_subport)
                            """
                        ),
                        {
                            "id": uuid.uuid4(),
                            "link_name": "invalid-regular-link",
                            "controller_id": constraintControllerId,
                            "payload_type": b"invalid",
                            "link_class": "REGULAR",
                            "parent_link_id": rootLinkId,
                            "group_subport": "left",
                        },
                    )

    async def test_startupPolicyDefaultsToEmptyJsonb(self) -> None:
        clusterId = uuid.uuid4()
        jobId = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(TabClusters(id=clusterId, name=f"cluster-{clusterId.hex[:8]}"))
                await txSession.flush()
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_flow_jobs (id, serialized_dag, owner, cluster_id)
                        VALUES (:id, :serialized_dag, :owner, :cluster_id)
                        """
                    ),
                    {
                        "id": jobId,
                        "serialized_dag": "dag-v1",
                        "owner": "owner-a",
                        "cluster_id": clusterId,
                    },
                )

        async with self._sessionMaker() as session:
            startupPolicy = (
                await session.execute(
                    text("SELECT startup_policy::text FROM tab_flow_jobs WHERE id = :job_id"),
                    {"job_id": jobId},
                )
            ).scalar_one()

        self.assertEqual(startupPolicy, "{}")

    async def test_debugEnabledDefaultsToFalse(self) -> None:
        clusterId = uuid.uuid4()
        jobId = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(TabClusters(id=clusterId, name=f"cluster-{clusterId.hex[:8]}"))
                await txSession.flush()
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_flow_jobs (id, serialized_dag, owner, cluster_id)
                        VALUES (:id, :serialized_dag, :owner, :cluster_id)
                        """
                    ),
                    {
                        "id": jobId,
                        "serialized_dag": "dag-v1",
                        "owner": "owner-a",
                        "cluster_id": clusterId,
                    },
                )

        async with self._sessionMaker() as session:
            debugEnabled = (
                await session.execute(
                    text("SELECT debug_enabled FROM tab_flow_jobs WHERE id = :job_id"),
                    {"job_id": jobId},
                )
            ).scalar_one()

        self.assertIs(debugEnabled, False)

    async def test_debugEnabledRoundTripsThroughOrm(self) -> None:
        clusterId = uuid.uuid4()
        debugJobId = uuid.uuid4()
        plainJobId = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(TabClusters(id=clusterId, name=f"cluster-{clusterId.hex[:8]}"))
                await txSession.flush()
                txSession.add(
                    TabFlowJobs(
                        id=debugJobId,
                        serialized_dag="dag-v1",
                        owner="owner-a",
                        cluster_id=clusterId,
                        debug_enabled=True,
                    )
                )
                txSession.add(
                    TabFlowJobs(
                        id=plainJobId,
                        serialized_dag="dag-v1",
                        owner="owner-a",
                        cluster_id=clusterId,
                        debug_enabled=False,
                    )
                )

        async with self._sessionMaker() as session:
            debugRow = (
                await session.execute(
                    select(TabFlowJobs.debug_enabled).where(TabFlowJobs.id == debugJobId)
                )
            ).one()
            plainRow = (
                await session.execute(
                    select(TabFlowJobs.debug_enabled).where(TabFlowJobs.id == plainJobId)
                )
            ).one()

        self.assertIs(debugRow.debug_enabled, True)
        self.assertIs(plainRow.debug_enabled, False)

        # The debug choice must survive later lifecycle mutations that do not
        # mention debug_enabled, since cleanup paths read it after the job has
        # already moved on from the status it had at StartJob.
        for nextStatus in ("STARTED", "FINISHED"):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txSession = txContext.session
                    await txSession.execute(
                        text(
                            """
                            UPDATE tab_flow_jobs
                            SET status = :status, last_action_ts = now()
                            WHERE id = :job_id
                            """
                        ),
                        {"status": nextStatus, "job_id": debugJobId},
                    )

        async with self._sessionMaker() as session:
            mutatedRow = (
                await session.execute(
                    select(TabFlowJobs.status, TabFlowJobs.debug_enabled).where(
                        TabFlowJobs.id == debugJobId
                    )
                )
            ).one()

        self.assertEqual(mutatedRow.status, "FINISHED")
        self.assertIs(mutatedRow.debug_enabled, True)

        # debug_enabled is NOT NULL, so an explicit NULL must be rejected rather
        # than silently falling back to the column default.
        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txSession = txContext.session
                    await txSession.execute(
                        text(
                            """
                            INSERT INTO tab_flow_jobs
                                (id, serialized_dag, owner, cluster_id, debug_enabled)
                            VALUES
                                (:id, :serialized_dag, :owner, :cluster_id, :debug_enabled)
                            """
                        ),
                        {
                            "id": uuid.uuid4(),
                            "serialized_dag": "dag-v1",
                            "owner": "owner-a",
                            "cluster_id": clusterId,
                            "debug_enabled": None,
                        },
                    )

    async def test_operatorInstanceDefaultsAndConstraints(self) -> None:
        clusterId = uuid.uuid4()
        controllerId = uuid.uuid4()
        jobId = uuid.uuid4()
        operatorId = uuid.uuid4()
        nodeId1 = uuid.uuid4()
        nodeId2 = uuid.uuid4()
        executorId1 = uuid.uuid4()
        executorId2 = uuid.uuid4()

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                txSession.add(TabClusters(id=clusterId, name=f"cluster-{clusterId.hex[:8]}"))
                txSession.add(
                    TabControllers(
                        id=controllerId,
                        usecase="OPERATORS",
                        name=f"controller-{controllerId.hex[:8]}",
                        cluster_id=clusterId,
                    )
                )
                await txSession.flush()
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_flow_jobs (id, serialized_dag, owner, cluster_id)
                        VALUES (:id, :serialized_dag, :owner, :cluster_id)
                        """
                    ),
                    {
                        "id": jobId,
                        "serialized_dag": "dag-v1",
                        "owner": "owner-a",
                        "cluster_id": clusterId,
                    },
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_dag_operators (id, flow_job_id, name, image_url, serialized_operator)
                        VALUES (:id, :flow_job_id, :name, :image_url, :serialized_operator)
                        """
                    ),
                    {
                        "id": operatorId,
                        "flow_job_id": jobId,
                        "name": "operator-a",
                        "image_url": "example.com/operator:a",
                        "serialized_operator": b"operator-bytes",
                    },
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_nodes (id, name, controller_id)
                        VALUES (:id, :name, :controller_id)
                        """
                    ),
                    {
                        "id": nodeId1,
                        "name": "operator-a-0-attempt-1",
                        "controller_id": controllerId,
                    },
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_nodes (id, name, controller_id)
                        VALUES (:id, :name, :controller_id)
                        """
                    ),
                    {
                        "id": nodeId2,
                        "name": "operator-a-0-attempt-2",
                        "controller_id": controllerId,
                    },
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_executors (id, flow_job_id, name, executor_type, serialized_executor)
                        VALUES (:id, :flow_job_id, :name, :executor_type, :serialized_executor)
                        """
                    ),
                    {
                        "id": executorId1,
                        "flow_job_id": jobId,
                        "name": "operator-a-0-attempt-1",
                        "executor_type": "LOCAL_EXECUTOR",
                        "serialized_executor": b"executor-1",
                    },
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_executors (id, flow_job_id, name, executor_type, serialized_executor)
                        VALUES (:id, :flow_job_id, :name, :executor_type, :serialized_executor)
                        """
                    ),
                    {
                        "id": executorId2,
                        "flow_job_id": jobId,
                        "name": "operator-a-0-attempt-2",
                        "executor_type": "LOCAL_EXECUTOR",
                        "serialized_executor": b"executor-2",
                    },
                )
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_operator_instances (id, operator_id, slot_index, node_id, executor_id)
                        VALUES (:id, :operator_id, :slot_index, :node_id, :executor_id)
                        """
                    ),
                    {
                        "id": uuid.uuid4(),
                        "operator_id": operatorId,
                        "slot_index": 0,
                        "node_id": nodeId1,
                        "executor_id": executorId1,
                    },
                )

        async with self._sessionMaker() as session:
            instanceRow = (
                await session.execute(
                    select(TabOperatorInstances.attempt, TabOperatorInstances.state).where(
                        TabOperatorInstances.operator_id == operatorId
                    )
                )
            ).one()

        self.assertEqual(instanceRow.attempt, 1)
        self.assertEqual(instanceRow.state, "READY_TO_LAUNCH")

        with self.assertRaises(IntegrityError):
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    txSession = txContext.session
                    await txSession.execute(
                        text(
                            """
                            INSERT INTO tab_operator_instances
                                (id, operator_id, slot_index, node_id, executor_id)
                            VALUES
                                (:id, :operator_id, :slot_index, :node_id, :executor_id)
                            """
                        ),
                        {
                            "id": uuid.uuid4(),
                            "operator_id": operatorId,
                            "slot_index": 0,
                            "node_id": nodeId2,
                            "executor_id": executorId2,
                        },
                    )

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txSession = txContext.session
                await txSession.execute(
                    text(
                        """
                        INSERT INTO tab_operator_instances
                            (id, operator_id, slot_index, attempt, state, node_id, executor_id)
                        VALUES
                            (:id, :operator_id, :slot_index, :attempt, :state, :node_id, :executor_id)
                        """
                    ),
                    {
                        "id": uuid.uuid4(),
                        "operator_id": operatorId,
                        "slot_index": 1,
                        "attempt": 2,
                        "state": "PENDING",
                        "node_id": nodeId2,
                        "executor_id": executorId2,
                    },
                )

        async with self._sessionMaker() as session:
            stateRow = (
                await session.execute(
                    select(TabOperatorInstances.attempt, TabOperatorInstances.state).where(
                        TabOperatorInstances.operator_id == operatorId,
                        TabOperatorInstances.slot_index == 1,
                    )
                )
            ).one()

        self.assertEqual(stateRow.attempt, 2)
        self.assertEqual(stateRow.state, "PENDING")

    # The domain prefix `jobGraphHash` in
    # `lumecode/iam/job_capability_tokens/contract.py` uses, trailing NUL
    # included. That function is introduced one PR above this one and cannot be
    # imported here yet, so the prefix is written out; the column comment names
    # the function, and the NUL is the byte an eyeballed copy loses -- a hash
    # taken without it is 32 bytes, stores fine, and never matches the token.
    _GRAPH_HASH_DOMAIN_PREFIX = b"lumesof-job-graph-v1\0"

    @classmethod
    def _graphHash(cls, dagBytes: bytes) -> bytes:
        return hashlib.sha256(cls._GRAPH_HASH_DOMAIN_PREFIX + dagBytes).digest()

    async def _async_addJobWithToken(
        self,
        *,
        clusterId: uuid.UUID,
        jobId: uuid.UUID,
        capabilityTokenId: uuid.UUID | None,
        graphHash: bytes | None,
    ) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabFlowJobs(
                        id=jobId,
                        serialized_dag="dag-v1",
                        owner="owner-a",
                        cluster_id=clusterId,
                        capability_token_id=capabilityTokenId,
                        graph_hash=graphHash,
                    )
                )

    async def _async_addCluster(self) -> uuid.UUID:
        clusterId = uuid.uuid4()
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(TabClusters(id=clusterId, name=f"cluster-{clusterId.hex[:8]}"))
        return clusterId

    async def test_capabilityTokenIdAndGraphHashRoundTripThroughOrm(self) -> None:
        clusterId = await self._async_addCluster()
        jobId = uuid.uuid4()
        capabilityTokenId = uuid.uuid4()
        # The 32-byte SHA-256 the application computes, domain-separated the way
        # the column comment specifies.
        graphHash = self._graphHash(b"dag-v1")

        await self._async_addJobWithToken(
            clusterId=clusterId,
            jobId=jobId,
            capabilityTokenId=capabilityTokenId,
            graphHash=graphHash,
        )

        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.capability_token_id, TabFlowJobs.graph_hash).where(
                        TabFlowJobs.id == jobId
                    )
                )
            ).one()

        self.assertEqual(row.capability_token_id, capabilityTokenId)
        self.assertEqual(row.graph_hash, graphHash)
        self.assertEqual(len(row.graph_hash), 32)

    async def test_duplicateCapabilityTokenIdIsRejected(self) -> None:
        """The jti is the replay nonce, so two jobs cannot share one token."""
        clusterId = await self._async_addCluster()
        capabilityTokenId = uuid.uuid4()

        await self._async_addJobWithToken(
            clusterId=clusterId,
            jobId=uuid.uuid4(),
            capabilityTokenId=capabilityTokenId,
            graphHash=self._graphHash(b"a"),
        )

        with self.assertRaises(IntegrityError):
            await self._async_addJobWithToken(
                clusterId=clusterId,
                jobId=uuid.uuid4(),
                capabilityTokenId=capabilityTokenId,
                graphHash=self._graphHash(b"b"),
            )

    async def test_nullCapabilityTokenIdsCoexist(self) -> None:
        """Rows predating the column carry NULL, and the index must allow many.

        A plain UNIQUE index would too, but the partial predicate is what keeps
        this true on engines that treat NULLs as equal, and it is what the
        create loop depends on while old staging rows are still present.
        """
        clusterId = await self._async_addCluster()
        firstJobId = uuid.uuid4()
        secondJobId = uuid.uuid4()

        await self._async_addJobWithToken(
            clusterId=clusterId, jobId=firstJobId, capabilityTokenId=None, graphHash=None
        )
        await self._async_addJobWithToken(
            clusterId=clusterId, jobId=secondJobId, capabilityTokenId=None, graphHash=None
        )

        async with self._sessionMaker() as session:
            rows = (
                await session.execute(
                    select(TabFlowJobs.id).where(
                        TabFlowJobs.cluster_id == clusterId,
                        TabFlowJobs.capability_token_id.is_(None),
                    )
                )
            ).scalars().all()

        self.assertCountEqual(rows, [firstJobId, secondJobId])

    async def test_aGraphHashThatIsNot32BytesIsRejected(self) -> None:
        """`bytea` has no length, so only the CHECK stands between a truncated
        digest and a row that compares unequal to every real SHA-256.

        The failure this prevents is not a crash. A 31-byte value stores
        happily and then never matches the `graph_hash` claim on the capability
        token, so every admission of that job reads as a graph mismatch -- a
        security refusal, reported against a correct submission.
        """
        clusterId = await self._async_addCluster()
        truncated = self._graphHash(b"dag-v1")[:31]
        self.assertEqual(len(truncated), 31)

        with self.assertRaises(IntegrityError) as caught:
            await self._async_addJobWithToken(
                clusterId=clusterId,
                jobId=uuid.uuid4(),
                capabilityTokenId=uuid.uuid4(),
                graphHash=truncated,
            )
        self.assertIn("chk__tab_flow_jobs__graph_hash_len", str(caught.exception))

        # And the length the column is for is accepted, so the check is not
        # simply rejecting everything.
        await self._async_addJobWithToken(
            clusterId=clusterId,
            jobId=uuid.uuid4(),
            capabilityTokenId=uuid.uuid4(),
            graphHash=self._graphHash(b"dag-v1"),
        )

    async def test_aTokenIdRequiresAHashButAHashAloneIsABypassRow(self) -> None:
        """The binding is one-way, and both directions matter.

        A capability token id with no graph hash records an admission nothing
        can verify: there is no digest to compare the submitted DAG against, so
        the row asserts a binding that cannot be checked. That is rejected.

        The converse is a legitimate row and must be accepted. Under design
        8.3's transitional bypass Flow Server admits nothing and holds no
        capability token, but it still stores the hash of every submitted
        graph -- so a check written as an equality of NULL-ness would refuse
        every job on a cluster with no Security Controller, which is every
        cluster until the bypass is removed.
        """
        clusterId = await self._async_addCluster()

        with self.assertRaises(IntegrityError) as caught:
            await self._async_addJobWithToken(
                clusterId=clusterId,
                jobId=uuid.uuid4(),
                capabilityTokenId=uuid.uuid4(),
                graphHash=None,
            )
        self.assertIn("chk__tab_flow_jobs__token_requires_hash", str(caught.exception))

        bypassJobId = uuid.uuid4()
        await self._async_addJobWithToken(
            clusterId=clusterId,
            jobId=bypassJobId,
            capabilityTokenId=None,
            graphHash=self._graphHash(b"dag-v1"),
        )

        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.capability_token_id, TabFlowJobs.graph_hash).where(
                        TabFlowJobs.id == bypassJobId
                    )
                )
            ).one()
        self.assertIsNone(row.capability_token_id)
        self.assertEqual(row.graph_hash, self._graphHash(b"dag-v1"))

    async def test_capabilityTokenIndexIsUniqueAndPartial(self) -> None:
        """The index must be UNIQUE and predicated on capability_token_id IS NOT NULL."""
        async with self._sessionMaker() as session:
            result = await session.execute(
                text(
                    "SELECT indexdef FROM pg_indexes "
                    "WHERE schemaname = 'public' AND tablename = 'tab_flow_jobs' "
                    "AND indexname = :indexName"
                ),
                {"indexName": "tab_flow_jobs_capability_token_id_uk"},
            )
            definitions = [row[0] for row in result.all()]

        self.assertEqual(len(definitions), 1, definitions)
        self.assertIn("CREATE UNIQUE INDEX", definitions[0])
        self.assertIn("(capability_token_id)", definitions[0])
        self.assertIn("WHERE (capability_token_id IS NOT NULL)", definitions[0])


    async def _async_addJobWithDebugHold(
        self,
        *,
        clusterId: uuid.UUID,
        jobId: uuid.UUID,
        debugHoldSeconds: int | None,
    ) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabFlowJobs(
                        id=jobId,
                        serialized_dag="dag-v1",
                        owner="owner-a",
                        cluster_id=clusterId,
                        debug_enabled=debugHoldSeconds is not None,
                        debug_hold_seconds=debugHoldSeconds,
                    )
                )

    async def test_aJobRowHasNoNodePool(self) -> None:
        """A job names no node pool (cluster shapes design §9): the column is gone
        from the migrated table and from the generated model, and a job row
        written through the ORM round-trips without one."""
        clusterId = await self._async_addCluster()
        jobId = uuid.uuid4()
        await self._async_addJobWithDebugHold(clusterId=clusterId, jobId=jobId, debugHoldSeconds=None)

        async with self._sessionMaker() as session:
            job = await session.get(TabFlowJobs, jobId)
            columns = {
                row[0]
                for row in await session.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema = 'public' AND table_name = 'tab_flow_jobs'"
                    )
                )
            }
        logger.info("tab_flow_jobs columns after migrating: %s", sorted(columns))

        self.assertEqual(job.cluster_id, clusterId)
        self.assertIn("graph_hash", columns)
        self.assertNotIn("node_pool", columns)
        self.assertFalse(hasattr(job, "node_pool"))
        self.assertNotIn("node_pool", TabFlowJobs.__table__.columns)

    async def test_debugHoldRoundTripsAndANegativeHoldIsRejected(self) -> None:
        """NULL is no hold, 0 an indefinite one and N a finite one (design 9.2).

        All three must store as given -- 0 in particular must not collapse into
        NULL, or an indefinitely held job is released as if never held -- and a
        negative hold, which has no meaning, is refused by the CHECK.
        """
        clusterId = await self._async_addCluster()
        holds = {uuid.uuid4(): None, uuid.uuid4(): 0, uuid.uuid4(): 3600}
        for jobId, debugHoldSeconds in holds.items():
            await self._async_addJobWithDebugHold(
                clusterId=clusterId, jobId=jobId, debugHoldSeconds=debugHoldSeconds
            )

        async with self._sessionMaker() as session:
            rows = (
                await session.execute(
                    select(
                        TabFlowJobs.id,
                        TabFlowJobs.debug_enabled,
                        TabFlowJobs.debug_hold_seconds,
                        TabFlowJobs.debug_hold_until,
                    ).where(TabFlowJobs.cluster_id == clusterId)
                )
            ).all()

        self.assertEqual({row.id: row.debug_hold_seconds for row in rows}, holds)
        self.assertEqual(
            {row.id: row.debug_enabled for row in rows},
            {jobId: hold is not None for jobId, hold in holds.items()},
        )
        # Nothing has been preserved yet, so no row has a release time.
        self.assertEqual([row.debug_hold_until for row in rows], [None, None, None])

        with self.assertRaises(IntegrityError) as caught:
            await self._async_addJobWithDebugHold(
                clusterId=clusterId, jobId=uuid.uuid4(), debugHoldSeconds=-1
            )
        self.assertIn("chk__tab_flow_jobs__debug_hold_seconds_nonneg", str(caught.exception))

    async def test_debugHoldUntilIsIndexedForTheGcScan(self) -> None:
        """Flow Server writes debug_hold_until when it preserves a finite-hold
        job; the GC loop scans the partial index for due rows only, so a row
        whose release time is still in the future is not returned."""
        clusterId = await self._async_addCluster()
        dueJobId = uuid.uuid4()
        notYetDueJobId = uuid.uuid4()
        await self._async_addJobWithDebugHold(
            clusterId=clusterId, jobId=dueJobId, debugHoldSeconds=3600
        )
        await self._async_addJobWithDebugHold(
            clusterId=clusterId, jobId=notYetDueJobId, debugHoldSeconds=3600
        )
        await self._async_addJobWithDebugHold(
            clusterId=clusterId, jobId=uuid.uuid4(), debugHoldSeconds=None
        )
        now = datetime.datetime(2026, 11, 9, 12, 0, tzinfo=datetime.timezone.utc)

        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(
                    update(TabFlowJobs)
                    .where(TabFlowJobs.id == dueJobId)
                    .values(status="FAILED", debug_hold_until=now)
                )
                await txContext.session.execute(
                    update(TabFlowJobs)
                    .where(TabFlowJobs.id == notYetDueJobId)
                    .values(
                        status="FAILED",
                        debug_hold_until=now + datetime.timedelta(hours=1),
                    )
                )

        async with self._sessionMaker() as session:
            dueIds = (
                await session.execute(
                    select(TabFlowJobs.id).where(
                        TabFlowJobs.debug_hold_until.is_not(None),
                        TabFlowJobs.debug_hold_until <= now,
                    )
                )
            ).scalars().all()
            definitions = [
                row[0]
                for row in (
                    await session.execute(
                        text(
                            "SELECT indexdef FROM pg_indexes "
                            "WHERE schemaname = 'public' AND tablename = 'tab_flow_jobs' "
                            "AND indexname = :indexName"
                        ),
                        {"indexName": "idx__tab_flow_jobs__debug_hold_until"},
                    )
                ).all()
            ]

        self.assertEqual(dueIds, [dueJobId])
        self.assertEqual(len(definitions), 1, definitions)
        self.assertIn("(debug_hold_until)", definitions[0])
        self.assertIn("WHERE (debug_hold_until IS NOT NULL)", definitions[0])

    async def test_debugHoldChecksRejectInconsistentRows(self) -> None:
        """A hold requires debug_enabled, and a release time requires a finite
        (positive) hold: an indefinite or absent hold with a release time
        would be released by the GC scan."""
        clusterId = await self._async_addCluster()

        async def _async_insert(**fields: object) -> None:
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(
                    existing_session=session
                ) as txContext:
                    txContext.session.add(
                        TabFlowJobs(
                            id=uuid.uuid4(),
                            serialized_dag="dag-v1",
                            owner="owner-a",
                            cluster_id=clusterId,
                            **fields,
                        )
                    )

        releaseAt = datetime.datetime(2026, 11, 9, 12, 0, tzinfo=datetime.timezone.utc)
        violations = [
            (
                "chk__tab_flow_jobs__debug_hold_requires_debug",
                {"debug_enabled": False, "debug_hold_seconds": 3600},
            ),
            (
                "chk__tab_flow_jobs__debug_hold_until_requires_finite_hold",
                {"debug_enabled": True, "debug_hold_seconds": 0, "debug_hold_until": releaseAt},
            ),
            (
                "chk__tab_flow_jobs__debug_hold_until_requires_finite_hold",
                {"debug_enabled": False, "debug_hold_seconds": None, "debug_hold_until": releaseAt},
            ),
        ]
        for checkName, fields in violations:
            with self.subTest(checkName=checkName, fields=fields):
                with self.assertRaises(IntegrityError) as caught:
                    await _async_insert(**fields)
                self.assertIn(checkName, str(caught.exception))

        # The consistent shapes still insert: an old-client row (debug on, no
        # hold) and a preserved finite hold with its release time.
        await _async_insert(debug_enabled=True, debug_hold_seconds=None)
        await _async_insert(
            debug_enabled=True, debug_hold_seconds=3600, debug_hold_until=releaseAt
        )

    async def _async_addNode(self) -> uuid.UUID:
        clusterId = await self._async_addCluster()
        controllerId = uuid.uuid4()
        nodeId = uuid.uuid4()
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabControllers(
                        id=controllerId,
                        usecase="OPERATORS",
                        name=f"controller-{controllerId.hex[:8]}",
                        cluster_id=clusterId,
                    )
                )
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                txContext.session.add(
                    TabNodes(id=nodeId, name=f"node-{nodeId.hex[:8]}", controller_id=controllerId)
                )
        return nodeId

    async def _async_upsertLatestHeartbeat(self, nodeId: uuid.UUID, heartbeat: bytes) -> None:
        statement = pg_insert(TabNodeLatestHeartbeats).values(
            node_id=nodeId, ts=func.now(), heartbeat=heartbeat
        )
        statement = statement.on_conflict_do_update(
            index_elements=[TabNodeLatestHeartbeats.node_id],
            set_={"ts": func.now(), "heartbeat": statement.excluded.heartbeat},
        )
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(statement)

    async def _async_latestHeartbeats(self, nodeId: uuid.UUID) -> list[bytes]:
        async with self._sessionMaker() as session:
            return list(
                (
                    await session.execute(
                        select(TabNodeLatestHeartbeats.heartbeat).where(
                            TabNodeLatestHeartbeats.node_id == nodeId
                        )
                    )
                ).scalars()
            )

    async def test_latestHeartbeatUpsertKeepsOneRowPerNode(self) -> None:
        nodeId = await self._async_addNode()

        await self._async_upsertLatestHeartbeat(nodeId, b"heartbeat-1")
        await self._async_upsertLatestHeartbeat(nodeId, b"heartbeat-2")

        self.assertEqual(await self._async_latestHeartbeats(nodeId), [b"heartbeat-2"])

    async def test_latestHeartbeatDeletedWithNode(self) -> None:
        nodeId = await self._async_addNode()
        await self._async_upsertLatestHeartbeat(nodeId, b"heartbeat-1")
        self.assertEqual(await self._async_latestHeartbeats(nodeId), [b"heartbeat-1"])

        # The way OpNetNodeSubstrate removes a node: a statement delete that
        # relies on the database cascade, not an ORM session.delete.
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(delete(TabNodes).where(TabNodes.id == nodeId))

        self.assertEqual(await self._async_latestHeartbeats(nodeId), [])

    async def test_latestHeartbeatRequiresExistingNode(self) -> None:
        with self.assertRaises(IntegrityError):
            await self._async_upsertLatestHeartbeat(uuid.uuid4(), b"heartbeat-1")


    async def _async_insertRows(self, *rows: object) -> None:
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                for row in rows:
                    txContext.session.add(row)
                    # Flush each row so parents land before the rows that
                    # reference them.
                    await txContext.session.flush()

    async def _async_addDagJob(self, operatorCount: int) -> tuple[uuid.UUID, list[uuid.UUID], uuid.UUID]:
        """Adds a flow job with `operatorCount` DAG operators and one provisioned
        tab_links row, and returns (job id, operator ids, tab_links id)."""
        clusterId = await self._async_addCluster()
        controllerId = uuid.uuid4()
        jobId = uuid.uuid4()
        tabLinkId = uuid.uuid4()
        operatorIds = [uuid.uuid4() for _ in range(operatorCount)]
        await self._async_insertRows(
            TabControllers(
                id=controllerId,
                usecase="OPERATORS",
                name=f"controller-{controllerId.hex[:8]}",
                cluster_id=clusterId,
            ),
            TabFlowJobs(id=jobId, serialized_dag="dag-v1", owner="owner-a", cluster_id=clusterId),
            TabLinks(
                id=tabLinkId,
                link_name=f"link-{tabLinkId.hex[:8]}",
                controller_id=controllerId,
                payload_type=b"payload",
            ),
            *[
                TabDagOperators(
                    id=operatorId,
                    flow_job_id=jobId,
                    name=f"op-{index}",
                    image_url="registry.example/op:1",
                    serialized_operator=b"operator",
                )
                for index, operatorId in enumerate(operatorIds)
            ],
        )
        return jobId, operatorIds, tabLinkId

    def _dagLink(
        self,
        *,
        jobId: uuid.UUID,
        tabLinkId: uuid.UUID,
        name: str,
        linkType: str,
        ingressOperatorId: uuid.UUID | None,
        ingressPort: str | None,
        parentLink: str | None = None,
        groupSubport: str | None = None,
    ) -> TabDagLinks:
        return TabDagLinks(
            flow_job_id=jobId,
            name=name,
            link_type=linkType,
            ingress_operator_id=ingressOperatorId,
            ingress_port=ingressPort,
            payload_type=b"payload",
            link_id=tabLinkId,
            parent_link=parentLink,
            group_subport=groupSubport,
        )

    async def test_aLinkStoresOneEgressEndpointRowPerProducer(self) -> None:
        jobId, (producerA, producerB, consumer), tabLinkId = await self._async_addDagJob(3)
        await self._async_insertRows(
            self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name="fan-in",
                linkType="REGULAR",
                ingressOperatorId=consumer,
                ingressPort="in",
            ),
            TabDagLinkEgressEndpoints(
                flow_job_id=jobId, link_name="fan-in", egress_operator_id=producerA, egress_port="out"
            ),
            TabDagLinkEgressEndpoints(
                flow_job_id=jobId, link_name="fan-in", egress_operator_id=producerB, egress_port="out"
            ),
        )

        async with self._sessionMaker() as session:
            endpoints = (
                await session.execute(
                    select(
                        TabDagLinkEgressEndpoints.egress_operator_id,
                        TabDagLinkEgressEndpoints.egress_port,
                    ).where(
                        TabDagLinkEgressEndpoints.flow_job_id == jobId,
                        TabDagLinkEgressEndpoints.link_name == "fan-in",
                    )
                )
            ).all()
        self.assertEqual(
            sorted((row.egress_operator_id, row.egress_port) for row in endpoints),
            sorted([(producerA, "out"), (producerB, "out")]),
        )

        with self.assertRaises(IntegrityError) as caught:
            await self._async_insertRows(
                TabDagLinkEgressEndpoints(
                    flow_job_id=jobId, link_name="fan-in", egress_operator_id=producerA, egress_port="out"
                )
            )
        self.assertIn("tab_dag_link_egress_endpoints_pkey", str(caught.exception))

        # An endpoint must name a link of the same job.
        with self.assertRaises(IntegrityError) as caught:
            await self._async_insertRows(
                TabDagLinkEgressEndpoints(
                    flow_job_id=jobId, link_name="no-such-link", egress_operator_id=producerA, egress_port="out"
                )
            )
        self.assertIn("tab_dag_link_egress_endpoints_link_fkey", str(caught.exception))

    async def test_aCallLinkIsStoredAndRefusedWithoutItsIngress(self) -> None:
        jobId, (consumer,), tabLinkId = await self._async_addDagJob(1)

        await self._async_insertRows(
            self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name="call-link",
                linkType="CALL",
                ingressOperatorId=consumer,
                ingressPort="service",
            )
        )
        async with self._sessionMaker() as session:
            linkType = (
                await session.execute(
                    select(TabDagLinks.link_type).where(
                        TabDagLinks.flow_job_id == jobId, TabDagLinks.name == "call-link"
                    )
                )
            ).scalar_one()
        self.assertEqual(linkType, "CALL")

        with self.assertRaises(IntegrityError) as caught:
            await self._async_insertRows(
                self._dagLink(
                    jobId=jobId,
                    tabLinkId=tabLinkId,
                    name="call-without-ingress",
                    linkType="CALL",
                    ingressOperatorId=None,
                    ingressPort=None,
                )
            )
        self.assertIn("tab_dag_links_link_type_endpoints_ck", str(caught.exception))

    async def test_aGathererSublinkNameMustJoinParentLinkAndSubport(self) -> None:
        jobId, (producer, consumer), tabLinkId = await self._async_addDagJob(2)

        def _sublink(name: str) -> TabDagLinks:
            return self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name=name,
                linkType="GATHERER_SUBLINK",
                ingressOperatorId=consumer,
                ingressPort="gather",
                parentLink="results",
                groupSubport="shard-0",
            )

        with self.assertRaises(IntegrityError) as caught:
            await self._async_insertRows(_sublink("results-shard-0"))
        self.assertIn("tab_dag_links_gatherer_sublink_name_ck", str(caught.exception))

        await self._async_insertRows(_sublink("results/shard-0"))
        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabDagLinks.link_type, TabDagLinks.parent_link, TabDagLinks.group_subport).where(
                        TabDagLinks.flow_job_id == jobId, TabDagLinks.name == "results/shard-0"
                    )
                )
            ).one()
        self.assertEqual(tuple(row), ("GATHERER_SUBLINK", "results", "shard-0"))

    async def test_scatterGatherBindingsRefuseEqualGroupsAndJobDeletionCascades(self) -> None:
        jobId, (scatterer, gatherer), tabLinkId = await self._async_addDagJob(2)
        await self._async_insertRows(
            TabDagLinkGroups(flow_job_id=jobId, name="scatter", anchor_operator_id=scatterer, anchor_port="out"),
            TabDagLinkGroups(flow_job_id=jobId, name="gather", anchor_operator_id=gatherer, anchor_port="in"),
        )

        with self.assertRaises(IntegrityError) as caught:
            await self._async_insertRows(
                TabDagScatterGatherGroupBindings(flow_job_id=jobId, scatterer_group="scatter", gatherer_group="scatter")
            )
        self.assertIn("tab_dag_scatter_gather_group_bindings_distinct_groups_ck", str(caught.exception))

        await self._async_insertRows(
            TabDagScatterGatherGroupBindings(flow_job_id=jobId, scatterer_group="scatter", gatherer_group="gather"),
            self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name="scatter-gather",
                linkType="REGULAR",
                ingressOperatorId=gatherer,
                ingressPort="in",
            ),
            TabDagLinkEgressEndpoints(
                flow_job_id=jobId, link_name="scatter-gather", egress_operator_id=scatterer, egress_port="out"
            ),
        )

        async def _async_counts() -> tuple[int, int]:
            async with self._sessionMaker() as session:
                bindings = len(
                    (
                        await session.execute(
                            select(TabDagScatterGatherGroupBindings.id).where(
                                TabDagScatterGatherGroupBindings.flow_job_id == jobId
                            )
                        )
                    ).all()
                )
                endpoints = len(
                    (
                        await session.execute(
                            select(TabDagLinkEgressEndpoints.link_name).where(
                                TabDagLinkEgressEndpoints.flow_job_id == jobId
                            )
                        )
                    ).all()
                )
            return bindings, endpoints

        self.assertEqual(await _async_counts(), (1, 1))

        # Delete in SQL so the database's ON DELETE CASCADE does the work, not
        # the ORM's relationship cascades.
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(
                    text("DELETE FROM tab_flow_jobs WHERE id = :id"), {"id": jobId}
                )

        self.assertEqual(await _async_counts(), (0, 0))


    async def _async_assertRefused(self, constraintName: str, *rows: object) -> None:
        with self.assertRaises(IntegrityError) as caught:
            await self._async_insertRows(*rows)
        self.assertIn(constraintName, str(caught.exception))

    async def test_syncRetrieverAndGathererSublinkAreStoredAndAnOrphanSublinkIsRefused(self) -> None:
        jobId, (consumer,), tabLinkId = await self._async_addDagJob(1)

        await self._async_insertRows(
            self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name="retriever",
                linkType="SYNC_RETRIEVER",
                ingressOperatorId=None,
                ingressPort=None,
            ),
            self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name="results/shard-0",
                linkType="GATHERER_SUBLINK",
                ingressOperatorId=consumer,
                ingressPort="gather",
                parentLink="results",
                groupSubport="shard-0",
            ),
        )
        async with self._sessionMaker() as session:
            inserted = set(
                (await session.execute(select(TabDagLinks.name).where(TabDagLinks.flow_job_id == jobId))).scalars()
            )
        self.assertEqual(inserted, {"retriever", "results/shard-0"})

        # The name check cannot refuse this row (its expression is NULL), so
        # the endpoints check must.
        await self._async_assertRefused(
            "tab_dag_links_link_type_endpoints_ck",
            self._dagLink(
                jobId=jobId,
                tabLinkId=tabLinkId,
                name="orphan-sublink",
                linkType="GATHERER_SUBLINK",
                ingressOperatorId=consumer,
                ingressPort="gather",
            ),
        )

    async def test_handleEgressAndMapReduceSchemaIsDropped(self) -> None:
        dropped = {
            ("tab_flow_jobs", "producer_handle"),
            ("tab_flow_jobs", "return_consumer_handle"),
            ("tab_rpc_bridge_links", "producer_handle"),
            ("tab_rpc_bridge_links", "consumer_handle"),
            ("tab_dag_links", "egress_operator_id"),
            ("tab_dag_links", "egress_port"),
        }
        async with self._sessionMaker() as session:
            columns = {
                (row.table_name, row.column_name)
                for row in (
                    await session.execute(
                        text(
                            """
                            SELECT table_name, column_name
                            FROM information_schema.columns
                            WHERE table_schema = 'public'
                              AND table_name IN ('tab_flow_jobs', 'tab_rpc_bridge_links', 'tab_dag_links')
                            """
                        )
                    )
                ).all()
            }
            mapReduceTables = (
                await session.execute(
                    text(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = 'public'
                          AND table_name = 'tab_dag_map_reduce_group_bindings'
                        """
                    )
                )
            ).scalars().all()
        self.assertIn(("tab_flow_jobs", "bridge_ingress_link_ref"), columns)
        self.assertEqual(columns & dropped, set())
        self.assertEqual(mapReduceTables, [])

        # REDUCER_SUBLINK is no longer a link type in either link table, even
        # with the fields its retired disjuncts required.
        jobId, (producer, consumer), parentLinkId = await self._async_addDagJob(2)
        await self._async_insertRows(
            self._dagLink(
                jobId=jobId,
                tabLinkId=parentLinkId,
                name="results",
                linkType="REGULAR",
                ingressOperatorId=consumer,
                ingressPort="gather",
            ),
            TabDagLinkEgressEndpoints(
                flow_job_id=jobId, link_name="results", egress_operator_id=producer, egress_port="out"
            ),
        )
        await self._async_assertRefused(
            "tab_dag_links_link_type_ck",
            self._dagLink(
                jobId=jobId,
                tabLinkId=parentLinkId,
                name="results/shard-0",
                linkType="REDUCER_SUBLINK",
                ingressOperatorId=consumer,
                ingressPort="gather",
                parentLink="results",
                groupSubport="shard-0",
            ),
        )
        async with self._sessionMaker() as session:
            controllerId = (
                await session.execute(select(TabLinks.controller_id).where(TabLinks.id == parentLinkId))
            ).scalar_one()
        await self._async_assertRefused(
            "tab_links_link_class_ck",
            TabLinks(
                id=uuid.uuid4(),
                link_name="results/shard-0",
                controller_id=controllerId,
                payload_type=b"payload",
                link_class="REDUCER_SUBLINK",
                parent_link_id=parentLinkId,
                group_subport="shard-0",
            ),
        )

        # MAP and REDUCE are no longer port kinds: only SCATTER and GATHER.
        portControllerId = uuid.uuid4()
        portNodeId = uuid.uuid4()
        await self._async_insertRows(
            TabControllers(
                id=portControllerId,
                usecase="OPERATORS",
                name=f"controller-{portControllerId.hex[:8]}",
                cluster_id=await self._async_addCluster(),
            ),
            TabNodes(id=portNodeId, name=f"node-{portNodeId.hex[:8]}", controller_id=portControllerId),
        )
        for retiredKind in ("MAP", "REDUCE"):
            with self.subTest(kind=retiredKind):
                await self._async_assertRefused(
                    "tab_ports_kind_ck",
                    TabPorts(
                        name=f"port-{retiredKind.lower()}",
                        node_id=portNodeId,
                        kind=retiredKind,
                        payload_type=b"payload",
                    ),
                )

    async def _async_countRows(self, model: type, jobId: uuid.UUID) -> int:
        async with self._sessionMaker() as session:
            return len(
                (await session.execute(select(model).where(model.flow_job_id == jobId))).scalars().all()
            )

    async def _async_endpointsOf(self, jobId: uuid.UUID) -> set[tuple[str, uuid.UUID]]:
        async with self._sessionMaker() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagLinkEgressEndpoints.link_name,
                        TabDagLinkEgressEndpoints.egress_operator_id,
                    ).where(TabDagLinkEgressEndpoints.flow_job_id == jobId)
                )
            ).all()
        return {(row.link_name, row.egress_operator_id) for row in rows}

    async def _async_executeSql(self, sql: str, params: dict[str, object]) -> None:
        # Plain SQL so the database's ON DELETE rules do the work, not the
        # ORM's relationship cascades.
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(text(sql), params)

    async def _async_addFanInLinks(
        self,
        jobId: uuid.UUID,
        tabLinkId: uuid.UUID,
        consumer: uuid.UUID,
        producersByLink: dict[str, list[uuid.UUID]],
    ) -> None:
        rows: list[object] = []
        for linkName, producers in producersByLink.items():
            rows.append(
                self._dagLink(
                    jobId=jobId,
                    tabLinkId=tabLinkId,
                    name=linkName,
                    linkType="REGULAR",
                    ingressOperatorId=consumer,
                    ingressPort=f"in-{linkName}",
                )
            )
            rows.extend(
                TabDagLinkEgressEndpoints(
                    flow_job_id=jobId, link_name=linkName, egress_operator_id=producer, egress_port="out"
                )
                for producer in producers
            )
        await self._async_insertRows(*rows)

    async def test_egressEndpointsFollowTheirLinkAndProducerOperatorDeletes(self) -> None:
        jobId, (producerA, producerB, consumer), tabLinkId = await self._async_addDagJob(3)
        await self._async_addFanInLinks(
            jobId, tabLinkId, consumer, {"link-a": [producerA], "link-b": [producerB]}
        )
        self.assertEqual(
            await self._async_endpointsOf(jobId), {("link-a", producerA), ("link-b", producerB)}
        )

        with self.subTest(case="delete-link"):
            await self._async_executeSql(
                "DELETE FROM tab_dag_links WHERE flow_job_id = :job AND name = :name",
                {"job": jobId, "name": "link-a"},
            )
            self.assertEqual(await self._async_endpointsOf(jobId), {("link-b", producerB)})

        with self.subTest(case="delete-producer-operator"):
            await self._async_executeSql(
                "DELETE FROM tab_dag_operators WHERE id = :id", {"id": producerB}
            )
            self.assertEqual(await self._async_endpointsOf(jobId), set())
            # The link itself stays: only its producer endpoint went.
            self.assertEqual(await self._async_countRows(TabDagLinks, jobId), 1)

        with self.subTest(case="teardown-order"):
            # FlowServer's teardown order: links, then operators, by job id;
            # the job row stays.
            teardownJobId, (p1, p2, sink), teardownTabLinkId = await self._async_addDagJob(3)
            await self._async_addFanInLinks(
                teardownJobId, teardownTabLinkId, sink, {"fan-in": [p1, p2]}
            )
            await self._async_executeSql(
                "DELETE FROM tab_dag_links WHERE flow_job_id = :job", {"job": teardownJobId}
            )
            await self._async_executeSql(
                "DELETE FROM tab_dag_operators WHERE flow_job_id = :job", {"job": teardownJobId}
            )
            self.assertEqual(await self._async_endpointsOf(teardownJobId), set())
            self.assertEqual(await self._async_countRows(TabDagLinks, teardownJobId), 0)
            self.assertEqual(await self._async_countRows(TabDagOperators, teardownJobId), 0)
            async with self._sessionMaker() as session:
                jobIds = (
                    await session.execute(select(TabFlowJobs.id).where(TabFlowJobs.id == teardownJobId))
                ).scalars().all()
            self.assertEqual(jobIds, [teardownJobId])

    async def test_anEgressEndpointCannotNameAnotherJobsOperator(self) -> None:
        jobA, (producerA, consumerA), tabLinkA = await self._async_addDagJob(2)
        _, (producerB,), _ = await self._async_addDagJob(1)
        await self._async_addFanInLinks(jobA, tabLinkA, consumerA, {"link-a": [producerA]})

        await self._async_assertRefused(
            "tab_dag_link_egress_endpoints_egress_operator_id_fkey",
            TabDagLinkEgressEndpoints(
                flow_job_id=jobA, link_name="link-a", egress_operator_id=producerB, egress_port="out"
            ),
        )
        self.assertEqual(await self._async_endpointsOf(jobA), {("link-a", producerA)})

    async def test_scatterGatherBindingsRefuseDuplicateAndMissingGroups(self) -> None:
        jobId, (scatterer, gatherer), _ = await self._async_addDagJob(2)
        await self._async_insertRows(
            *[
                TabDagLinkGroups(
                    flow_job_id=jobId,
                    name=name,
                    anchor_operator_id=scatterer if name.startswith("scatter") else gatherer,
                    anchor_port=name,
                )
                for name in ("scatter", "scatter-2", "gather", "gather-2")
            ],
            TabDagScatterGatherGroupBindings(flow_job_id=jobId, scatterer_group="scatter", gatherer_group="gather"),
        )

        refused = [
            ("tab_dag_scatter_gather_group_bindings_flow_job_scatterer_uk", "scatter", "gather-2"),
            ("tab_dag_scatter_gather_group_bindings_flow_job_gatherer_uk", "scatter-2", "gather"),
            ("tab_dag_scatter_gather_group_bindings_gatherer_group_fkey", "scatter-2", "no-such-group"),
            ("tab_dag_scatter_gather_group_bindings_scatterer_group_fkey", "no-such-group", "gather-2"),
        ]
        for constraintName, scattererGroup, gathererGroup in refused:
            with self.subTest(constraintName=constraintName):
                await self._async_assertRefused(
                    constraintName,
                    TabDagScatterGatherGroupBindings(
                        flow_job_id=jobId, scatterer_group=scattererGroup, gatherer_group=gathererGroup
                    ),
                )
        self.assertEqual(await self._async_countRows(TabDagScatterGatherGroupBindings, jobId), 1)

    async def test_tabLinksAdmitAGathererSublinkOnlyWithParentAndSubport(self) -> None:
        _, _, parentLinkId = await self._async_addDagJob(0)
        async with self._sessionMaker() as session:
            controllerId = (
                await session.execute(select(TabLinks.controller_id).where(TabLinks.id == parentLinkId))
            ).scalar_one()

        sublinkId = uuid.uuid4()
        await self._async_insertRows(
            TabLinks(
                id=sublinkId,
                link_name="results/shard-0",
                controller_id=controllerId,
                payload_type=b"payload",
                link_class="GATHERER_SUBLINK",
                parent_link_id=parentLinkId,
                group_subport="shard-0",
            )
        )
        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabLinks.link_class, TabLinks.parent_link_id, TabLinks.group_subport).where(
                        TabLinks.id == sublinkId
                    )
                )
            ).one()
        self.assertEqual(tuple(row), ("GATHERER_SUBLINK", parentLinkId, "shard-0"))

        await self._async_assertRefused(
            "tab_links_link_class_fields_ck",
            TabLinks(
                id=uuid.uuid4(),
                link_name="orphan-sublink",
                controller_id=controllerId,
                payload_type=b"payload",
                link_class="GATHERER_SUBLINK",
            ),
        )

    async def test_tabLinksAdmitACallLinkBoundToCallAndServicePorts(self) -> None:
        _, _, regularLinkId = await self._async_addDagJob(0)
        async with self._sessionMaker() as session:
            controllerId = (
                await session.execute(select(TabLinks.controller_id).where(TabLinks.id == regularLinkId))
            ).scalar_one()

        callLinkId = uuid.uuid4()
        callerNodeId = uuid.uuid4()
        calleeNodeId = uuid.uuid4()
        callPortId = uuid.uuid4()
        servicePortId = uuid.uuid4()
        await self._async_insertRows(
            TabLinks(
                id=callLinkId,
                link_name="lookup-call",
                controller_id=controllerId,
                payload_type=b"payload",
                link_class="CALL",
            ),
            TabNodes(id=callerNodeId, name=f"node-{callerNodeId.hex[:8]}", controller_id=controllerId),
            TabNodes(id=calleeNodeId, name=f"node-{calleeNodeId.hex[:8]}", controller_id=controllerId),
            TabPorts(id=callPortId, name="lookup", node_id=callerNodeId, kind="CALL", payload_type=b"payload"),
            TabPorts(
                id=servicePortId, name="lookup", node_id=calleeNodeId, kind="SERVICE", payload_type=b"payload"
            ),
        )
        async with self._sessionMaker() as session:
            async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                await txContext.session.execute(
                    insert(t_join_port_link_bindings),
                    [
                        {"port_id": callPortId, "link_id": callLinkId},
                        {"port_id": servicePortId, "link_id": callLinkId},
                    ],
                )

        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabLinks.link_class, TabLinks.parent_link_id, TabLinks.group_subport).where(
                        TabLinks.id == callLinkId
                    )
                )
            ).one()
            boundKinds = (
                await session.execute(
                    select(TabPorts.kind)
                    .join(t_join_port_link_bindings, t_join_port_link_bindings.c.port_id == TabPorts.id)
                    .where(t_join_port_link_bindings.c.link_id == callLinkId)
                )
            ).scalars().all()
        self.assertEqual(tuple(row), ("CALL", None, None))
        self.assertEqual(sorted(boundKinds), ["CALL", "SERVICE"])

        for field, value in (("parent_link_id", regularLinkId), ("group_subport", "shard-0")):
            with self.subTest(field=field):
                await self._async_assertRefused(
                    "tab_links_link_class_fields_ck",
                    TabLinks(
                        id=uuid.uuid4(),
                        link_name=f"call-with-{field}",
                        controller_id=controllerId,
                        payload_type=b"payload",
                        link_class="CALL",
                        **{field: value},
                    ),
                )

    async def test_onlyACallLinkRecordsItsCalleeOperatorAndServicePortAndOnlyBothTogether(self) -> None:
        _, _, regularLinkId = await self._async_addDagJob(0)
        async with self._sessionMaker() as session:
            controllerId = (
                await session.execute(select(TabLinks.controller_id).where(TabLinks.id == regularLinkId))
            ).scalar_one()

        def _link(name: str, linkClass: str, **registration: str) -> TabLinks:
            return TabLinks(
                id=uuid.uuid4(),
                link_name=name,
                controller_id=controllerId,
                payload_type=b"payload",
                link_class=linkClass,
                **registration,
            )

        registered = _link("lookup-call", "CALL", callee_operator="lookup-service", service_port="lookup")
        await self._async_insertRows(registered)
        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabLinks.link_class, TabLinks.callee_operator, TabLinks.service_port).where(
                        TabLinks.id == registered.id
                    )
                )
            ).one()
        self.assertEqual(tuple(row), ("CALL", "lookup-service", "lookup"))

        refused = {
            "call-operator-only": _link("call-operator-only", "CALL", callee_operator="lookup-service"),
            "call-port-only": _link("call-port-only", "CALL", service_port="lookup"),
            "regular-registered": _link(
                "regular-registered", "REGULAR", callee_operator="lookup-service", service_port="lookup"
            ),
        }
        for case, link in refused.items():
            with self.subTest(case=case):
                await self._async_assertRefused("tab_links_call_registration_ck", link)

    async def test_portKindsAdmitScatterGatherCallAndService(self) -> None:
        clusterId = await self._async_addCluster()
        controllerId = uuid.uuid4()
        nodeId = uuid.uuid4()
        await self._async_insertRows(
            TabControllers(
                id=controllerId,
                usecase="OPERATORS",
                name=f"controller-{controllerId.hex[:8]}",
                cluster_id=clusterId,
            ),
            TabNodes(id=nodeId, name=f"node-{nodeId.hex[:8]}", controller_id=controllerId),
        )

        newKinds = ["SCATTER", "GATHER", "CALL", "SERVICE"]
        for kind in newKinds:
            with self.subTest(kind=kind):
                await self._async_insertRows(
                    TabPorts(name=f"port-{kind.lower()}", node_id=nodeId, kind=kind, payload_type=b"payload")
                )
        async with self._sessionMaker() as session:
            storedKinds = (
                await session.execute(select(TabPorts.kind).where(TabPorts.node_id == nodeId))
            ).scalars().all()
        self.assertEqual(sorted(storedKinds), sorted(newKinds))

        await self._async_assertRefused(
            "tab_ports_kind_ck",
            TabPorts(name="port-unknown", node_id=nodeId, kind="BROADCAST", payload_type=b"payload"),
        )


    async def test_nodeKvStoresRoundTripThroughOrmAndDefaultToEmpty(self) -> None:
        clusterId = await self._async_addCluster()
        controllerId = uuid.uuid4()
        kvNodeId = uuid.uuid4()
        plainNodeId = uuid.uuid4()
        await self._async_insertRows(
            TabControllers(
                id=controllerId,
                usecase="OPERATORS",
                name=f"controller-{controllerId.hex[:8]}",
                cluster_id=clusterId,
            ),
        )
        # Written in a non-sorted order: the column keeps the declared order.
        await self._async_insertRows(
            TabNodes(
                id=kvNodeId,
                name=f"node-{kvNodeId.hex[:8]}",
                controller_id=controllerId,
                kv_stores=["threads", "a.cache-1", "Sessions_v2"],
            ),
            TabNodes(id=plainNodeId, name=f"node-{plainNodeId.hex[:8]}", controller_id=controllerId),
        )

        async with self._sessionMaker() as session:
            storedByNode = dict(
                (
                    await session.execute(
                        select(TabNodes.id, TabNodes.kv_stores).where(TabNodes.controller_id == controllerId)
                    )
                ).all()
            )
        self.assertEqual(storedByNode[kvNodeId], ["threads", "a.cache-1", "Sessions_v2"])
        self.assertEqual(storedByNode[plainNodeId], [])

        # NOT NULL: an explicit NULL is refused (the ORM would drop a None
        # attribute in favour of the server default, so the insert is Core).
        with self.assertRaises(IntegrityError) as caught:
            async with self._sessionMaker() as session:
                async with sqldb_utils.async_transactionContext(existing_session=session) as txContext:
                    await txContext.session.execute(
                        insert(TabNodes).values(name="node-null-kv", controller_id=controllerId, kv_stores=None)
                    )
        self.assertIn("kv_stores", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
