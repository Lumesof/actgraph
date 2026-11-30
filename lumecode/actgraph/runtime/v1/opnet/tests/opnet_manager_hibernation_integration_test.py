"""PrepareForHibernation, ResumeAfterHibernation and CheckpointOpNet on the
OpNet Manager (hibernation design §8, §14.1; substrate design §5.3).

Everything here is real: the OpNet Manager's two servicers served by grpclib
servers on Unix sockets and called through the generated stubs (the three RPCs
on the hibernation listener's `OpNetHibernationService`), its controller
collection on an in-memory flow database, and three braft substrate replicas
run from `braft_substrate_main`, raft on loopback TCP and gRPC on Unix sockets.
The Manager reaches each replica through `SubstrateConfig.replicaNodeTargets`,
the per-replica node targets the cluster renders as
`--opnet-substrate-replica-node-targets`.

Whether the fence is really set is checked through a Manager mutation
(`CreateController`, which writes the database and the substrate): it is refused
`MUTATION_FENCED:` while fenced and succeeds once the resume applied.
"""

import asyncio
import hashlib
import logging
import os
import shutil
import socket
import subprocess
import tempfile
import unittest
import uuid
from unittest import IsolatedAsyncioTestCase

from grpclib import GRPCError, Status
from grpclib.client import Channel
from grpclib.server import Server
from python.runfiles import Runfiles
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.db_orm_models import TabClusters
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_grpc, opnet_controller_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import (
    OpNetHibernationService,
    OpNetManagerService,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig, _channelFromTarget

logger = logging.getLogger(__name__)

_USECASE = "OPERATORS"
_RAFT_GROUP_ID = "opnet-manager-hibernation-test"
_SUBSTRATE_RUNFILES_PATH = "_main/lumecode/actgraph/runtime/v1/opnet/braft_opnet/braft_substrate_main"
_PENDING_ACK_MAX_DURATION_MILLIS = 60000
_REPLICA_COUNT = 3
_MUTATION_FENCED_PREFIX = "MUTATION_FENCED:"


def _freeTcpPort() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _expectedCheckpointDigest(
    *, fenceIndex: int, replicas: list[opnet_controller_pb2.OpNetReplicaCheckpoint]
) -> bytes:
    """Substrate design §5.3's canonical serialization, restated from the doc
    rather than imported, so a change to the Manager's encoding fails here."""
    text = f"opnet-checkpoint-v1\nfence_index:{fenceIndex}\n"
    for replica in sorted(replicas, key=lambda entry: entry.node_id.encode("utf-8")):
        text += (
            f"replica:{len(replica.node_id.encode('utf-8'))}:{replica.node_id}"
            f":{len(replica.claim_name.encode('utf-8'))}:{replica.claim_name}"
            f":{replica.snapshot_index}:{1 if replica.fsync_complete else 0}\n"
        )
    return hashlib.sha256(text.encode("utf-8")).digest()


class _SubstrateCluster:
    """Three braft substrate replicas from `braft_substrate_main`."""

    def __init__(self) -> None:
        self.rootDir = tempfile.mkdtemp(prefix="opnet-hibernation-substrate-")
        raftPeers = [f"127.0.0.1:{_freeTcpPort()}" for _ in range(_REPLICA_COUNT)]
        self.managerTargets: list[str] = []
        self.nodeTargets: list[str] = []
        self.nodeIds: list[str] = []
        self.claimNames: list[str] = []
        hintTargets: list[str] = []
        for index in range(_REPLICA_COUNT):
            replicaRoot = os.path.join(self.rootDir, f"replica-{index}")
            for subdir in ("log", "meta", "snapshot"):
                os.makedirs(os.path.join(replicaRoot, subdir), exist_ok=True)
            self.managerTargets.append(f"unix://{os.path.join(replicaRoot, 'manager.sock')}")
            self.nodeTargets.append(f"unix://{os.path.join(replicaRoot, 'node.sock')}")
            hintTargets.append(f"unix://{os.path.join(replicaRoot, 'hint.sock')}")
            self.nodeIds.append(f"30000000-0000-4000-8000-{index + 1:012d}")
            # The claim `BraftOpnetSubstrateComponent` renders on each replica.
            self.claimNames.append(f"opnet-substrate-replica{index}-data")
        binaryPath = Runfiles.Create().Rlocation(_SUBSTRATE_RUNFILES_PATH)
        self.processes: list[subprocess.Popen] = []
        for index in range(_REPLICA_COUNT):
            replicaRoot = os.path.join(self.rootDir, f"replica-{index}")
            args = [
                binaryPath,
                f"--opnet_substrate_replica_count={_REPLICA_COUNT}",
                f"--opnet_substrate_node_id={self.nodeIds[index]}",
                f"--opnet_substrate_raft_peers={','.join(raftPeers)}",
                f"--opnet_substrate_manager_target={self.managerTargets[index]}",
                f"--opnet_substrate_node_target={self.nodeTargets[index]}",
                f"--opnet_substrate_redirect_group_1_peers={','.join(self.managerTargets)}",
                f"--opnet_substrate_redirect_group_2_peers={','.join(self.nodeTargets)}",
                f"--opnet_substrate_redirect_group_3_peers={','.join(self.nodeTargets)}",
                f"--opnet_substrate_redirect_group_1_hints={','.join(self.managerTargets)}",
                f"--opnet_substrate_redirect_group_2_hints={','.join(self.nodeTargets)}",
                f"--opnet_substrate_redirect_group_3_hints={','.join(hintTargets)}",
                f"--braft_opnet_substrate_raft_group_id={_RAFT_GROUP_ID}",
                f"--braft_opnet_substrate_raft_peer_id={raftPeers[index]}",
                f"--braft_opnet_substrate_raft_listen_address={raftPeers[index]}",
                f"--braft_opnet_substrate_raft_log_uri=local://{os.path.join(replicaRoot, 'log')}",
                f"--braft_opnet_substrate_raft_meta_uri=local://{os.path.join(replicaRoot, 'meta')}",
                f"--braft_opnet_substrate_raft_snapshot_uri=local://{os.path.join(replicaRoot, 'snapshot')}",
                f"--braft_opnet_substrate_claim_name={self.claimNames[index]}",
            ]
            env = os.environ.copy()
            env["LUMESOF_LOG_LEVEL"] = "INFO"
            logger.info("Starting substrate replica %d args=%s", index, args)
            self.processes.append(subprocess.Popen(args, env=env))

    async def async_waitUntilLeaderElected(self) -> None:
        """Waits until some replica accepts a manager write."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 60.0
        while loop.time() < deadline:
            for index, process in enumerate(self.processes):
                if process.poll() is not None:
                    raise RuntimeError(f"substrate replica {index} exited with {process.returncode}")
            for target in self.managerTargets:
                channel = _channelFromTarget(target)
                try:
                    response = await opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel).CreateJobId(
                        opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                            job_id=str(uuid.uuid4()),
                            reachable_address=target,
                        ),
                        timeout=5.0,
                    )
                    if (
                        response.WhichOneof("outcome") == "result"
                        and response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                    ):
                        logger.info("Substrate leader elected at %s", target)
                        return
                except Exception as exc:  # grpclib and the socket raise their own errors
                    logger.info("Substrate replica %s not ready yet: %s", target, exc)
                finally:
                    channel.close()
            await asyncio.sleep(0.2)
        raise TimeoutError("no substrate leader was elected")

    async def async_followerIndex(self) -> int:
        """A replica that answers a manager write with a redirect: stopping it
        keeps the leader, so the fence needs no new election."""
        for index, target in enumerate(self.managerTargets):
            channel = _channelFromTarget(target)
            try:
                response = await opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel).CreateJobId(
                    opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                        job_id=str(uuid.uuid4()),
                        reachable_address=target,
                    ),
                    timeout=5.0,
                )
            finally:
                channel.close()
            if response.WhichOneof("outcome") == "redirect":
                return index
        raise AssertionError("every replica accepted a manager write; no follower")

    async def async_replicaStatus(self, index: int) -> opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusResponse:
        channel = _channelFromTarget(self.nodeTargets[index])
        try:
            return await opnet_substrate_grpc.OpNetSubstrateNodeServiceStub(channel).GetReplicaStatus(
                opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusRequest(),
                timeout=5.0,
            )
        finally:
            channel.close()

    def stopReplica(self, index: int) -> None:
        process = self.processes[index]
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=15)

    def stop(self) -> None:
        for index in range(len(self.processes)):
            self.stopReplica(index)
        shutil.rmtree(self.rootDir, ignore_errors=True)


class OpNetManagerHibernationIntegrationTest(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)
        cls.flowDb = InmemoryDevClusterFlowDb()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.flowDb.tearDown()

    async def asyncSetUp(self) -> None:
        self.substrate = _SubstrateCluster()
        self.addCleanup(self.substrate.stop)
        await self.substrate.async_waitUntilLeaderElected()
        self.clusterId = uuid.uuid4()
        self.engine = create_async_engine(
            self.flowDb.getSqlAlchemyDialectUrl(),
            async_creator=self.flowDb.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        self.sessionMaker = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)
        async with self.sessionMaker.begin() as session:
            await session.execute(
                insert(TabClusters).values(id=self.clusterId, name=f"cluster-{self.clusterId.hex[:8]}")
            )
        self.socketDir = tempfile.mkdtemp(prefix="opnet-manager-")
        self.addCleanup(shutil.rmtree, self.socketDir, True)
        self.collections: list[OpNetControllerCollection] = []
        self.servers: list[Server] = []
        self.channels: list[Channel] = []
        self.manager, self.hibernation = await self._async_serveManager(
            replicaNodeTargets=tuple(self.substrate.nodeTargets),
            replicaCount=_REPLICA_COUNT,
        )
        self.hibernationId = str(uuid.uuid4())

    async def asyncTearDown(self) -> None:
        for channel in self.channels:
            channel.close()
        for server in self.servers:
            server.close()
            await server.wait_closed()
        for collection in self.collections:
            await collection.async_close()
        await self.engine.dispose()

    async def _async_serveManager(
        self,
        *,
        replicaNodeTargets: tuple[str, ...],
        replicaCount: int,
    ) -> tuple[
        opnet_controller_grpc.OpNetManagerServiceStub,
        opnet_controller_grpc.OpNetHibernationServiceStub,
    ]:
        """The Manager as `opnet_server_substrate_main` builds it: the main
        listener with `OpNetManagerService` and the hibernation listener with
        `OpNetHibernationService` alone, each on its own socket."""
        substrateConfig = SubstrateConfig(
            groupId=_RAFT_GROUP_ID,
            managerTarget=self.substrate.managerTargets[0],
            nodeTarget=self.substrate.nodeTargets[0],
            pendingAckMaxDurationMillis=_PENDING_ACK_MAX_DURATION_MILLIS,
            managerTargets=tuple(self.substrate.managerTargets),
            nodeTargets=tuple(self.substrate.nodeTargets),
            replicaNodeTargets=replicaNodeTargets,
            replicaCount=replicaCount,
        )
        collection = OpNetControllerCollection(
            cluster_id=self.clusterId,
            usecase=_USECASE,
            substrateConfig=substrateConfig,
            node_session_maker=self.sessionMaker,
            heartbeat_batching_interval_s=0.01,
        )
        self.collections.append(collection)
        managerService = OpNetManagerService(
            controller_collection=collection,
            controller_session_maker=self.sessionMaker,
        )
        channels = []
        for name, service in (
            ("manager", managerService),
            ("hibernation", OpNetHibernationService(manager_service=managerService)),
        ):
            server = Server([service])
            socketPath = os.path.join(self.socketDir, f"{name}-{len(self.servers)}.sock")
            await server.start(path=socketPath)
            self.servers.append(server)
            channel = Channel(path=socketPath)
            self.channels.append(channel)
            channels.append(channel)
        return (
            opnet_controller_grpc.OpNetManagerServiceStub(channels[0]),
            opnet_controller_grpc.OpNetHibernationServiceStub(channels[1]),
        )

    async def _async_prepare(self, *, generation: int) -> opnet_controller_pb2.OpNetPrepareForHibernationResponse:
        return await self.hibernation.PrepareForHibernation(
            opnet_controller_pb2.OpNetPrepareForHibernationRequest(
                cluster_id=str(self.clusterId),
                hibernation_id=self.hibernationId,
                generation=generation,
                workload_receipt_digest=hashlib.sha256(b"workload receipt").digest(),
            ),
            timeout=60.0,
        )

    async def _async_resume(
        self, *, generation: int, checkpointDigest: bytes, phase: str
    ) -> opnet_controller_pb2.OpNetResumeReceipt:
        return await self.hibernation.ResumeAfterHibernation(
            opnet_controller_pb2.OpNetResumeAfterHibernationRequest(
                cluster_id=str(self.clusterId),
                hibernation_id=self.hibernationId,
                generation=generation,
                checkpoint_digest=checkpointDigest,
                phase=phase,
            ),
            timeout=60.0,
        )

    async def _async_createController(self) -> str:
        """A Manager mutation through the database and the substrate."""
        response = await self.manager.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                name=f"job-{uuid.uuid4().hex[:8]}",
            ),
            timeout=60.0,
        )
        return response.controller_id

    async def _async_assertMutationFenced(self) -> None:
        with self.assertRaises(GRPCError) as raised:
            await self._async_createController()
        self.assertEqual(raised.exception.status, Status.UNAVAILABLE)
        self.assertTrue(
            raised.exception.message.startswith(_MUTATION_FENCED_PREFIX),
            raised.exception.message,
        )

    def _assertCompleteReceipt(self, response: opnet_controller_pb2.OpNetPrepareForHibernationResponse) -> None:
        quiesce = response.quiesce
        checkpoint = response.checkpoint
        fenceIndex = quiesce.fence_index
        self.assertGreater(fenceIndex, 0)
        self.assertGreaterEqual(quiesce.term, 1)
        self.assertEqual(quiesce.committed_index, fenceIndex)
        self.assertGreaterEqual(quiesce.applied_index, fenceIndex)
        # One entry per voting replica, each with its own claim, sorted.
        self.assertEqual([entry.node_id for entry in checkpoint.replicas], sorted(self.substrate.nodeIds))
        claimByNodeId = dict(zip(self.substrate.nodeIds, self.substrate.claimNames))
        for entry in checkpoint.replicas:
            self.assertEqual(entry.claim_name, claimByNodeId[entry.node_id])
            self.assertGreaterEqual(entry.snapshot_index, fenceIndex)
            self.assertTrue(entry.fsync_complete)
        self.assertGreaterEqual(checkpoint.checkpoint_index, fenceIndex)
        self.assertEqual(
            checkpoint.checkpoint_index, min(entry.snapshot_index for entry in checkpoint.replicas)
        )
        self.assertEqual(
            checkpoint.checkpoint_digest,
            _expectedCheckpointDigest(fenceIndex=fenceIndex, replicas=list(checkpoint.replicas)),
        )

    async def test_prepareThenResumeRoundTrip(self) -> None:
        await self._async_createController()

        prepared = await self._async_prepare(generation=1)

        self._assertCompleteReceipt(prepared)
        # The receipt is what each replica reports of itself.
        for index in range(_REPLICA_COUNT):
            status = await self.substrate.async_replicaStatus(index)
            entry = next(e for e in prepared.checkpoint.replicas if e.node_id == status.node_id)
            self.assertEqual(entry.snapshot_index, status.snapshot_index)
            self.assertTrue(status.fsync_complete)
            self.assertGreaterEqual(status.applied_index, prepared.quiesce.applied_index)
        await self._async_assertMutationFenced()

        resumed = await self._async_resume(
            generation=1,
            checkpointDigest=prepared.checkpoint.checkpoint_digest,
            phase="RESUME_OPNET",
        )

        self.assertFalse(resumed.replayed)
        # The CLEAR is its own log entry, after the fence.
        self.assertGreater(resumed.clear_index, prepared.quiesce.fence_index)
        await self._async_createController()
        # A repeated resume returns the same result, marked replayed, at its
        # own later entry.
        again = await self._async_resume(
            generation=1,
            checkpointDigest=prepared.checkpoint.checkpoint_digest,
            phase="RESUME_OPNET",
        )
        self.assertTrue(again.replayed)
        self.assertGreater(again.clear_index, resumed.clear_index)

    async def test_prepareRetriedAfterALostAnswerReplaysWithACompleteReceipt(self) -> None:
        first = await self._async_prepare(generation=1)
        self._assertCompleteReceipt(first)

        # The caller never saw `first` and sends the same (C, H, G) again.
        retried = await self._async_prepare(generation=1)

        self._assertCompleteReceipt(retried)
        self.assertGreaterEqual(retried.quiesce.fence_index, first.quiesce.fence_index)
        self.assertGreaterEqual(retried.checkpoint.checkpoint_index, retried.quiesce.fence_index)
        await self._async_assertMutationFenced()

    async def test_prepareWithAReplicaDownFailsNamingItAndReturnsNoReceipt(self) -> None:
        downIndex = await self.substrate.async_followerIndex()
        self.substrate.stopReplica(downIndex)

        with self.assertRaises(GRPCError) as raised:
            await self._async_prepare(generation=1)

        self.assertEqual(raised.exception.status, Status.UNAVAILABLE)
        # Its status could not be read, so it is named by its target.
        self.assertEqual(
            raised.exception.message,
            f"incomplete replica set: {self.substrate.nodeTargets[downIndex]}",
        )
        for index in range(_REPLICA_COUNT):
            if index != downIndex:
                self.assertNotIn(self.substrate.nodeIds[index], raised.exception.message)
                self.assertNotIn(self.substrate.nodeTargets[index], raised.exception.message)

    async def test_resumeBeforeAnyFenceSucceedsAndRefusesALaterPrepareOfThatGeneration(self) -> None:
        # Abort before the fence: no checkpoint, so no digest (A17).
        resumed = await self._async_resume(generation=1, checkpointDigest=b"", phase="ABORT")

        self.assertFalse(resumed.replayed)
        self.assertGreater(resumed.clear_index, 0)
        with self.assertRaises(GRPCError) as raised:
            await self._async_prepare(generation=1)
        self.assertEqual(raised.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("FENCE_GENERATION_STALE", raised.exception.message)
        # Nothing was fenced.
        await self._async_createController()

    async def test_checkpointOpNetCheckpointsEveryReplicaUnfencedAndLeavesIngressOpen(self) -> None:
        await self._async_createController()

        await self.hibernation.CheckpointOpNet(
            opnet_controller_pb2.OpNetCheckpointOpNetRequest(
                cluster_id=str(self.clusterId),
                idle_epoch=1_700_000_000_000,
                operation_id=str(uuid.uuid4()),
            ),
            timeout=60.0,
        )

        for index in range(_REPLICA_COUNT):
            status = await self.substrate.async_replicaStatus(index)
            self.assertGreater(status.snapshot_index, 0, status)
            self.assertTrue(status.fsync_complete, status)
        await self._async_createController()
        # Unfenced: a fence for a new pair still sets, at a later index.
        prepared = await self._async_prepare(generation=1)
        self._assertCompleteReceipt(prepared)

    async def test_hibernationCallsRefuseWithoutTheVotingReplicaTargets(self) -> None:
        _, unconfigured = await self._async_serveManager(replicaNodeTargets=(), replicaCount=0)
        _, mismatched = await self._async_serveManager(
            replicaNodeTargets=tuple(self.substrate.nodeTargets[:2]),
            replicaCount=_REPLICA_COUNT,
        )
        for manager in (unconfigured, mismatched):
            calls = (
                manager.PrepareForHibernation(
                    opnet_controller_pb2.OpNetPrepareForHibernationRequest(
                        cluster_id=str(self.clusterId),
                        hibernation_id=self.hibernationId,
                        generation=1,
                    )
                ),
                manager.ResumeAfterHibernation(
                    opnet_controller_pb2.OpNetResumeAfterHibernationRequest(
                        cluster_id=str(self.clusterId),
                        hibernation_id=self.hibernationId,
                        generation=1,
                    )
                ),
                manager.CheckpointOpNet(
                    opnet_controller_pb2.OpNetCheckpointOpNetRequest(cluster_id=str(self.clusterId))
                ),
            )
            for call in calls:
                with self.assertRaises(GRPCError) as raised:
                    await call
                self.assertEqual(raised.exception.status, Status.FAILED_PRECONDITION)
                self.assertTrue(
                    raised.exception.message.startswith("voting replica targets not configured"),
                    raised.exception.message,
                )
        # Refused before the substrate: nothing was fenced, and G=1 is still free.
        await self._async_createController()
        self._assertCompleteReceipt(await self._async_prepare(generation=1))


if __name__ == "__main__":
    unittest.main()
