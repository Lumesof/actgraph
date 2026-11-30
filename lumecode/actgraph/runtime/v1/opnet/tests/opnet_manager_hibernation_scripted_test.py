"""Every branch of the hibernation RPCs that must not produce a receipt
(substrate design §5.3), against scripted substrate servicers.

A real substrate does not let a test choose a replica's answers, so here the
substrate's manager service and each replica's node service are small real
grpclib servicers (`OpNetSubstrateManagerServiceBase`,
`OpNetSubstrateNodeServiceBase`) on Unix sockets, answering what each test
scripts. Everything on the Manager's side is real: `OpNetManagerService` and
`OpNetHibernationService` served on sockets and called through the generated
stub, the Manager's controller collection on the flow schema's in-memory
database, and its gRPC clients dialing the scripted servicers through
`SubstrateConfig.managerTargets` and `replicaNodeTargets`.

Each refusal asserts the status, the replica it names, and that no response
came back (the call raised).
"""

import logging
import os
import shutil
import tempfile
import unittest
import uuid
from dataclasses import dataclass, field
from unittest import IsolatedAsyncioTestCase

from grpclib import GRPCError, Status
from grpclib.client import Channel
from grpclib.server import Server, Stream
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
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig

logger = logging.getLogger(__name__)

_USECASE = "OPERATORS"
_FENCE_INDEX = 40
_FENCE_TERM = 3
_CLEAR_INDEX = 57
_OK = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK


def _unimplemented(name: str):
    async def _handler(self, stream: Stream) -> None:
        raise GRPCError(Status.UNIMPLEMENTED, f"{name} is not scripted")

    return _handler


def _withUnscriptedMethods(base: type) -> type:
    """`base` with every abstract RPC answering UNIMPLEMENTED; a subclass
    overrides the ones a test scripts."""
    return type(
        f"_Unscripted{base.__name__}",
        (base,),
        {name: _unimplemented(name) for name in base.__abstractmethods__},
    )


@dataclass
class _ReplicaScript:
    """One replica's answers: a response, or a GRPCError to raise."""

    nodeId: str
    claimName: str
    checkpoint: object = None
    status: object = None
    checkpointRequests: list = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.checkpoint is None:
            self.checkpoint = opnet_substrate_pb2.OpNetSubstrateCheckpointReplicaResponse(
                snapshot_index=_FENCE_INDEX + 2,
                fsync_complete=True,
            )
        if self.status is None:
            self.status = opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusResponse(
                node_id=self.nodeId,
                applied_index=_FENCE_INDEX + 2,
                snapshot_index=_FENCE_INDEX + 2,
                fsync_complete=True,
                claim_name=self.claimName,
            )


class _ScriptedReplica(_withUnscriptedMethods(opnet_substrate_grpc.OpNetSubstrateNodeServiceBase)):
    def __init__(self, script: _ReplicaScript) -> None:
        self.script = script

    async def CheckpointReplica(self, stream: Stream) -> None:
        request = await stream.recv_message()
        self.script.checkpointRequests.append(request)
        if isinstance(self.script.checkpoint, GRPCError):
            raise self.script.checkpoint
        await stream.send_message(self.script.checkpoint)

    async def GetReplicaStatus(self, stream: Stream) -> None:
        await stream.recv_message()
        if isinstance(self.script.status, GRPCError):
            raise self.script.status
        await stream.send_message(self.script.status)


class _ScriptedSubstrateManager(_withUnscriptedMethods(opnet_substrate_grpc.OpNetSubstrateManagerServiceBase)):
    def __init__(self) -> None:
        self.fence = opnet_substrate_pb2.OpNetSubstrateSetMutationFenceResponse(
            result=opnet_substrate_pb2.OpNetSubstrateResult(code=_OK),
            fence_index=_FENCE_INDEX,
            fence_term=_FENCE_TERM,
        )
        self.clear = opnet_substrate_pb2.OpNetSubstrateClearMutationFenceResponse(
            result=opnet_substrate_pb2.OpNetSubstrateResult(code=_OK),
            clear_index=_CLEAR_INDEX,
        )
        self.fenceRequests: list = []
        self.clearRequests: list = []

    async def SetMutationFence(self, stream: Stream) -> None:
        self.fenceRequests.append(await stream.recv_message())
        await stream.send_message(self.fence)

    async def ClearMutationFence(self, stream: Stream) -> None:
        self.clearRequests.append(await stream.recv_message())
        await stream.send_message(self.clear)


class OpNetManagerHibernationScriptedTest(IsolatedAsyncioTestCase):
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
        self.socketDir = tempfile.mkdtemp(prefix="opnet-hibernation-scripted-")
        self.addCleanup(shutil.rmtree, self.socketDir, True)
        self.servers: list[Server] = []
        self.channels: list[Channel] = []
        self.substrateManager = _ScriptedSubstrateManager()
        self.managerTarget = await self._async_serve("substrate-manager", self.substrateManager)
        self.replicas = [
            _ReplicaScript(
                nodeId=f"30000000-0000-4000-8000-{index + 1:012d}",
                claimName=f"opnet-substrate-replica{index}-data",
            )
            for index in range(3)
        ]
        self.replicaTargets = [
            await self._async_serve(f"replica-{index}", _ScriptedReplica(script))
            for index, script in enumerate(self.replicas)
        ]
        self.clusterId = uuid.uuid4()
        self.engine = create_async_engine(
            self.flowDb.getSqlAlchemyDialectUrl(),
            async_creator=self.flowDb.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        sessionMaker = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)
        async with sessionMaker.begin() as session:
            await session.execute(
                insert(TabClusters).values(id=self.clusterId, name=f"cluster-{self.clusterId.hex[:8]}")
            )
        self.collection = OpNetControllerCollection(
            cluster_id=self.clusterId,
            usecase=_USECASE,
            substrateConfig=SubstrateConfig(
                groupId="opnet-hibernation-scripted",
                managerTarget=self.managerTarget,
                nodeTarget=self.replicaTargets[0],
                pendingAckMaxDurationMillis=60000,
                managerTargets=(self.managerTarget,),
                nodeTargets=(self.replicaTargets[0],),
                replicaNodeTargets=tuple(self.replicaTargets),
                replicaCount=len(self.replicaTargets),
            ),
            node_session_maker=sessionMaker,
            heartbeat_batching_interval_s=0.01,
        )
        managerService = OpNetManagerService(
            controller_collection=self.collection,
            controller_session_maker=sessionMaker,
        )
        hibernationTarget = await self._async_serve(
            "hibernation", OpNetHibernationService(manager_service=managerService)
        )
        channel = Channel(path=hibernationTarget[len("unix://") :])
        self.channels.append(channel)
        self.hibernation = opnet_controller_grpc.OpNetHibernationServiceStub(channel)
        self.hibernationId = str(uuid.uuid4())

    async def asyncTearDown(self) -> None:
        for channel in self.channels:
            channel.close()
        for server in self.servers:
            server.close()
            await server.wait_closed()
        await self.collection.async_close()
        await self.engine.dispose()

    async def _async_serve(self, name: str, servicer) -> str:
        socketPath = os.path.join(self.socketDir, f"{name}.sock")
        server = Server([servicer])
        await server.start(path=socketPath)
        self.servers.append(server)
        return f"unix://{socketPath}"

    async def _async_prepare(self, **overrides) -> opnet_controller_pb2.OpNetPrepareForHibernationResponse:
        fields = {
            "cluster_id": str(self.clusterId),
            "hibernation_id": self.hibernationId,
            "generation": 7,
        }
        fields.update(overrides)
        return await self.hibernation.PrepareForHibernation(
            opnet_controller_pb2.OpNetPrepareForHibernationRequest(**fields),
            timeout=30.0,
        )

    async def _async_assertPrepareRefused(self, status: Status, message: str, **overrides) -> None:
        with self.assertRaises(GRPCError) as raised:
            await self._async_prepare(**overrides)
        self.assertEqual(raised.exception.status, status, raised.exception.message)
        self.assertEqual(raised.exception.message, message)

    def _nodeId(self, index: int) -> str:
        return self.replicas[index].nodeId

    def _status(self, index: int, **overrides) -> opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusResponse:
        status = opnet_substrate_pb2.OpNetSubstrateGetReplicaStatusResponse()
        status.CopyFrom(self.replicas[index].status)
        for name, value in overrides.items():
            setattr(status, name, value)
        return status

    # ---- The harness answers a complete set with a receipt. ----

    async def test_aCompleteScriptedSetAnswersBothReceipts(self) -> None:
        response = await self._async_prepare()

        self.assertEqual(response.quiesce.term, _FENCE_TERM)
        self.assertEqual(response.quiesce.fence_index, _FENCE_INDEX)
        self.assertEqual(response.quiesce.committed_index, _FENCE_INDEX)
        self.assertEqual(response.quiesce.applied_index, _FENCE_INDEX + 2)
        self.assertEqual([entry.node_id for entry in response.checkpoint.replicas], [r.nodeId for r in self.replicas])
        for script in self.replicas:
            self.assertEqual(
                [request.fence_index for request in script.checkpointRequests], [_FENCE_INDEX]
            )

    # ---- A replica's checkpoint. ----

    async def test_aFailedCheckpointWithAReadableStatusNamesTheNodeId(self) -> None:
        self.replicas[1].checkpoint = GRPCError(Status.FAILED_PRECONDITION, "snapshot below the bound")
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(1)}"
        )

    async def test_aSnapshotBusyCheckpointNamesTheNodeId(self) -> None:
        self.replicas[2].checkpoint = GRPCError(
            Status.UNAVAILABLE, "SNAPSHOT_BUSY: Is saving/loading another snapshot"
        )
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(2)}"
        )

    async def test_aCheckpointWithoutFsyncIsIncomplete(self) -> None:
        self.replicas[0].checkpoint = opnet_substrate_pb2.OpNetSubstrateCheckpointReplicaResponse(
            snapshot_index=_FENCE_INDEX + 2, fsync_complete=False
        )
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(0)}"
        )

    async def test_aCheckpointBelowTheFenceIsIncomplete(self) -> None:
        self.replicas[0].checkpoint = opnet_substrate_pb2.OpNetSubstrateCheckpointReplicaResponse(
            snapshot_index=_FENCE_INDEX - 1, fsync_complete=True
        )
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(0)}"
        )

    # ---- A replica's status. ----

    async def test_aStatusWithoutNodeIdIsIncompleteAndNamedByItsTarget(self) -> None:
        self.replicas[1].status = self._status(1, node_id="")
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self.replicaTargets[1]}"
        )

    async def test_aStatusAppliedBelowTheFenceIsIncomplete(self) -> None:
        self.replicas[2].status = self._status(2, applied_index=_FENCE_INDEX - 1)
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(2)}"
        )

    async def test_aStatusSnapshotBelowTheFenceIsIncomplete(self) -> None:
        self.replicas[0].status = self._status(0, snapshot_index=_FENCE_INDEX - 1)
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(0)}"
        )

    async def test_aStatusWithoutFsyncIsIncomplete(self) -> None:
        self.replicas[1].status = self._status(1, fsync_complete=False)
        await self._async_assertPrepareRefused(
            Status.UNAVAILABLE, f"incomplete replica set: {self._nodeId(1)}"
        )

    async def test_aStatusWithoutAClaimNameIsRefused(self) -> None:
        self.replicas[2].status = self._status(2, claim_name="")
        await self._async_assertPrepareRefused(
            Status.FAILED_PRECONDITION, f"replica without a claim name: {self._nodeId(2)}"
        )

    async def test_twoTargetsReachingOneReplicaAreRefused(self) -> None:
        self.replicas[2].status = self._status(2, node_id=self._nodeId(0))
        await self._async_assertPrepareRefused(
            Status.FAILED_PRECONDITION,
            f"voting replica targets reach replica {self._nodeId(0)} more than once.",
        )

    # ---- The substrate's fence and clear answers. ----

    async def test_aFenceAnswerWithoutAnIndexIsRefusedBeforeAnyCheckpoint(self) -> None:
        self.substrateManager.fence.fence_index = 0
        await self._async_assertPrepareRefused(
            Status.FAILED_PRECONDITION,
            f"SetMutationFence answered fence_index=0 fence_term={_FENCE_TERM}; both must be set.",
        )
        self.assertEqual([script.checkpointRequests for script in self.replicas], [[], [], []])

    async def test_aFenceAnswerWithoutATermIsRefusedBeforeAnyCheckpoint(self) -> None:
        self.substrateManager.fence.fence_term = 0
        await self._async_assertPrepareRefused(
            Status.FAILED_PRECONDITION,
            f"SetMutationFence answered fence_index={_FENCE_INDEX} fence_term=0; both must be set.",
        )
        self.assertEqual([script.checkpointRequests for script in self.replicas], [[], [], []])

    async def test_aClearAnswerWithoutAnIndexIsRefused(self) -> None:
        self.substrateManager.clear.clear_index = 0
        with self.assertRaises(GRPCError) as raised:
            await self.hibernation.ResumeAfterHibernation(
                opnet_controller_pb2.OpNetResumeAfterHibernationRequest(
                    cluster_id=str(self.clusterId),
                    hibernation_id=self.hibernationId,
                    generation=7,
                ),
                timeout=30.0,
            )
        self.assertEqual(raised.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(
            raised.exception.message, "ClearMutationFence answered clear_index=0; it must be set."
        )
        self.assertEqual(len(self.substrateManager.clearRequests), 1)

    # ---- The request. ----

    async def test_malformedRequestsAreRefusedBeforeTheSubstrate(self) -> None:
        cases = (
            ("foreign cluster_id", {"cluster_id": str(uuid.uuid4())}, "cluster_id does not match the service collection."),
            ("non-UUID hibernation_id", {"hibernation_id": "not-a-uuid"}, "hibernation_id must be a valid UUID string."),
            ("zero generation", {"generation": 0}, "generation must be > 0."),
        )
        for name, overrides, message in cases:
            with self.subTest(case=name):
                await self._async_assertPrepareRefused(Status.INVALID_ARGUMENT, message, **overrides)
        self.assertEqual(self.substrateManager.fenceRequests, [])
        self.assertEqual([script.checkpointRequests for script in self.replicas], [[], [], []])

    # ---- The midpoint checkpoint. ----

    async def test_checkpointOpNetWithAReplicaDownIsIncompleteAndNamesItsTarget(self) -> None:
        downServer = self.servers[1 + 1]  # substrate manager first, then replicas 0, 1, 2
        downServer.close()
        await downServer.wait_closed()

        with self.assertRaises(GRPCError) as raised:
            await self.hibernation.CheckpointOpNet(
                opnet_controller_pb2.OpNetCheckpointOpNetRequest(
                    cluster_id=str(self.clusterId),
                    idle_epoch=1,
                    operation_id=str(uuid.uuid4()),
                ),
                timeout=30.0,
            )

        self.assertEqual(raised.exception.status, Status.UNAVAILABLE)
        self.assertEqual(raised.exception.message, f"incomplete replica set: {self.replicaTargets[1]}")
        # The others were checkpointed with no fence index, and nothing fenced.
        for index in (0, 2):
            (request,) = self.replicas[index].checkpointRequests
            self.assertFalse(request.HasField("fence_index"))
        self.assertEqual(self.substrateManager.fenceRequests, [])


if __name__ == "__main__":
    unittest.main()
