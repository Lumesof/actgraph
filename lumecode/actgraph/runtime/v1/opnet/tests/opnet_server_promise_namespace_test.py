"""Promise namespace assignment by the OpNet server (Promise state design §3).

CreateNodes records a node's declared KV store names in `tab_nodes.kv_stores`
and Connect returns them, in declared order, for the node's sidecar to attach
(dataflow model §6.1, substrate design §17).

The OpNet server binds each node created for a logical operator to that
operator's Promise namespace in the job: the namespace id is
uuid5(job id, operator name), and every CreateNodes call adds the new node, so
a replacement replica joins the namespace of the one it replaces.

`GetOrCreateSyncScatterGatherHandles` also binds the job's controller node to the
job's ingress namespace, `ingressPromiseNamespaceId(job id)`, so a Promise
command on the returned sync scatterer connection lands there.

Everything here is real: the OpNet manager service, its node and controller
collections on an in-memory flow database, and one braft substrate replica run
from `braft_substrate_main`. The namespace binding is checked the way the
substrate enforces it: only a node of the namespace may consume its task queue.
"""

import asyncio
import logging
import time
import os
import shutil
import socket
import subprocess
import tempfile
import unittest
import uuid
from unittest import IsolatedAsyncioTestCase

from grpclib import GRPCError, Status
from python.runfiles import Runfiles
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.db_orm_models import TabClusters, TabNodes
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2, opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.ingress_promise_namespace import ingressPromiseNamespaceId
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import (
    OpNetControllerService,
    OpNetManagerService,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig, _channelFromTarget

logger = logging.getLogger(__name__)

_USECASE = "OPERATORS"
_RAFT_GROUP_ID = "opnet-promise-namespace-test"
_SUBSTRATE_RUNFILES_PATH = "_main/lumecode/actgraph/runtime/v1/opnet/braft_opnet/braft_substrate_main"
_TASK_PORT = "__promise_task__"
_PENDING_ACK_MAX_DURATION_MILLIS = 60000
_SYNC_SUBPORT = "sync"
_INGRESS_LIKE_OPERATOR_NAME = "__sync_ingress__"


class _UnaryStream:
    """The grpclib server stream surface a unary handler uses."""

    def __init__(self, request) -> None:
        self._request = request
        self.response = None

    async def recv_message(self):
        request, self._request = self._request, None
        return request

    async def send_message(self, message) -> None:
        self.response = message


def _freeTcpPort() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class _SubstrateReplica:
    """One braft substrate replica; raft on loopback TCP, gRPC on UDS."""

    def __init__(self) -> None:
        self.rootDir = tempfile.mkdtemp(prefix="opnet-promise-ns-substrate-")
        self.managerTarget = f"unix://{os.path.join(self.rootDir, 'manager.sock')}"
        self.nodeTarget = f"unix://{os.path.join(self.rootDir, 'node.sock')}"
        raftPeer = f"127.0.0.1:{_freeTcpPort()}"
        for subdir in ("log", "meta", "snapshot"):
            os.makedirs(os.path.join(self.rootDir, subdir), exist_ok=True)
        binaryPath = Runfiles.Create().Rlocation(_SUBSTRATE_RUNFILES_PATH)
        args = [
            binaryPath,
            "--opnet_substrate_replica_count=1",
            "--opnet_substrate_node_id=30000000-0000-4000-8000-000000000001",
            f"--opnet_substrate_raft_peers={raftPeer}",
            f"--opnet_substrate_manager_target={self.managerTarget}",
            f"--opnet_substrate_node_target={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_1_peers={self.managerTarget}",
            f"--opnet_substrate_redirect_group_2_peers={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_3_peers={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_1_hints={self.managerTarget}",
            f"--opnet_substrate_redirect_group_2_hints={self.nodeTarget}",
            f"--opnet_substrate_redirect_group_3_hints=unix://{os.path.join(self.rootDir, 'hint.sock')}",
            f"--braft_opnet_substrate_raft_group_id={_RAFT_GROUP_ID}",
            f"--braft_opnet_substrate_raft_peer_id={raftPeer}",
            f"--braft_opnet_substrate_raft_listen_address={raftPeer}",
            f"--braft_opnet_substrate_raft_log_uri=local://{os.path.join(self.rootDir, 'log')}",
            f"--braft_opnet_substrate_raft_meta_uri=local://{os.path.join(self.rootDir, 'meta')}",
            f"--braft_opnet_substrate_raft_snapshot_uri=local://{os.path.join(self.rootDir, 'snapshot')}",
        ]
        env = os.environ.copy()
        env["LUMESOF_LOG_LEVEL"] = "INFO"
        logger.info("Starting substrate replica args=%s", args)
        self.process = subprocess.Popen(args, env=env)

    async def async_waitUntilLeader(self) -> None:
        """Waits until the replica accepts a manager write."""
        deadline = asyncio.get_running_loop().time() + 60.0
        while asyncio.get_running_loop().time() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"substrate replica exited with {self.process.returncode}")
            channel = _channelFromTarget(self.managerTarget)
            try:
                response = await opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel).CreateJobId(
                    opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                        job_id=str(uuid.uuid4()),
                        reachable_address=self.managerTarget,
                    )
                )
                if (
                    response.WhichOneof("outcome") == "result"
                    and response.result.code == opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
                ):
                    return
            except (OSError, ConnectionError) as exc:
                logger.info("Substrate replica not reachable yet: %s", exc)
            except Exception as exc:  # grpclib raises its own transport errors
                logger.info("Substrate replica not ready yet: %s", exc)
            finally:
                channel.close()
            await asyncio.sleep(0.2)
        raise TimeoutError("substrate replica did not become leader")

    def stop(self) -> None:
        self.process.terminate()
        try:
            self.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=15)
        shutil.rmtree(self.rootDir, ignore_errors=True)


class OpNetServerPromiseNamespaceTest(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)
        cls.flowDb = InmemoryDevClusterFlowDb()
        cls.substrate = _SubstrateReplica()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.substrate.stop()
        cls.flowDb.tearDown()

    async def asyncSetUp(self) -> None:
        await self.substrate.async_waitUntilLeader()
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
        substrateConfig = SubstrateConfig(
            groupId=_RAFT_GROUP_ID,
            managerTarget=self.substrate.managerTarget,
            nodeTarget=self.substrate.nodeTarget,
            pendingAckMaxDurationMillis=_PENDING_ACK_MAX_DURATION_MILLIS,
        )
        self.controllerCollection = OpNetControllerCollection(
            cluster_id=self.clusterId,
            usecase=_USECASE,
            substrateConfig=substrateConfig,
            node_session_maker=self.sessionMaker,
            heartbeat_batching_interval_s=0.01,
        )
        self.service = OpNetManagerService(
            controller_collection=self.controllerCollection,
            controller_session_maker=self.sessionMaker,
        )
        self.controllerService = OpNetControllerService(
            controller_collection=self.controllerCollection,
            link_collection=self.controllerCollection.getLinkCollection(),
            node_session_maker=self.sessionMaker,
            manager_service=self.service,
        )
        self.substrateConfig = substrateConfig
        self.nodeBindTokens: dict[str, str] = {}

    async def asyncTearDown(self) -> None:
        await self.controllerCollection.async_close()
        await self.engine.dispose()

    async def _async_createController(self, name: str) -> uuid.UUID:
        stream = _UnaryStream(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                name=name,
            )
        )
        await self.service.CreateController(stream)
        return uuid.UUID(stream.response.controller_id)

    async def _async_createNode(
        self,
        *,
        controllerId: uuid.UUID,
        name: str,
        logicalOperatorName: str,
        kvStores: tuple[str, ...] = (),
    ) -> uuid.UUID:
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(self.clusterId),
            usecase=_USECASE,
        )
        request.nodes.add(
            controller_id=str(controllerId),
            name=name,
            logical_operator_name=logicalOperatorName,
            kv_stores=kvStores,
        )
        stream = _UnaryStream(request)
        await self.service.CreateNodes(stream)
        self.assertEqual(len(stream.response.node_ids), 1)
        (issued,) = stream.response.node_bind_tokens
        self.assertEqual(issued.node_id, stream.response.node_ids[0])
        # What Flow Server hands the node's sidecar (substrate design §16).
        self.nodeBindTokens[issued.node_id] = issued.node_bind_token
        return uuid.UUID(stream.response.node_ids[0])

    async def _async_taskQueueId(self, *, controllerId: uuid.UUID, operatorName: str) -> str:
        """Returns the namespace task queue id without binding any node of the test.

        CreatePromiseNamespace is idempotent on the namespace key and returns
        the task queue id; it is called here with a probe node of the job made
        only for this lookup.
        """
        probeNodeId = uuid.uuid4()
        channel = _channelFromTarget(self.substrate.managerTarget)
        try:
            stub = opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel)
            createNode = await stub.CreateNodeId(
                opnet_substrate_pb2.OpNetSubstrateCreateNodeIdRequest(
                    node_id=str(probeNodeId),
                    job_id=str(controllerId),
                    reachable_address=self.substrate.managerTarget,
                )
            )
            self.assertEqual(createNode.result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
            response = await stub.CreatePromiseNamespace(
                opnet_substrate_pb2.OpNetSubstrateCreatePromiseNamespaceRequest(
                    job_id=str(controllerId),
                    namespace_id=str(uuid.uuid5(controllerId, operatorName)),
                    node_ids=[str(probeNodeId)],
                    pending_ack_max_duration_millis=_PENDING_ACK_MAX_DURATION_MILLIS,
                    reachable_address=self.substrate.managerTarget,
                )
            )
        finally:
            channel.close()
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
            response.result.message,
        )
        return response.task_queue_id

    async def _async_namespaceOfNode(
        self, *, controllerId: uuid.UUID, nodeId: uuid.UUID
    ) -> opnet_substrate_pb2.OpNetSubstrateGetPromiseNamespaceForNodeResponse:
        channel = _channelFromTarget(self.substrate.managerTarget)
        try:
            response = await opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(
                channel
            ).GetPromiseNamespaceForNode(
                opnet_substrate_pb2.OpNetSubstrateGetPromiseNamespaceForNodeRequest(
                    job_id=str(controllerId),
                    node_id=str(nodeId),
                    reachable_address=self.substrate.managerTarget,
                )
            )
        finally:
            channel.close()
        self.assertEqual(
            response.result.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
            response.result.message,
        )
        return response

    async def _async_addTaskConsumer(
        self,
        *,
        controllerId: uuid.UUID,
        nodeId: uuid.UUID,
        taskQueueId: str,
        portName: str = _TASK_PORT,
    ) -> opnet_substrate_pb2.OpNetSubstrateResult:
        channel = _channelFromTarget(self.substrate.nodeTarget)
        try:
            response = await opnet_substrate_grpc.OpNetSubstrateNodeServiceStub(channel).AddConsumer(
                opnet_substrate_pb2.OpNetSubstrateAddConsumerRequest(
                    node_id=str(nodeId),
                    job_id=str(controllerId),
                    link_ref=taskQueueId,
                    port_name=portName,
                    max_concurrency=1,
                    reachable_address=self.substrate.nodeTarget,
                    node_bind_token=self.nodeBindTokens[str(nodeId)],
                )
            )
        finally:
            channel.close()
        return response.result

    async def _async_connect(self, nodeId: uuid.UUID) -> opnet_controller_pb2.OpNetConnectionResponse:
        stream = _UnaryStream(
            opnet_controller_pb2.OpNetConnectionRequest(
                node_id=str(nodeId),
                node_bind_token=self.nodeBindTokens[str(nodeId)],
            )
        )
        await self.controllerService.Connect(stream)
        return stream.response

    async def _async_createSyncLinks(self, jobId: uuid.UUID) -> tuple[uuid.UUID, uuid.UUID]:
        """Creates a sync job's scatter/gather links as Flow Server lays them out.

        Returns the injector (scatterer) link id and the retriever (gatherer root)
        link id `GetOrCreateSyncScatterGatherHandles` takes.
        """
        request = opnet_controller_pb2.OpNetCreateLinksRequest(cluster_id=str(self.clusterId), usecase=_USECASE)
        request.links.add(
            controller_id=str(jobId),
            link_name="sync-inject",
            payload_type=b"x",
            link_group="sync-scatterer",
        )
        request.links.add(controller_id=str(jobId), link_name="sync-retrieve", payload_type=b"x")
        request.links.add(
            controller_id=str(jobId),
            payload_type=b"x",
            link_class=opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK,
            parent_link_name="sync-retrieve",
            link_group="sync-gatherer",
            group_subport=_SYNC_SUBPORT,
        )
        scattererGroup = request.link_groups.add(group_name="sync-scatterer", anchor_port_name="fanout")
        scattererGroup.sublinks.add(subport=_SYNC_SUBPORT, link_name="sync-inject")
        gathererGroup = request.link_groups.add(
            group_name="sync-gatherer", anchor_port_name="fanin", root_link_name="sync-retrieve"
        )
        gathererGroup.sublinks.add(subport=_SYNC_SUBPORT, link_name=f"sync-retrieve/{_SYNC_SUBPORT}")
        request.scatter_gather_group_bindings.add(scatterer_group="sync-scatterer", gatherer_group="sync-gatherer")
        stream = _UnaryStream(request)
        await self.service.CreateLinks(stream)
        linkIds = {}
        for result in stream.response.results:
            self.assertEqual(result.status, opnet_controller_pb2.CREATED, result.message)
            linkIds[result.link_name] = uuid.UUID(result.link_id)
        return linkIds["sync-inject"], linkIds["sync-retrieve"]

    async def _async_getSyncHandles(
        self, *, jobId: uuid.UUID, injectorLinkId: uuid.UUID, retrieverLinkId: uuid.UUID
    ) -> opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesResponse:
        stream = _UnaryStream(
            opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                controller_id=str(jobId),
                injector_link_id=str(injectorLinkId),
                retriever_link_id=str(retrieverLinkId),
                subport_name=_SYNC_SUBPORT,
                max_concurrency=1,
            )
        )
        await self.service.GetOrCreateSyncScatterGatherHandles(stream)
        return stream.response

    async def _async_createPromiseOnConnection(
        self, *, connectionId: str, activationId: str
    ) -> opnet_substrate_pb2.OpNetSubstrateDataPlaneResponse:
        """Sends one task-less CreatePromise on the substrate data-plane stream."""
        channel = _channelFromTarget(self.substrate.nodeTarget)
        try:
            stub = opnet_substrate_grpc.OpNetSubstrateNodeServiceStub(channel)
            async with stub.DataPlaneStream.open() as stream:
                await stream.send_message(
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                        request_id=f"hello-{uuid.uuid4()}",
                        hello=opnet_substrate_pb2.OpNetSubstrateDataPlaneHelloRequest(
                            reachable_address=self.substrate.nodeTarget
                        ),
                    )
                )
                hello = await stream.recv_message()
                self.assertEqual(hello.WhichOneof("outcome"), "hello")
                requestId = f"create-{uuid.uuid4()}"
                await stream.send_message(
                    opnet_substrate_pb2.OpNetSubstrateDataPlaneRequest(
                        request_id=requestId,
                        create_promise=opnet_substrate_pb2.OpNetSubstrateCreatePromiseRequest(
                            connection_id=connectionId,
                            activation_id=activationId,
                            ordinal=0,
                            deadline_unix_micros=int((time.time() + 600) * 1_000_000),
                        ),
                    )
                )
                response = await stream.recv_message()
                await stream.end()
        finally:
            channel.close()
        self.assertEqual(response.request_id, requestId)
        return response

    async def test_syncHandlesBindTheControllerNodeToTheIngressNamespace(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        workerNode = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-0", logicalOperatorName="worker"
        )
        injectorLinkId, retrieverLinkId = await self._async_createSyncLinks(jobId)

        handles = await self._async_getSyncHandles(
            jobId=jobId, injectorLinkId=injectorLinkId, retrieverLinkId=retrieverLinkId
        )
        self.assertNotEqual(handles.scatterer_connection_id, "")

        # A Promise command on the sync scatterer connection creates a root.
        activationId = str(uuid.uuid4())
        created = await self._async_createPromiseOnConnection(
            connectionId=handles.scatterer_connection_id, activationId=activationId
        )
        self.assertEqual(created.WhichOneof("outcome"), "promise", created)
        self.assertFalse(created.promise.replayed)
        self.assertFalse(created.promise.obsolete)
        self.assertNotEqual(created.promise.root_id, "")

        # The connection's node, the controller node, is in the ingress namespace.
        controllerNamespace = await self._async_namespaceOfNode(controllerId=jobId, nodeId=jobId)
        self.assertEqual(uuid.UUID(controllerNamespace.namespace_id), ingressPromiseNamespaceId(jobId))

        # A second call is harmless: same handles, same namespace, and the
        # root is still there (a replayed create finds it).
        again = await self._async_getSyncHandles(
            jobId=jobId, injectorLinkId=injectorLinkId, retrieverLinkId=retrieverLinkId
        )
        self.assertEqual(again.scatterer_connection_id, handles.scatterer_connection_id)
        controllerNamespaceAgain = await self._async_namespaceOfNode(controllerId=jobId, nodeId=jobId)
        self.assertEqual(controllerNamespaceAgain.namespace_id, controllerNamespace.namespace_id)
        self.assertEqual(controllerNamespaceAgain.task_queue_id, controllerNamespace.task_queue_id)
        replayed = await self._async_createPromiseOnConnection(
            connectionId=handles.scatterer_connection_id, activationId=activationId
        )
        self.assertEqual(replayed.WhichOneof("outcome"), "promise", replayed)
        self.assertTrue(replayed.promise.replayed)
        self.assertEqual(replayed.promise.root_id, created.promise.root_id)

        # The operator's namespace is unchanged.
        workerNamespace = await self._async_namespaceOfNode(controllerId=jobId, nodeId=workerNode)
        self.assertEqual(uuid.UUID(workerNamespace.namespace_id), uuid.uuid5(jobId, "worker"))
        self.assertNotEqual(workerNamespace.task_queue_id, controllerNamespace.task_queue_id)

    async def test_anOperatorNamedLikeTheIngressGetsItsOwnNamespace(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        injectorLinkId, retrieverLinkId = await self._async_createSyncLinks(jobId)
        await self._async_getSyncHandles(
            jobId=jobId, injectorLinkId=injectorLinkId, retrieverLinkId=retrieverLinkId
        )
        operatorNode = await self._async_createNode(
            controllerId=jobId, name="ingress-like-0-attempt-0", logicalOperatorName=_INGRESS_LIKE_OPERATOR_NAME
        )

        operatorNamespace = await self._async_namespaceOfNode(controllerId=jobId, nodeId=operatorNode)
        controllerNamespace = await self._async_namespaceOfNode(controllerId=jobId, nodeId=jobId)
        self.assertEqual(
            uuid.UUID(operatorNamespace.namespace_id), uuid.uuid5(jobId, _INGRESS_LIKE_OPERATOR_NAME)
        )
        self.assertEqual(uuid.UUID(controllerNamespace.namespace_id), ingressPromiseNamespaceId(jobId))
        self.assertNotEqual(operatorNamespace.namespace_id, controllerNamespace.namespace_id)
        self.assertNotEqual(operatorNamespace.task_queue_id, controllerNamespace.task_queue_id)

    async def test_connectReturnsTheTaskBindingOfTheNodeNamespace(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        workerNode = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-0", logicalOperatorName="worker"
        )
        taskQueueId = await self._async_taskQueueId(controllerId=jobId, operatorName="worker")

        first = await self._async_connect(workerNode)
        taskBindings = [c for c in first.connections if c.port_name == _TASK_PORT]
        self.assertEqual(len(taskBindings), 1)
        self.assertEqual(taskBindings[0].port_type, opnet_types_pb2.OpNetPort.INGRESS)
        self.assertEqual(
            taskBindings[0].link_ref,
            self.substrateConfig.buildLinkRef(link_id=taskQueueId),
        )
        # The binding names a queue the node may consume.
        accepted = await self._async_addTaskConsumer(
            controllerId=jobId, nodeId=workerNode, taskQueueId=taskQueueId
        )
        self.assertEqual(accepted.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, accepted.message)

        # A reconnect gets the same task queue.
        second = await self._async_connect(workerNode)
        self.assertEqual(
            [c.link_ref for c in second.connections if c.port_name == _TASK_PORT],
            [taskBindings[0].link_ref],
        )

    async def test_connectOfANodeWithoutNamespaceHasNoTaskBinding(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        plainNode = await self._async_createNode(
            controllerId=jobId, name="plain-0-attempt-0", logicalOperatorName=""
        )
        response = await self._async_connect(plainNode)
        self.assertEqual([c.port_name for c in response.connections if c.port_name == _TASK_PORT], [])

    async def test_createNodesBindsReplicasToTheirOperatorNamespace(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        workerNode = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-0", logicalOperatorName="worker"
        )
        otherNode = await self._async_createNode(
            controllerId=jobId, name="other-0-attempt-0", logicalOperatorName="other"
        )
        workerTaskQueueId = await self._async_taskQueueId(controllerId=jobId, operatorName="worker")
        otherTaskQueueId = await self._async_taskQueueId(controllerId=jobId, operatorName="other")
        self.assertNotEqual(workerTaskQueueId, otherTaskQueueId)

        accepted = await self._async_addTaskConsumer(
            controllerId=jobId, nodeId=workerNode, taskQueueId=workerTaskQueueId
        )
        self.assertEqual(accepted.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, accepted.message)
        refused = await self._async_addTaskConsumer(
            controllerId=jobId, nodeId=otherNode, taskQueueId=workerTaskQueueId
        )
        self.assertEqual(
            refused.code,
            opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
            refused.message,
        )

        # A replacement replica of the same operator joins the same namespace.
        replacementNode = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-1", logicalOperatorName="worker"
        )
        replacement = await self._async_addTaskConsumer(
            controllerId=jobId, nodeId=replacementNode, taskQueueId=workerTaskQueueId
        )
        self.assertEqual(
            replacement.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, replacement.message
        )

    async def test_twoJobsWithTheSameOperatorGetDifferentNamespaces(self) -> None:
        firstJob = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        secondJob = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        firstNode = await self._async_createNode(
            controllerId=firstJob, name="worker-0-attempt-0", logicalOperatorName="worker"
        )
        secondNode = await self._async_createNode(
            controllerId=secondJob, name="worker-0-attempt-0", logicalOperatorName="worker"
        )
        firstTaskQueueId = await self._async_taskQueueId(controllerId=firstJob, operatorName="worker")
        secondTaskQueueId = await self._async_taskQueueId(controllerId=secondJob, operatorName="worker")
        self.assertNotEqual(uuid.uuid5(firstJob, "worker"), uuid.uuid5(secondJob, "worker"))
        self.assertNotEqual(firstTaskQueueId, secondTaskQueueId)

        for jobId, nodeId, taskQueueId in (
            (firstJob, firstNode, firstTaskQueueId),
            (secondJob, secondNode, secondTaskQueueId),
        ):
            result = await self._async_addTaskConsumer(
                controllerId=jobId, nodeId=nodeId, taskQueueId=taskQueueId
            )
            self.assertEqual(result.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK, result.message)
        # A node of one job cannot consume the other job's task queue.
        crossJob = await self._async_addTaskConsumer(
            controllerId=firstJob, nodeId=firstNode, taskQueueId=secondTaskQueueId
        )
        self.assertNotEqual(crossJob.code, opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK)


    async def _async_kvStoresOfRow(self, nodeId: uuid.UUID) -> list[str]:
        async with self.sessionMaker() as session:
            return (await session.execute(select(TabNodes.kv_stores).where(TabNodes.id == nodeId))).scalar_one()

    async def test_connectReturnsTheKvStoresCreateNodesRecordedInDeclaredOrder(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        # Not sorted: the declared order is what the node keeps.
        declared = ("threads", "a.cache-1", "Sessions_v2")
        kvNode = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-0", logicalOperatorName="worker", kvStores=declared
        )
        plainNode = await self._async_createNode(
            controllerId=jobId, name="plain-0-attempt-0", logicalOperatorName="plain"
        )

        self.assertEqual(await self._async_kvStoresOfRow(kvNode), list(declared))
        self.assertEqual(await self._async_kvStoresOfRow(plainNode), [])

        kvResponse = await self._async_connect(kvNode)
        self.assertEqual(list(kvResponse.kv_stores), list(declared))
        # The node's other bindings are unchanged by its KV stores.
        self.assertEqual(len([c for c in kvResponse.connections if c.port_name == _TASK_PORT]), 1)
        plainResponse = await self._async_connect(plainNode)
        self.assertEqual(list(plainResponse.kv_stores), [])

        # A reconnect returns the same names, and a replacement replica that
        # carries them (Flow Server copies them per attempt) gets them too.
        self.assertEqual(list((await self._async_connect(kvNode)).kv_stores), list(declared))
        replacementNode = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-1", logicalOperatorName="worker", kvStores=declared
        )
        self.assertEqual(list((await self._async_connect(replacementNode)).kv_stores), list(declared))

    async def test_createNodesRefusesAnInvalidOrRepeatedKvStoreName(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        for badStores, badOperatorName in (
            (("threads", "has space"), "bad"),
            (("",), "bad"),
            (("x" * 129,), "bad"),
            (("slash/name",), "bad"),
            (("threads", "threads"), "bad"),
            # A KV store lives in the node's Promise namespace, which only a
            # node with a logical operator has.
            (("threads",), ""),
        ):
            with self.subTest(kvStores=badStores, logicalOperatorName=badOperatorName):
                request = opnet_controller_pb2.OpNetCreateNodesRequest(
                    cluster_id=str(self.clusterId),
                    usecase=_USECASE,
                )
                request.nodes.add(
                    controller_id=str(jobId),
                    name="good-0-attempt-0",
                    logical_operator_name="good",
                    kv_stores=["threads"],
                )
                request.nodes.add(
                    controller_id=str(jobId),
                    name="bad-0-attempt-0",
                    logical_operator_name=badOperatorName,
                    kv_stores=badStores,
                )
                with self.assertRaises(GRPCError) as raised:
                    await self.service.CreateNodes(_UnaryStream(request))
                self.assertEqual(raised.exception.status, Status.INVALID_ARGUMENT)
                self.assertIn("bad-0-attempt-0", raised.exception.message)
                # No node of the request was created, the valid one included.
                async with self.sessionMaker() as session:
                    nodeNames = (
                        await session.execute(select(TabNodes.name).where(TabNodes.controller_id == jobId))
                    ).scalars().all()
                self.assertEqual(list(nodeNames), [])

        # The longest accepted name is 128 characters.
        longestName = "x" * 128
        acceptedNode = await self._async_createNode(
            controllerId=jobId, name="edge-0-attempt-0", logicalOperatorName="edge", kvStores=(longestName,)
        )
        self.assertEqual(list((await self._async_connect(acceptedNode)).kv_stores), [longestName])


    async def test_aRepeatedCreateNodesUnderOneNameMustCarryTheSameKvStores(self) -> None:
        jobId = await self._async_createController(f"job-{uuid.uuid4().hex[:8]}")
        declared = ("threads", "checkpoints")
        nodeId = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-0", logicalOperatorName="worker", kvStores=declared
        )

        # The same request again is an idempotent retry: the same node.
        retriedId = await self._async_createNode(
            controllerId=jobId, name="worker-0-attempt-0", logicalOperatorName="worker", kvStores=declared
        )
        self.assertEqual(retriedId, nodeId)

        # Other stores (fewer, more, or reordered) under the name are refused,
        # and the recorded names are unchanged.
        for otherStores in ((), ("threads",), ("threads", "checkpoints", "extra"), ("checkpoints", "threads")):
            with self.subTest(kvStores=otherStores):
                with self.assertRaises(GRPCError) as raised:
                    await self._async_createNode(
                        controllerId=jobId,
                        name="worker-0-attempt-0",
                        logicalOperatorName="worker",
                        kvStores=otherStores,
                    )
                self.assertEqual(raised.exception.status, Status.FAILED_PRECONDITION)
                self.assertIn("worker-0-attempt-0", raised.exception.message)
                self.assertEqual(await self._async_kvStoresOfRow(nodeId), list(declared))
        self.assertEqual(list((await self._async_connect(nodeId)).kv_stores), list(declared))


if __name__ == "__main__":
    unittest.main()
