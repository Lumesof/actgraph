"""Node bind tokens through the real OpNet server (substrate design §16).

`CreateNodes` returns one token per created node, the manager's
`GetNodeBindToken` returns an existing node's token, `OpNetController.Connect`
refuses a missing or wrong token `PERMISSION_DENIED` before it binds anything,
and the manager's own binds for the job's controller node carry that node's
token, which never leaves the manager.

Everything on the OpNet side is real: `OpNetManagerService` and
`OpNetControllerService`, each served on its own Unix socket and called
through the generated stubs, their controller, node and link collections on
the flow schema's in-memory database, and their gRPC clients. The substrate's
`GetNodeBindToken` is built by a sibling unit, so the substrate manager and
node here are small real grpclib servicers on Unix sockets that follow the
C1 contract exactly: `GetNodeBindToken{job_id, node_id}` answers an existing
node's token, derived deterministically from a per-job key, and NOT_FOUND
otherwise; the bind RPCs refuse a token that is not the node's with
`OPNET_SUBSTRATE_RESULT_CODE_PERMISSION_DENIED`, as the substrate will.

Every test captures the process's logs and asserts no record carries a token.
"""

import base64
import hashlib
import hmac
import logging
import os
import shutil
import tempfile
import unittest
import uuid
from unittest import IsolatedAsyncioTestCase

from grpclib import GRPCError, Status
from grpclib.client import Channel
from grpclib.server import Server, Stream
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.crdb.schemas.flow.db_orm_models import TabClusters, TabNodes, TabPorts
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.opnet import (
    opnet_controller_grpc,
    opnet_controller_pb2,
    opnet_types_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import (
    OpNetControllerService,
    OpNetManagerService,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig

logger = logging.getLogger(__name__)

_USECASE = "OPERATORS"
_SYNC_SUBPORT = "sync"
_OK = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK
_NOT_FOUND = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND
_ALREADY_EXISTS = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS
_FAILED_PRECONDITION = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION
_PERMISSION_DENIED = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_PERMISSION_DENIED
_INTERNAL = opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_INTERNAL
_PAYLOAD_TYPE = opnet_types_pb2.OpNetPayloadType(
    serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
    type_url="type.googleapis.com/test.Message",
)


def _unimplemented(name: str):
    async def _handler(self, stream: Stream) -> None:
        raise GRPCError(Status.UNIMPLEMENTED, f"{name} is not faked")

    return _handler


def _withUnfakedMethods(base: type) -> type:
    """`base` with every abstract RPC answering UNIMPLEMENTED; a subclass
    overrides the ones the OpNet server calls in these tests."""
    return type(
        f"_Unfaked{base.__name__}",
        (base,),
        {name: _unimplemented(name) for name in base.__abstractmethods__},
    )


def _lengthDelimited(*fields: str) -> bytes:
    out = b""
    for field in fields:
        encoded = field.encode("utf-8")
        out += len(encoded).to_bytes(4, "big") + encoded
    return out


def _result(code: int, message: str = "") -> opnet_substrate_pb2.OpNetSubstrateResult:
    return opnet_substrate_pb2.OpNetSubstrateResult(code=code, message=message)


class _FakeSubstrateManager(_withUnfakedMethods(opnet_substrate_grpc.OpNetSubstrateManagerServiceBase)):
    """The substrate manager calls the OpNet server makes here, with C1's
    `GetNodeBindToken`: the token of an existing node of the job,
    `opnb1_` + unpadded base64url of HMAC-SHA256(K_bind, job_id, node_id)."""

    def __init__(self) -> None:
        self.jobKeys: dict[str, bytes] = {}
        self.nodeJobs: dict[str, str] = {}
        self.namespaceTaskQueueByNode: dict[str, str] = {}
        self.getNodeBindTokenRequests: list[opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenRequest] = []
        self.deletedNodeIds: list[str] = []
        # Tokens of nodes since deleted: still secrets for the log check.
        self.retiredTokens: list[str] = []
        # A test sets this to make `GetNodeBindToken` fail: "error" answers an
        # INTERNAL result, "empty" an OK result with no token.
        self.tokenFailure: str | None = None
        # A test sets this to run something after the token is derived and
        # before it is answered (a delete racing the fetch).
        self.beforeTokenAnswer = None

    def tokenFor(self, jobId: str, nodeId: str) -> str:
        bindKey = hmac.new(self.jobKeys[jobId], b"lumesof.opnet.node-bind-token.v1", hashlib.sha256).digest()
        mac = hmac.new(bindKey, _lengthDelimited(jobId, nodeId), hashlib.sha256).digest()
        return "opnb1_" + base64.urlsafe_b64encode(mac).decode("ascii").rstrip("=")

    def issuedTokens(self) -> list[str]:
        return [self.tokenFor(jobId, nodeId) for nodeId, jobId in self.nodeJobs.items()] + self.retiredTokens

    async def CreateJobId(self, stream: Stream) -> None:
        request = await stream.recv_message()
        if request.job_id in self.jobKeys:
            code = _ALREADY_EXISTS
        else:
            self.jobKeys[request.job_id] = os.urandom(32)
            code = _OK
        await stream.send_message(opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(result=_result(code)))

    async def CreateNodeId(self, stream: Stream) -> None:
        request = await stream.recv_message()
        if request.job_id not in self.jobKeys:
            code = _FAILED_PRECONDITION
        elif request.node_id in self.nodeJobs:
            code = _ALREADY_EXISTS
        else:
            self.nodeJobs[request.node_id] = request.job_id
            code = _OK
        await stream.send_message(opnet_substrate_pb2.OpNetSubstrateCreateNodeIdResponse(result=_result(code)))

    async def DeleteNodeId(self, stream: Stream) -> None:
        request = await stream.recv_message()
        self.deletedNodeIds.append(request.node_id)
        jobId = self.nodeJobs.get(request.node_id)
        if jobId is not None:
            self.retiredTokens.append(self.tokenFor(jobId, request.node_id))
        code = _OK if self.nodeJobs.pop(request.node_id, None) is not None else _NOT_FOUND
        self.namespaceTaskQueueByNode.pop(request.node_id, None)
        await stream.send_message(opnet_substrate_pb2.OpNetSubstrateDeleteNodeIdResponse(result=_result(code)))

    async def CreateQueue(self, stream: Stream) -> None:
        await stream.recv_message()
        await stream.send_message(opnet_substrate_pb2.OpNetSubstrateCreateQueueResponse(result=_result(_OK)))

    async def CreateScatterer(self, stream: Stream) -> None:
        await stream.recv_message()
        await stream.send_message(opnet_substrate_pb2.OpNetSubstrateCreateScattererResponse(result=_result(_OK)))

    async def CreateGatherer(self, stream: Stream) -> None:
        await stream.recv_message()
        await stream.send_message(opnet_substrate_pb2.OpNetSubstrateCreateGathererResponse(result=_result(_OK)))

    async def CreatePromiseNamespace(self, stream: Stream) -> None:
        request = await stream.recv_message()
        taskQueueId = str(uuid.uuid5(uuid.UUID(request.namespace_id), "task"))
        for nodeId in request.node_ids:
            self.namespaceTaskQueueByNode[nodeId] = taskQueueId
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateCreatePromiseNamespaceResponse(
                result=_result(_OK), task_queue_id=taskQueueId
            )
        )

    async def GetPromiseNamespaceForNode(self, stream: Stream) -> None:
        request = await stream.recv_message()
        taskQueueId = self.namespaceTaskQueueByNode.get(request.node_id)
        if taskQueueId is None:
            response = opnet_substrate_pb2.OpNetSubstrateGetPromiseNamespaceForNodeResponse(
                result=_result(_NOT_FOUND)
            )
        else:
            response = opnet_substrate_pb2.OpNetSubstrateGetPromiseNamespaceForNodeResponse(
                result=_result(_OK), task_queue_id=taskQueueId
            )
        await stream.send_message(response)

    async def GetNodeBindToken(self, stream: Stream) -> None:
        request = await stream.recv_message()
        self.getNodeBindTokenRequests.append(request)
        if self.tokenFailure == "error":
            response = opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(
                result=_result(_INTERNAL, "scripted failure")
            )
        elif self.tokenFailure == "empty":
            response = opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(result=_result(_OK))
        elif self.nodeJobs.get(request.node_id) != request.job_id:
            response = opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(
                result=_result(_NOT_FOUND, "node does not exist in job")
            )
        else:
            response = opnet_substrate_pb2.OpNetSubstrateGetNodeBindTokenResponse(
                result=_result(_OK),
                node_bind_token=self.tokenFor(request.job_id, request.node_id),
            )
        if self.beforeTokenAnswer is not None:
            hook, self.beforeTokenAnswer = self.beforeTokenAnswer, None
            await hook(request)
        await stream.send_message(response)


class _FakeSubstrateNode(_withUnfakedMethods(opnet_substrate_grpc.OpNetSubstrateNodeServiceBase)):
    """The bind RPCs the manager makes for the controller node, checking the
    token as the substrate will: constant-time against the node's token."""

    def __init__(self, manager: _FakeSubstrateManager) -> None:
        self._manager = manager
        self.bindRequests: list[tuple[str, object]] = []

    def _tokenIsTheNodes(self, request) -> bool:
        if self._manager.nodeJobs.get(request.node_id) != request.job_id:
            return False
        return hmac.compare_digest(
            request.node_bind_token.encode("utf-8"),
            self._manager.tokenFor(request.job_id, request.node_id).encode("utf-8"),
        )

    async def AddProducer(self, stream: Stream) -> None:
        request = await stream.recv_message()
        self.bindRequests.append(("AddProducer", request))
        if not self._tokenIsTheNodes(request):
            await stream.send_message(
                opnet_substrate_pb2.OpNetSubstrateAddProducerResponse(result=_result(_PERMISSION_DENIED))
            )
            return
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateAddProducerResponse(
                result=_result(_OK), producer_handle=str(uuid.uuid4())
            )
        )

    async def AddScatterer(self, stream: Stream) -> None:
        request = await stream.recv_message()
        self.bindRequests.append(("AddScatterer", request))
        if not self._tokenIsTheNodes(request):
            await stream.send_message(
                opnet_substrate_pb2.OpNetSubstrateAddScattererResponse(result=_result(_PERMISSION_DENIED))
            )
            return
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateAddScattererResponse(
                result=_result(_OK), connection_id=str(uuid.uuid4())
            )
        )

    async def AddGatherer(self, stream: Stream) -> None:
        request = await stream.recv_message()
        self.bindRequests.append(("AddGatherer", request))
        if not self._tokenIsTheNodes(request):
            await stream.send_message(
                opnet_substrate_pb2.OpNetSubstrateAddGathererResponse(result=_result(_PERMISSION_DENIED))
            )
            return
        await stream.send_message(
            opnet_substrate_pb2.OpNetSubstrateAddGathererResponse(
                result=_result(_OK), consumer_handle=str(uuid.uuid4())
            )
        )


class _RecordingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class OpNetNodeBindTokenTest(IsolatedAsyncioTestCase):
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
        # Every record of every logger, at every level, for the no-token check.
        self.logRecords = _RecordingHandler()
        rootLogger = logging.getLogger()
        savedLevel = rootLogger.level
        rootLogger.addHandler(self.logRecords)
        rootLogger.setLevel(logging.DEBUG)
        self.addCleanup(rootLogger.setLevel, savedLevel)
        self.addCleanup(rootLogger.removeHandler, self.logRecords)
        # Presented in the tests but never issued; must not be logged either.
        self.presentedTokens: list[str] = []

        self.socketDir = tempfile.mkdtemp(prefix="opnet-bind-token-")
        self.addCleanup(shutil.rmtree, self.socketDir, True)
        self.servers: list[Server] = []
        self.channels: list[Channel] = []
        self.substrateManager = _FakeSubstrateManager()
        self.substrateNode = _FakeSubstrateNode(self.substrateManager)
        substrateManagerTarget = await self._async_serve("substrate-manager", self.substrateManager)
        substrateNodeTarget = await self._async_serve("substrate-node", self.substrateNode)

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
        self.collection = OpNetControllerCollection(
            cluster_id=self.clusterId,
            usecase=_USECASE,
            substrateConfig=SubstrateConfig(
                groupId="opnet-bind-token-test",
                managerTarget=substrateManagerTarget,
                nodeTarget=substrateNodeTarget,
                pendingAckMaxDurationMillis=60000,
                managerTargets=(substrateManagerTarget,),
                nodeTargets=(substrateNodeTarget,),
            ),
            node_session_maker=self.sessionMaker,
            heartbeat_batching_interval_s=0.01,
        )
        managerService = OpNetManagerService(
            controller_collection=self.collection,
            controller_session_maker=self.sessionMaker,
        )
        self.managerService = managerService
        controllerService = OpNetControllerService(
            controller_collection=self.collection,
            link_collection=self.collection.getLinkCollection(),
            node_session_maker=self.sessionMaker,
            manager_service=managerService,
        )
        # Two listeners, as `opnet_server_substrate_main` serves them.
        self.manager = opnet_controller_grpc.OpNetManagerServiceStub(
            self._channel(await self._async_serve("opnet-manager", managerService))
        )
        self.controller = opnet_controller_grpc.OpNetControllerStub(
            self._channel(await self._async_serve("opnet-controller", controllerService))
        )

    async def asyncTearDown(self) -> None:
        for channel in self.channels:
            channel.close()
        for server in self.servers:
            server.close()
            await server.wait_closed()
        await self.collection.async_close()
        await self.engine.dispose()
        self._assertNoLogRecordCarriesAToken()

    def _assertNoLogRecordCarriesAToken(self) -> None:
        secrets = [*self.substrateManager.issuedTokens(), *self.presentedTokens]
        self.assertTrue(self.logRecords.records, "the log capture recorded nothing")
        for record in self.logRecords.records:
            rendered = f"{record.getMessage()} {record.__dict__!r}"
            for secret in secrets:
                self.assertNotIn(secret, rendered, f"a token appears in log record {record.name}")
        logger.info(
            "Checked %d log records against %d tokens",
            len(self.logRecords.records),
            len(secrets),
        )

    async def _async_serve(self, name: str, servicer) -> str:
        socketPath = os.path.join(self.socketDir, f"{name}.sock")
        server = Server([servicer])
        await server.start(path=socketPath)
        self.servers.append(server)
        return f"unix://{socketPath}"

    def _channel(self, target: str) -> Channel:
        channel = Channel(path=target[len("unix://") :])
        self.channels.append(channel)
        return channel

    async def _async_createController(self) -> uuid.UUID:
        response = await self.manager.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                name=f"job-{uuid.uuid4().hex[:8]}",
            )
        )
        return uuid.UUID(response.controller_id)

    async def _async_createLink(self, controllerId: uuid.UUID, linkName: str) -> uuid.UUID:
        request = opnet_controller_pb2.OpNetCreateLinksRequest(cluster_id=str(self.clusterId), usecase=_USECASE)
        request.links.add(
            controller_id=str(controllerId),
            link_name=linkName,
            payload_type=_PAYLOAD_TYPE.SerializeToString(),
        )
        response = await self.manager.CreateLinks(request)
        (result,) = response.results
        self.assertEqual(result.status, opnet_controller_pb2.CREATED, result.message)
        return uuid.UUID(result.link_id)

    async def _async_createSyncLinks(self, controllerId: uuid.UUID) -> tuple[uuid.UUID, uuid.UUID]:
        """A sync job's scatter/gather links as Flow Server lays them out."""
        request = opnet_controller_pb2.OpNetCreateLinksRequest(cluster_id=str(self.clusterId), usecase=_USECASE)
        request.links.add(
            controller_id=str(controllerId),
            link_name="sync-inject",
            payload_type=b"x",
            link_group="sync-scatterer",
        )
        request.links.add(controller_id=str(controllerId), link_name="sync-retrieve", payload_type=b"x")
        request.links.add(
            controller_id=str(controllerId),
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
        response = await self.manager.CreateLinks(request)
        linkIds = {}
        for result in response.results:
            self.assertEqual(result.status, opnet_controller_pb2.CREATED, result.message)
            linkIds[result.link_name] = uuid.UUID(result.link_id)
        return linkIds["sync-inject"], linkIds["sync-retrieve"]

    async def _async_createNodes(
        self, controllerId: uuid.UUID, specs: list[dict]
    ) -> opnet_controller_pb2.OpNetCreateNodesResponse:
        request = opnet_controller_pb2.OpNetCreateNodesRequest(cluster_id=str(self.clusterId), usecase=_USECASE)
        for spec in specs:
            node = request.nodes.add(controller_id=str(controllerId), name=spec["name"])
            if "operator" in spec:
                node.logical_operator_name = spec["operator"]
            if "egressLinkId" in spec:
                node.ports.add(
                    name="out",
                    kind="EGRESS",
                    payload_type=_PAYLOAD_TYPE.SerializeToString(),
                    link_id=str(spec["egressLinkId"]),
                )
        return await self.manager.CreateNodes(request)

    def _connectRequest(self, nodeId: str, token: str, *, withPort: bool) -> opnet_controller_pb2.OpNetConnectionRequest:
        request = opnet_controller_pb2.OpNetConnectionRequest(node_id=nodeId, node_bind_token=token)
        if withPort:
            request.ports.add(
                port_name="out",
                payload_type=_PAYLOAD_TYPE,
                port_type=opnet_types_pb2.OpNetPort.EGRESS,
            )
        return request

    async def _async_connectionStatus(self, nodeId: str) -> str:
        async with self.sessionMaker() as session:
            return (
                await session.execute(select(TabNodes.connection_status).where(TabNodes.id == uuid.UUID(nodeId)))
            ).scalar_one()

    async def _async_portStatus(self, nodeId: str, portName: str) -> str:
        async with self.sessionMaker() as session:
            return (
                await session.execute(
                    select(TabPorts.activity_status).where(
                        (TabPorts.node_id == uuid.UUID(nodeId)) & (TabPorts.name == portName)
                    )
                )
            ).scalar_one()

    async def _async_heartbeatCount(self, nodeId: str) -> int:
        response = await self.manager.GetHeartbeatCount(
            opnet_controller_pb2.OpNetGetHeartbeatCountRequest(node_ids=[nodeId])
        )
        return sum(entry.heartbeat_count for entry in response.entries if entry.node_id == nodeId)

    async def _async_nodeRowCount(self, controllerId: uuid.UUID, name: str) -> int:
        async with self.sessionMaker() as session:
            return len(
                (
                    await session.execute(
                        select(TabNodes.id).where(
                            (TabNodes.controller_id == controllerId) & (TabNodes.name == name)
                        )
                    )
                ).all()
            )

    # ---- Issuance ----

    async def test_createNodesReturnsOneTokenPerNodeInOrder(self) -> None:
        controllerId = await self._async_createController()
        response = await self._async_createNodes(
            controllerId,
            [{"name": "alpha", "operator": "alpha"}, {"name": "beta"}, {"name": "gamma", "operator": "alpha"}],
        )

        self.assertEqual(len(response.node_ids), 3)
        self.assertEqual([entry.node_id for entry in response.node_bind_tokens], list(response.node_ids))
        for entry in response.node_bind_tokens:
            self.assertEqual(
                entry.node_bind_token, self.substrateManager.tokenFor(str(controllerId), entry.node_id)
            )
        self.assertEqual(len({entry.node_bind_token for entry in response.node_bind_tokens}), 3)
        # Each token was fetched from the substrate for the node's own job.
        self.assertEqual(
            [(request.job_id, request.node_id) for request in self.substrateManager.getNodeBindTokenRequests],
            [(str(controllerId), nodeId) for nodeId in response.node_ids],
        )

    async def test_getNodeBindTokenReturnsTheTokenCreateNodesIssued(self) -> None:
        controllerId = await self._async_createController()
        created = await self._async_createNodes(controllerId, [{"name": "alpha"}])
        (issued,) = created.node_bind_tokens

        response = await self.manager.GetNodeBindToken(
            opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                cluster_id=str(self.clusterId), usecase=_USECASE, node_id=issued.node_id
            )
        )
        self.assertEqual(response.node_bind_token, issued.node_bind_token)

        for name, request, status in (
            (
                "another cluster",
                opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                    cluster_id=str(uuid.uuid4()), usecase=_USECASE, node_id=issued.node_id
                ),
                Status.INVALID_ARGUMENT,
            ),
            (
                "another usecase",
                opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                    cluster_id=str(self.clusterId), usecase="OTHER", node_id=issued.node_id
                ),
                Status.INVALID_ARGUMENT,
            ),
            (
                "an unknown node",
                opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                    cluster_id=str(self.clusterId), usecase=_USECASE, node_id=str(uuid.uuid4())
                ),
                Status.NOT_FOUND,
            ),
        ):
            with self.subTest(name):
                with self.assertRaises(GRPCError) as raised:
                    await self.manager.GetNodeBindToken(request)
                self.assertEqual(raised.exception.status, status, raised.exception.message)

    # ---- Connect ----

    async def test_connectRefusesAMissingWrongOrAnotherNodesTokenAndBindsNothing(self) -> None:
        controllerId = await self._async_createController()
        linkId = await self._async_createLink(controllerId, "data")
        created = await self._async_createNodes(
            controllerId,
            [{"name": "alpha", "operator": "alpha", "egressLinkId": linkId}, {"name": "beta"}],
        )
        alpha, beta = created.node_bind_tokens
        statusBefore = await self._async_connectionStatus(alpha.node_id)
        self.assertNotEqual(statusBefore, "CONNECTED")
        # The same length and alphabet as the real token, one character off.
        lastChar = alpha.node_bind_token[-1]
        oneOff = alpha.node_bind_token[:-1] + ("A" if lastChar != "A" else "B")
        self.presentedTokens.extend([oneOff, "opnb1_not-a-token"])

        for name, token in (
            ("no token", ""),
            ("a made-up token", "opnb1_not-a-token"),
            ("the token one character off", oneOff),
            ("another node's token", beta.node_bind_token),
        ):
            with self.subTest(name):
                with self.assertRaises(GRPCError) as raised:
                    await self.controller.Connect(self._connectRequest(alpha.node_id, token, withPort=True))
                self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED)
                self.assertNotIn(alpha.node_bind_token, raised.exception.message)
                self.assertNotIn(beta.node_bind_token, raised.exception.message)
                self.assertEqual(await self._async_connectionStatus(alpha.node_id), statusBefore)

        # An unknown node with a token is refused like a wrong token, so the
        # answer does not reveal whether the node exists.
        with self.assertRaises(GRPCError) as raised:
            await self.controller.Connect(
                self._connectRequest(str(uuid.uuid4()), alpha.node_bind_token, withPort=False)
            )
        self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED)
        self.assertEqual(raised.exception.message, "node_bind_token does not match the node.")

        response = await self.controller.Connect(
            self._connectRequest(alpha.node_id, alpha.node_bind_token, withPort=True)
        )
        self.assertEqual(
            {(connection.port_name, connection.port_type) for connection in response.connections},
            {
                ("out", opnet_types_pb2.OpNetPort.EGRESS),
                ("__promise_task__", opnet_types_pb2.OpNetPort.INGRESS),
            },
        )
        self.assertEqual(await self._async_connectionStatus(alpha.node_id), "CONNECTED")
        # The node with no ports and no namespace binds with its own token too.
        betaResponse = await self.controller.Connect(
            self._connectRequest(beta.node_id, beta.node_bind_token, withPort=False)
        )
        self.assertEqual(list(betaResponse.connections), [])
        self.assertEqual(await self._async_connectionStatus(beta.node_id), "CONNECTED")

    async def test_aTokenOfOneJobDoesNotConnectTheSameNodeNameInAnother(self) -> None:
        jobA = await self._async_createController()
        jobB = await self._async_createController()
        (tokenA,) = (await self._async_createNodes(jobA, [{"name": "alpha"}])).node_bind_tokens
        (tokenB,) = (await self._async_createNodes(jobB, [{"name": "alpha"}])).node_bind_tokens

        with self.assertRaises(GRPCError) as raised:
            await self.controller.Connect(
                self._connectRequest(tokenB.node_id, tokenA.node_bind_token, withPort=False)
            )
        self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED)
        await self.controller.Connect(self._connectRequest(tokenB.node_id, tokenB.node_bind_token, withPort=False))

    # ---- The manager's own binds ----

    async def test_theManagersOwnBindsCarryTheControllerNodesTokenAndNeverReturnIt(self) -> None:
        controllerId = await self._async_createController()
        injectorLinkId, retrieverLinkId = await self._async_createSyncLinks(controllerId)
        regularLinkId = await self._async_createLink(controllerId, "async-inject")

        handles = await self.manager.GetOrCreateSyncScatterGatherHandles(
            opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                controller_id=str(controllerId),
                injector_link_id=str(injectorLinkId),
                retriever_link_id=str(retrieverLinkId),
                subport_name=_SYNC_SUBPORT,
                max_concurrency=1,
            )
        )
        producer = await self.manager.GetOrCreateInjectorProducerHandle(
            opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                controller_id=str(controllerId),
                link_id=str(regularLinkId),
            )
        )

        controllerToken = self.substrateManager.tokenFor(str(controllerId), str(controllerId))
        self.assertEqual(
            [name for name, _ in self.substrateNode.bindRequests],
            ["AddScatterer", "AddGatherer", "AddProducer"],
        )
        for name, request in self.substrateNode.bindRequests:
            with self.subTest(name):
                self.assertEqual(request.node_id, str(controllerId))
                self.assertEqual(request.job_id, str(controllerId))
                self.assertEqual(request.node_bind_token, controllerToken)
        # The fake binds only on the right token, so the handles exist; and the
        # controller node's token is in no response.
        self.assertTrue(handles.scatterer_connection_id)
        self.assertTrue(handles.gatherer_consumer_handle)
        self.assertTrue(producer.producer_handle)
        for response in (handles, producer):
            self.assertNotIn(controllerToken, response.SerializeToString().decode("utf-8", "replace"))
        # Nor does the manager's GetNodeBindToken hand it out: the controller
        # node is no operator node of the collection.
        with self.assertRaises(GRPCError) as raised:
            await self.manager.GetNodeBindToken(
                opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
                    cluster_id=str(self.clusterId), usecase=_USECASE, node_id=str(controllerId)
                )
            )
        self.assertEqual(raised.exception.status, Status.NOT_FOUND)

    # ---- The token cannot be fetched ----

    async def test_createNodesRollsBackTheNodeWhenItsTokenCannotBeFetched(self) -> None:
        controllerId = await self._async_createController()
        for failure, status in (("error", Status.INTERNAL), ("empty", Status.INTERNAL)):
            with self.subTest(failure=failure):
                self.substrateManager.tokenFailure = failure
                deletedBefore = len(self.substrateManager.deletedNodeIds)
                name = f"node-{failure}"
                with self.assertRaises(GRPCError) as raised:
                    await self._async_createNodes(controllerId, [{"name": name, "operator": "alpha"}])
                self.assertEqual(raised.exception.status, status, raised.exception.message)
                # The substrate node was created, then deleted by the rollback,
                # and no node row is left behind.
                (deletedNodeId,) = self.substrateManager.deletedNodeIds[deletedBefore:]
                self.assertNotIn(deletedNodeId, self.substrateManager.nodeJobs)
                self.assertEqual(await self._async_nodeRowCount(controllerId, name), 0)
        self.substrateManager.tokenFailure = None

    async def test_connectRefusesWhenTheTokenCannotBeFetched(self) -> None:
        controllerId = await self._async_createController()
        linkId = await self._async_createLink(controllerId, "data")
        (alpha,) = (
            await self._async_createNodes(controllerId, [{"name": "alpha", "egressLinkId": linkId}])
        ).node_bind_tokens
        statusBefore = await self._async_connectionStatus(alpha.node_id)
        for failure in ("error", "empty"):
            with self.subTest(failure=failure):
                self.substrateManager.tokenFailure = failure
                with self.assertRaises(GRPCError):
                    await self.controller.Connect(
                        self._connectRequest(alpha.node_id, alpha.node_bind_token, withPort=True)
                    )
                self.assertEqual(await self._async_connectionStatus(alpha.node_id), statusBefore)
                self.assertEqual(await self._async_portStatus(alpha.node_id, "out"), "INACTIVE")
        self.substrateManager.tokenFailure = None

    # ---- Every controller RPC that names a node ----

    async def test_everyNodeRpcRefusesAMissingWrongOtherNodesOrUnknownNodesTokenWithNoEffect(self) -> None:
        controllerId = await self._async_createController()
        linkId = await self._async_createLink(controllerId, "data")
        alpha, beta = (
            await self._async_createNodes(
                controllerId, [{"name": "alpha", "egressLinkId": linkId}, {"name": "beta"}]
            )
        ).node_bind_tokens
        await self.controller.Connect(self._connectRequest(alpha.node_id, alpha.node_bind_token, withPort=True))
        self.assertEqual(await self._async_portStatus(alpha.node_id, "out"), "ACTIVE")
        unknownNodeId = str(uuid.uuid4())
        self.presentedTokens.append("opnb1_not-a-token")

        def _requests(nodeId: str, token: str):
            return (
                (
                    "DeactivatePort",
                    self.controller.DeactivatePort,
                    opnet_controller_pb2.OpNetDeactivatePortRequest(
                        node_id=nodeId, closure_reasons={"out": "test"}, node_bind_token=token
                    ),
                ),
                (
                    "DeactivateAll",
                    self.controller.DeactivateAll,
                    opnet_controller_pb2.OpNetDeactivateAllRequest(
                        node_id=nodeId, reason="test", node_bind_token=token
                    ),
                ),
                (
                    "SendHeartbeat",
                    self.controller.SendHeartbeat,
                    opnet_controller_pb2.OpNetSendHeatbeatRequest(
                        node_id=nodeId, hb=opnet_types_pb2.OpNetNodeToCtlHeartbeat(), node_bind_token=token
                    ),
                ),
            )

        for caseName, nodeId, token in (
            ("no token", alpha.node_id, ""),
            ("a made-up token", alpha.node_id, "opnb1_not-a-token"),
            ("another node's token", alpha.node_id, beta.node_bind_token),
            ("an unknown node with a token", unknownNodeId, alpha.node_bind_token),
        ):
            for rpcName, method, request in _requests(nodeId, token):
                with self.subTest(case=caseName, rpc=rpcName):
                    with self.assertRaises(GRPCError) as raised:
                        await method(request)
                    self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED, raised.exception.message)
                    self.assertEqual(await self._async_portStatus(alpha.node_id, "out"), "ACTIVE")
                    self.assertEqual(await self._async_heartbeatCount(alpha.node_id), 0)

        # The node's own token: each RPC takes effect.
        requests = {
            rpcName: (method, request)
            for rpcName, method, request in _requests(alpha.node_id, alpha.node_bind_token)
        }
        method, request = requests["SendHeartbeat"]
        await method(request)
        self.assertGreaterEqual(await self._async_heartbeatCount(alpha.node_id), 1)
        method, request = requests["DeactivatePort"]
        deactivatePort = await method(request)
        self.assertTrue(deactivatePort.result.ok, deactivatePort.result.message)
        self.assertEqual(await self._async_portStatus(alpha.node_id, "out"), "INACTIVE")
        # A deactivated port is unbound from its link, so DeactivateAll is
        # shown on a second connected node with its own link.
        gammaLinkId = await self._async_createLink(controllerId, "data-gamma")
        (gamma,) = (
            await self._async_createNodes(controllerId, [{"name": "gamma", "egressLinkId": gammaLinkId}])
        ).node_bind_tokens
        await self.controller.Connect(self._connectRequest(gamma.node_id, gamma.node_bind_token, withPort=True))
        self.assertEqual(await self._async_portStatus(gamma.node_id, "out"), "ACTIVE")
        deactivateAll = await self.controller.DeactivateAll(
            opnet_controller_pb2.OpNetDeactivateAllRequest(
                node_id=gamma.node_id, reason="test", node_bind_token=gamma.node_bind_token
            )
        )
        self.assertTrue(deactivateAll.result.ok, deactivateAll.result.message)
        self.assertEqual(await self._async_portStatus(gamma.node_id, "out"), "INACTIVE")

    # ---- The process's token cache ----

    def _fetchesFor(self, nodeId: str) -> int:
        return sum(
            1 for request in self.substrateManager.getNodeBindTokenRequests if request.node_id == nodeId
        )

    async def test_heartbeatsReuseTheCachedTokenAndADeletedNodesEntryIsDropped(self) -> None:
        controllerId = await self._async_createController()
        (alpha,) = (await self._async_createNodes(controllerId, [{"name": "alpha"}])).node_bind_tokens
        fetchesAfterCreate = self._fetchesFor(alpha.node_id)

        for _ in range(2):
            await self.controller.SendHeartbeat(
                opnet_controller_pb2.OpNetSendHeatbeatRequest(
                    node_id=alpha.node_id,
                    hb=opnet_types_pb2.OpNetNodeToCtlHeartbeat(),
                    node_bind_token=alpha.node_bind_token,
                )
            )
        await self.controller.Connect(self._connectRequest(alpha.node_id, alpha.node_bind_token, withPort=False))
        # One substrate fetch serves both heartbeats and the Connect.
        self.assertEqual(self._fetchesFor(alpha.node_id) - fetchesAfterCreate, 1)
        self.assertTrue(
            self.managerService.hasCachedNodeBindToken(job_id=controllerId, node_id=uuid.UUID(alpha.node_id))
        )
        # A wrong token is still refused against the cache.
        with self.assertRaises(GRPCError) as raised:
            await self.controller.SendHeartbeat(
                opnet_controller_pb2.OpNetSendHeatbeatRequest(
                    node_id=alpha.node_id,
                    hb=opnet_types_pb2.OpNetNodeToCtlHeartbeat(),
                    node_bind_token="opnb1_not-a-token",
                )
            )
        self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED)
        self.presentedTokens.append("opnb1_not-a-token")

        await self.manager.DeleteNodes(
            opnet_controller_pb2.OpNetDeleteNodesRequest(
                cluster_id=str(self.clusterId), usecase=_USECASE, node_ids=[alpha.node_id]
            )
        )
        self.assertIn(alpha.node_id, self.substrateManager.deletedNodeIds)
        self.assertFalse(
            self.managerService.hasCachedNodeBindToken(job_id=controllerId, node_id=uuid.UUID(alpha.node_id))
        )
        # The deleted node's token no longer binds anything.
        with self.assertRaises(GRPCError) as raised:
            await self.controller.Connect(self._connectRequest(alpha.node_id, alpha.node_bind_token, withPort=False))
        self.assertEqual(raised.exception.status, Status.PERMISSION_DENIED)

    async def test_aNodeDeletedWhileItsTokenIsFetchedIsNotCached(self) -> None:
        controllerId = await self._async_createController()
        (alpha,) = (await self._async_createNodes(controllerId, [{"name": "alpha"}])).node_bind_tokens

        async def _deleteTheNode(request) -> None:
            await self.manager.DeleteNodes(
                opnet_controller_pb2.OpNetDeleteNodesRequest(
                    cluster_id=str(self.clusterId), usecase=_USECASE, node_ids=[alpha.node_id]
                )
            )

        # The heartbeat's token fetch is answered only after the node is
        # deleted, with the deletion's eviction already done.
        self.substrateManager.beforeTokenAnswer = _deleteTheNode
        try:
            await self.controller.SendHeartbeat(
                opnet_controller_pb2.OpNetSendHeatbeatRequest(
                    node_id=alpha.node_id,
                    hb=opnet_types_pb2.OpNetNodeToCtlHeartbeat(),
                    node_bind_token=alpha.node_bind_token,
                )
            )
        except GRPCError as exc:
            logger.info("Heartbeat for the node deleted mid-fetch answered %s", exc.status.name)
        self.assertIsNone(self.substrateManager.beforeTokenAnswer, "the race hook never ran")
        self.assertIn(alpha.node_id, self.substrateManager.deletedNodeIds)
        self.assertFalse(
            self.managerService.hasCachedNodeBindToken(job_id=controllerId, node_id=uuid.UUID(alpha.node_id))
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
