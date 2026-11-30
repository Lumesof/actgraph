# lumecode/actgraph/runtime/v1/opnet/tests/opnet_server_substrate_test.py

import uuid
import os
import tempfile
from types import SimpleNamespace
import logging
import unittest
from contextlib import contextmanager
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from grpclib import GRPCError
from grpclib.const import Status
from grpclib.client import Channel
from grpclib.server import Server

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.opnet import (
    opnet_controller_grpc,
    opnet_controller_pb2,
    opnet_types_pb2,
    opnet_server_substrate as opnet_server,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetNodeStatusSnapshot
from lumecode.actgraph.runtime.v1.opnet.opnet_error import OpNetError, OpNetErrorCode
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import secretFingerprint
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import OpNetControllerService, OpNetManagerService
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig

#: A mutation-fence refusal as the substrate sends it (`kMutationFencedMessage`,
#: substrate state machine `mutation_fence_message.h`).
_MUTATION_FENCED_MESSAGE = "MUTATION_FENCED: fenced, retry after resume"

#: The id an inject request names: callers choose it, OpNet Manager enqueues with it.
_INJECT_MESSAGE_ID = str(uuid.uuid4())


class _StubControllerCollection:
    """Controller collection shim that exposes the minimal surface area the service needs."""

    def __init__(self, node_collection):
        self._node_collection = node_collection
        self.async_captureHeartbeat = AsyncMock()

    def getNodeCollection(self):
        return self._node_collection


_STUB_NODE_BIND_TOKEN = "opnb1_stub-node-bind-token"


class _NoPromiseNamespaceManagerService:
    """Manager service surface Connect uses, for nodes in no Promise namespace,
    every one of whose bind token is `_STUB_NODE_BIND_TOKEN`."""

    async def async_getPromiseNamespaceQueueIds(self, *, controller_id, node_id):
        return None

    async def async_getNodeBindTokenForNode(self, *, node_id):
        return _STUB_NODE_BIND_TOKEN


class _StubUnaryStream:
    """Minimal grpclib unary-unary Stream facade for exercising servicer logic."""

    def __init__(self, request):
        self._request = request
        self.sent_response = None

    async def recv_message(self):
        request, self._request = self._request, None
        return request

    async def send_message(self, message):
        self.sent_response = message


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _captureOpNetLogs(level: int = logging.DEBUG):
    targetLogger = logging.getLogger("lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate")
    handler = _CaptureHandler()
    originalLevel = targetLogger.level
    targetLogger.addHandler(handler)
    targetLogger.setLevel(level)
    try:
        yield handler
    finally:
        targetLogger.removeHandler(handler)
        targetLogger.setLevel(originalLevel)


async def _async_noNodeKvStores(*, session_maker, node_id: uuid.UUID) -> list[str]:
    """A node that declares no KV stores (the real read is covered on the
    in-memory database by opnet_server_promise_namespace_test)."""
    return []


class OpNetControllerServiceTests(IsolatedAsyncioTestCase):
    def _make_service(self):
        node_collection = SimpleNamespace(
            async_connect=AsyncMock(),
            async_deactivatePorts=AsyncMock(),
            async_deactivateAll=AsyncMock(),
            getCachedNode=lambda node_id: SimpleNamespace(controller_id=uuid.uuid4()),
            async_getNodeKvStores=_async_noNodeKvStores,
        )
        controller_collection = _StubControllerCollection(node_collection)
        service = OpNetControllerService(
            controller_collection=controller_collection,
            link_collection=MagicMock(),
            node_session_maker=object(),
            manager_service=_NoPromiseNamespaceManagerService(),
        )
        return service, node_collection, controller_collection

    async def test_parse_uuid_rejects_missing_value(self):
        service, *_ = self._make_service()
        with self.assertRaises(GRPCError) as caught:
            service._parse_uuid("", "node_id")

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "node_id must be provided.")

    async def test_parse_uuid_rejects_invalid_string(self):
        service, *_ = self._make_service()
        with self.assertRaises(GRPCError) as caught:
            service._parse_uuid("not-a-uuid", "node_id")

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "node_id must be a valid UUID string.")

    async def test_connect_returns_connections_from_node_collection(self):
        service, node_collection, _ = self._make_service()
        node_id = uuid.uuid4()
        request = opnet_controller_pb2.OpNetConnectionRequest(
            node_id=str(node_id), node_bind_token=_STUB_NODE_BIND_TOKEN
        )
        request.ports.add(port_name="alpha")
        stream = _StubUnaryStream(request)

        node_collection.async_connect.return_value = (
            SimpleNamespace(ok=True, message=None),
            [
                opnet_types_pb2.OpNetConnection(port_name="alpha", link_ref="link-a"),
                opnet_types_pb2.OpNetConnection(port_name="beta", link_ref="link-b"),
            ],
        )

        await service.Connect(stream)

        node_collection.async_connect.assert_awaited_once_with(
            session_maker=service._node_session_maker,
            node_id=node_id,
            ports=request.ports,
        )
        self.assertIsNotNone(stream.sent_response)
        self.assertEqual(len(stream.sent_response.connections), 2)
        self.assertEqual(stream.sent_response.connections[0].link_ref, "link-a")
        self.assertEqual(stream.sent_response.connections[1].port_name, "beta")
        self.assertTrue(stream.sent_response.gatherer_subport_disallow_explicit_link_name)

    async def test_connect_aborts_when_node_collection_fails(self):
        service, node_collection, _ = self._make_service()
        node_id = uuid.uuid4()
        request = opnet_controller_pb2.OpNetConnectionRequest(
            node_id=str(node_id), node_bind_token=_STUB_NODE_BIND_TOKEN
        )
        stream = _StubUnaryStream(request)
        node_collection.async_connect.return_value = (SimpleNamespace(ok=False, message="bad news"), [])

        with self.assertRaises(GRPCError) as caught:
            await service.Connect(stream)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(caught.exception.message, "bad news")

    async def test_aKvStoreReadFailureAtConnectLeavesNoPortConnected(self):
        service, node_collection, _ = self._make_service()
        node_id = uuid.uuid4()
        request = opnet_controller_pb2.OpNetConnectionRequest(
            node_id=str(node_id), node_bind_token=_STUB_NODE_BIND_TOKEN
        )
        request.ports.add(port_name="alpha")
        calls: list[str] = []

        async def _async_failingKvStoresRead(*, session_maker, node_id: uuid.UUID) -> list[str]:
            calls.append("async_getNodeKvStores")
            raise OpNetError(OpNetErrorCode.NOT_FOUND, "Node not found in this collection.")

        async def _async_recordConnect(*, session_maker, node_id: uuid.UUID, ports):
            calls.append("async_connect")
            return SimpleNamespace(ok=True, message=None), []

        node_collection.async_getNodeKvStores = _async_failingKvStoresRead
        node_collection.async_connect = _async_recordConnect

        with self.assertRaises(GRPCError) as caught:
            await service.Connect(_StubUnaryStream(request))

        # The KV stores are read before async_connect, so a failed read
        # answers its own error and leaves no port connected. (An unknown node
        # never gets here: the token check refuses it PERMISSION_DENIED first,
        # covered by opnet_node_bind_token_test.)
        self.assertEqual(caught.exception.status, Status.NOT_FOUND)
        self.assertEqual(calls, ["async_getNodeKvStores"])
        self.assertNotIn("async_connect", calls)

    async def test_deactivate_port_requires_closure_reasons(self):
        service, *_ = self._make_service()
        request = opnet_controller_pb2.OpNetDeactivatePortRequest(node_id=str(uuid.uuid4()), node_bind_token=_STUB_NODE_BIND_TOKEN)
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.DeactivatePort(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("closure_reasons must include", caught.exception.message)

    async def test_deactivate_port_translates_opnet_errors_to_grpc(self):
        service, node_collection, _ = self._make_service()
        request = opnet_controller_pb2.OpNetDeactivatePortRequest(node_id=str(uuid.uuid4()), node_bind_token=_STUB_NODE_BIND_TOKEN)
        request.closure_reasons["alpha"] = "maintenance"
        stream = _StubUnaryStream(request)
        node_collection.async_deactivatePorts.side_effect = OpNetError(
            OpNetErrorCode.NOT_FOUND,
            "missing",
        )

        with self.assertRaises(GRPCError) as caught:
            await service.DeactivatePort(stream)

        self.assertEqual(caught.exception.status, Status.NOT_FOUND)
        self.assertEqual(caught.exception.message, "missing")

    async def test_deactivate_all_returns_result_payload(self):
        service, node_collection, _ = self._make_service()
        node_id = uuid.uuid4()
        request = opnet_controller_pb2.OpNetDeactivateAllRequest(node_id=str(node_id), reason="upgrade", node_bind_token=_STUB_NODE_BIND_TOKEN)
        stream = _StubUnaryStream(request)
        result_proto = opnet_types_pb2.Result(ok=True, message="all stopped")
        per_port = {"alpha": opnet_types_pb2.Result(ok=False, message="already inactive")}
        node_collection.async_deactivateAll.return_value = (result_proto, per_port)

        await service.DeactivateAll(stream)

        node_collection.async_deactivateAll.assert_awaited_once_with(
            session_maker=service._node_session_maker,
            node_id=node_id,
            reason="upgrade",
        )
        self.assertTrue(stream.sent_response.result.ok)
        self.assertEqual(stream.sent_response.result.message, "all stopped")
        self.assertIn("alpha", stream.sent_response.per_connection_status)
        self.assertFalse(stream.sent_response.per_connection_status["alpha"].ok)

    async def test_send_heartbeat_requires_payload(self):
        service, *_ = self._make_service()
        request = opnet_controller_pb2.OpNetSendHeatbeatRequest(node_id=str(uuid.uuid4()), node_bind_token=_STUB_NODE_BIND_TOKEN)
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.SendHeartbeat(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "hb must be provided.")

    async def test_send_heartbeat_returns_controller_response(self):
        service, _, controller_collection = self._make_service()
        node_id = uuid.uuid4()
        request = opnet_controller_pb2.OpNetSendHeatbeatRequest(node_id=str(node_id), node_bind_token=_STUB_NODE_BIND_TOKEN)
        stream = _StubUnaryStream(request)
        stats = opnet_types_pb2.OpNetConnectionStats(receive_count=5)
        request.hb.stats["ingress"].CopyFrom(stats)
        heartbeat_response = opnet_types_pb2.OpNetCtlToNodeHeartbeat()
        heartbeat_response.result.ok = True
        heartbeat_response.result.message = "ack"
        controller_collection.async_captureHeartbeat.return_value = heartbeat_response

        await service.SendHeartbeat(stream)

        controller_collection.async_captureHeartbeat.assert_awaited_once_with(
            node_id=node_id,
            heartbeat=request.hb,
        )
        self.assertTrue(stream.sent_response.resp.result.ok)
        self.assertEqual(stream.sent_response.resp.result.message, "ack")
        heartbeat_response.result.message = "mutated"
        self.assertEqual(stream.sent_response.resp.result.message, "ack")

    async def test_sendHeartbeatDoesNotEmitStructuredLogsOnSuccess(self):
        service, _, controller_collection = self._make_service()
        node_id = uuid.uuid4()
        request = opnet_controller_pb2.OpNetSendHeatbeatRequest(node_id=str(node_id), node_bind_token=_STUB_NODE_BIND_TOKEN)
        request.hb.stats["ingress"].CopyFrom(
            opnet_types_pb2.OpNetConnectionStats(receive_count=1)
        )
        stream = _StubUnaryStream(request)
        heartbeat_response = opnet_types_pb2.OpNetCtlToNodeHeartbeat()
        heartbeat_response.result.ok = True
        controller_collection.async_captureHeartbeat.return_value = heartbeat_response

        with _captureOpNetLogs() as captureHandler:
            await service.SendHeartbeat(stream)

        self.assertEqual(
            [
                record
                for record in captureHandler.records
                if lumesof_logging.EVENT in record.__dict__
            ],
            [],
        )

    async def test_recv_request_rejects_missing_payload(self):
        service, *_ = self._make_service()
        stream = _StubUnaryStream(None)

        with self.assertRaises(GRPCError) as caught:
            await service._recv_request(stream, "Connect")

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("missing payload", caught.exception.message)

    async def test_rpc_rejects_invalid_uuid(self):
        service, *_ = self._make_service()
        request = opnet_controller_pb2.OpNetConnectionRequest(node_id="not-a-uuid")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.Connect(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("must be a valid UUID string", caught.exception.message)

    async def test_deactivate_all_translates_opnet_error(self):
        service, node_collection, _ = self._make_service()
        request = opnet_controller_pb2.OpNetDeactivateAllRequest(node_id=str(uuid.uuid4()), node_bind_token=_STUB_NODE_BIND_TOKEN)
        stream = _StubUnaryStream(request)
        node_collection.async_deactivateAll.side_effect = OpNetError(
            OpNetErrorCode.NOT_FOUND,
            "nope",
        )

        with self.assertRaises(GRPCError) as caught:
            await service.DeactivateAll(stream)

        self.assertEqual(caught.exception.status, Status.NOT_FOUND)
        self.assertEqual(caught.exception.message, "nope")

    def test_build_deactivate_response_copies_results(self):
        result_proto = opnet_types_pb2.Result(ok=True, message="done")
        per_port = {
            "alpha": opnet_types_pb2.Result(ok=False, message="failure"),
            "beta": opnet_types_pb2.Result(ok=True, message="success"),
        }

        response = OpNetControllerService._build_deactivate_response(result_proto, per_port)

        self.assertTrue(response.result.ok)
        self.assertEqual(response.result.message, "done")
        self.assertFalse(response.per_connection_status["alpha"].ok)
        self.assertEqual(response.per_connection_status["beta"].message, "success")

        # Mutate originals to ensure CopyFrom created independent messages.
        result_proto.message = "changed"
        per_port["alpha"].message = "changed"
        self.assertEqual(response.result.message, "done")
        self.assertEqual(response.per_connection_status["alpha"].message, "failure")


class AddServiceFallbackTests(TestCase):
    def _make_service(self):
        node_collection = SimpleNamespace(
            async_connect=AsyncMock(),
            async_deactivatePorts=AsyncMock(),
            async_deactivateAll=AsyncMock(),
            getCachedNode=lambda node_id: SimpleNamespace(controller_id=uuid.uuid4()),
            async_getNodeKvStores=_async_noNodeKvStores,
        )
        controller_collection = _StubControllerCollection(node_collection)
        return OpNetControllerService(
            controller_collection=controller_collection,
            link_collection=MagicMock(),
            node_session_maker=object(),
            manager_service=_NoPromiseNamespaceManagerService(),
        )

    def test_add_service_registers_with_grpclib_server(self):
        service = self._make_service()

        class FakeGrpclibServer:
            def __init__(self):
                self.services = []

            def add_service(self, svc):
                self.services.append(svc)

        fake_server = FakeGrpclibServer()

        opnet_server.add_OpNetControllerService_to_server(service, fake_server)

        self.assertEqual(fake_server.services, [service])

    def test_add_service_appends_when_add_service_missing(self):
        service = self._make_service()

        class FakeGrpclibServerNoMethod:
            def __init__(self):
                self.services = []

        fake_server = FakeGrpclibServerNoMethod()

        opnet_server.add_OpNetControllerService_to_server(service, fake_server)

        self.assertEqual(fake_server.services, [service])


class OpNetManagerServiceTests(IsolatedAsyncioTestCase):
    def _make_manager_service(
        self,
        cluster_id=None,
        usecase="OPERATORS",
        caCertPath: str = "",
    ):
        cluster_id = cluster_id or uuid.uuid4()
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        substrateConfig = SubstrateConfig(
            groupId="test-group",
            managerTarget=f"unix://{os.path.join(tempDir.name, 'opnet-substrate-manager.sock')}",
            nodeTarget=f"unix://{os.path.join(tempDir.name, 'opnet-substrate-node.sock')}",
            pendingAckMaxDurationMillis=60000,
            managerTargets=(
                f"unix://{os.path.join(tempDir.name, 'opnet-substrate-manager.sock')}",
                f"unix://{os.path.join(tempDir.name, 'opnet-substrate-manager-alt.sock')}",
            ),
            nodeTargets=(
                f"unix://{os.path.join(tempDir.name, 'opnet-substrate-node.sock')}",
                f"unix://{os.path.join(tempDir.name, 'opnet-substrate-node-alt.sock')}",
            ),
            caCertPath=caCertPath,
        )
        link_collection = SimpleNamespace(
            async_createLink=AsyncMock(),
            async_removeLink=AsyncMock(),
        )
        node_collection = SimpleNamespace(
            async_createNode=AsyncMock(),
            async_loadAllNodes=AsyncMock(),
            getNodesByController=Mock(return_value=[]),
            async_removeNode=AsyncMock(),
        )
        controller_collection = SimpleNamespace(
            _cluster_id=cluster_id,
            _usecase=usecase,
            async_createController=AsyncMock(),
            async_stopController=AsyncMock(),
            async_setHeartbeatResp=AsyncMock(),
            async_getNumHeartbeatDeliveries=AsyncMock(),
            async_getHeartbeatCount=AsyncMock(),
            async_getNodesWithoutHeartbeats=AsyncMock(),
            async_getNodeStatuses=AsyncMock(),
            getSubstrate=Mock(return_value="braft"),
            getSubstrateConfig=Mock(return_value=substrateConfig),
            getLinkCollection=lambda: link_collection,
            getNodeCollection=lambda: node_collection,
        )
        session_maker = object()
        service = OpNetManagerService(
            controller_collection=controller_collection,
            controller_session_maker=session_maker,
        )
        service._async_createSubstrateJobId = AsyncMock()
        service._async_deleteSubstrateJobId = AsyncMock()
        service._async_createSubstrateQueue = AsyncMock()
        service._async_deleteSubstrateQueue = AsyncMock()
        service._async_createSubstrateGatherer = AsyncMock()
        service._async_createSubstrateScatterer = AsyncMock()
        service._async_createSubstrateNodeId = AsyncMock()
        service._async_deleteSubstrateNodeId = AsyncMock()

        async def _derivedNodeBindToken(*, job_id, node_id):
            return f"opnb1_test-{job_id}-{node_id}"

        service._async_getSubstrateNodeBindToken = _derivedNodeBindToken
        return service, controller_collection, link_collection, node_collection, session_maker

    async def test_callSubstrateManagerWithLeaderRedirectRetriesTransientUnavailableResult(self):
        service, *_ = self._make_manager_service()
        fakeChannel = SimpleNamespace(close=Mock())
        responseUnavailable = opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                message="leader election in progress",
            )
        )
        responseOk = opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                message="ok",
            )
        )
        fakeStub = SimpleNamespace(
            CreateJobId=AsyncMock(side_effect=[responseUnavailable, responseOk])
        )
        service._createSubstrateManagerClientForTarget = Mock(return_value=(fakeChannel, fakeStub))  # type: ignore[method-assign]
        with unittest.mock.patch.object(OpNetManagerService, "_unaryRetryBackoffSeconds", return_value=0.0):
            response = await service._async_callSubstrateManagerWithLeaderRedirect(
                operation="CreateJobId",
                request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                    job_id=str(uuid.uuid4())
                ),
                rpc_name="CreateJobId",
                max_redirects=4,
            )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(fakeStub.CreateJobId.await_count, 2)
        self.assertEqual(fakeChannel.close.call_count, 2)

    @staticmethod
    def _fencedSubstrateService(base, rpcName: str, responseType, calls: list[str]):
        """A real grpclib substrate service whose `rpcName` answers as a fenced
        leader does (substrate design section 8); every other RPC is unimplemented."""

        async def _async_unimplemented(self, stream) -> None:
            raise GRPCError(Status.UNIMPLEMENTED, "not served by this test substrate")

        async def _async_fenced(self, stream) -> None:
            await stream.recv_message()
            calls.append(rpcName)
            await stream.send_message(
                responseType(
                    result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                        code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                        message=_MUTATION_FENCED_MESSAGE,
                    )
                )
            )

        methods = {name: _async_unimplemented for name in base.__abstractmethods__}
        methods[rpcName] = _async_fenced
        return type(f"Fenced{rpcName}Substrate", (base,), methods)()

    async def _async_serveOnEverySeedTarget(self, service, targets) -> None:
        """Serves `service` on every UDS seed target, so a retry to any of them is seen."""
        for target in targets:
            server = Server([service])
            await server.start(path=target.removeprefix("unix://"))
            self.addAsyncCleanup(self._async_closeServer, server)

    @staticmethod
    async def _async_closeServer(server) -> None:
        server.close()
        await server.wait_closed()

    async def test_callSubstrateManagerWithLeaderRedirectReturnsFencedResultAtOnce(self):
        service, controller_collection, *_ = self._make_manager_service()
        calls: list[str] = []
        await self._async_serveOnEverySeedTarget(
            self._fencedSubstrateService(
                opnet_server.opnet_substrate_grpc.OpNetSubstrateManagerServiceBase,
                "CreateJobId",
                opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse,
                calls,
            ),
            controller_collection.getSubstrateConfig().managerTargets,
        )
        response = await service._async_callSubstrateManagerWithLeaderRedirect(
            operation="CreateJobId",
            request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                job_id=str(uuid.uuid4())
            ),
            rpc_name="CreateJobId",
            max_redirects=4,
        )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
        )
        self.assertEqual(response.result.message, _MUTATION_FENCED_MESSAGE)
        self.assertEqual(calls, ["CreateJobId"])

    async def test_callSubstrateNodeUnaryWithLeaderRedirectReturnsFencedResultAtOnce(self):
        service, controller_collection, *_ = self._make_manager_service()
        calls: list[str] = []
        await self._async_serveOnEverySeedTarget(
            self._fencedSubstrateService(
                opnet_server.opnet_substrate_grpc.OpNetSubstrateNodeServiceBase,
                "AddProducer",
                opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerResponse,
                calls,
            ),
            controller_collection.getSubstrateConfig().nodeTargets,
        )
        response = await service._async_callSubstrateNodeUnaryWithLeaderRedirect(
            operation="AddProducer",
            request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerRequest(
                node_id=str(uuid.uuid4()),
                link_ref=str(uuid.uuid4()),
                port_name="ingress",
            ),
            rpc_name="AddProducer",
            max_redirects=4,
        )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
        )
        self.assertEqual(response.result.message, _MUTATION_FENCED_MESSAGE)
        self.assertEqual(calls, ["AddProducer"])

    async def test_callSubstrateManagerWithLeaderRedirectRotatesAcrossSeedTargets(self):
        service, *_ = self._make_manager_service()
        fakeChannel1 = SimpleNamespace(close=Mock())
        fakeChannel2 = SimpleNamespace(close=Mock())
        responseOk = opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                message="ok",
            )
        )
        firstStub = SimpleNamespace(
            CreateJobId=AsyncMock(side_effect=ConnectionRefusedError("down"))
        )
        secondStub = SimpleNamespace(
            CreateJobId=AsyncMock(return_value=responseOk)
        )
        managerTargetsSeen: list[str] = []

        def createClient(*, target: str):
            managerTargetsSeen.append(target)
            if len(managerTargetsSeen) == 1:
                return fakeChannel1, firstStub
            return fakeChannel2, secondStub

        service._createSubstrateManagerClientForTarget = Mock(side_effect=createClient)  # type: ignore[method-assign]
        with unittest.mock.patch.object(OpNetManagerService, "_unaryRetryBackoffSeconds", return_value=0.0):
            response = await service._async_callSubstrateManagerWithLeaderRedirect(
                operation="CreateJobId",
                request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                    job_id=str(uuid.uuid4())
                ),
                rpc_name="CreateJobId",
                max_redirects=4,
            )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(len(managerTargetsSeen), 2)
        self.assertNotEqual(managerTargetsSeen[0], managerTargetsSeen[1])

    async def test_callSubstrateManagerWithLeaderRedirectRotatesAcrossSeedTargetsOnSelfRedirect(self):
        service, *_ = self._make_manager_service()
        fakeChannel1 = SimpleNamespace(close=Mock())
        fakeChannel2 = SimpleNamespace(close=Mock())
        responseOk = opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                message="ok",
            )
        )
        managerTargetsSeen: list[str] = []
        managerTargets = service._getSubstrateManagerTargets()

        def createClient(*, target: str):
            managerTargetsSeen.append(target)
            if len(managerTargetsSeen) == 1:
                redirectResponse = opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdResponse()
                redirectResponse.redirect.target = managerTargets[0]
                return fakeChannel1, SimpleNamespace(CreateJobId=AsyncMock(return_value=redirectResponse))
            return fakeChannel2, SimpleNamespace(CreateJobId=AsyncMock(return_value=responseOk))

        service._createSubstrateManagerClientForTarget = Mock(side_effect=createClient)  # type: ignore[method-assign]
        with unittest.mock.patch.object(OpNetManagerService, "_unaryRetryBackoffSeconds", return_value=0.0):
            response = await service._async_callSubstrateManagerWithLeaderRedirect(
                operation="CreateJobId",
                request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateCreateJobIdRequest(
                    job_id=str(uuid.uuid4())
                ),
                rpc_name="CreateJobId",
                max_redirects=4,
            )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(managerTargetsSeen, list(managerTargets))

    async def test_callSubstrateNodeUnaryWithLeaderRedirectRetriesTransientTransport(self):
        service, *_ = self._make_manager_service()
        fakeChannel = SimpleNamespace(close=Mock())
        responseOk = opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                message="ok",
            ),
            producer_handle="producer-1",
        )
        fakeStub = SimpleNamespace(
            AddProducer=AsyncMock(
                side_effect=[
                    GRPCError(Status.UNAVAILABLE, "transport unavailable"),
                    responseOk,
                ]
            )
        )
        service._createSubstrateNodeClientForTarget = Mock(return_value=(fakeChannel, fakeStub))  # type: ignore[method-assign]
        with unittest.mock.patch.object(OpNetManagerService, "_unaryRetryBackoffSeconds", return_value=0.0):
            response = await service._async_callSubstrateNodeUnaryWithLeaderRedirect(
                operation="AddProducer",
                request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerRequest(
                    node_id=str(uuid.uuid4()),
                    link_ref=str(uuid.uuid4()),
                    port_name="ingress",
                ),
                rpc_name="AddProducer",
                max_redirects=4,
            )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(fakeStub.AddProducer.await_count, 2)
        self.assertEqual(fakeChannel.close.call_count, 2)

    async def test_callSubstrateNodeUnaryWithLeaderRedirectRotatesAcrossSeedTargets(self):
        service, *_ = self._make_manager_service()
        fakeChannel1 = SimpleNamespace(close=Mock())
        fakeChannel2 = SimpleNamespace(close=Mock())
        responseOk = opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                message="ok",
            ),
            producer_handle="producer-1",
        )
        firstStub = SimpleNamespace(
            AddProducer=AsyncMock(side_effect=ConnectionRefusedError("down"))
        )
        secondStub = SimpleNamespace(
            AddProducer=AsyncMock(return_value=responseOk)
        )
        nodeTargetsSeen: list[str] = []

        def createClient(*, target: str):
            nodeTargetsSeen.append(target)
            if len(nodeTargetsSeen) == 1:
                return fakeChannel1, firstStub
            return fakeChannel2, secondStub

        service._createSubstrateNodeClientForTarget = Mock(side_effect=createClient)  # type: ignore[method-assign]
        with unittest.mock.patch.object(OpNetManagerService, "_unaryRetryBackoffSeconds", return_value=0.0):
            response = await service._async_callSubstrateNodeUnaryWithLeaderRedirect(
                operation="AddProducer",
                request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerRequest(
                    node_id=str(uuid.uuid4()),
                    link_ref=str(uuid.uuid4()),
                    port_name="ingress",
                ),
                rpc_name="AddProducer",
                max_redirects=4,
            )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(len(nodeTargetsSeen), 2)
        self.assertNotEqual(nodeTargetsSeen[0], nodeTargetsSeen[1])

    async def test_callSubstrateNodeUnaryWithLeaderRedirectRotatesAcrossSeedTargetsOnSelfRedirect(self):
        service, *_ = self._make_manager_service()
        fakeChannel1 = SimpleNamespace(close=Mock())
        fakeChannel2 = SimpleNamespace(close=Mock())
        responseOk = opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerResponse(
            result=opnet_server.opnet_substrate_pb2.OpNetSubstrateResult(
                code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
                message="ok",
            ),
            producer_handle="producer-1",
        )
        nodeTargetsSeen: list[str] = []
        nodeTargets = service._getSubstrateNodeTargets()

        def createClient(*, target: str):
            nodeTargetsSeen.append(target)
            if len(nodeTargetsSeen) == 1:
                redirectResponse = opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerResponse()
                redirectResponse.redirect.target = nodeTargets[0]
                return fakeChannel1, SimpleNamespace(AddProducer=AsyncMock(return_value=redirectResponse))
            return fakeChannel2, SimpleNamespace(AddProducer=AsyncMock(return_value=responseOk))

        service._createSubstrateNodeClientForTarget = Mock(side_effect=createClient)  # type: ignore[method-assign]
        with unittest.mock.patch.object(OpNetManagerService, "_unaryRetryBackoffSeconds", return_value=0.0):
            response = await service._async_callSubstrateNodeUnaryWithLeaderRedirect(
                operation="AddProducer",
                request_factory=lambda: opnet_server.opnet_substrate_pb2.OpNetSubstrateAddProducerRequest(
                    node_id=str(uuid.uuid4()),
                    link_ref=str(uuid.uuid4()),
                    port_name="ingress",
                ),
                rpc_name="AddProducer",
                max_redirects=4,
            )
        self.assertEqual(
            response.result.code,
            opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        )
        self.assertEqual(nodeTargetsSeen, list(nodeTargets))

    def test_createSubstrateManagerClientForTargetUsesConfiguredCaBundle(self):
        service, *_ = self._make_manager_service(caCertPath="/tmp/test-ca.pem")

        with patch.object(opnet_server, "_channelFromTarget", return_value=Mock()) as channelFromTarget:
            service._createSubstrateManagerClientForTarget(
                target="tls://opnet-substrate-manager:50061",
            )

        channelFromTarget.assert_called_once_with(
            "tls://opnet-substrate-manager:50061",
            caCertPath="/tmp/test-ca.pem",
        )

    def test_createSubstrateNodeClientForTargetUsesConfiguredCaBundle(self):
        service, *_ = self._make_manager_service(caCertPath="/tmp/test-ca.pem")

        with patch.object(opnet_server, "_channelFromTarget", return_value=Mock()) as channelFromTarget:
            service._createSubstrateNodeClientForTarget(
                target="tls://opnet-substrate-node:50062",
            )

        channelFromTarget.assert_called_once_with(
            "tls://opnet-substrate-node:50062",
            caCertPath="/tmp/test-ca.pem",
        )

    def test_resolveSubstrateRedirectTargetPreservesTlsScheme(self):
        resolvedTarget = OpNetManagerService._resolveSubstrateRedirectTarget(
            current_target="tls://opnet-substrate-manager:50061",
            redirect_target="opnet-substrate-replica1:50081",
        )

        self.assertEqual(resolvedTarget, "tls://opnet-substrate-replica1:50061")

    def test_canonicalizeSubstrateReachableTargetPreservesTlsScheme(self):
        canonicalTarget = OpNetManagerService._canonicalizeSubstrateReachableTarget(
            target="tls://opnet-substrate-node:50062",
        )

        self.assertEqual(canonicalTarget, "tls://opnet-substrate-node:50062")

    def test_getSubstrateDataPlaneClientUsesConfiguredCaBundle(self):
        service, *_ = self._make_manager_service(caCertPath="/tmp/test-ca.pem")

        with patch.object(
            opnet_server,
            "SubstrateSyncClientConfig",
            wraps=opnet_server.SubstrateSyncClientConfig,
        ) as syncClientConfig:
            with patch.object(
                opnet_server,
                "OpNetSubstrateSyncClient",
                return_value=Mock(),
            ) as syncClientCtor:
                service._getSubstrateDataPlaneClient()

        syncClientCtor.assert_called_once()
        syncClientConfig.assert_called_once()
        _, kwargs = syncClientConfig.call_args
        self.assertEqual(kwargs["caCertPath"], "/tmp/test-ca.pem")
        self.assertEqual(len(kwargs["nodeTargets"]), 2)

    async def test_destroyControllerResources_requires_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
            usecase="OPERATORS",
            controller_id=str(uuid.uuid4()),
        )
        stream = _StubUnaryStream(request)
        with self.assertRaises(GRPCError) as caught:
            await service.DestroyControllerResources(stream)
        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "cluster_id must be provided.")

    async def test_destroyControllerResources_requires_controller_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        stream = _StubUnaryStream(request)
        with self.assertRaises(GRPCError) as caught:
            await service.DestroyControllerResources(stream)
        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "controller_id must be provided.")

    async def test_destroyControllerResourcesDeletesSubstrateQueuesForLinks(self):
        service, controller_collection, link_collection, node_collection, _ = self._make_manager_service()
        controller_id = uuid.uuid4()
        first_node_id = uuid.uuid4()
        second_node_id = uuid.uuid4()
        first_link_id = uuid.uuid4()
        second_link_id = uuid.uuid4()
        node_collection.getNodesByController.return_value = [
            SimpleNamespace(id=first_node_id),
            SimpleNamespace(id=second_node_id),
        ]
        node_collection.async_removeNode.side_effect = [
            OpNetError(OpNetErrorCode.NOT_FOUND, "missing node"),
            None,
        ]
        link_collection.async_removeLink.side_effect = [
            OpNetError(OpNetErrorCode.NOT_FOUND, "missing link"),
            None,
        ]

        class _Result:
            def __init__(self, *, one_or_none_row=None, all_rows=None):
                self._one_or_none_row = one_or_none_row
                self._all_rows = all_rows or []

            def one_or_none(self):
                return self._one_or_none_row

            def all(self):
                return self._all_rows

        execute_calls = {"count": 0}

        class _Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, _stmt):
                execute_calls["count"] += 1
                if execute_calls["count"] == 1:
                    return _Result(one_or_none_row=(controller_id,))
                if execute_calls["count"] == 2:
                    return _Result(all_rows=[(first_link_id, "REGULAR"), (second_link_id, "REGULAR")])
                return _Result(one_or_none_row=None)

        def _session_maker():
            return _Session()

        service._controller_session_maker = _session_maker
        request = opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(controller_id),
        )

        await service.async_destroyControllerResources(request=request)

        node_collection.async_loadAllNodes.assert_awaited_once_with(
            session_maker=_session_maker,
            controller_ids=[controller_id],
        )
        self.assertEqual(node_collection.async_removeNode.await_count, 2)
        node_collection.async_removeNode.assert_any_await(
            session_maker=_session_maker,
            node_id=first_node_id,
        )
        node_collection.async_removeNode.assert_any_await(
            session_maker=_session_maker,
            node_id=second_node_id,
        )
        self.assertEqual(service._async_deleteSubstrateNodeId.await_count, 2)
        service._async_deleteSubstrateNodeId.assert_any_await(node_id=first_node_id)
        service._async_deleteSubstrateNodeId.assert_any_await(node_id=second_node_id)
        self.assertEqual(link_collection.async_removeLink.await_count, 2)
        link_collection.async_removeLink.assert_any_await(
            session_maker=_session_maker,
            link_id=first_link_id,
        )
        link_collection.async_removeLink.assert_any_await(
            session_maker=_session_maker,
            link_id=second_link_id,
        )
        self.assertEqual(service._async_deleteSubstrateQueue.await_count, 2)
        service._async_deleteSubstrateQueue.assert_any_await(
            controller_id=controller_id,
            link_id=first_link_id,
        )
        service._async_deleteSubstrateQueue.assert_any_await(
            controller_id=controller_id,
            link_id=second_link_id,
        )
        controller_collection.async_stopController.assert_awaited_once_with(
            session_maker=_session_maker,
            controller_id=controller_id,
        )
        service._async_deleteSubstrateJobId.assert_awaited_once_with(controller_id=controller_id)

    async def test_destroyControllerResourcesDeletesSubstrateJobWhenControllerAbsent(self):
        service, controller_collection, link_collection, node_collection, _ = self._make_manager_service()
        controller_id = uuid.uuid4()

        class _Result:
            def __init__(self, *, one_or_none_row=None):
                self._one_or_none_row = one_or_none_row

            def one_or_none(self):
                return self._one_or_none_row

        class _Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, _stmt):
                return _Result(one_or_none_row=None)

        def _session_maker():
            return _Session()

        service._controller_session_maker = _session_maker
        request = opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(controller_id),
        )

        await service.async_destroyControllerResources(request=request)

        service._async_deleteSubstrateJobId.assert_awaited_once_with(controller_id=controller_id)
        node_collection.async_loadAllNodes.assert_not_awaited()
        link_collection.async_removeLink.assert_not_awaited()
        controller_collection.async_stopController.assert_not_awaited()

    async def test_destroyControllerResourcesAbortsWhenNodeRemovalFails(self):
        service, controller_collection, link_collection, node_collection, _ = self._make_manager_service()
        controller_id = uuid.uuid4()
        node_id = uuid.uuid4()
        node_collection.getNodesByController.return_value = [SimpleNamespace(id=node_id)]
        node_collection.async_removeNode.side_effect = OpNetError(
            OpNetErrorCode.FAILED_PRECONDITION,
            "node removal failed",
        )

        class _Result:
            def __init__(self, *, one_or_none_row=None, all_rows=None):
                self._one_or_none_row = one_or_none_row
                self._all_rows = all_rows or []

            def one_or_none(self):
                return self._one_or_none_row

            def all(self):
                return self._all_rows

        execute_calls = {"count": 0}

        class _Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, _stmt):
                execute_calls["count"] += 1
                if execute_calls["count"] == 1:
                    return _Result(one_or_none_row=(controller_id,))
                return _Result(all_rows=[])

        def _session_maker():
            return _Session()

        service._controller_session_maker = _session_maker
        request = opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(controller_id),
        )

        with self.assertRaises(GRPCError) as caught:
            await service.async_destroyControllerResources(request=request)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(caught.exception.message, "node removal failed")
        service._async_deleteSubstrateNodeId.assert_not_awaited()
        link_collection.async_removeLink.assert_not_awaited()
        service._async_deleteSubstrateQueue.assert_not_awaited()
        controller_collection.async_stopController.assert_not_awaited()
        service._async_deleteSubstrateJobId.assert_not_awaited()

    async def test_create_controller_rejects_missing_payload(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(None)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("missing payload", caught.exception.message)

    async def test_create_controller_requires_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(usecase="OPERATORS", name="ctl")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "cluster_id must be provided.")

    async def test_create_controller_rejects_invalid_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id="not-a-uuid",
            usecase="OPERATORS",
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "cluster_id must be a valid UUID string.")

    async def test_create_controller_requires_usecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(uuid.uuid4()),
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "usecase must be provided.")

    async def test_create_controller_requires_name(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(uuid.uuid4()),
            usecase="OPERATORS",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "name must be provided.")

    async def test_create_controller_rejects_mismatched_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(uuid.uuid4()),
            usecase="OPERATORS",
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "cluster_id does not match the service collection.",
        )

    async def test_create_controller_rejects_mismatched_usecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase="VMS",
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "usecase does not match the service collection.",
        )

    async def test_create_controller_calls_collection_and_returns_id(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        controller_id = uuid.uuid4()
        controller_collection.async_createController.return_value = SimpleNamespace(
            getId=lambda: controller_id
        )
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        await service.CreateController(stream)

        controller_collection.async_createController.assert_awaited_once_with(
            session_maker=service._controller_session_maker,
            name="ctl",
        )
        service._async_createSubstrateJobId.assert_awaited_once_with(controller_id=controller_id)
        self.assertIsNotNone(stream.sent_response)
        self.assertEqual(stream.sent_response.controller_id, str(controller_id))
        self.assertEqual(stream.sent_response.substrate, "braft")

    async def test_create_controller_rollsBackControllerWhenSubstrateCreateJobFails(self):
        service, controller_collection, _, _, _ = self._make_manager_service()
        controller_id = uuid.uuid4()
        controller_collection.async_createController.return_value = SimpleNamespace(
            getId=lambda: controller_id
        )
        service._async_createSubstrateJobId.side_effect = GRPCError(
            Status.UNAVAILABLE,
            "substrate unavailable",
        )
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertEqual(caught.exception.message, "substrate unavailable")
        service._async_createSubstrateJobId.assert_awaited_once_with(controller_id=controller_id)
        controller_collection.async_stopController.assert_awaited_once_with(
            session_maker=service._controller_session_maker,
            controller_id=controller_id,
        )

    async def test_structuredLogsIncludeOpNetMessagePathFields(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        controller_id = uuid.uuid4()
        node_id = uuid.uuid4()
        expected_producer_handle = "prod://injector"

        controller_collection.async_createController.return_value = SimpleNamespace(
            getId=lambda: controller_id
        )
        controller_collection.async_getNodeStatuses.return_value = {
            node_id: OpNetNodeStatusSnapshot(
                status=opnet_types_pb2.OperatorStatus.RUNNING,
                has_heartbeat=True,
                message="ok",
            )
        }
        service._async_injectMessageIntoLink = AsyncMock(
            return_value=opnet_types_pb2.Result(ok=True, message="ok")
        )

        createRequest = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            name="ctl",
        )
        createStream = _StubUnaryStream(createRequest)

        statusesRequest = opnet_controller_pb2.OpNetGetNodeStatusesRequest(
            node_ids=[str(node_id)],
        )
        statusesStream = _StubUnaryStream(statusesRequest)

        injectRequest = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            producer_handle=expected_producer_handle,
            message_id=_INJECT_MESSAGE_ID,
        )
        injectRequest.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        injectRequest.message.payload = b"hello"
        injectRequest.message.message_context.trace_id = "trace-123"
        injectStream = _StubUnaryStream(injectRequest)

        with _captureOpNetLogs() as captureHandler:
            await service.CreateController(createStream)
            await service.GetNodeStatuses(statusesStream)
            await service.InjectMessageIntoLink(injectStream)

        controller_collection.async_createController.assert_awaited_once_with(
            session_maker=service._controller_session_maker,
            name="ctl",
        )
        controller_collection.async_getNodeStatuses.assert_awaited_once()
        service._async_injectMessageIntoLink.assert_awaited_once()

        recordsByEvent = {
            record.__dict__.get(lumesof_logging.EVENT): record
            for record in captureHandler.records
            if lumesof_logging.EVENT in record.__dict__
        }

        createRecord = recordsByEvent["lumeflow.opnet.create_controller.completed"]
        self.assertEqual(createRecord.__dict__[lumesof_logging.RPC_METHOD], "CreateController")
        self.assertEqual(
            createRecord.__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            str(service._cluster_id),
        )
        self.assertEqual(
            createRecord.__dict__[lumesof_logging.LUMESOF_CONTROLLER_ID],
            str(controller_id),
        )
        self.assertEqual(
            createRecord.__dict__[lumesof_logging.LUMESOF_SUBSTRATE],
            "braft",
        )

        statusesRecord = recordsByEvent["lumeflow.opnet.get_node_statuses.completed"]
        self.assertEqual(statusesRecord.__dict__[lumesof_logging.RPC_METHOD], "GetNodeStatuses")
        self.assertEqual(
            statusesRecord.__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            str(service._cluster_id),
        )
        self.assertEqual(statusesRecord.__dict__["node_count"], 1)
        self.assertEqual(statusesRecord.__dict__["entry_count"], 1)

        injectRecord = recordsByEvent["lumeflow.opnet.inject_message.completed"]
        self.assertEqual(
            injectRecord.__dict__[lumesof_logging.RPC_METHOD],
            "InjectMessageIntoLink",
        )
        self.assertEqual(
            injectRecord.__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            str(service._cluster_id),
        )
        # A handle that is not a `braft://` link ref may be a connection ID:
        # only its fingerprint is logged (substrate design §16).
        self.assertEqual(
            injectRecord.__dict__[lumesof_logging.LUMESOF_LINK_REF],
            secretFingerprint(expected_producer_handle),
        )
        self.assertEqual(injectRecord.__dict__["producer_handle"], secretFingerprint(expected_producer_handle))
        self.assertEqual(injectRecord.__dict__[lumesof_logging.TRACE_ID], "trace-123")
        self.assertTrue(injectRecord.__dict__["ok"])

    async def test_createControllerReturnsSubstrateFromCollection(self):
        service, controller_collection, _, _, _ = self._make_manager_service()
        controller_id = uuid.uuid4()
        controller_collection.getSubstrate.return_value = "grpc"
        controller_collection.async_createController.return_value = SimpleNamespace(
            getId=lambda: controller_id
        )
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        await service.CreateController(stream)

        controller_collection.getSubstrate.assert_called_once_with()
        service._async_createSubstrateJobId.assert_awaited_once_with(controller_id=controller_id)
        self.assertEqual(stream.sent_response.substrate, "grpc")

    async def test_create_controller_treatsAlreadyExistsAsIdempotent(self):
        service, controller_collection, _, _, _ = self._make_manager_service()
        existing_controller_id = uuid.uuid4()
        controller_collection.async_createController.side_effect = OpNetError(
            OpNetErrorCode.ALREADY_EXISTS,
            "exists",
        )

        class _Result:
            def __init__(self, *, one_or_none_row=None):
                self._one_or_none_row = one_or_none_row

            def one_or_none(self):
                return self._one_or_none_row

        class _Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, _stmt):
                return _Result(one_or_none_row=(existing_controller_id,))

        service._controller_session_maker = lambda: _Session()
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        await service.CreateController(stream)

        self.assertEqual(stream.sent_response.controller_id, str(existing_controller_id))
        service._async_createSubstrateJobId.assert_awaited_once_with(
            controller_id=existing_controller_id
        )

    async def test_createControllerExistingDoesNotRollbackOnSubstrateFailure(self):
        service, controller_collection, _, _, _ = self._make_manager_service()
        existing_controller_id = uuid.uuid4()
        controller_collection.async_createController.side_effect = OpNetError(
            OpNetErrorCode.ALREADY_EXISTS,
            "exists",
        )

        class _Result:
            def one_or_none(self):
                return (existing_controller_id,)

        class _Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, _stmt):
                return _Result()

        service._controller_session_maker = lambda: _Session()
        service._async_createSubstrateJobId = AsyncMock(
            side_effect=GRPCError(Status.UNAVAILABLE, "substrate unavailable")
        )
        request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            name="ctl",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateController(stream)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        controller_collection.async_stopController.assert_not_called()

    def test_ensureSubstrateResultOkAllowsAlreadyExistsAndNotFound(self):
        resultAlreadyExists = SimpleNamespace(
            code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
            message="already exists",
        )
        resultNotFound = SimpleNamespace(
            code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
            message="not found",
        )

        OpNetManagerService._ensureSubstrateResultOk(
            result=resultAlreadyExists,
            operation="CreateJobId",
            allowAlreadyExists=True,
        )
        OpNetManagerService._ensureSubstrateResultOk(
            result=resultNotFound,
            operation="DeleteJobId",
            allowNotFound=True,
        )

    def test_ensureSubstrateResultOkMapsResultCodeToGrpcStatus(self):
        result = SimpleNamespace(
            code=opnet_server.opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
            message="bad state",
        )

        with self.assertRaises(GRPCError) as caught:
            OpNetManagerService._ensureSubstrateResultOk(
                result=result,
                operation="CreateJobId",
            )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(caught.exception.message, "bad state")

    def test_mapQueueKindToSubstrate(self):
        self.assertEqual(
            OpNetManagerService._mapQueueKindToSubstrate(
                opnet_controller_pb2.OPNET_QUEUE_KIND_UNSPECIFIED
            ),
            opnet_server.multi_queue_common_pb2.DETERMINISTIC,
        )
        self.assertEqual(
            OpNetManagerService._mapQueueKindToSubstrate(
                opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD
            ),
            opnet_server.multi_queue_common_pb2.DETERMINISTIC,
        )
        with self.assertRaises(GRPCError):
            OpNetManagerService._mapQueueKindToSubstrate(9999)

    async def test_create_links_requires_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(usecase="OPERATORS")
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "cluster_id must be provided.")

    async def test_create_links_rejects_missing_payload(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(None)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("missing payload", caught.exception.message)

    async def test_create_links_requires_usecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(cluster_id=str(uuid.uuid4()))
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "usecase must be provided.")

    async def test_create_links_requires_entries(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(uuid.uuid4()),
            usecase="OPERATORS",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "links must include at least one entry.")

    async def test_create_links_rejects_mismatched_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(uuid.uuid4()),
            usecase="OPERATORS",
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "cluster_id does not match the service collection.",
        )

    async def test_create_links_rejects_mismatched_usecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase="VMS",
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "usecase does not match the service collection.",
        )

    async def test_createLinksRejectsDuplicateLinkGroupNames(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        group_spec = request.link_groups.add()
        group_spec.group_name = "scatterer-group"
        group_spec.anchor_port_name = "fanout"
        duplicate_group_spec = request.link_groups.add()
        duplicate_group_spec.group_name = "scatterer-group"
        duplicate_group_spec.anchor_port_name = "fanout2"
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("link_groups.group_name must be unique", caught.exception.message)

    async def test_createLinksRejectsUnknownScatterGatherBindingGroup(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        scatterer_group = request.link_groups.add()
        scatterer_group.group_name = "scatterer-group"
        scatterer_group.anchor_port_name = "fanout"
        gatherer_group = request.link_groups.add()
        gatherer_group.group_name = "gatherer-group"
        gatherer_group.anchor_port_name = "fanin"
        gatherer_group.root_link_name = "gather-root"
        binding = request.scatter_gather_group_bindings.add()
        binding.scatterer_group = "scatterer-group"
        binding.gatherer_group = "missing-group"
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("reference unknown link_groups", caught.exception.message)

    async def test_createLinksRejectsBindingCardinalityMismatch(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        scatterer_group = request.link_groups.add()
        scatterer_group.group_name = "scatterer-group"
        scatterer_group.anchor_port_name = "fanout"
        scatterer_left = scatterer_group.sublinks.add()
        scatterer_left.subport = "left"
        scatterer_left.link_name = "scatter-left"
        scatterer_right = scatterer_group.sublinks.add()
        scatterer_right.subport = "right"
        scatterer_right.link_name = "scatter-right"

        gatherer_group = request.link_groups.add()
        gatherer_group.group_name = "gatherer-group"
        gatherer_group.anchor_port_name = "fanin"
        gatherer_group.root_link_name = "gather-root"
        gatherer_left = gatherer_group.sublinks.add()
        gatherer_left.subport = "left"
        gatherer_left.link_name = "gather-root/left"

        binding = request.scatter_gather_group_bindings.add()
        binding.scatterer_group = "scatterer-group"
        binding.gatherer_group = "gatherer-group"
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateLinks(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("cardinality mismatch", caught.exception.message)

    async def test_create_links_rejects_invalid_controller_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        request.links.add(controller_id="not-a-uuid", link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(result.message, "controller_id must be a valid UUID string.")

    async def test_create_links_requires_link_name(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        request.links.add(controller_id=str(uuid.uuid4()), payload_type=b"x")
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(result.message, "link_name must be provided.")

    async def test_createLinksRejectsExplicitLinkNameWhenDeriveEnabled(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        request.links.add(
            controller_id=str(uuid.uuid4()),
            link_name="gather-root/left",
            payload_type=b"x",
            link_class=opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK,
            parent_link_name="gather-root",
            group_subport="left",
            derive_link_name=True,
        )
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(
            result.message,
            "link_name must be omitted for gatherer sublinks.",
        )

    async def test_createLinksDerivesGathererSublinkNameAndPersistsMetadata(self):
        service, _, link_collection, _, session_maker = self._make_manager_service()
        controller_id = uuid.uuid4()
        parent_link_id = uuid.uuid4()
        created_link_id = uuid.uuid4()
        service._async_findLinkIdByControllerAndName = AsyncMock(return_value=parent_link_id)
        link_collection.async_createLink.return_value = SimpleNamespace(getId=lambda: created_link_id)
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(
            controller_id=str(controller_id),
            payload_type=b"x",
            link_class=opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK,
            parent_link_name="gather-root",
            link_group="gatherer-group-a",
            group_subport="left",
            derive_link_name=True,
        )
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        service._async_findLinkIdByControllerAndName.assert_awaited_once_with(
            controller_id=controller_id,
            link_name="gather-root",
        )
        link_collection.async_createLink.assert_awaited_once_with(
            session_maker=session_maker,
            controller_id=controller_id,
            link_name="gather-root/left",
            payload_type=b"x",
            link_class="GATHERER_SUBLINK",
            parent_link_id=parent_link_id,
            group_subport="left",
        )
        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.CREATED)
        self.assertEqual(result.link_name, "gather-root/left")
        self.assertEqual(
            result.link_ref,
            f"{service._substrateConfig.buildLinkRef(link_id=parent_link_id)}/left",
        )
        self.assertEqual(result.link_class, opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK)
        self.assertEqual(result.parent_link_name, "gather-root")
        self.assertEqual(result.link_group, "gatherer-group-a")
        self.assertEqual(result.group_subport, "left")
        self.assertTrue(result.derive_link_name)

    async def test_createLinksFailsWhenParentLinkCannotBeResolved(self):
        service, _, link_collection, _, _ = self._make_manager_service()
        service._async_findLinkIdByControllerAndName = AsyncMock(return_value=None)
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(
            controller_id=str(uuid.uuid4()),
            payload_type=b"x",
            link_class=opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK,
            parent_link_name="missing-parent",
            group_subport="left",
            derive_link_name=True,
        )
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        link_collection.async_createLink.assert_not_awaited()
        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(
            result.message,
            "parent_link_name does not reference an existing link for controller.",
        )

    async def test_create_links_requires_payload_type(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a")
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(result.message, "payload_type must be provided.")

    async def test_create_links_calls_collection_and_returns_ids(self):
        service, _, link_collection, _, session_maker = self._make_manager_service()
        first_id = uuid.uuid4()
        second_id = uuid.uuid4()
        link_collection.async_createLink.side_effect = [
            SimpleNamespace(getId=lambda: first_id),
            SimpleNamespace(getId=lambda: second_id),
        ]
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        request.links.add(controller_id=str(uuid.uuid4()), link_name="b", payload_type=b"y")
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        self.assertEqual(link_collection.async_createLink.await_count, 2)
        link_collection.async_createLink.assert_any_await(
            session_maker=session_maker,
            controller_id=uuid.UUID(request.links[0].controller_id),
            link_name="a",
            payload_type=b"x",
        )
        link_collection.async_createLink.assert_any_await(
            session_maker=session_maker,
            controller_id=uuid.UUID(request.links[1].controller_id),
            link_name="b",
            payload_type=b"y",
        )
        self.assertEqual(service._async_createSubstrateQueue.await_count, 2)
        service._async_createSubstrateQueue.assert_any_await(
            controller_id=uuid.UUID(request.links[0].controller_id),
            link_id=first_id,
            queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_UNSPECIFIED,
        )
        service._async_createSubstrateQueue.assert_any_await(
            controller_id=uuid.UUID(request.links[1].controller_id),
            link_id=second_id,
            queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_UNSPECIFIED,
        )
        result_ids = [result.link_id for result in stream.sent_response.results]
        result_refs = [result.link_ref for result in stream.sent_response.results]
        statuses = [result.status for result in stream.sent_response.results]
        self.assertEqual(result_ids, [str(first_id), str(second_id)])
        self.assertEqual(
            result_refs,
            [
                service._substrateConfig.buildLinkRef(link_id=first_id),
                service._substrateConfig.buildLinkRef(link_id=second_id),
            ],
        )
        self.assertEqual(statuses, [opnet_controller_pb2.CREATED, opnet_controller_pb2.CREATED])

    async def test_createLinksConfiguresScatterGatherBindingsInSubstrate(self):
        service, _, link_collection, _, _ = self._make_manager_service()
        controller_id = uuid.uuid4()
        scatterer_link_id = uuid.uuid4()
        gatherer_root_link_id = uuid.uuid4()
        link_collection.async_createLink.side_effect = [
            SimpleNamespace(getId=lambda: scatterer_link_id),
            SimpleNamespace(getId=lambda: gatherer_root_link_id),
        ]
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(
            controller_id=str(controller_id),
            link_name="scatter-left",
            payload_type=b"scatter",
        )
        request.links.add(
            controller_id=str(controller_id),
            link_name="gatherer-root",
            payload_type=b"gather",
        )
        scatterer_group = request.link_groups.add()
        scatterer_group.group_name = "scatterer-group"
        scatterer_group.anchor_port_name = "fanout"
        scatterer_sublink = scatterer_group.sublinks.add()
        scatterer_sublink.subport = "left"
        scatterer_sublink.link_name = "scatter-left"

        gatherer_group = request.link_groups.add()
        gatherer_group.group_name = "gatherer-group"
        gatherer_group.anchor_port_name = "fanin"
        gatherer_group.root_link_name = "gatherer-root"
        gatherer_sublink = gatherer_group.sublinks.add()
        gatherer_sublink.subport = "left"
        gatherer_sublink.link_name = "gatherer-root/left"

        binding = request.scatter_gather_group_bindings.add()
        binding.scatterer_group = "scatterer-group"
        binding.gatherer_group = "gatherer-group"
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        service._async_createSubstrateGatherer.assert_awaited_once_with(
            controller_id=controller_id,
            gatherer_link_id=gatherer_root_link_id,
            subport_names=["left"],
        )
        service._async_createSubstrateScatterer.assert_awaited_once_with(
            controller_id=controller_id,
            scatterer_link_id=scatterer_link_id,
            gatherer_link_id=gatherer_root_link_id,
            subport_bindings=[("left", scatterer_link_id)],
        )

    async def test_create_links_translates_opnet_error(self):
        service, _, link_collection, _, _ = self._make_manager_service()
        link_collection.async_createLink.side_effect = OpNetError(
            OpNetErrorCode.FAILED_PRECONDITION,
            "missing controller",
        )
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(result.message, "missing controller")
        service._async_createSubstrateQueue.assert_not_awaited()

    async def test_create_links_reports_substrate_queue_create_failure(self):
        service, _, link_collection, _, session_maker = self._make_manager_service()
        created_link_id = uuid.uuid4()
        link_collection.async_createLink.return_value = SimpleNamespace(getId=lambda: created_link_id)
        service._async_createSubstrateQueue.side_effect = GRPCError(
            Status.UNAVAILABLE,
            "queue create failed",
        )
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(controller_id=str(uuid.uuid4()), link_name="a", payload_type=b"x")
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.FAILED)
        self.assertEqual(result.message, "queue create failed")
        link_collection.async_removeLink.assert_awaited_once_with(
            session_maker=session_maker,
            link_id=created_link_id,
        )

    async def test_createLinksReportsAlreadyExists(self):
        existing_link_id = uuid.uuid4()
        controller_id = uuid.uuid4()

        class _Result:
            def __init__(self, row):
                self._row = row

            def one_or_none(self):
                return self._row

        class _Session:
            def __init__(self, row):
                self._row = row

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, _stmt):
                return _Result(self._row)

        def _session_maker():
            return _Session((existing_link_id, "REGULAR", None, None))

        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        substrateConfig = SubstrateConfig(
            groupId="test-group",
            managerTarget=f"unix://{os.path.join(tempDir.name, 'opnet-substrate-manager.sock')}",
            nodeTarget=f"unix://{os.path.join(tempDir.name, 'opnet-substrate-node.sock')}",
            pendingAckMaxDurationMillis=60000,
        )
        link_collection = SimpleNamespace(
            async_createLink=AsyncMock(
                side_effect=OpNetError(OpNetErrorCode.ALREADY_EXISTS, "exists")
            ),
        )
        node_collection = SimpleNamespace(async_createNode=AsyncMock())
        controller_collection = SimpleNamespace(
            _cluster_id=uuid.uuid4(),
            _usecase="OPERATORS",
            async_createController=AsyncMock(),
            getSubstrateConfig=Mock(return_value=substrateConfig),
            getLinkCollection=lambda: link_collection,
            getNodeCollection=lambda: node_collection,
        )
        service = OpNetManagerService(
            controller_collection=controller_collection,
            controller_session_maker=_session_maker,
        )
        service._async_createSubstrateQueue = AsyncMock()

        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(
            controller_id=str(controller_id),
            link_name="exists-link",
            payload_type=b"x",
        )
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        result = stream.sent_response.results[0]
        self.assertEqual(result.status, opnet_controller_pb2.ALREADY_EXISTS)
        self.assertEqual(result.link_id, str(existing_link_id))
        self.assertEqual(result.link_ref, substrateConfig.buildLinkRef(link_id=existing_link_id))
        service._async_createSubstrateQueue.assert_awaited_once_with(
            controller_id=controller_id,
            link_id=existing_link_id,
            queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_UNSPECIFIED,
        )

    async def test_createLinksPassesStandardQueueKind(self):
        service, _, link_collection, _, _ = self._make_manager_service()
        created_link_id = uuid.uuid4()
        controller_id = uuid.uuid4()
        link_collection.async_createLink.return_value = SimpleNamespace(getId=lambda: created_link_id)
        request = opnet_controller_pb2.OpNetCreateLinksRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.links.add(
            controller_id=str(controller_id),
            link_name="retriever",
            payload_type=b"x",
            queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
        )
        stream = _StubUnaryStream(request)

        await service.CreateLinks(stream)

        service._async_createSubstrateQueue.assert_awaited_once_with(
            controller_id=controller_id,
            link_id=created_link_id,
            queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
        )

    async def test_create_nodes_requires_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(usecase="OPERATORS")
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "cluster_id must be provided.")

    async def test_create_nodes_rejects_missing_payload(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(None)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("missing payload", caught.exception.message)

    async def test_create_nodes_requires_usecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(cluster_id=str(uuid.uuid4()))
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "usecase must be provided.")

    async def test_create_nodes_requires_entries(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(uuid.uuid4()),
            usecase="OPERATORS",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "nodes must include at least one entry.")

    async def test_create_nodes_rejects_mismatched_cluster_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(uuid.uuid4()),
            usecase="OPERATORS",
        )
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "cluster_id does not match the service collection.",
        )

    async def test_create_nodes_rejects_mismatched_usecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="VMS",
        )
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "usecase does not match the service collection.",
        )

    async def test_create_nodes_rejects_invalid_controller_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        request.nodes.add(controller_id="not-a-uuid", name="node")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "controller_id must be a valid UUID string.")

    async def test_create_nodes_requires_name(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        request.nodes.add(controller_id=str(uuid.uuid4()))
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "name must be provided.")

    async def test_create_nodes_rejects_invalid_port_link_id(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        node = request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        node.ports.add(
            name="alpha",
            kind="INGRESS",
            payload_type=b"x",
            link_id="not-a-uuid",
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "port.link_id must be a valid UUID string.")

    async def test_create_nodes_requires_port_fields(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        node = request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        node.ports.add(kind="INGRESS", payload_type=b"x")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "port.name must be provided.")

    async def test_create_nodes_requires_port_kind(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        node = request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        node.ports.add(name="alpha", payload_type=b"x")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "port.kind must be provided.")

    async def test_create_nodes_requires_port_payload_type(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="OPERATORS",
        )
        node = request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        node.ports.add(name="alpha", kind="INGRESS")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "port.payload_type must be provided.")

    async def test_create_nodes_calls_collection_and_returns_ids(self):
        service, _, _, node_collection, session_maker = self._make_manager_service()
        first_id = uuid.uuid4()
        second_id = uuid.uuid4()
        node_collection.async_createNode.side_effect = [
            SimpleNamespace(id=first_id),
            SimpleNamespace(id=second_id),
        ]
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        node_a = request.nodes.add(controller_id=str(uuid.uuid4()), name="node-a")
        node_a.ports.add(name="alpha", kind="INGRESS", payload_type=b"x")
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node-b")
        stream = _StubUnaryStream(request)

        await service.CreateNodes(stream)

        self.assertEqual(node_collection.async_createNode.await_count, 2)
        node_collection.async_createNode.assert_any_await(
            session_maker=session_maker,
            controller_id=uuid.UUID(request.nodes[0].controller_id),
            name="node-a",
            ports=[
                opnet_server.PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=b"x",
                    link_id=None,
                )
            ],
            kv_stores=[],
        )
        node_collection.async_createNode.assert_any_await(
            session_maker=session_maker,
            controller_id=uuid.UUID(request.nodes[1].controller_id),
            name="node-b",
            ports=None,
            kv_stores=[],
        )
        self.assertEqual(service._async_createSubstrateNodeId.await_count, 2)
        service._async_createSubstrateNodeId.assert_any_await(
            node_id=first_id,
            controller_id=uuid.UUID(request.nodes[0].controller_id),
        )
        service._async_createSubstrateNodeId.assert_any_await(
            node_id=second_id,
            controller_id=uuid.UUID(request.nodes[1].controller_id),
        )
        self.assertEqual(stream.sent_response.node_ids, [str(first_id), str(second_id)])

    async def test_create_nodes_translates_opnet_error(self):
        service, _, _, node_collection, _ = self._make_manager_service()
        node_collection.async_createNode.side_effect = OpNetError(
            OpNetErrorCode.FAILED_PRECONDITION,
            "missing controller",
        )
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(caught.exception.message, "missing controller")
        service._async_createSubstrateNodeId.assert_not_awaited()

    async def test_create_nodes_rollsBackNodeWhenSubstrateCreateNodeIdFails(self):
        service, _, _, node_collection, session_maker = self._make_manager_service()
        created_node_id = uuid.uuid4()
        node_collection.async_createNode.return_value = SimpleNamespace(id=created_node_id)
        service._async_createSubstrateNodeId.side_effect = GRPCError(
            Status.UNAVAILABLE,
            "node create failed",
        )
        request = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.nodes.add(controller_id=str(uuid.uuid4()), name="node-a")
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.CreateNodes(stream)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertEqual(caught.exception.message, "node create failed")
        node_collection.async_removeNode.assert_awaited_once_with(
            session_maker=session_maker,
            node_id=created_node_id,
        )

    async def test_deleteNodesRequiresClusterId(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(usecase="OPERATORS")
        request.node_ids.append(str(uuid.uuid4()))
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.DeleteNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "cluster_id must be provided.")

    async def test_deleteNodesRequiresUsecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(cluster_id=str(service._cluster_id))
        request.node_ids.append(str(uuid.uuid4()))
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.DeleteNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "usecase must be provided.")

    async def test_deleteNodesRequiresNodeIds(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.DeleteNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "node_ids must include at least one entry.")

    async def test_deleteNodesRejectsWrongClusterId(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(
            cluster_id=str(uuid.uuid4()),
            usecase=service._usecase,
            node_ids=[str(uuid.uuid4())],
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.DeleteNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message,
            "cluster_id does not match the service collection.",
        )

    async def test_deleteNodesRejectsWrongUsecase(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase="WRONG",
            node_ids=[str(uuid.uuid4())],
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.DeleteNodes(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "usecase does not match the service collection.")

    async def test_deleteNodesRemovesMultipleNodes(self):
        service, _, _, node_collection, session_maker = self._make_manager_service()
        firstNodeId = uuid.uuid4()
        secondNodeId = uuid.uuid4()
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            node_ids=[str(firstNodeId), str(secondNodeId)],
        )
        stream = _StubUnaryStream(request)

        await service.DeleteNodes(stream)

        self.assertEqual(node_collection.async_removeNode.await_count, 2)
        node_collection.async_removeNode.assert_any_await(
            session_maker=session_maker,
            node_id=firstNodeId,
        )
        node_collection.async_removeNode.assert_any_await(
            session_maker=session_maker,
            node_id=secondNodeId,
        )
        self.assertEqual(service._async_deleteSubstrateNodeId.await_count, 2)
        service._async_deleteSubstrateNodeId.assert_any_await(node_id=firstNodeId)
        service._async_deleteSubstrateNodeId.assert_any_await(node_id=secondNodeId)
        self.assertIsNotNone(stream.sent_response)

    async def test_deleteNodesToleratesAlreadyMissingNode(self):
        service, _, _, node_collection, session_maker = self._make_manager_service()
        missingNodeId = uuid.uuid4()
        node_collection.async_removeNode.side_effect = OpNetError(
            OpNetErrorCode.NOT_FOUND,
            "missing node",
        )
        request = opnet_controller_pb2.OpNetDeleteNodesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            node_ids=[str(missingNodeId)],
        )
        stream = _StubUnaryStream(request)

        await service.DeleteNodes(stream)

        node_collection.async_removeNode.assert_awaited_once_with(
            session_maker=session_maker,
            node_id=missingNodeId,
        )
        service._async_deleteSubstrateNodeId.assert_awaited_once_with(node_id=missingNodeId)
        self.assertIsNotNone(stream.sent_response)

    async def test_set_heartbeat_resp_requires_entries(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(opnet_controller_pb2.OpNetSetHeartbeatRespRequest())

        with self.assertRaises(GRPCError) as caught:
            await service.SetHeartbeatResp(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "entries must include at least one entry.")

    async def test_set_heartbeat_resp_rejects_duplicate_node_ids(self):
        service, *_ = self._make_manager_service()
        node_id = str(uuid.uuid4())
        request = opnet_controller_pb2.OpNetSetHeartbeatRespRequest()
        entry_a = request.entries.add(node_id=node_id)
        entry_a.resp.CopyFrom(opnet_types_pb2.OpNetCtlToNodeHeartbeat())
        entry_b = request.entries.add(node_id=node_id)
        entry_b.resp.CopyFrom(opnet_types_pb2.OpNetCtlToNodeHeartbeat())
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.SetHeartbeatResp(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("duplicate node_id", caught.exception.message)

    async def test_set_heartbeat_resp_calls_collection(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        node_id = uuid.uuid4()
        response_proto = opnet_types_pb2.OpNetCtlToNodeHeartbeat(
            result=opnet_types_pb2.Result(ok=False, message="stop"),
        )
        request = opnet_controller_pb2.OpNetSetHeartbeatRespRequest()
        entry = request.entries.add(node_id=str(node_id))
        entry.resp.CopyFrom(response_proto)
        stream = _StubUnaryStream(request)

        await service.SetHeartbeatResp(stream)

        controller_collection.async_setHeartbeatResp.assert_awaited_once()
        _, kwargs = controller_collection.async_setHeartbeatResp.await_args
        self.assertEqual(kwargs["session_maker"], session_maker)
        self.assertEqual(kwargs["entries"][0][0], node_id)
        self.assertEqual(
            kwargs["entries"][0][1].SerializeToString(),
            response_proto.SerializeToString(),
        )
        self.assertIsNotNone(stream.sent_response)

    async def test_get_num_heartbeat_deliveries_requires_node_ids(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(opnet_controller_pb2.OpNetGetNumHeartbeatDeliveriesRequest())

        with self.assertRaises(GRPCError) as caught:
            await service.GetNumHeartbeatDeliveries(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "node_ids must include at least one entry.")

    async def test_get_num_heartbeat_deliveries_rejects_duplicate_node_ids(self):
        service, *_ = self._make_manager_service()
        node_id = str(uuid.uuid4())
        request = opnet_controller_pb2.OpNetGetNumHeartbeatDeliveriesRequest(
            node_ids=[node_id, node_id]
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.GetNumHeartbeatDeliveries(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("duplicate values", caught.exception.message)

    async def test_get_num_heartbeat_deliveries_returns_counts(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        node_a = uuid.uuid4()
        node_b = uuid.uuid4()
        controller_collection.async_getNumHeartbeatDeliveries.return_value = {
            node_a: 5,
            node_b: 11,
        }
        request = opnet_controller_pb2.OpNetGetNumHeartbeatDeliveriesRequest(
            node_ids=[str(node_a), str(node_b)]
        )
        stream = _StubUnaryStream(request)

        await service.GetNumHeartbeatDeliveries(stream)

        controller_collection.async_getNumHeartbeatDeliveries.assert_awaited_once_with(
            session_maker=session_maker,
            node_ids=[node_a, node_b],
        )
        self.assertEqual(len(stream.sent_response.entries), 2)
        self.assertEqual(stream.sent_response.entries[0].node_id, str(node_a))
        self.assertEqual(stream.sent_response.entries[0].delivery_count, 5)
        self.assertEqual(stream.sent_response.entries[1].node_id, str(node_b))
        self.assertEqual(stream.sent_response.entries[1].delivery_count, 11)

    async def test_getHeartbeatCountRequiresNodeIds(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(opnet_controller_pb2.OpNetGetHeartbeatCountRequest())

        with self.assertRaises(GRPCError) as caught:
            await service.GetHeartbeatCount(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "node_ids must include at least one entry.")

    async def test_getHeartbeatCountRejectsDuplicateNodeIds(self):
        service, *_ = self._make_manager_service()
        node_id = str(uuid.uuid4())
        request = opnet_controller_pb2.OpNetGetHeartbeatCountRequest(node_ids=[node_id, node_id])
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.GetHeartbeatCount(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("duplicate values", caught.exception.message)

    async def test_getHeartbeatCountReturnsCounts(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        node_a = uuid.uuid4()
        node_b = uuid.uuid4()
        controller_collection.async_getHeartbeatCount.return_value = {
            node_a: 4,
            node_b: 7,
        }
        request = opnet_controller_pb2.OpNetGetHeartbeatCountRequest(
            node_ids=[str(node_a), str(node_b)],
        )
        stream = _StubUnaryStream(request)

        await service.GetHeartbeatCount(stream)

        controller_collection.async_getHeartbeatCount.assert_awaited_once_with(
            session_maker=session_maker,
            node_ids=[node_a, node_b],
        )
        self.assertEqual(len(stream.sent_response.entries), 2)
        self.assertEqual(stream.sent_response.entries[0].node_id, str(node_a))
        self.assertEqual(stream.sent_response.entries[0].heartbeat_count, 4)
        self.assertEqual(stream.sent_response.entries[1].node_id, str(node_b))
        self.assertEqual(stream.sent_response.entries[1].heartbeat_count, 7)

    async def test_getNodesWithoutHeartbeatsReturnsNodeIds(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        node_a = uuid.uuid4()
        node_b = uuid.uuid4()
        controller_collection.async_getNodesWithoutHeartbeats.return_value = [node_a, node_b]
        request = opnet_controller_pb2.OpNetGetNodesWithoutHeartbeatsRequest()
        stream = _StubUnaryStream(request)

        await service.GetNodesWithoutHeartbeats(stream)

        controller_collection.async_getNodesWithoutHeartbeats.assert_awaited_once_with(
            session_maker=session_maker,
        )
        self.assertEqual(stream.sent_response.node_ids, [str(node_a), str(node_b)])

    async def test_getNodeStatusesRequiresNodeIds(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(opnet_controller_pb2.OpNetGetNodeStatusesRequest())

        with self.assertRaises(GRPCError) as caught:
            await service.GetNodeStatuses(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "node_ids must include at least one entry.")

    async def test_getNodeStatusesRejectsDuplicateNodeIds(self):
        service, *_ = self._make_manager_service()
        node_id = str(uuid.uuid4())
        request = opnet_controller_pb2.OpNetGetNodeStatusesRequest(node_ids=[node_id, node_id])
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.GetNodeStatuses(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertIn("duplicate values", caught.exception.message)

    async def test_getNodeStatusesReturnsEntries(self):
        service, controller_collection, _, _, session_maker = self._make_manager_service()
        node_a = uuid.uuid4()
        node_b = uuid.uuid4()
        controller_collection.async_getNodeStatuses.return_value = {
            node_a: OpNetNodeStatusSnapshot(
                status=opnet_types_pb2.OperatorStatus.RUNNING,
                has_heartbeat=True,
                message="ok",
                heartbeat_unix_ms=111,
                heartbeat_age_ms=22,
                status_source=opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PAYLOAD,
                detail_message="operator healthy",
            ),
            node_b: OpNetNodeStatusSnapshot(
                status=opnet_types_pb2.OperatorStatus.NOT_STARTED,
                has_heartbeat=False,
                message="missing",
                status_source=opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_NO_HEARTBEAT,
                detail_message="node has not sent a heartbeat",
            ),
        }
        request = opnet_controller_pb2.OpNetGetNodeStatusesRequest(
            node_ids=[str(node_a), str(node_b)],
        )
        stream = _StubUnaryStream(request)

        await service.GetNodeStatuses(stream)

        controller_collection.async_getNodeStatuses.assert_awaited_once_with(
            session_maker=session_maker,
            node_ids=[node_a, node_b],
        )
        self.assertEqual(len(stream.sent_response.entries), 2)
        self.assertEqual(stream.sent_response.entries[0].node_id, str(node_a))
        self.assertEqual(
            stream.sent_response.entries[0].status,
            opnet_types_pb2.OperatorStatus.RUNNING,
        )
        self.assertTrue(stream.sent_response.entries[0].has_heartbeat)
        self.assertEqual(stream.sent_response.entries[0].message, "ok")
        self.assertEqual(stream.sent_response.entries[0].heartbeat_unix_ms, 111)
        self.assertEqual(stream.sent_response.entries[0].heartbeat_age_ms, 22)
        self.assertEqual(
            stream.sent_response.entries[0].status_source,
            opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PAYLOAD,
        )
        self.assertEqual(
            stream.sent_response.entries[0].detail_message,
            "operator healthy",
        )
        self.assertEqual(stream.sent_response.entries[1].node_id, str(node_b))
        self.assertEqual(
            stream.sent_response.entries[1].status,
            opnet_types_pb2.OperatorStatus.NOT_STARTED,
        )
        self.assertFalse(stream.sent_response.entries[1].has_heartbeat)
        self.assertEqual(stream.sent_response.entries[1].message, "missing")
        self.assertEqual(
            stream.sent_response.entries[1].status_source,
            opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_NO_HEARTBEAT,
        )
        self.assertEqual(
            stream.sent_response.entries[1].detail_message,
            "node has not sent a heartbeat",
        )

    async def test_getSubstrateRejectsMissingPayload(self):
        service, *_ = self._make_manager_service()
        stream = _StubUnaryStream(None)

        with self.assertRaises(GRPCError) as caught:
            await service.GetSubstrate(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "GetSubstrate request missing payload.")

    async def test_getSubstrateReturnsConfiguredSubstrate(self):
        service, controller_collection, *_ = self._make_manager_service()
        stream = _StubUnaryStream(opnet_controller_pb2.OpNetGetSubstrateRequest())

        await service.GetSubstrate(stream)

        controller_collection.getSubstrate.assert_called_once_with()
        self.assertEqual(stream.sent_response.substrate, "braft")

    async def test_getOrCreateSyncScatterGatherHandlesReturnsHandles(self):
        service, *_ = self._make_manager_service()
        controller_id = uuid.uuid4()
        injector_link_id = uuid.uuid4()
        retriever_link_id = uuid.uuid4()
        service._async_getControllerIdForLink = AsyncMock(side_effect=[controller_id, controller_id])
        service._async_getOrCreateSyncScatterGatherHandles = AsyncMock(
            return_value=(
                "scatterer://opaque-handle",
                "consumer://opaque-handle",
                f"{controller_id}/{retriever_link_id}/sync",
            )
        )
        # The ingress namespace bind itself runs against a real substrate in
        # opnet_server_promise_namespace_test; here it only records its job.
        ingressBoundJobIds: list[uuid.UUID] = []

        async def _async_recordIngressBind(*, controller_id: uuid.UUID) -> None:
            ingressBoundJobIds.append(controller_id)

        service._async_createSubstrateIngressPromiseNamespace = _async_recordIngressBind
        request = opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(controller_id),
            injector_link_id=str(injector_link_id),
            retriever_link_id=str(retriever_link_id),
            subport_name="sync",
            max_concurrency=2,
        )
        stream = _StubUnaryStream(request)

        await service.GetOrCreateSyncScatterGatherHandles(stream)

        self.assertEqual(ingressBoundJobIds, [controller_id])

        self.assertEqual(service._async_getControllerIdForLink.await_count, 2)
        service._async_createSubstrateNodeId.assert_awaited_once_with(
            node_id=controller_id,
            controller_id=controller_id,
        )
        service._async_getOrCreateSyncScatterGatherHandles.assert_awaited_once_with(
            controller_id=controller_id,
            injector_link_id=injector_link_id,
            retriever_link_id=retriever_link_id,
            subport_name="sync",
            max_concurrency=2,
        )
        self.assertEqual(
            stream.sent_response.scatterer_connection_id,
            "scatterer://opaque-handle",
        )
        self.assertEqual(
            stream.sent_response.gatherer_consumer_handle,
            "consumer://opaque-handle",
        )
        self.assertEqual(
            stream.sent_response.bridge_link_ref,
            f"{controller_id}/{retriever_link_id}/sync",
        )

    async def test_getOrCreateSyncScatterGatherHandlesRejectsMismatchedController(self):
        service, *_ = self._make_manager_service()
        request_controller_id = uuid.uuid4()
        owner_controller_id = uuid.uuid4()
        injector_link_id = uuid.uuid4()
        retriever_link_id = uuid.uuid4()
        service._async_getControllerIdForLink = AsyncMock(return_value=owner_controller_id)
        request = opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(request_controller_id),
            injector_link_id=str(injector_link_id),
            retriever_link_id=str(retriever_link_id),
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.GetOrCreateSyncScatterGatherHandles(stream)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(
            caught.exception.message,
            "injector_link_id does not belong to controller_id.",
        )

    async def test_getOrCreateInjectorProducerHandleReturnsHandle(self):
        service, *_ = self._make_manager_service()
        controller_id = uuid.uuid4()
        link_id = uuid.uuid4()
        service._async_getControllerIdForLink = AsyncMock(return_value=controller_id)
        service._async_getOrCreateInjectorProducerHandle = AsyncMock(
            return_value="6a247316-a67b-54f8-bf6f-b24157cad18e"
        )
        request = opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(controller_id),
            link_id=str(link_id),
        )
        stream = _StubUnaryStream(request)

        await service.GetOrCreateInjectorProducerHandle(stream)

        service._async_getControllerIdForLink.assert_awaited_once_with(link_id=link_id)
        service._async_createSubstrateNodeId.assert_awaited_once_with(
            node_id=controller_id,
            controller_id=controller_id,
        )
        service._async_getOrCreateInjectorProducerHandle.assert_awaited_once_with(
            controller_id=controller_id,
            link_id=link_id,
        )
        self.assertEqual(
            stream.sent_response.producer_handle,
            "6a247316-a67b-54f8-bf6f-b24157cad18e",
        )

    async def test_getOrCreateInjectorProducerHandleRejectsMismatchedController(self):
        service, *_ = self._make_manager_service()
        request_controller_id = uuid.uuid4()
        owner_controller_id = uuid.uuid4()
        link_id = uuid.uuid4()
        service._async_getControllerIdForLink = AsyncMock(return_value=owner_controller_id)
        request = opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            controller_id=str(request_controller_id),
            link_id=str(link_id),
        )
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.GetOrCreateInjectorProducerHandle(stream)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(caught.exception.message, "link_id does not belong to controller_id.")

    async def test_injectMessageIntoLinkRejectsMissingProducerHandle(self):
        service, *_ = self._make_manager_service()
        request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
        )
        request.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        request.message.payload = b"data"
        stream = _StubUnaryStream(request)

        with self.assertRaises(GRPCError) as caught:
            await service.InjectMessageIntoLink(stream)

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(caught.exception.message, "producer_handle must be provided.")

    async def test_injectMessageIntoLinkForwardsResult(self):
        service, controller_collection, *_ = self._make_manager_service()
        service._async_injectMessageIntoLink = AsyncMock(
            return_value=opnet_types_pb2.Result(ok=False, message="inject rejected")
        )

        request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            producer_handle="prod://injector",
            message_id=_INJECT_MESSAGE_ID,
        )
        request.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        request.message.payload = b"data"
        stream = _StubUnaryStream(request)

        await service.InjectMessageIntoLink(stream)
        self.assertFalse(stream.sent_response.result.ok)
        self.assertEqual(stream.sent_response.result.message, "inject rejected")

    async def test_injectMessageIntoLinkCallsInjector(self):
        expected_producer_handle = "prod://injector"

        service, controller_collection, *_ = self._make_manager_service()
        service._async_injectMessageIntoLink = AsyncMock(
            return_value=opnet_types_pb2.Result(ok=True, message="ok")
        )

        request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            producer_handle=expected_producer_handle,
            message_id=_INJECT_MESSAGE_ID,
        )
        request.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        request.message.payload = b"hello"
        stream = _StubUnaryStream(request)

        await service.InjectMessageIntoLink(stream)

        service._async_injectMessageIntoLink.assert_awaited_once_with(
            producer_handle=expected_producer_handle,
            message_id=_INJECT_MESSAGE_ID,
            opnet_message=request.message,
        )
        self.assertTrue(stream.sent_response.result.ok)

    async def test_injectMessageIntoLinkIgnoresReturnConsumerHandle(self):
        expected_producer_handle = "prod://injector"
        service, *_ = self._make_manager_service()
        service._async_injectMessageIntoLink = AsyncMock(
            return_value=opnet_types_pb2.Result(ok=True, message="ok")
        )

        request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(service._cluster_id),
            usecase=service._usecase,
            producer_handle=expected_producer_handle,
            message_id=_INJECT_MESSAGE_ID,
        )
        request.message.payload_type.CopyFrom(
            opnet_types_pb2.OpNetPayloadType(
                serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
                type_url="type.googleapis.com/test.Message",
            )
        )
        request.message.payload = b"hello"
        stream = _StubUnaryStream(request)

        await service.InjectMessageIntoLink(stream)

        service._async_injectMessageIntoLink.assert_awaited_once_with(
            producer_handle=expected_producer_handle,
            message_id=_INJECT_MESSAGE_ID,
            opnet_message=request.message,
        )
        self.assertTrue(stream.sent_response.result.ok)



class LoggableProducerHandleTests(TestCase):
    """Only a link ref exactly as this manager builds it is logged as it is."""

    _GROUP_ID = "opnet-substrate"

    def _loggable(self, handle: str) -> str:
        return opnet_server._loggableProducerHandle(handle, groupId=self._GROUP_ID)

    def test_aWellFormedLinkRefIsLoggedVerbatim(self) -> None:
        linkRef = SubstrateConfig(
            groupId=self._GROUP_ID, managerTarget="", nodeTarget="", pendingAckMaxDurationMillis=0
        ).buildLinkRef(link_id=uuid.uuid4())
        self.assertEqual(self._loggable(linkRef), linkRef)

    def test_aMalformedBraftValueIsLoggedOnlyAsItsFingerprint(self) -> None:
        linkId = str(uuid.uuid4())
        malformed = {
            "newline": f"braft://{self._GROUP_ID}/{linkId}\nforged log line",
            "over the bound": f"braft://{self._GROUP_ID}/{linkId}{'0' * 4096}",
            "disallowed character": f"braft://{self._GROUP_ID}/{linkId[:-1]}!",
            "another group": f"braft://other-group/{linkId}",
        }
        for label, handle in malformed.items():
            with self.subTest(label):
                self.assertEqual(self._loggable(handle), secretFingerprint(handle))

    def test_aConnectionIdIsLoggedOnlyAsItsFingerprint(self) -> None:
        connectionId = str(uuid.uuid4())
        self.assertEqual(self._loggable(connectionId), secretFingerprint(connectionId))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
