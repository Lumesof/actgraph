"""Call links through the real OpNet Manager and controller (substrate design §15.1).

Flow Server sends each call edge in `CreateLinks` as a link of class `CALL`, its
CALL and SERVICE ports bound to it in `CreateNodes`; the OpNet server creates no
queue for it. Once every node of the job exists, `RegisterCallLinks` carries one
registration per call edge from Flow Server's DAG (callee operator, SERVICE port,
caller operators); the OpNet server derives the namespaces from the operator
names, registers each call link with the substrate and records its callee on the
link's `tab_links` row. `Connect` then returns each CALL port as a producer
binding on its call link's call queue and each SERVICE port as a consumer binding
on its own call queue (sidecar design §13.1, §13.3), from that row alone.

The OpNet Manager and controller services are the real ones, served on UDS over
the flow schema's in-memory PostgreSQL. Behind them sit Flow Server's fake
substrate manager and node on UDS. The fake's `RegisterCallLink` follows the
Promise state design's §5 rules (namespaces must exist; idempotent on the call
link; a differing repeat is FAILED_PRECONDITION); the substrate serves it from
plan PR 12 (U1).
"""

import logging
import os
import tempfile
import unittest
import uuid
from unittest import IsolatedAsyncioTestCase

from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.crdb.schemas.flow.db_orm_models import TabClusters, TabLinks
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.flow_server.tests import flow_server_test as flow_server_fixtures
from lumecode.actgraph.runtime.v1.opnet import (
    opnet_controller_grpc,
    opnet_controller_pb2,
    opnet_types_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    _deriveDeterministicCapabilityId,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import OpNetLinkCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import (
    OpNetControllerService,
    OpNetManagerService,
)

logger = logging.getLogger(__name__)

_USECASE = "OPERATORS"
_PAYLOAD_TYPE = opnet_types_pb2.OpNetPayloadType(
    serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
    type_url="type.googleapis.com/test.Message",
)
_PENDING_ACK_MAX_DURATION_MILLIS = 60_000

_TEST_CI: InmemoryDevClusterFlowDb | None = None


def setUpModule() -> None:
    global _TEST_CI
    logger.info("Starting in-memory Flow DB")
    _TEST_CI = InmemoryDevClusterFlowDb()
    logger.info("In-memory Flow DB started")


def tearDownModule() -> None:
    global _TEST_CI
    try:
        if _TEST_CI is not None:
            _TEST_CI.tearDown()
    finally:
        _TEST_CI = None


def _expectedCallQueueId(*, controllerId: str, calleeNamespaceId: str, servicePort: str) -> str:
    """The call queue id as Promise state design §6 writes it."""
    return _deriveDeterministicCapabilityId(
        "promise_call_queue_v1",
        f"job_id={controllerId}|namespace_id={calleeNamespaceId}|service_port={servicePort}",
    )


class OpNetCallLinkIntegrationTest(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )
        if _TEST_CI is None:
            raise RuntimeError("Test DB was not initialized in setUpModule.")
        cls.testCi = _TEST_CI

    async def asyncSetUp(self) -> None:
        self.clusterId = uuid.uuid4()
        self.engine = create_async_engine(
            self.testCi.getSqlAlchemyDialectUrl(),
            async_creator=self.testCi.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabClusters).values(id=self.clusterId, name=f"cluster-{self.clusterId.hex[:8]}")
            )

        self._servers: list[Server] = []
        self._socketPaths: list[str] = []
        self._channels: list[Channel] = []
        self.substrateManager = flow_server_fixtures._FakeSubstrateManagerService()
        self.substrateNode = flow_server_fixtures._FakeSubstrateNodeService()
        managerPath = await self._async_serve(self.substrateManager, "substrate-manager")
        nodePath = await self._async_serve(self.substrateNode, "substrate-node")

        self.substrateConfig = flow_server_fixtures._buildSubstrateConfig(
            managerTarget=f"unix://{managerPath}",
            nodeTarget=f"unix://{nodePath}",
            pendingAckMaxDurationMillis=_PENDING_ACK_MAX_DURATION_MILLIS,
        )
        nodeCollection = OpNetNodeCollection(
            cluster_id=self.clusterId, usecase=_USECASE, substrateConfig=self.substrateConfig
        )
        linkCollection = OpNetLinkCollection(
            cluster_id=self.clusterId, usecase=_USECASE, substrateConfig=self.substrateConfig
        )
        self.controllerCollection = OpNetControllerCollection(
            cluster_id=self.clusterId,
            usecase=_USECASE,
            substrateConfig=self.substrateConfig,
            node_collection=nodeCollection,
            link_collection=linkCollection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        opnetManager = OpNetManagerService(
            controller_collection=self.controllerCollection,
            controller_session_maker=self.Session,
        )
        opnetController = OpNetControllerService(
            controller_collection=self.controllerCollection,
            link_collection=linkCollection,
            node_session_maker=self.Session,
            manager_service=opnetManager,
        )
        self.manager = opnet_controller_grpc.OpNetManagerServiceStub(
            self._dial(await self._async_serve(opnetManager, "opnet-manager"))
        )
        self.controller = opnet_controller_grpc.OpNetControllerStub(
            self._dial(await self._async_serve(opnetController, "opnet-controller"))
        )
        self.nodeBindTokens: dict[str, str] = {}

    async def asyncTearDown(self) -> None:
        for channel in self._channels:
            channel.close()
        for server in reversed(self._servers):
            server.close()
            await server.wait_closed()
        for path in self._socketPaths:
            if os.path.exists(path):
                os.unlink(path)
        await self.controllerCollection.async_close()
        await self.engine.dispose()

    def _dial(self, path: str) -> Channel:
        channel = Channel(path=path)
        self._channels.append(channel)
        return channel

    async def _async_serve(self, service, label: str) -> str:
        path = os.path.join(tempfile.gettempdir(), f"call-link-{label}-{uuid.uuid4().hex}.sock")
        server = Server([service])
        await NetTarget.parseTarget(path).withUdsMode(0o666).async_bindGrpclibServer(server)
        self._servers.append(server)
        self._socketPaths.append(path)
        return path

    async def _async_createController(self) -> str:
        response = await self.manager.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                name=f"controller-{uuid.uuid4().hex[:8]}",
            )
        )
        return response.controller_id

    async def _async_createLinks(
        self, controllerId: str, links: list[tuple[str, int]]
    ) -> dict[str, opnet_controller_pb2.OpNetCreateLinkResult]:
        response = await self.manager.CreateLinks(
            opnet_controller_pb2.OpNetCreateLinksRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                links=[
                    opnet_controller_pb2.OpNetLinkCreateSpec(
                        controller_id=controllerId,
                        link_name=linkName,
                        payload_type=_PAYLOAD_TYPE.SerializeToString(),
                        queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
                        link_class=linkClass,
                    )
                    for linkName, linkClass in links
                ],
            )
        )
        return {result.link_name: result for result in response.results}

    async def _async_createNode(
        self,
        controllerId: str,
        operatorName: str,
        ports: list[tuple[str, str, str]],
    ) -> str:
        """Create one replica of `operatorName`; `ports` are (name, kind, link_id)."""
        response = await self.manager.CreateNodes(
            opnet_controller_pb2.OpNetCreateNodesRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                nodes=[
                    opnet_controller_pb2.OpNetNodeCreateSpec(
                        controller_id=controllerId,
                        name=f"{operatorName}-{uuid.uuid4().hex[:6]}",
                        logical_operator_name=operatorName,
                        ports=[
                            opnet_controller_pb2.OpNetPortCreateSpec(
                                name=portName,
                                kind=portKind,
                                payload_type=_PAYLOAD_TYPE.SerializeToString(),
                                link_id=linkId,
                            )
                            for portName, portKind, linkId in ports
                        ],
                    )
                ],
            )
        )
        (nodeId,) = response.node_ids
        (issued,) = response.node_bind_tokens
        self.assertEqual(issued.node_id, nodeId)
        # Connect is refused without the node's own token (substrate design §16).
        self.nodeBindTokens[nodeId] = issued.node_bind_token
        return nodeId

    def _registrationRequest(
        self, controllerId: str, callLinks: list[tuple[str, str, str, list[str]]]
    ) -> opnet_controller_pb2.OpNetRegisterCallLinksRequest:
        """`callLinks` are (link name, callee operator, service port, caller operators), as Flow Server sends them."""
        return opnet_controller_pb2.OpNetRegisterCallLinksRequest(
            cluster_id=str(self.clusterId),
            usecase=_USECASE,
            controller_id=controllerId,
            call_links=[
                opnet_controller_pb2.OpNetCallLinkRegistration(
                    link_name=linkName,
                    callee_operator=calleeOperator,
                    service_port=servicePort,
                    caller_operators=callerOperators,
                )
                for linkName, calleeOperator, servicePort, callerOperators in callLinks
            ],
        )

    async def _async_registerCallLinks(
        self, controllerId: str, callLinks: list[tuple[str, str, str, list[str]]] | None = None
    ) -> None:
        """Register the call job's two call links, or `callLinks`."""
        await self.manager.RegisterCallLinks(
            self._registrationRequest(
                controllerId,
                callLinks
                if callLinks is not None
                else [("call-a", "tool", "serve", ["entry", "sink"]), ("call-b", "entry", "answer", ["tool"])],
            )
        )

    async def _async_recordedCallee(self, controllerId: str, linkName: str) -> tuple[str | None, str | None]:
        async with self.Session() as session:
            row = (
                await session.execute(
                    select(TabLinks.callee_operator, TabLinks.service_port).where(
                        TabLinks.controller_id == uuid.UUID(controllerId), TabLinks.link_name == linkName
                    )
                )
            ).one()
        return tuple(row)

    async def _async_deleteNode(self, nodeId: str) -> None:
        await self.manager.DeleteNodes(
            opnet_controller_pb2.OpNetDeleteNodesRequest(
                cluster_id=str(self.clusterId), usecase=_USECASE, node_ids=[nodeId]
            )
        )

    async def _async_buildCallJob(self) -> dict[str, object]:
        """A job whose operators call each other.

        entry and sink both call tool.serve through "call-a"; tool calls
        entry.answer through "call-b" (a call cycle). entry also produces the
        regular link "data". entry has two replicas.
        """
        controllerId = await self._async_createController()
        links = await self._async_createLinks(
            controllerId,
            [
                ("call-a", opnet_controller_pb2.OPNET_LINK_CLASS_CALL),
                ("call-b", opnet_controller_pb2.OPNET_LINK_CLASS_CALL),
                ("data", opnet_controller_pb2.OPNET_LINK_CLASS_REGULAR),
            ],
        )
        callA, callB, data = links["call-a"].link_id, links["call-b"].link_id, links["data"].link_id
        entryPorts = [("lookup", "CALL", callA), ("answer", "SERVICE", callB), ("out", "EGRESS", data)]
        nodes = {
            "entry": [
                await self._async_createNode(controllerId, "entry", entryPorts),
                await self._async_createNode(controllerId, "entry", entryPorts),
            ],
            "sink": [await self._async_createNode(controllerId, "sink", [("lookup", "CALL", callA)])],
            "tool": [
                await self._async_createNode(
                    controllerId, "tool", [("serve", "SERVICE", callA), ("ask", "CALL", callB)]
                )
            ],
        }
        return {"controllerId": controllerId, "links": links, "nodes": nodes}

    def _namespaceId(self, controllerId: str, operatorName: str) -> str:
        return str(uuid.uuid5(uuid.UUID(controllerId), operatorName))

    async def test_createLinksKeepsACallLinkWithoutAQueue(self) -> None:
        controllerId = await self._async_createController()

        links = await self._async_createLinks(
            controllerId,
            [
                ("call-a", opnet_controller_pb2.OPNET_LINK_CLASS_CALL),
                ("data", opnet_controller_pb2.OPNET_LINK_CLASS_REGULAR),
            ],
        )
        repeated = await self._async_createLinks(
            controllerId, [("call-a", opnet_controller_pb2.OPNET_LINK_CLASS_CALL)]
        )

        self.assertEqual(links["call-a"].status, opnet_controller_pb2.CREATED, links["call-a"].message)
        self.assertEqual(links["call-a"].link_class, opnet_controller_pb2.OPNET_LINK_CLASS_CALL)
        self.assertEqual(links["call-a"].link_ref, "")
        self.assertEqual(repeated["call-a"].status, opnet_controller_pb2.ALREADY_EXISTS)
        self.assertEqual(repeated["call-a"].link_id, links["call-a"].link_id)
        # A repeat is keyed on the stored class: a REGULAR request for the
        # call link's name still gets no queue and no link ref.
        asRegular = await self._async_createLinks(
            controllerId, [("call-a", opnet_controller_pb2.OPNET_LINK_CLASS_REGULAR)]
        )
        self.assertEqual(asRegular["call-a"].status, opnet_controller_pb2.ALREADY_EXISTS)
        self.assertEqual(asRegular["call-a"].link_ref, "")
        self.assertEqual(asRegular["call-a"].link_class, opnet_controller_pb2.OPNET_LINK_CLASS_CALL)
        self.assertEqual(
            self.substrateManager._queueKeys, {(controllerId, links["data"].link_id)}
        )

    async def test_registerCallLinksRegistersEachCallLinkOnceWithItsNamespaces(self) -> None:
        job = await self._async_buildCallJob()
        controllerId = job["controllerId"]
        self.assertEqual(await self._async_recordedCallee(controllerId, "call-a"), (None, None))

        await self._async_registerCallLinks(controllerId)

        registered = {
            request.call_link: request for request in self.substrateManager.registerCallLinkRequests
        }
        self.assertEqual(len(self.substrateManager.registerCallLinkRequests), 2)
        self.assertEqual(set(registered), {"call-a", "call-b"})
        callA, callB = registered["call-a"], registered["call-b"]
        self.assertEqual(callA.job_id, controllerId)
        self.assertEqual(callA.service_port, "serve")
        self.assertEqual(callA.callee_namespace_id, self._namespaceId(controllerId, "tool"))
        self.assertEqual(
            list(callA.producer_namespace_ids),
            sorted([self._namespaceId(controllerId, "entry"), self._namespaceId(controllerId, "sink")]),
        )
        self.assertEqual(callA.pending_ack_max_duration_millis, _PENDING_ACK_MAX_DURATION_MILLIS)
        self.assertEqual(callB.service_port, "answer")
        self.assertEqual(callB.callee_namespace_id, self._namespaceId(controllerId, "entry"))
        self.assertEqual(list(callB.producer_namespace_ids), [self._namespaceId(controllerId, "tool")])
        self.assertEqual(await self._async_recordedCallee(controllerId, "call-a"), ("tool", "serve"))
        self.assertEqual(await self._async_recordedCallee(controllerId, "call-b"), ("entry", "answer"))
        self.assertEqual(await self._async_recordedCallee(controllerId, "data"), (None, None))

        # A retried StartJob after a caller lost its only node sends the same
        # registrations: they come from the DAG, not from the live nodes.
        callLinksBefore = dict(self.substrateManager.callLinks)
        await self._async_deleteNode(job["nodes"]["sink"][0])
        await self._async_registerCallLinks(controllerId)
        self.assertEqual(len(self.substrateManager.registerCallLinkRequests), 4)
        self.assertEqual(
            [request.SerializeToString() for request in self.substrateManager.registerCallLinkRequests[2:]],
            [request.SerializeToString() for request in self.substrateManager.registerCallLinkRequests[:2]],
        )
        self.assertEqual(self.substrateManager.callLinks, callLinksBefore)

    async def test_registerCallLinksRefusesARegistrationThatDiffersFromTheRecordedOne(self) -> None:
        job = await self._async_buildCallJob()
        controllerId = job["controllerId"]
        await self._async_registerCallLinks(controllerId)
        requestCount = len(self.substrateManager.registerCallLinkRequests)

        cases = (
            # Another callee than the recorded one: refused before the substrate.
            ([("call-a", "entry", "answer", ["entry", "sink"])], 'is registered to tool.serve, not entry.answer', 0),
            # Other producers: the substrate refuses the differing repeat.
            ([("call-a", "tool", "serve", ["entry"])], "is registered with different fields", 1),
            # Not a call link of this controller.
            ([("data", "tool", "serve", ["entry"])], 'Link "data" is not a call link', 0),
        )
        for callLinks, message, substrateCalls in cases:
            with self.subTest(message=message):
                with self.assertRaises(GRPCError) as refused:
                    await self._async_registerCallLinks(controllerId, callLinks)
                self.assertEqual(refused.exception.status, Status.FAILED_PRECONDITION)
                self.assertIn(message, refused.exception.message)
                self.assertEqual(
                    len(self.substrateManager.registerCallLinkRequests), requestCount + substrateCalls
                )
                requestCount = len(self.substrateManager.registerCallLinkRequests)
        self.assertEqual(await self._async_recordedCallee(controllerId, "call-a"), ("tool", "serve"))

    async def test_registerCallLinksAnswersUnavailableOnADatabaseError(self) -> None:
        job = await self._async_buildCallJob()
        controllerId = job["controllerId"]

        async def _async_readOnlyConnection():
            connection = await self.testCi.async_getAsyncPgConn()
            await connection.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            return connection

        readOnlyEngine = create_async_engine(
            self.testCi.getSqlAlchemyDialectUrl(),
            async_creator=_async_readOnlyConnection,
            poolclass=NullPool,
        )
        try:
            # The same manager over a database that refuses writes: recording
            # the registration fails with a DBAPIError.
            readOnlyManager = OpNetManagerService(
                controller_collection=self.controllerCollection,
                controller_session_maker=async_sessionmaker(
                    readOnlyEngine, expire_on_commit=False, class_=AsyncSession
                ),
            )
            with self.assertRaises(GRPCError) as unavailable:
                await readOnlyManager.async_registerCallLinks(
                    self._registrationRequest(controllerId, [("call-a", "tool", "serve", ["entry", "sink"])])
                )
        finally:
            await readOnlyEngine.dispose()

        self.assertEqual(unavailable.exception.status, Status.UNAVAILABLE)
        self.assertEqual(await self._async_recordedCallee(controllerId, "call-a"), (None, None))
        # The retry, on a working database, registers again (the substrate
        # accepts the identical repeat) and records the callee.
        await self._async_registerCallLinks(controllerId)
        self.assertEqual(await self._async_recordedCallee(controllerId, "call-a"), ("tool", "serve"))

    async def test_connectAnswersUnavailableOnADatabaseErrorResolvingCallQueues(self) -> None:
        job = await self._async_buildCallJob()
        controllerId = job["controllerId"]
        await self._async_registerCallLinks(controllerId)

        async def _async_brokenSchemaConnection():
            # A read on this connection finds no Flow tables: every query is a
            # real DBAPIError (ProgrammingError), as a broken session would be.
            connection = await self.testCi.async_getAsyncPgConn()
            await connection.execute("SET search_path TO pg_catalog_missing")
            return connection

        brokenEngine = create_async_engine(
            self.testCi.getSqlAlchemyDialectUrl(),
            async_creator=_async_brokenSchemaConnection,
            poolclass=NullPool,
        )
        try:
            # The node collection reads the node's ports on the working
            # database; only the call-queue lookup runs on the broken one.
            brokenManager = OpNetManagerService(
                controller_collection=self.controllerCollection,
                controller_session_maker=async_sessionmaker(
                    brokenEngine, expire_on_commit=False, class_=AsyncSession
                ),
            )
            controller = opnet_controller_grpc.OpNetControllerStub(
                self._dial(
                    await self._async_serve(
                        OpNetControllerService(
                            controller_collection=self.controllerCollection,
                            link_collection=OpNetLinkCollection(
                                cluster_id=self.clusterId, usecase=_USECASE, substrateConfig=self.substrateConfig
                            ),
                            node_session_maker=self.Session,
                            manager_service=brokenManager,
                        ),
                        "broken-controller",
                    )
                )
            )
            nodeId = job["nodes"]["sink"][0]
            request = opnet_controller_pb2.OpNetConnectionRequest(
                node_id=nodeId, node_bind_token=self.nodeBindTokens[nodeId]
            )
            request.ports.add(
                port_name="lookup", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.CALL
            )
            with self.assertRaises(GRPCError) as unavailable:
                await controller.Connect(request)
        finally:
            await brokenEngine.dispose()

        self.assertEqual(unavailable.exception.status, Status.UNAVAILABLE)
        self.assertEqual(unavailable.exception.message, "database unavailable resolving call queues.")

    async def test_connectOfACallPortNeedsNoCalleeNodeAndWaitsForRegistration(self) -> None:
        job = await self._async_buildCallJob()
        controllerId = job["controllerId"]

        def _entryConnect() -> opnet_controller_pb2.OpNetConnectionRequest:
            nodeId = job["nodes"]["entry"][0]
            request = opnet_controller_pb2.OpNetConnectionRequest(
                node_id=nodeId, node_bind_token=self.nodeBindTokens[nodeId]
            )
            request.ports.add(
                port_name="lookup", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.CALL
            )
            request.ports.add(
                port_name="answer", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.SERVICE
            )
            request.ports.add(
                port_name="out", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.EGRESS
            )
            return request

        # Before RegisterCallLinks the call queue does not exist yet: a
        # retryable refusal.
        with self.assertRaises(GRPCError) as notYet:
            await self.controller.Connect(_entryConnect())
        self.assertEqual(notYet.exception.status, Status.UNAVAILABLE)
        self.assertEqual(notYet.exception.message, 'Call link "call-a" is not registered yet.')

        await self._async_registerCallLinks(controllerId)
        # The callee loses its only node, as while its replica is replaced.
        await self._async_deleteNode(job["nodes"]["tool"][0])

        response = await self.controller.Connect(_entryConnect())

        lookup = next(connection for connection in response.connections if connection.port_name == "lookup")
        self.assertEqual(
            lookup.link_ref,
            f"braft://{self.substrateConfig.groupId}/"
            + _expectedCallQueueId(
                controllerId=controllerId,
                calleeNamespaceId=self._namespaceId(controllerId, "tool"),
                servicePort="serve",
            ),
        )
        self.assertEqual(lookup.port_type, opnet_types_pb2.OpNetPort.CALL)

    async def test_connectBindsCallAndServicePortsToTheirCallQueues(self) -> None:
        job = await self._async_buildCallJob()
        controllerId = job["controllerId"]
        await self._async_registerCallLinks(controllerId)
        callQueueOfTool = _expectedCallQueueId(
            controllerId=controllerId,
            calleeNamespaceId=self._namespaceId(controllerId, "tool"),
            servicePort="serve",
        )
        callQueueOfEntry = _expectedCallQueueId(
            controllerId=controllerId,
            calleeNamespaceId=self._namespaceId(controllerId, "entry"),
            servicePort="answer",
        )

        entryConnect = opnet_controller_pb2.OpNetConnectionRequest(
            node_id=job["nodes"]["entry"][1],
            node_bind_token=self.nodeBindTokens[job["nodes"]["entry"][1]],
        )
        entryConnect.ports.add(port_name="lookup", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.CALL)
        entryConnect.ports.add(
            port_name="answer", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.SERVICE
        )
        entryConnect.ports.add(port_name="out", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.EGRESS)
        entryResponse = await self.controller.Connect(entryConnect)

        toolConnect = opnet_controller_pb2.OpNetConnectionRequest(
            node_id=job["nodes"]["tool"][0],
            node_bind_token=self.nodeBindTokens[job["nodes"]["tool"][0]],
        )
        toolConnect.ports.add(
            port_name="serve", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.SERVICE
        )
        toolConnect.ports.add(port_name="ask", payload_type=_PAYLOAD_TYPE, port_type=opnet_types_pb2.OpNetPort.CALL)
        toolResponse = await self.controller.Connect(toolConnect)

        def _byPort(response) -> dict[str, tuple[str, int]]:
            return {
                connection.port_name: (connection.link_ref, connection.port_type)
                for connection in response.connections
                if not connection.port_name.startswith("__")
            }

        groupRef = f"braft://{self.substrateConfig.groupId}"
        self.assertEqual(
            _byPort(entryResponse),
            {
                # A producer binding on tool's SERVICE port's call queue.
                "lookup": (f"{groupRef}/{callQueueOfTool}", opnet_types_pb2.OpNetPort.CALL),
                # A consumer binding on entry's own SERVICE port's call queue.
                "answer": (f"{groupRef}/{callQueueOfEntry}", opnet_types_pb2.OpNetPort.SERVICE),
                "out": (f"{groupRef}/{job['links']['data'].link_id}", opnet_types_pb2.OpNetPort.EGRESS),
            },
        )
        self.assertEqual(
            _byPort(toolResponse),
            {
                "serve": (f"{groupRef}/{callQueueOfTool}", opnet_types_pb2.OpNetPort.SERVICE),
                "ask": (f"{groupRef}/{callQueueOfEntry}", opnet_types_pb2.OpNetPort.CALL),
            },
        )


if __name__ == "__main__":
    unittest.main()
