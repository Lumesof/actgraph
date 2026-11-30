"""`InjectMessageIntoLink` through the real OpNet Manager, on the Flow Server fixtures.

The OpNet Manager under test is the real `OpNetManagerService`, served on a UDS
and dialled with the generated stub, over the flow schema's in-memory
PostgreSQL. Behind it sit Flow Server's fake substrate manager and node, also on
UDS, made here to answer as braft does for the calls an inject makes:

- `AddProducer` hands out a UUID connection id;
- an enqueue to a connection id that is not a UUID is INVALID_ARGUMENT
  ("connection_id must be a valid UUID", from braft's `validateUuidField`), to an
  unknown UUID NOT_FOUND ("connection_id does not exist"), and only a live
  producer connection is accepted;
- an enqueue repeating a message id its connection already accepted is
  ALREADY_EXISTS ("message_id already exists: <id>") and records nothing. The
  fake dedupes per producer connection; braft's `DeterministicQueue` dedupes
  per queue, which is the same set here because each link these tests
  enqueue to has one producer connection. Tombstone eviction (braft's "message_id already tombstoned")
  is not modelled;
- a cascading `DeleteJobId` drops the job's producer connections.

What is asserted is what the RPC's callers read: `Result(ok=False)` means the
link no longer exists (Flow Server answers FAILED_PRECONDITION, the gateway
evicts), and every other failure leaves the RPC as its own gRPC status.
"""

import hashlib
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
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.crdb.schemas.flow.db_orm_models import TabClusters
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.flow_server.tests import flow_server_test as flow_server_fixtures
from lumecode.actgraph.runtime.v1.opnet import (
    opnet_controller_grpc,
    opnet_controller_pb2,
    opnet_types_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import OpNetLinkCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import OpNetManagerService

logger = logging.getLogger(__name__)


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

_substratePb2 = flow_server_fixtures.opnet_server_module.opnet_substrate_pb2
_USECASE = "OPERATORS"
_PAYLOAD_TYPE = opnet_types_pb2.OpNetPayloadType(
    serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
    type_url="type.googleapis.com/test.Message",
)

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


def _isUuid(value: str) -> bool:
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return True


class _BraftLikeSubstrateNode(flow_server_fixtures._FakeSubstrateNodeService):
    """Flow Server's fake substrate node, answering `AddProducer` and enqueue as braft does.

    With `stallFirstEnqueue` set, the first enqueue is applied but never
    answered, as when braft commits a message and the answer is lost.
    """

    def __init__(self) -> None:
        super().__init__()
        #: Live producer connection id -> the substrate job it belongs to.
        self.liveProducers: dict[str, str] = {}
        self.enqueued: list[tuple[str, opnet_types_pb2.OpNetMessage]] = []
        #: The message id each entry of `enqueued` was stored under, in order.
        self.storedMessageIds: list[str] = []
        #: Connection id -> the message ids it has accepted.
        self.acceptedMessageIds: dict[str, set[str]] = {}
        #: Message id -> how many enqueues of it arrived, accepted or not.
        self.enqueueAttempts: dict[str, int] = {}
        self.stallFirstEnqueue = False

    async def AddProducer(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        key = (request.node_id, request.link_ref, request.port_name)
        handle = self._producerHandles.get(key)
        if handle is None:
            handle = str(uuid.uuid4())
            self._producerHandles[key] = handle
        self.liveProducers[handle] = request.job_id
        await stream.send_message(
            _substratePb2.OpNetSubstrateAddProducerResponse(
                result=self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
                producer_handle=handle,
            )
        )

    def forgetJob(self, jobId: str) -> None:
        for handle in [h for h, job in self.liveProducers.items() if job == jobId]:
            del self.liveProducers[handle]

    def _enqueueResult(self, request) -> _substratePb2.OpNetSubstrateResult:
        connectionId = request.enqueue.connection_id
        if not _isUuid(connectionId):
            return self._buildResult(
                _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT,
                "connection_id must be a valid UUID",
            )
        if connectionId not in self.liveProducers:
            return self._buildResult(
                _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
                f"connection_id does not exist: {hashlib.sha256(connectionId.encode()).hexdigest()[:8]}",
            )
        messageId = request.enqueue.message.message_id
        accepted = self.acceptedMessageIds.setdefault(connectionId, set())
        if messageId in accepted:
            return self._buildResult(
                _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                f"message_id already exists: {messageId}",
            )
        accepted.add(messageId)
        self.storedMessageIds.append(messageId)
        self.enqueued.append(
            (connectionId, opnet_types_pb2.OpNetMessage.FromString(request.enqueue.message.payload))
        )
        return self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK)

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[override]
        while True:
            request = await stream.recv_message()
            if request is None:
                break
            response = _substratePb2.OpNetSubstrateDataPlaneResponse(request_id=request.request_id)
            operation = request.WhichOneof("operation")
            if operation == "hello":
                response.hello.CopyFrom(_substratePb2.OpNetSubstrateDataPlaneHelloResponse())
            elif operation == "enqueue":
                messageId = request.enqueue.message.message_id
                self.enqueueAttempts[messageId] = self.enqueueAttempts.get(messageId, 0) + 1
                result = self._enqueueResult(request)
                if self.stallFirstEnqueue:
                    # Applied, never answered: the client's per-attempt timeout
                    # ends the attempt with its outcome unknown and it resends.
                    self.stallFirstEnqueue = False
                    logger.info("substrate node holding the answer to message_id=%s", messageId)
                    continue
                response.result.CopyFrom(result)
            else:
                response.result.CopyFrom(
                    self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
                )
            await stream.send_message(response)


class _BraftLikeSubstrateManager(flow_server_fixtures._FakeSubstrateManagerService):
    """Flow Server's fake substrate manager; a cascading `DeleteJobId` reaches `node`.

    With `createNodeIdUnavailable` set, every `CreateNodeId` answers UNAVAILABLE,
    as a manager without a quorum does.
    """

    def __init__(self, node: _BraftLikeSubstrateNode) -> None:
        super().__init__()
        self.node = node
        self.createNodeIdUnavailable = False

    def _handleDeleteJobId(self, request):
        response = super()._handleDeleteJobId(request)
        if request.cascade:
            self.node.forgetJob(request.job_id)
        return response

    def _handleCreateNodeId(self, request):
        if self.createNodeIdUnavailable:
            return _substratePb2.OpNetSubstrateCreateNodeIdResponse(
                result=self._buildResult(
                    _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
                    "substrate manager has no quorum",
                )
            )
        return super()._handleCreateNodeId(request)


class InjectMessageIntoLinkIntegrationTest(IsolatedAsyncioTestCase):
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
        self.substrateNode = _BraftLikeSubstrateNode()
        self.substrateManager = _BraftLikeSubstrateManager(self.substrateNode)
        managerPath = await self._async_serve(self.substrateManager, "substrate-manager")
        nodePath = await self._async_serve(self.substrateNode, "substrate-node")

        substrateConfig = flow_server_fixtures._buildSubstrateConfig(
            managerTarget=f"unix://{managerPath}",
            nodeTarget=f"unix://{nodePath}",
        )
        nodeCollection = OpNetNodeCollection(
            cluster_id=self.clusterId, usecase=_USECASE, substrateConfig=substrateConfig
        )
        linkCollection = OpNetLinkCollection(
            cluster_id=self.clusterId, usecase=_USECASE, substrateConfig=substrateConfig
        )
        controllerCollection = OpNetControllerCollection(
            cluster_id=self.clusterId,
            usecase=_USECASE,
            substrateConfig=substrateConfig,
            node_collection=nodeCollection,
            link_collection=linkCollection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        self.opnetManager = OpNetManagerService(
            controller_collection=controllerCollection,
            controller_session_maker=self.Session,
        )
        opnetPath = await self._async_serve(self.opnetManager, "opnet-manager")
        self.channel = Channel(path=opnetPath)
        self.stub = opnet_controller_grpc.OpNetManagerServiceStub(self.channel)

    async def asyncTearDown(self) -> None:
        self.channel.close()
        for server in reversed(self._servers):
            server.close()
            await server.wait_closed()
        for path in self._socketPaths:
            if os.path.exists(path):
                os.unlink(path)
        await self.engine.dispose()

    async def _async_serve(self, service, label: str) -> str:
        path = os.path.join(tempfile.gettempdir(), f"inject-{label}-{uuid.uuid4().hex}.sock")
        server = Server([service])
        await NetTarget.parseTarget(path).withUdsMode(0o666).async_bindGrpclibServer(server)
        self._servers.append(server)
        self._socketPaths.append(path)
        return path

    async def _async_createControllerWithLink(self) -> tuple[str, str, str]:
        """Return `(controller_id, link_id, link_ref)` for one fresh controller and link."""
        controller = await self.stub.CreateController(
            opnet_controller_pb2.OpNetCreateControllerRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                name=f"controller-{uuid.uuid4().hex[:8]}",
            )
        )
        links = await self.stub.CreateLinks(
            opnet_controller_pb2.OpNetCreateLinksRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                links=[
                    opnet_controller_pb2.OpNetLinkCreateSpec(
                        controller_id=controller.controller_id,
                        link_name="injector",
                        payload_type=_PAYLOAD_TYPE.SerializeToString(),
                        queue_kind=opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD,
                    )
                ],
            )
        )
        (result,) = links.results
        self.assertEqual(result.status, opnet_controller_pb2.CREATED, result.message)
        self.assertTrue(result.link_ref.startswith("braft://"), result.link_ref)
        return controller.controller_id, result.link_id, result.link_ref

    async def _async_inject(
        self, producerHandle: str, payload: bytes, messageId: str | None = None
    ) -> opnet_types_pb2.Result:
        """Inject `payload`; `messageId` None sends a fresh uuid4 string, as callers do."""
        request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(self.clusterId),
            usecase=_USECASE,
            producer_handle=producerHandle,
            message_id=str(uuid.uuid4()) if messageId is None else messageId,
        )
        request.message.payload_type.CopyFrom(_PAYLOAD_TYPE)
        request.message.payload = payload
        response = await self.stub.InjectMessageIntoLink(request)
        return response.result

    async def test_theMessageIsStoredUnderTheIdTheCallerSent(self) -> None:
        _controllerId, _linkId, linkRef = await self._async_createControllerWithLink()
        messageId = str(uuid.uuid4())

        accepted = await self._async_inject(linkRef, b"chosen-id", messageId=messageId)

        self.assertTrue(accepted.ok, accepted.message)
        self.assertEqual(self.substrateNode.storedMessageIds, [messageId])
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"chosen-id"])

    async def test_anIdTheSubstrateAlreadyStoredIsAnsweredOkAndStoredOnce(self) -> None:
        # What the gateway sends for a repeated idempotency key, and what Flow
        # Server's InjectMessage retry resends: the same id, in a new RPC.
        _controllerId, _linkId, linkRef = await self._async_createControllerWithLink()
        messageId = str(uuid.uuid4())

        first = await self._async_inject(linkRef, b"first-write", messageId=messageId)
        repeated = await self._async_inject(linkRef, b"second-write", messageId=messageId)

        self.assertTrue(first.ok, first.message)
        self.assertTrue(repeated.ok, repeated.message)
        # Both reached the substrate; it refused the second ALREADY_EXISTS
        # and kept the first write.
        self.assertEqual(self.substrateNode.enqueueAttempts, {messageId: 2})
        self.assertEqual(self.substrateNode.storedMessageIds, [messageId])
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"first-write"])

    async def test_aMissingMessageIdFailsTheRpcInvalidArgument(self) -> None:
        _controllerId, _linkId, linkRef = await self._async_createControllerWithLink()

        for absent in ("", "   "):
            with self.subTest(messageId=absent):
                with self.assertRaises(GRPCError) as caught:
                    await self._async_inject(linkRef, b"no-id", messageId=absent)
                self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
                self.assertEqual(caught.exception.message, "message_id must be provided.")
        self.assertEqual(self.substrateNode.enqueueAttempts, {})

    async def test_aMalformedMessageIdFailsTheRpcInvalidArgument(self) -> None:
        _controllerId, _linkId, linkRef = await self._async_createControllerWithLink()
        valid = uuid.uuid4()
        # Each of these `uuid.UUID` parses or nearly does; braft's
        # `validateUuidField` refuses them all.
        malformed = [
            valid.hex,
            f"{{{valid}}}",
            f"urn:uuid:{valid}",
            str(valid)[:-1],
            f"{str(valid)[:-1]}g",
            str(valid).replace("-", "_"),
            "not-a-uuid",
        ]
        for messageId in malformed:
            with self.subTest(messageId=messageId):
                with self.assertRaises(GRPCError) as caught:
                    await self._async_inject(linkRef, b"bad-id", messageId=messageId)
                self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
                self.assertEqual(
                    caught.exception.message, "message_id must be a UUID string (8-4-4-4-12 hex)."
                )
        self.assertEqual(self.substrateNode.enqueueAttempts, {})

        # Upper-case hex and surrounding whitespace are braft's shape once stripped.
        upper = str(uuid.uuid4()).upper()
        accepted = await self._async_inject(linkRef, b"upper-id", messageId=f" {upper} ")
        self.assertTrue(accepted.ok, accepted.message)
        self.assertEqual(self.substrateNode.storedMessageIds, [upper])

    async def test_injectAfterTeardownReportsTheLinkGone(self) -> None:
        controllerId, _linkId, linkRef = await self._async_createControllerWithLink()

        accepted = await self._async_inject(linkRef, b"before-teardown")
        self.assertTrue(accepted.ok, accepted.message)
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"before-teardown"])

        await self.stub.DestroyControllerResources(
            opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                controller_id=controllerId,
            )
        )
        self.assertEqual(self.substrateNode.liveProducers, {})

        refused = await self._async_inject(linkRef, b"after-teardown")
        self.assertFalse(refused.ok)
        self.assertEqual(refused.message, "link no longer exists")
        self.assertEqual(len(self.substrateNode.enqueued), 1)

    async def test_anEnqueueWhoseAnswerIsLostIsConfirmedByTheResendsAlreadyExists(self) -> None:
        _controllerId, _linkId, linkRef = await self._async_createControllerWithLink()
        self.substrateNode.stallFirstEnqueue = True

        accepted = await self._async_inject(linkRef, b"answer-lost")

        self.assertTrue(accepted.ok, accepted.message)
        # Sent at least twice under one message id, stored once. The first
        # attempt ends on the client's 5 s per-attempt timeout; a loaded runner
        # may cost the resend a further attempt, each answered ALREADY_EXISTS.
        (attempts,) = self.substrateNode.enqueueAttempts.values()
        self.assertGreaterEqual(attempts, 2)
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"answer-lost"])

    async def test_substrateOutageAtCreateNodeIdFailsTheRpcUnavailable(self) -> None:
        _controllerId, _linkId, linkRef = await self._async_createControllerWithLink()
        self.substrateManager.createNodeIdUnavailable = True

        with self.assertRaises(GRPCError) as caught:
            await self._async_inject(linkRef, b"during-outage")

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertEqual(
            caught.exception.message, "substrate manager retries exhausted during CreateNodeId."
        )
        self.assertEqual(self.substrateNode.enqueued, [])

        self.substrateManager.createNodeIdUnavailable = False
        recovered = await self._async_inject(linkRef, b"after-outage")
        self.assertTrue(recovered.ok, recovered.message)

    async def test_bareUuidHandlePassesThroughToTheSubstrate(self) -> None:
        controllerId, linkId, _linkRef = await self._async_createControllerWithLink()
        handle = await self.stub.GetOrCreateInjectorProducerHandle(
            opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                controller_id=controllerId,
                link_id=linkId,
            )
        )
        connectionId = handle.producer_handle
        self.assertTrue(_isUuid(connectionId), connectionId)

        accepted = await self._async_inject(connectionId, b"by-connection-id")
        self.assertTrue(accepted.ok, accepted.message)
        self.assertEqual(
            [(c, m.payload) for c, m in self.substrateNode.enqueued],
            [(connectionId, b"by-connection-id")],
        )

        # An unknown connection id reaches the substrate too, whose NOT_FOUND
        # is the rejection.
        unknownId = str(uuid.uuid4())
        refused = await self._async_inject(unknownId, b"to-nobody")
        self.assertFalse(refused.ok)
        self.assertEqual(refused.message, f"connection_id does not exist: {hashlib.sha256(unknownId.encode()).hexdigest()[:8]}")

    async def test_noLogRecordCarriesTheInjectorConnectionId(self) -> None:
        """A producer handle that is a connection ID is a capability: inject by
        it, and by the link ref it backs, and no record at any level (message,
        logging context or attrs) holds it, only its fingerprint (substrate
        design §16)."""
        controllerId, linkId, linkRef = await self._async_createControllerWithLink()
        handle = await self.stub.GetOrCreateInjectorProducerHandle(
            opnet_controller_pb2.OpNetGetOrCreateInjectorProducerHandleRequest(
                cluster_id=str(self.clusterId),
                usecase=_USECASE,
                controller_id=controllerId,
                link_id=linkId,
            )
        )
        connectionId = handle.producer_handle
        self.assertTrue(_isUuid(connectionId), connectionId)

        capture = _CaptureHandler()
        lumecodeLogger = logging.getLogger("lumecode")
        previousLevel = lumecodeLogger.level
        lumecodeLogger.addHandler(capture)
        lumecodeLogger.setLevel(logging.DEBUG)
        try:
            byConnectionId = await self._async_inject(connectionId, b"by-connection-id")
            byLinkRef = await self._async_inject(linkRef, b"by-link-ref")
        finally:
            lumecodeLogger.removeHandler(capture)
            lumecodeLogger.setLevel(previousLevel)
        self.assertTrue(byConnectionId.ok, byConnectionId.message)
        self.assertTrue(byLinkRef.ok, byLinkRef.message)

        fingerprint = hashlib.sha256(connectionId.encode()).hexdigest()[:8]
        injectRecords = [
            record
            for record in capture.records
            if record.__dict__.get(lumesof_logging.RPC_METHOD) == "InjectMessageIntoLink"
        ]
        self.assertTrue(injectRecords, "no InjectMessageIntoLink record was captured")
        self.assertIn(fingerprint, [record.__dict__.get(lumesof_logging.LUMESOF_LINK_REF) for record in injectRecords])
        # A link ref is not a secret and is logged as it is.
        self.assertIn(linkRef, [record.__dict__.get(lumesof_logging.LUMESOF_LINK_REF) for record in injectRecords])
        for record in capture.records:
            self.assertNotIn(connectionId, record.getMessage(), record.__dict__.get(lumesof_logging.EVENT))
            for key, value in record.__dict__.items():
                self.assertNotIn(connectionId, repr(value), f"{key} of {record.__dict__.get(lumesof_logging.EVENT)}")

    async def test_linkRefOfAnotherGroupFailsTheRpcInvalidArgument(self) -> None:
        _controllerId, linkId, linkRef = await self._async_createControllerWithLink()
        otherGroupRef = f"braft://other-{uuid.uuid4().hex[:8]}/{linkId}"
        self.assertNotEqual(otherGroupRef, linkRef)

        with self.assertRaises(GRPCError) as caught:
            await self._async_inject(otherGroupRef, b"to-another-group")

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(
            caught.exception.message, "producer_handle is not a link ref of this OpNet manager"
        )
        self.assertEqual(self.substrateNode.enqueued, [])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
