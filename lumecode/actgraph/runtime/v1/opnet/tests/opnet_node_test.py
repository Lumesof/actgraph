import asyncio
import logging
import random
import unittest
import uuid

from unittest import IsolatedAsyncioTestCase, mock

from sqlalchemy import delete, insert, select, func, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.exc import IntegrityError

from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.crdb.schemas.flow.db_orm_models import (
    TabClusters,
    TabControllers,
    TabLinks,
    TabNodes,
    TabPorts,
    t_join_port_link_bindings,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_error import OpNetError, OpNetErrorCode
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import (
    OpNetNode,
    OpNetNodeCollection,
    PortInfo,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig

JoinPortLinkBindings = t_join_port_link_bindings

logger = logging.getLogger(__name__)

USECASE = "OPERATORS"
ALT_USECASE = "VIRTUAL_MACHINES"
_BRAFT_GROUP_ID = "opnet-substrate-test"


class OpNetNodeTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

        logger.info("Starting in-memory OpNet DB")
        cls.test_ci = InmemoryDevClusterFlowDb()
        logger.info("In-memory OpNet DB started")

    @classmethod
    def tearDownClass(cls):
        logger.info("Stopping in-memory OpNet DB")
        try:
            pass
        finally:
            cls.test_ci.tearDown()
            logger.info("In-memory OpNet DB stopped")

    async def asyncSetUp(self):
        self.cluster_id = uuid.uuid4()
        self.engine = create_async_engine(
            self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            async_creator=self.__class__.test_ci.async_getAsyncPgConn,
            pool_pre_ping=True,
            poolclass=NullPool,
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)

        await self._asyncSeedCluster(self.cluster_id, f"cluster-{self.cluster_id.hex[:8]}")

        self.controller_a = uuid.uuid4()
        self.controller_b = uuid.uuid4()
        self.controller_other = uuid.uuid4()
        await self._asyncSeedControllers(
            [
                (self.controller_a, USECASE, "ctl-A"),
                (self.controller_b, USECASE, "ctl-B"),
                (self.controller_other, ALT_USECASE, "ctl-OTHER"),
            ]
        )

        self.substrateConfig = SubstrateConfig(
            groupId=_BRAFT_GROUP_ID,
            managerTarget="unix:///tmp/opnet-substrate-manager-1of1.sock",
            nodeTarget="unix:///tmp/opnet-substrate-node-1of1.sock",
            pendingAckMaxDurationMillis=60000,
        )
        self.coll = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )

    async def asyncTearDown(self):
        await self.engine.dispose()

    async def _asyncSeedCluster(self, cluster_id: uuid.UUID, name: str):
        async with self.Session.begin() as session:
            await session.execute(insert(TabClusters).values(id=cluster_id, name=name))

    async def _asyncSeedControllers(self, items: list[tuple[uuid.UUID, str, str]]):
        if not items:
            return
        async with self.Session.begin() as session:
            for cid, usecase, name in items:
                await session.execute(
                    insert(TabControllers).values(
                        id=cid,
                        usecase=usecase,
                        name=name,
                        cluster_id=self.cluster_id,
                    )
                )

    async def _asyncSeedNodes(self, items: list[tuple[uuid.UUID, uuid.UUID, str]]):
        if not items:
            return
        async with self.Session.begin() as session:
            for nid, controller_id, name in items:
                await session.execute(
                    insert(TabNodes).values(
                        id=nid,
                        controller_id=controller_id,
                        name=name,
                    )
                )

    async def _asyncSeedPorts(self, items: list[tuple[uuid.UUID, uuid.UUID, str, str, bytes]]):
        if not items:
            return
        async with self.Session.begin() as session:
            for pid, node_id, name, kind, payload in items:
                await session.execute(
                    insert(TabPorts).values(
                        id=pid,
                        node_id=node_id,
                        name=name,
                        kind=kind,
                        payload_type=payload,
                    )
                )

    async def _asyncSeedBindings(self, items: list[tuple[uuid.UUID, uuid.UUID]]):
        if not items:
            return
        async with self.Session.begin() as session:
            for port_id, link_id in items:
                await session.execute(
                    insert(JoinPortLinkBindings).values(port_id=port_id, link_id=link_id)
                )

    async def _asyncSeedLinks(self, items: list[tuple[uuid.UUID, uuid.UUID, str, bytes]]):
        if not items:
            return
        async with self.Session.begin() as session:
            for lid, controller_id, name, payload in items:
                await session.execute(
                    insert(TabLinks).values(
                        id=lid,
                        controller_id=controller_id,
                        link_name=name,
                        payload_type=payload,
                    )
                )

    async def _asyncRandomSleep(self, lo_ms: int = 0, hi_ms: int = 15):
        await asyncio.sleep(random.uniform(lo_ms / 1000.0, hi_ms / 1000.0))

    async def _getNodeConnectionStatus(self, node_id: uuid.UUID) -> str:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(TabNodes.connection_status).where(TabNodes.id == node_id)
                )
            ).scalar_one()

    def _buildPayload(self, *, type_url: str) -> tuple[opnet_types_pb2.OpNetPayloadType, bytes]:
        payload_proto = opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.SerializationFormat.PROTO,
            type_url=type_url,
        )
        return payload_proto, payload_proto.SerializeToString()

    def _makeRequestPort(
        self,
        *,
        name: str,
        kind: str,
        payload_proto: opnet_types_pb2.OpNetPayloadType,
    ) -> opnet_types_pb2.OpNetPort:
        port_proto = opnet_types_pb2.OpNetPort(port_name=name)
        enum_value = (
            opnet_types_pb2.OpNetPort.PortType.INGRESS
            if kind == "INGRESS"
            else opnet_types_pb2.OpNetPort.PortType.EGRESS
        )
        port_proto.port_type = enum_value
        port_proto.payload_type.CopyFrom(payload_proto)
        return port_proto

    async def test_loadAllNodesLoadsPresentRows(self):
        n1 = uuid.uuid4()
        n2 = uuid.uuid4()
        n3 = uuid.uuid4()
        await self._asyncSeedNodes(
            [
                (n1, self.controller_a, "node-a"),
                (n2, self.controller_b, "node-b"),
                (n3, self.controller_b, "node-c"),
            ]
        )

        await self.coll.async_loadAllNodes(session_maker=self.Session)

        got1 = await self.coll.async_getNode(session_maker=self.Session, node_id=n1)
        got2 = await self.coll.async_getNode(session_maker=self.Session, node_id=n2)
        got3 = await self.coll.async_getNode(session_maker=self.Session, node_id=n3)

        self.assertEqual(got1.name, "node-a")
        self.assertEqual(got2.controller_id, self.controller_b)
        self.assertEqual(got3.controller_id, self.controller_b)

    async def test_refreshNodesRemovesMissing(self):
        nid = uuid.uuid4()
        await self._asyncSeedNodes([(nid, self.controller_a, "gone")])

        await self.coll.async_loadAllNodes(session_maker=self.Session)
        inst = await self.coll.async_getNode(session_maker=self.Session, node_id=nid)
        self.assertEqual(inst.id, nid)

        async with self.Session.begin() as session:
            await session.execute(delete(TabNodes).where(TabNodes.id == nid))

        await self.coll.async_refreshNodes(session_maker=self.Session, node_ids=[nid])

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getNode(session_maker=self.Session, node_id=nid)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)


class OpNetNodeSerializationHelperTests(unittest.TestCase):
    def test_isSerializationError_detects_sqlstate(self):
        class FakeError(Exception):
            sqlstate = "40001"

        self.assertTrue(sqldb_utils.isRetryableSerializationError(FakeError()))

    def test_isSerializationError_traverses_orig_chain(self):
        RetryError = type("TransactionRetryWithProtoRefreshError", (Exception,), {})

        class Wrapper(Exception):
            def __init__(self):
                super().__init__()
                self.orig = RetryError()

        self.assertTrue(sqldb_utils.isRetryableSerializationError(Wrapper()))

    def test_isSerializationError_non_retryable(self):
        class OtherError(Exception):
            pass

        self.assertFalse(sqldb_utils.isRetryableSerializationError(OtherError()))

    async def test_asyncRefreshNodeUpdatesCachedInstanceAndPorts(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-original",
        )
        cached = await self.coll.async_getNode(
            session_maker=self.Session,
            node_id=node.id,
        )

        new_port_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                update(TabNodes)
                .where(TabNodes.id == cached.id)
                .values(name="node-updated")
            )
            await session.execute(
                insert(TabPorts).values(
                    id=new_port_id,
                    node_id=cached.id,
                    name="port-a",
                    kind="INGRESS",
                    payload_type=b"payload",
                )
            )

        ports_before = await cached.async_listPorts()
        self.assertEqual(len(ports_before), 0)

        await cached.async_refresh()

        self.assertEqual(cached.name, "node-updated")
        ports_after = await cached.async_listPorts()
        self.assertEqual({port.id for port in ports_after}, {new_port_id})
        self.assertEqual(ports_after[0].name, "port-a")

    async def test_asyncRefreshNodeRaisesWhenMissing(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-delete",
        )
        cached = await self.coll.async_getNode(
            session_maker=self.Session,
            node_id=node.id,
        )

        async with self.Session.begin() as session:
            await session.execute(delete(TabNodes).where(TabNodes.id == cached.id))

        with self.assertRaises(OpNetError) as ctx:
            await cached.async_refresh()
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_refreshNodesLoadsAllWhenIdsNone(self):
        n1 = uuid.uuid4()
        n2 = uuid.uuid4()
        n3 = uuid.uuid4()
        await self._asyncSeedNodes(
            [
                (n1, self.controller_a, "pref-a"),
                (n2, self.controller_a, "pref-b"),
                (n3, self.controller_b, "pref-c"),
            ]
        )

        await self.coll.async_refreshNodes(
            session_maker=self.Session,
            node_ids=None,
            controller_ids=[self.controller_a],
        )

        cached_a = {node.id for node in self.coll.getNodesByController(self.controller_a)}
        cached_b = self.coll.getNodesByController(self.controller_b)
        self.assertEqual(cached_a, {n1, n2})
        self.assertEqual(cached_b, [])

        # ensure lazy get still works for controller not included in refresh
        other = await self.coll.async_getNode(session_maker=self.Session, node_id=n3)
        self.assertEqual(other.controller_id, self.controller_b)

    async def test_refreshNodesEmptyListNoop(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="noop",
        )

        cached_before = self.coll.getNodesByController(self.controller_a)
        self.assertEqual({n.id for n in cached_before}, {node.id})

        await self.coll.async_refreshNodes(
            session_maker=self.Session,
            node_ids=[],
        )

        cached_after = self.coll.getNodesByController(self.controller_a)
        self.assertEqual({n.id for n in cached_after}, {node.id})

    async def test_createNodeAllocatesId(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="dup",
        )
        self.assertIsInstance(node.id, uuid.UUID)
        fetched = await self.coll.async_getNode(session_maker=self.Session, node_id=node.id)
        self.assertEqual(fetched.id, node.id)

    async def test_createNodeNameConflictReturnsExisting(self):
        await self._asyncSeedNodes([(uuid.uuid4(), self.controller_a, "dup-name")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="dup-name",
        )
        self.assertEqual(node.name, "dup-name")

    async def test_createNodeControllerOutOfScopeFails(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createNode(
                session_maker=self.Session,
                controller_id=self.controller_other,
                name="bad",
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

    async def test_createNodeIntegrityErrorNoRowRaises(self):
        controller_id = self.controller_a

        class _ScalarResult:
            def __init__(self, value):
                self._value = value

            def scalar_one_or_none(self):
                return self._value

        class _EmptyResult:
            def one_or_none(self):
                return None

        class _ErroringSession:
            def __init__(self) -> None:
                self.stage = 0
                self.rollback_called = False

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, stmt):
                visit = getattr(stmt, "__visit_name__", "")
                if visit == "select":
                    if self.stage == 0:
                        # controller lookup
                        self.stage += 1
                        return _ScalarResult(controller_id)
                    # duplicate lookup after failure
                    return _EmptyResult()
                if visit == "insert":
                    self.stage += 1
                    raise IntegrityError("insert", None, Exception("boom"))
                raise AssertionError(f"unexpected statement: {stmt}")

            async def commit(self):  # pragma: no cover - no commit expected
                raise AssertionError("commit should not be called")

            async def rollback(self):
                self.rollback_called = True

        fake_session = _ErroringSession()
        fake_session_maker = lambda: fake_session

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createNode(
                session_maker=fake_session_maker,
                controller_id=controller_id,
                name="integrity-gap",
            )

        self.assertTrue(fake_session.rollback_called)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

    async def test_removeNodeDeletesRow(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="removable",
        )

        await self.coll.async_removeNode(session_maker=self.Session, node_id=node.id)

        async with self.Session() as session:
            (count,) = (
                await session.execute(
                    select(func.count()).select_from(TabNodes).where(TabNodes.id == node.id)
                )
            ).one()
            self.assertEqual(count, 0)

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getNode(session_maker=self.Session, node_id=node.id)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_removeMissingNodeRaises(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_removeNode(
                session_maker=self.Session,
                node_id=uuid.uuid4(),
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_portLifecycle(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-with-ports",
        )

        port = await node.async_createPort(
            session_maker=self.Session,
            port=PortInfo(
                name="ingress",
                kind="INGRESS",
                payload_type=b"payload",
            ),
        )
        self.assertEqual(port.name, "ingress")

        fetched = await node.async_getPort(session_maker=self.Session, port_id=port.id)
        self.assertEqual(fetched.kind, "INGRESS")

        port_list = await node.async_listPorts()
        self.assertEqual(len(port_list), 1)

    async def test_createPortWithInitialLinkBinds(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-link-bind",
        )
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link", b"payload")])

        port = await node.async_createPort(
            session_maker=self.Session,
            port=PortInfo(
                name="ingress",
                kind="INGRESS",
                payload_type=b"payload",
                link_id=link_id,
            ),
        )

        fetched = await node.async_getPort(session_maker=self.Session, port_id=port.id)
        self.assertEqual(fetched.link_id, link_id)

    async def test_createNodeWithPortsSeedsPorts(self):
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "seed-link", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-created-with-ports",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=b"in",
                    link_id=link_id,
                ),
                PortInfo(
                    name="egress",
                    kind="EGRESS",
                    payload_type=b"out",
                ),
            ],
        )

        ports = await node.async_listPorts()
        self.assertEqual({p.name for p in ports}, {"ingress", "egress"})
        ingress = next(p for p in ports if p.name == "ingress")
        self.assertEqual(ingress.link_id, link_id)
        self.assertEqual(ingress.payload_type, b"in")

    async def test_createNodeWithPortsUpdatesExistingPorts(self):
        link_a = uuid.uuid4()
        link_b = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (link_a, self.controller_a, "link-a", b"a"),
                (link_b, self.controller_a, "link-b", b"b"),
            ]
        )

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-update-ports",
            ports=[
                PortInfo(
                    name="shared",
                    kind="INGRESS",
                    payload_type=b"a",
                    link_id=link_a,
                )
            ],
        )
        initial_ports = await node.async_listPorts()
        self.assertEqual(len(initial_ports), 1)
        shared_id = initial_ports[0].id

        same_node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-update-ports",
            ports=[
                PortInfo(
                    name="shared",
                    kind="EGRESS",
                    payload_type=b"b",
                    link_id=link_b,
                )
            ],
        )
        self.assertIs(same_node, node)

        updated_port = await same_node.async_getPort(
            session_maker=self.Session,
            port_id=shared_id,
        )
        self.assertEqual(updated_port.kind, "EGRESS")
        self.assertEqual(updated_port.payload_type, b"b")
        self.assertEqual(updated_port.link_id, link_b)

        final_node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-update-ports",
            ports=[
                PortInfo(
                    name="shared",
                    kind="EGRESS",
                    payload_type=b"b",
                    link_id=None,
                )
            ],
        )
        self.assertIs(final_node, node)

        final_port = await final_node.async_getPort(
            session_maker=self.Session,
            port_id=shared_id,
        )
        self.assertIsNone(final_port.link_id)

    async def test_createNodeWithPortsMissingLinkRollsBack(self):
        missing_link = uuid.uuid4()

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createNode(
                session_maker=self.Session,
                controller_id=self.controller_a,
                name="node-link-missing",
                ports=[
                    PortInfo(
                        name="ingress",
                        kind="INGRESS",
                        payload_type=b"in",
                        link_id=missing_link,
                    )
                ],
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

        async with self.Session() as session:
            rows = (
                await session.execute(
                    select(TabNodes.id).where(TabNodes.name == "node-link-missing")
                )
            ).all()
            self.assertEqual(rows, [])

    async def test_createNodeExistingPortsMissingLinkRollsBack(self):
        link_existing = uuid.uuid4()
        await self._asyncSeedLinks([(link_existing, self.controller_a, "link-existing", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-link-reuse",
            ports=[
                PortInfo(
                    name="shared",
                    kind="INGRESS",
                    payload_type=b"payload",
                    link_id=link_existing,
                )
            ],
        )
        ports_before = await node.async_listPorts()
        self.assertEqual(len(ports_before), 1)
        original_port = ports_before[0]

        missing_link = uuid.uuid4()
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createNode(
                session_maker=self.Session,
                controller_id=self.controller_a,
                name="node-link-reuse",
                ports=[
                    PortInfo(
                        name="shared",
                        kind="EGRESS",
                        payload_type=b"payload-updated",
                        link_id=missing_link,
                    )
                ],
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

        refreshed_port = await node.async_getPort(
            session_maker=self.Session,
            port_id=original_port.id,
        )
        self.assertEqual(refreshed_port.kind, original_port.kind)
        self.assertEqual(refreshed_port.payload_type, original_port.payload_type)
        self.assertEqual(refreshed_port.link_id, original_port.link_id)
        ports_after = await node.async_listPorts()
        self.assertEqual(len(ports_after), 1)

    async def test_getPortMissingRaises(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-missing-port",
        )

        with self.assertRaises(OpNetError) as ctx:
            await node.async_getPort(session_maker=self.Session, port_id=uuid.uuid4())
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_bindAndUnbindPort(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-bind",
        )
        port = await node.async_createPort(
            session_maker=self.Session,
            port=PortInfo(
                name="egress",
                kind="EGRESS",
                payload_type=b"payload",
            ),
        )
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link", b"payload")])

        await node.async_bindPortToLink(
            session_maker=self.Session,
            port_id=port.id,
            link_id=link_id,
        )
        bound = await node.async_getPort(session_maker=self.Session, port_id=port.id)
        self.assertEqual(bound.link_id, link_id)

        await node.async_unbindPort(session_maker=self.Session, port_id=port.id)
        unbound = await node.async_getPort(session_maker=self.Session, port_id=port.id)
        self.assertIsNone(unbound.link_id)

    async def test_bindPortToDifferentLinkReplacesBinding(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="node-rebind",
        )
        link_a = uuid.uuid4()
        link_b = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (link_a, self.controller_a, "link-a", b"payload"),
                (link_b, self.controller_a, "link-b", b"payload"),
            ]
        )
        port = await node.async_createPort(
            session_maker=self.Session,
            port=PortInfo(
                name="egress",
                kind="EGRESS",
                payload_type=b"payload",
                link_id=link_a,
            ),
        )

        await node.async_bindPortToLink(
            session_maker=self.Session,
            port_id=port.id,
            link_id=link_b,
        )

        fetched = await node.async_getPort(session_maker=self.Session, port_id=port.id)
        self.assertEqual(fetched.link_id, link_b)

    async def test_concurrentCreateNodeNoDup(self):
        name = "race-node"

        async def _create():
            await self._asyncRandomSleep()
            try:
                return await self.coll.async_createNode(
                    session_maker=self.Session,
                    controller_id=self.controller_a,
                    name=name,
                )
            except OpNetError as exc:
                return exc

        results = await asyncio.gather(*[_create() for _ in range(6)])
        nodes = [r for r in results if isinstance(r, OpNetNode)]
        errors = [r for r in results if isinstance(r, OpNetError)]

        self.assertEqual(len(nodes), 6)
        self.assertEqual(len(errors), 0)
        self.assertEqual(len({n.id for n in nodes}), 1)

        node_id = nodes[0].id

        async with self.Session() as session:
            (count,) = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodes)
                    .where(TabNodes.id == node_id)
                )
            ).one()
            self.assertEqual(count, 1)

    async def test_getNodesByControllerReflectsCache(self):
        node_a = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="ctlA-node",
        )
        node_b = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_b,
            name="ctlB-node",
        )

        nodes_a = self.coll.getNodesByController(self.controller_a)
        nodes_b = self.coll.getNodesByController(self.controller_b)

        self.assertEqual({n.id for n in nodes_a}, {node_a.id})
        self.assertEqual({n.id for n in nodes_b}, {node_b.id})

    async def test_refreshNodesWithFilters(self):
        n1 = uuid.uuid4()
        n2 = uuid.uuid4()
        n3 = uuid.uuid4()
        await self._asyncSeedNodes(
            [
                (n1, self.controller_a, "alpha"),
                (n2, self.controller_a, "beta"),
                (n3, self.controller_b, "alpha"),
            ]
        )

        await self.coll.async_refreshNodes(
            session_maker=self.Session,
            node_ids=[n1, n2, n3],
        )

        nodes_a = self.coll.getNodesByController(self.controller_a)
        nodes_b = self.coll.getNodesByController(self.controller_b)
        self.assertEqual({n.id for n in nodes_a}, {n1, n2})
        self.assertEqual({n.id for n in nodes_b}, {n3})

        # Remove n2 directly in DB and refresh
        async with self.Session.begin() as session:
            await session.execute(delete(TabNodes).where(TabNodes.id == n2))

        await self.coll.async_refreshNodes(
            session_maker=self.Session,
            node_ids=[n1, n2, n3],
        )
        self.assertEqual({n.id for n in self.coll.getNodesByController(self.controller_a)}, {n1})

    async def test_refreshNodesWithPrefix(self):
        ids = [uuid.uuid4() for _ in range(3)]
        await self._asyncSeedNodes(
            [
                (ids[0], self.controller_a, "prod-us"),
                (ids[1], self.controller_a, "prod-eu"),
                (ids[2], self.controller_a, "dev-us"),
            ]
        )
        await self.coll.async_loadAllNodes(
            session_maker=self.Session,
            controller_ids=None,
            name_prefix="prod",
        )
        cached_ids = {n.id for n in self.coll.getNodesByController(self.controller_a)}
        self.assertEqual(cached_ids, {ids[0], ids[1]})

        # Ensure lazy get still works for filtered out entry
        dev_node = await self.coll.async_getNode(session_maker=self.Session, node_id=ids[2])
        self.assertEqual(dev_node.name, "dev-us")

    async def test_portCreateDuplicateNameRaises(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="port-node",
        )

        await node.async_createPort(
            session_maker=self.Session,
            port=PortInfo(
                name="dup",
                kind="INGRESS",
                payload_type=b"payload",
            ),
        )

        with self.assertRaises(OpNetError) as ctx:
            await node.async_createPort(
                session_maker=self.Session,
                port=PortInfo(
                    name="dup",
                    kind="INGRESS",
                    payload_type=b"payload",
                ),
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.ALREADY_EXISTS)

    async def test_deletePortMissingRaises(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="port-missing",
        )

        with self.assertRaises(OpNetError) as ctx:
            await node.async_deletePort(session_maker=self.Session, port_id=uuid.uuid4())
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_unbindPortMissingRaises(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="port-unbind-missing",
        )

        with self.assertRaises(OpNetError) as ctx:
            await node.async_unbindPort(session_maker=self.Session, port_id=uuid.uuid4())
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_deletePortRemovesFromCache(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="port-delete",
        )
        port = await node.async_createPort(
            session_maker=self.Session,
            port=PortInfo(
                name="tmp",
                kind="INGRESS",
                payload_type=b"payload",
            ),
        )

        await node.async_deletePort(session_maker=self.Session, port_id=port.id)
        ports = await node.async_listPorts()
        self.assertEqual(len(ports), 0)

    async def test_refreshPortsLoadsBindings(self):
        node_id = uuid.uuid4()
        port_id = uuid.uuid4()
        link_id = uuid.uuid4()

        await self._asyncSeedNodes([(node_id, self.controller_a, "seed-node")])
        await self._asyncSeedPorts([(port_id, node_id, "p", "INGRESS", b"payload")])
        await self._asyncSeedLinks([(link_id, self.controller_a, "seed-link", b"payload")])
        await self._asyncSeedBindings([(port_id, link_id)])

        await self.coll.async_refreshNodes(session_maker=self.Session, node_ids=[node_id])
        node = await self.coll.async_getNode(session_maker=self.Session, node_id=node_id)
        await node.async_refreshPorts()
        ports = await node.async_listPorts()
        self.assertEqual(len(ports), 1)
        self.assertEqual(ports[0].link_id, link_id)

    async def test_concurrentCreateVsRefresh(self):
        name = "refresh-race"

        async def creator():
            await self._asyncRandomSleep()
            return await self.coll.async_createNode(
                session_maker=self.Session,
                controller_id=self.controller_a,
                name=name,
            )

        async def refresher(node_id: uuid.UUID):
            for _ in range(3):
                await self._asyncRandomSleep()
                await self.coll.async_refreshNodes(
                    session_maker=self.Session,
                    node_ids=[node_id],
                )

        node = await creator()
        await asyncio.gather(creator(), refresher(node.id))

        fetched = await self.coll.async_getNode(session_maker=self.Session, node_id=node.id)
        self.assertEqual(fetched.name, name)

    async def test_removeNodeEvictsFromCacheAndControllerIndex(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="evict-me",
        )
        self.assertTrue(self.coll.getNodesByController(self.controller_a))

        await self.coll.async_removeNode(session_maker=self.Session, node_id=node.id)
        self.assertEqual(self.coll.getNodesByController(self.controller_a), [])

    async def test_asyncConnectReturnsConnectionsInInputOrder(self):
        ingress_payload_proto, ingress_payload_bytes = self._buildPayload(type_url="type://ingress")
        egress_payload_proto, egress_payload_bytes = self._buildPayload(type_url="type://egress")
        ingress_link = uuid.uuid4()
        egress_link = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (ingress_link, self.controller_a, "ingress-link", b"payload"),
                (egress_link, self.controller_a, "egress-link", b"payload"),
            ]
        )

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-node",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=ingress_payload_bytes,
                    link_id=ingress_link,
                ),
                PortInfo(
                    name="egress",
                    kind="EGRESS",
                    payload_type=egress_payload_bytes,
                    link_id=egress_link,
                ),
            ],
        )

        req_ports = [
            self._makeRequestPort(name="egress", kind="EGRESS", payload_proto=egress_payload_proto),
            self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=ingress_payload_proto),
        ]

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=req_ports,
        )

        self.assertTrue(result.ok)
        self.assertIsNotNone(connections)
        self.assertEqual([conn.port_name for conn in connections], ["egress", "ingress"])
        self.assertEqual(connections[0].link_ref, self.substrateConfig.buildLinkRef(link_id=egress_link))
        self.assertEqual(connections[1].link_ref, self.substrateConfig.buildLinkRef(link_id=ingress_link))
        self.assertEqual(node.connection_status, "CONNECTED")

    async def test_asyncConnectReturnsGathererSublinkRefFromParentLink(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://gather-child")
        gatherer_root_link = uuid.uuid4()
        gatherer_sublink = uuid.uuid4()
        await self._asyncSeedLinks(
            [(gatherer_root_link, self.controller_a, "gather-root", b"payload")]
        )
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabLinks).values(
                    id=gatherer_sublink,
                    controller_id=self.controller_a,
                    link_name="gather-root/left",
                    payload_type=b"payload",
                    link_class="GATHERER_SUBLINK",
                    parent_link_id=gatherer_root_link,
                    group_subport="left",
                )
            )

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-gatherer-sublink",
            ports=[
                PortInfo(
                    name="egress",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=gatherer_sublink,
                )
            ],
        )

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[
                self._makeRequestPort(name="egress", kind="EGRESS", payload_proto=payload_proto)
            ],
        )

        self.assertTrue(result.ok)
        self.assertIsNotNone(connections)
        self.assertEqual(len(connections), 1)
        self.assertEqual(
            connections[0].link_ref,
            f"{self.substrateConfig.buildLinkRef(link_id=gatherer_root_link)}/left",
        )

    async def test_asyncConnectMarksNodeConnected(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://connect-status")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-status", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-status-node",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        self.assertEqual(node.connection_status, "DISCONNECTED")
        status_before = await self._getNodeConnectionStatus(node.id)
        self.assertEqual(status_before, "DISCONNECTED")

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)],
        )

        self.assertTrue(result.ok)
        self.assertIsNotNone(connections)
        self.assertEqual(node.connection_status, "CONNECTED")
        status_after = await self._getNodeConnectionStatus(node.id)
        self.assertEqual(status_after, "CONNECTED")

    async def test_asyncConnectIsIdempotentWhenAlreadyConnected(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://connect-idem")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-idem", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-idempotent",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        request = [
            self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
        ]
        first_result, first_connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=request,
        )
        self.assertTrue(first_result.ok)
        self.assertIsNotNone(first_connections)
        self.assertEqual(node.connection_status, "CONNECTED")

        second_result, second_connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=request,
        )
        self.assertTrue(second_result.ok)
        self.assertIsNotNone(second_connections)
        self.assertEqual(node.connection_status, "CONNECTED")
        status = await self._getNodeConnectionStatus(node.id)
        self.assertEqual(status, "CONNECTED")

    async def test_asyncConnectSetsPortActivityStatusActive(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://port-active")
        link_a = uuid.uuid4()
        link_b = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (link_a, self.controller_a, "link-active-a", b"payload"),
                (link_b, self.controller_a, "link-active-b", b"payload"),
            ]
        )

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-port-active",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_a,
                ),
                PortInfo(
                    name="beta",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=link_b,
                ),
            ],
        )

        await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[
                self._makeRequestPort(name="alpha", kind="INGRESS", payload_proto=payload_proto),
                self._makeRequestPort(name="beta", kind="EGRESS", payload_proto=payload_proto),
            ],
        )

        async with self.Session() as session:
            statuses = (
                await session.execute(
                    select(TabPorts.activity_status).where(TabPorts.node_id == node.id)
                )
            ).scalars().all()
        self.assertEqual(len(statuses), 2)
        self.assertTrue(all(status == "ACTIVE" for status in statuses))

    async def test_asyncConnectFailureLeavesNodeAndPortsInactive(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://port-inactive")
        other_proto, _ = self._buildPayload(type_url="type://port-other")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-inactive", b"payload")])
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-port-inactive",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[
                self._makeRequestPort(name="alpha", kind="INGRESS", payload_proto=other_proto)
            ],
        )

        self.assertFalse(result.ok)
        self.assertIsNone(connections)
        self.assertEqual(node.connection_status, "DISCONNECTED")
        async with self.Session() as session:
            status = (
                await session.execute(
                    select(TabNodes.connection_status).where(TabNodes.id == node.id)
                )
            ).scalar_one()
            port_status = (
                await session.execute(
                    select(TabPorts.activity_status).where(TabPorts.node_id == node.id)
                )
            ).scalar_one()
        self.assertEqual(status, "DISCONNECTED")
        self.assertNotEqual(port_status, "ACTIVE")

    async def test_asyncConnectFailsWhenPortSetDiffers(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://only")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "only-link", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-mismatch",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        result_missing, connections_missing = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[],
        )
        self.assertFalse(result_missing.ok)
        self.assertIsNone(connections_missing)
        self.assertIn("FAILED_PRECONDITION", result_missing.message)

        extra_port = self._makeRequestPort(name="phantom", kind="INGRESS", payload_proto=payload_proto)
        result_extra, connections_extra = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[extra_port],
        )
        self.assertFalse(result_extra.ok)
        self.assertIsNone(connections_extra)
        self.assertIn("FAILED_PRECONDITION", result_extra.message)

    async def test_asyncConnectValidatesPayloadAndPortType(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://src")
        other_proto, _ = self._buildPayload(type_url="type://other")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-src", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-validate",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        wrong_payload = [
            self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=other_proto)
        ]
        result_payload, connections_payload = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=wrong_payload,
        )
        self.assertFalse(result_payload.ok)
        self.assertIsNone(connections_payload)
        self.assertIn("FAILED_PRECONDITION", result_payload.message)

        wrong_kind = [
            self._makeRequestPort(name="ingress", kind="EGRESS", payload_proto=payload_proto)
        ]
        result_kind, connections_kind = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=wrong_kind,
        )
        self.assertFalse(result_kind.ok)
        self.assertIsNone(connections_kind)
        self.assertIn("FAILED_PRECONDITION", result_kind.message)

    async def test_asyncConnectFailsWhenPortNotBoundOrLinkMissing(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://unbind")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-unbound", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-unbound",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=None,
                )
            ],
        )

        request = [
            self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
        ]
        result_unbound, connections_unbound = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=request,
        )
        self.assertFalse(result_unbound.ok)
        self.assertIsNone(connections_unbound)
        self.assertIn("FAILED_PRECONDITION", result_unbound.message)

        node_bound = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-link-missing",
            ports=[
                PortInfo(
                    name="egress",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        result_link, connections_link = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node_bound.id,
            ports=[
                self._makeRequestPort(name="egress", kind="EGRESS", payload_proto=payload_proto)
            ],
        )
        self.assertFalse(result_link.ok)
        self.assertIsNone(connections_link)
        self.assertIn("FAILED_PRECONDITION", result_link.message)

    async def test_asyncConnectLoadsNodeWhenNotCached(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://manual")
        node_id = uuid.uuid4()
        link_id = uuid.uuid4()
        port_id = uuid.uuid4()

        await self._asyncSeedNodes([(node_id, self.controller_a, "manual-node")])
        await self._asyncSeedLinks([(link_id, self.controller_a, "manual-link", b"payload")])
        await self._asyncSeedPorts(
            [
                (
                    port_id,
                    node_id,
                    "ingress",
                    "INGRESS",
                    payload_bytes,
                )
            ]
        )
        await self._asyncSeedBindings([(port_id, link_id)])

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node_id,
            ports=[
                self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
            ],
        )

        self.assertTrue(result.ok)
        self.assertIsNotNone(connections)
        self.assertEqual(len(connections), 1)
        self.assertEqual(connections[0].port_name, "ingress")
        self.assertEqual(connections[0].link_ref, self.substrateConfig.buildLinkRef(link_id=link_id))

    async def test_asyncConnectFailsWhenNodeMissing(self):
        payload_proto, _ = self._buildPayload(type_url="type://missing-node")
        missing_node_id = uuid.uuid4()
        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=missing_node_id,
            ports=[
                self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
            ],
        )
        self.assertFalse(result.ok)
        self.assertIsNone(connections)
        self.assertIn("NOT_FOUND", result.message)

    async def test_asyncConnectFailsOnDuplicateRequestPorts(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://dup")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-dup", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-dup",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        req = self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
        dup = opnet_types_pb2.OpNetPort()
        dup.CopyFrom(req)

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[req, dup],
        )
        self.assertFalse(result.ok)
        self.assertIsNone(connections)
        self.assertIn("INVALID_ARGUMENT", result.message)

    async def test_asyncConnectFailsWhenRequestMissingPortName(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://missing-name")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-name", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-missing-name",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        missing_name = opnet_types_pb2.OpNetPort()
        missing_name.port_type = opnet_types_pb2.OpNetPort.PortType.INGRESS
        missing_name.payload_type.CopyFrom(payload_proto)

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[missing_name],
        )
        self.assertFalse(result.ok)
        self.assertIsNone(connections)
        self.assertIn("INVALID_ARGUMENT", result.message)

    async def test_asyncConnectFailsOnUnknownPortEnum(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://enum")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-enum", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-enum",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        request = self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
        request.port_type = 999

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[request],
        )
        self.assertFalse(result.ok)
        self.assertIsNone(connections)
        self.assertIn("INVALID_ARGUMENT", result.message)

    async def test_asyncConnectFailsWhenPortIsNotBound(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://unbound")
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-unbound",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=None,
                )
            ],
        )

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[
                self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=payload_proto)
            ],
        )

        self.assertFalse(result.ok)
        self.assertIsNone(connections)
        self.assertIn("FAILED_PRECONDITION", result.message)
        self.assertIn("not bound to a link", result.message)

    async def test_asyncConnectReturnsSharedBraftLinkRefForSharedLink(self):
        ingress_payload_proto, ingress_payload_bytes = self._buildPayload(type_url="type://cache-in")
        egress_payload_proto, egress_payload_bytes = self._buildPayload(type_url="type://cache-out")
        shared_link = uuid.uuid4()
        await self._asyncSeedLinks([(shared_link, self.controller_a, "link-shared", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="connect-cache",
            ports=[
                PortInfo(
                    name="ingress",
                    kind="INGRESS",
                    payload_type=ingress_payload_bytes,
                    link_id=shared_link,
                ),
                PortInfo(
                    name="egress",
                    kind="EGRESS",
                    payload_type=egress_payload_bytes,
                    link_id=shared_link,
                ),
            ],
        )

        result, connections = await self.coll.async_connect(
            session_maker=self.Session,
            node_id=node.id,
            ports=[
                self._makeRequestPort(name="ingress", kind="INGRESS", payload_proto=ingress_payload_proto),
                self._makeRequestPort(name="egress", kind="EGRESS", payload_proto=egress_payload_proto),
            ],
        )

        self.assertTrue(result.ok)
        self.assertIsNotNone(connections)
        self.assertEqual(
            {conn.link_ref for conn in connections},
            {self.substrateConfig.buildLinkRef(link_id=shared_link)},
        )

    async def test_asyncDeactivatePorts_succeeds_and_marks_disconnected(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://deactivate")
        link_a = uuid.uuid4()
        link_b = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (link_a, self.controller_a, "link-deact-a", b"payload"),
                (link_b, self.controller_a, "link-deact-b", b"payload"),
            ]
        )

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-node",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_a,
                ),
                PortInfo(
                    name="beta",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=link_b,
                ),
            ],
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )
            await session.execute(
                update(TabNodes)
                .where(TabNodes.id == node.id)
                .values(connection_status="CONNECTED")
            )
            await session.execute(
                update(TabNodes)
                .where(TabNodes.id == node.id)
                .values(connection_status="CONNECTED")
            )

        result, per_port = await self.coll.async_deactivatePorts(
            session_maker=self.Session,
            node_id=node.id,
            closure_reasons={"alpha": "cleanup", "beta": "cleanup"},
        )

        self.assertTrue(result.ok)
        self.assertEqual(set(per_port.keys()), {"alpha", "beta"})
        self.assertTrue(all(r.ok for r in per_port.values()))
        self.assertEqual(node.connection_status, "DISCONNECTED")

        async with self.Session() as session:
            port_statuses = (
                await session.execute(
                    select(TabPorts.activity_status).where(TabPorts.node_id == node.id)
                )
            ).scalars().all()
            self.assertTrue(all(status == "INACTIVE" for status in port_statuses))
            port_ids = (
                await session.execute(
                    select(TabPorts.id).where(TabPorts.node_id == node.id)
                )
            ).scalars().all()
            binding_count = (
                await session.execute(
                    select(func.count()).select_from(JoinPortLinkBindings).where(
                        JoinPortLinkBindings.c.port_id.in_(port_ids)
                    )
                )
            ).scalar_one()
            node_status = (
                await session.execute(
                    select(TabNodes.connection_status).where(TabNodes.id == node.id)
                )
            ).scalar_one()
        self.assertEqual(binding_count, 0)
        self.assertEqual(node_status, "DISCONNECTED")

    async def test_asyncDeactivatePorts_missing_port_triggers_partition_path(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://deact-partition")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-partition", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-partition",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )

        partition_called = {}
        original_partition = sqldb_utils.async_partitionOnIntegrityErrors

        async def _wrapped_partition(items, persist_fn, reason_fn=None):
            partition_called["invoked"] = True
            return await original_partition(items, persist_fn, reason_fn=reason_fn)

        with mock.patch(
            "lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate.sqldb_utils.async_partitionOnIntegrityErrors",
            side_effect=_wrapped_partition,
        ):
            result, per_port = await self.coll.async_deactivatePorts(
                session_maker=self.Session,
                node_id=node.id,
                closure_reasons={"alpha": "cleanup", "ghost": "missing"},
            )

        self.assertFalse(result.ok)
        self.assertTrue(partition_called.get("invoked"))
        self.assertTrue(per_port["alpha"].ok)
        self.assertFalse(per_port["ghost"].ok)

        async with self.Session() as session:
            status = (
                await session.execute(
                    select(TabPorts.activity_status).where(TabPorts.node_id == node.id)
                )
            ).scalar_one()
        self.assertEqual(status, "INACTIVE")

    async def test_asyncDeactivateAll_is_idempotent(self):
        payload_proto, payload_bytes = self._buildPayload(type_url="type://deact-all")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-all", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-all",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                ),
                PortInfo(
                    name="beta",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                ),
            ],
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )

        first_result, first_per_port = await self.coll.async_deactivateAll(
            session_maker=self.Session,
            node_id=node.id,
            reason="shutdown",
        )
        second_result, second_per_port = await self.coll.async_deactivateAll(
            session_maker=self.Session,
            node_id=node.id,
            reason="shutdown-again",
        )

        self.assertTrue(first_result.ok)
        self.assertTrue(second_result.ok)
        self.assertTrue(all(r.ok for r in first_per_port.values()))
        self.assertTrue(all(r.ok for r in second_per_port.values()))
        self.assertEqual(set(first_per_port.keys()), {"alpha", "beta"})
        self.assertEqual(set(second_per_port.keys()), {"alpha", "beta"})

        async with self.Session() as session:
            statuses = (
                await session.execute(
                    select(TabPorts.activity_status).where(TabPorts.node_id == node.id)
                )
            ).scalars().all()
        self.assertTrue(all(status == "INACTIVE" for status in statuses))

    async def test_asyncDeactivatePorts_handles_concurrent_delete_after_cache(self):
        _, payload_bytes = self._buildPayload(type_url="type://deact-concurrent")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-concurrent", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-concurrent",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                ),
                PortInfo(
                    name="beta",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                ),
            ],
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )
            await session.execute(
                update(TabNodes)
                .where(TabNodes.id == node.id)
                .values(connection_status="CONNECTED")
            )

        # Simulate concurrent delete of beta after cache is populated.
        async with self.Session.begin() as session:
            await session.execute(
                delete(TabPorts).where(
                    (TabPorts.node_id == node.id) & (TabPorts.name == "beta")
                )
            )

        result, per_port = await self.coll.async_deactivatePorts(
            session_maker=self.Session,
            node_id=node.id,
            closure_reasons={"alpha": "cleanup", "beta": "gone"},
        )

        self.assertFalse(result.ok)
        self.assertTrue(per_port["alpha"].ok)
        self.assertFalse(per_port["beta"].ok)
        self.assertIn("not found", per_port["beta"].message.lower())

        async with self.Session() as session:
            alpha_status = (
                await session.execute(
                    select(TabPorts.activity_status).where(
                        (TabPorts.node_id == node.id) & (TabPorts.name == "alpha")
                    )
                )
            ).scalar_one()
            node_status = (
                await session.execute(
                    select(TabNodes.connection_status).where(TabNodes.id == node.id)
                )
            ).scalar_one()
        self.assertEqual(alpha_status, "INACTIVE")
        self.assertEqual(node_status, "DISCONNECTED")

    async def test_asyncDeactivatePorts_bisects_on_integrity_error(self):
        _, payload_bytes = self._buildPayload(type_url="type://deact-integrity")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-integrity", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-integrity",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                ),
                PortInfo(
                    name="beta",
                    kind="EGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                ),
            ],
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )

        original_partition = sqldb_utils.async_partitionOnIntegrityErrors

        def _integrity_exc():
            return IntegrityError("stmt", "params", Exception("simulated violation"))

        async def _patched_partition(items, persist_fn, reason_fn=None):
            async def wrapped(chunk):
                if any(item.name == "beta" for item in chunk):
                    raise _integrity_exc()
                return await persist_fn(chunk)

            return await original_partition(items, wrapped, reason_fn=reason_fn)

        with mock.patch(
            "lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate.sqldb_utils.async_partitionOnIntegrityErrors",
            side_effect=_patched_partition,
        ):
            result, per_port = await self.coll.async_deactivatePorts(
                session_maker=self.Session,
                node_id=node.id,
                closure_reasons={"alpha": "ok", "beta": "bad", "ghost": "missing"},
            )

        self.assertFalse(result.ok)
        self.assertTrue(per_port["alpha"].ok)
        self.assertFalse(per_port["beta"].ok)
        self.assertIn("violation", per_port["beta"].message or "")
        self.assertFalse(per_port["ghost"].ok)

        async with self.Session() as session:
            alpha_status = (
                await session.execute(
                    select(TabPorts.activity_status).where(
                        (TabPorts.node_id == node.id) & (TabPorts.name == "alpha")
                    )
                )
            ).scalar_one()
            beta_status = (
                await session.execute(
                    select(TabPorts.activity_status).where(
                        (TabPorts.node_id == node.id) & (TabPorts.name == "beta")
                    )
                )
            ).scalar_one_or_none()
        self.assertEqual(alpha_status, "INACTIVE")
        self.assertEqual(beta_status, "ACTIVE")

    async def test_asyncDeactivatePorts_is_idempotent_on_inactive_port(self):
        _, payload_bytes = self._buildPayload(type_url="type://deact-idem-port")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-idem-port", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-idem-port",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        # Port defaults to INACTIVE; ensure deactivation treats it as success.
        result, per_port = await self.coll.async_deactivatePorts(
            session_maker=self.Session,
            node_id=node.id,
            closure_reasons={"alpha": "noop"},
        )

        self.assertTrue(result.ok)
        self.assertTrue(per_port["alpha"].ok)

        async with self.Session() as session:
            status = (
                await session.execute(
                    select(TabPorts.activity_status).where(TabPorts.node_id == node.id)
                )
            ).scalar_one()
        self.assertEqual(status, "INACTIVE")

    async def test_asyncDeactivatePorts_rejects_empty_request(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-empty",
            ports=[],
        )

        result, per_port = await self.coll.async_deactivatePorts(
            session_maker=self.Session,
            node_id=node.id,
            closure_reasons={},
        )

        self.assertFalse(result.ok)
        self.assertEqual(per_port, {})

    async def test_asyncDeactivateAll_node_not_found(self):
        missing_node = uuid.uuid4()
        result, per_port = await self.coll.async_deactivateAll(
            session_maker=self.Session,
            node_id=missing_node,
            reason="shutdown",
        )
        self.assertFalse(result.ok)
        self.assertEqual(per_port, {})
        self.assertIn("NOT_FOUND", result.message)

    async def test_asyncDeactivatePorts_refreshes_stale_cache_status(self):
        _, payload_bytes = self._buildPayload(type_url="type://deact-stale")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-stale", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-stale",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )
        # Stale cached status
        node.connection_status = "CONNECTED"
        async with self.Session.begin() as session:
            await session.execute(
                update(TabNodes)
                .where(TabNodes.id == node.id)
                .values(connection_status="DISCONNECTED")
            )
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )

        result, per_port = await self.coll.async_deactivatePorts(
            session_maker=self.Session,
            node_id=node.id,
            closure_reasons={"alpha": "cleanup"},
        )

        self.assertTrue(result.ok)
        self.assertTrue(per_port["alpha"].ok)
        self.assertEqual(node.connection_status, "DISCONNECTED")

    async def test_asyncDeactivatePorts_retries_on_serialization_error(self):
        _, payload_bytes = self._buildPayload(type_url="type://deact-serialization")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-serialization", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-serialization",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )
        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )

        original_run = sqldb_utils.async_runWithSerializationRetries
        calls = {"count": 0}

        async def _wrapped_run(operation, **kwargs):
            calls["count"] += 1
            if calls["count"] == 1:
                raise Exception("SerializationError")  # name triggers _isSerializationError
            return await original_run(operation, **kwargs)

        with mock.patch(
            "lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate.sqldb_utils.async_runWithSerializationRetries",
            side_effect=_wrapped_run,
        ):
            result, per_port = await self.coll.async_deactivatePorts(
                session_maker=self.Session,
                node_id=node.id,
                closure_reasons={"alpha": "retry"},
            )

        self.assertTrue(result.ok)
        self.assertTrue(per_port["alpha"].ok)
        self.assertGreaterEqual(calls["count"], 2)

    async def test_asyncDeactivatePorts_clears_cached_link_binding(self):
        _, payload_bytes = self._buildPayload(type_url="type://deact-cache")
        link_id = uuid.uuid4()
        await self._asyncSeedLinks([(link_id, self.controller_a, "link-deact-cache", b"payload")])

        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-cache",
            ports=[
                PortInfo(
                    name="alpha",
                    kind="INGRESS",
                    payload_type=payload_bytes,
                    link_id=link_id,
                )
            ],
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabPorts)
                .where(TabPorts.node_id == node.id)
                .values(activity_status="ACTIVE")
            )

        # Populate cache with the port (with link binding)
        ports_before = await node.async_listPorts()
        self.assertEqual(len(ports_before), 1)
        self.assertIsNotNone(ports_before[0].link_id)

        result, per_port = await self.coll.async_deactivatePorts(
            session_maker=self.Session,
            node_id=node.id,
            closure_reasons={"alpha": "cleanup"},
        )

        self.assertTrue(result.ok)
        self.assertTrue(per_port["alpha"].ok)
        ports_after = await node.async_listPorts()
        self.assertEqual(len(ports_after), 1)
        self.assertIsNone(ports_after[0].link_id)

    async def test_asyncDeactivateAll_on_disconnected_node_with_no_ports(self):
        node = await self.coll.async_createNode(
            session_maker=self.Session,
            controller_id=self.controller_a,
            name="deactivate-empty-node",
            ports=[],
        )

        result, per_port = await self.coll.async_deactivateAll(
            session_maker=self.Session,
            node_id=node.id,
            reason="noop",
        )

        self.assertFalse(result.ok)
        self.assertEqual(per_port, {})


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
