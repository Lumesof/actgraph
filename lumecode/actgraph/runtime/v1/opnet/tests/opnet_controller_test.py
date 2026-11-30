# lumecode/actgraph/runtime/v1/tests/opnet_controller_test.py

import asyncio
import logging
import unittest
import uuid
import random
from datetime import datetime, timedelta
from typing import Optional

from unittest import IsolatedAsyncioTestCase
from contextlib import contextmanager
from unittest.mock import AsyncMock, patch

from sqlalchemy import delete, insert, select, func, update
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool
from sqlalchemy.exc import DBAPIError, IntegrityError

from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.crdb.schemas.flow.db_orm_models import (
    TabClusters,
    TabControllers,
    TabHeartbeatResponseOverrides,
    TabNodeHeartbeats,
    TabNodeLatestHeartbeats,
    TabNodes,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import (
    OpNetController,
    OpNetControllerCollection,
    _HeartbeatPersistResult,
    _HeartbeatSubmission,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import OpNetLinkCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig
from lumecode.actgraph.runtime.v1.opnet.opnet_error import OpNetError, OpNetErrorCode
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import (
    OpNetCtlToNodeHeartbeat,
    OpNetNodeToCtlHeartbeat,
    OperatorStatus,
    Result,
)


logger = logging.getLogger(__name__)

USECASE = "OPERATORS"
ALT_USECASE = "VIRTUAL_MACHINES"
_BRAFT_GROUP_ID = "opnet-substrate-test"


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _captureOpNetControllerLogs(level: int = logging.DEBUG):
    targetLogger = logging.getLogger("lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate")
    handler = _CaptureHandler()
    originalLevel = targetLogger.level
    targetLogger.addHandler(handler)
    targetLogger.setLevel(level)
    try:
        yield handler
    finally:
        targetLogger.removeHandler(handler)
        targetLogger.setLevel(originalLevel)


class OpNetControllerTests(IsolatedAsyncioTestCase):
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

        self.substrateConfig = SubstrateConfig(
            groupId=_BRAFT_GROUP_ID,
            managerTarget="unix:///tmp/opnet-substrate-manager-1of1.sock",
            nodeTarget="unix:///tmp/opnet-substrate-node-1of1.sock",
            pendingAckMaxDurationMillis=60000,
        )
        self.node_collection = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )
        self.link_collection = OpNetLinkCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )
        self.coll = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_collection=self.node_collection,
            link_collection=self.link_collection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        self.assertIs(self.coll.getNodeCollection(), self.node_collection)
        self.assertIs(self.coll.getLinkCollection(), self.link_collection)

    async def asyncTearDown(self):
        await self.coll.async_close()
        await self.engine.dispose()

    # ---- helpers ----
    async def _asyncSeedCluster(self, cluster_id: uuid.UUID, name: str):
        async with self.Session.begin() as s:
            await s.execute(insert(TabClusters).values(id=cluster_id, name=name))

    async def _asyncSeedControllers(self, items: list[tuple[uuid.UUID, str, str]]):
        if not items:
            return
        async with self.Session.begin() as s:
            for cid, usecase, name in items:
                await s.execute(
                    insert(TabControllers).values(
                        id=cid,
                        usecase=usecase,
                        name=name,
                        cluster_id=self.cluster_id,
                    )
                )

    async def _asyncMarkNodeConnected(self, node_id: uuid.UUID, node_obj=None) -> None:
        async with self.Session.begin() as session:
            await session.execute(
                update(TabNodes)
                .where(TabNodes.id == node_id)
                .values(connection_status="CONNECTED")
            )
        if node_obj is not None:
            node_obj.connection_status = "CONNECTED"

    async def _asyncRandomSleep(self, lo_ms: int = 0, hi_ms: int = 15):
        await asyncio.sleep(random.uniform(lo_ms / 1000.0, hi_ms / 1000.0))

    # ---- helpers for persistence tests ----

    class _FakeResult:
        def __init__(self, ids: list[uuid.UUID]):
            self._ids = ids

        def __iter__(self):
            for value in self._ids:
                yield (value,)

    class _FakeSession:
        def __init__(self, *, select_ids: list[uuid.UUID], effects: list[Optional[Exception]]):
            self._select_ids = select_ids
            self._effects = list(effects)
            self.commit_calls = 0
            self.rollback_calls = 0

        async def execute(self, stmt, params=None):
            visit = getattr(stmt, "__visit_name__", "")
            if visit == "select":
                return OpNetControllerTests._FakeResult(self._select_ids)
            if visit == "insert":
                effect = self._effects.pop(0) if self._effects else None
                if isinstance(effect, Exception):
                    raise effect
                return OpNetControllerTests._FakeResult([])
            raise AssertionError(f"Unexpected statement: {stmt!r}")

        async def commit(self):
            self.commit_calls += 1

        async def rollback(self):
            self.rollback_calls += 1

    _SerializationError = type("SerializationError", (Exception,), {})
    _CockroachReadWithinUncertaintyError = type(
        "ReadWithinUncertaintyIntervalError",
        (Exception,),
        {"sqlstate": "40001"},
    )

    # ---- tests ----

    async def test_loadAllControllersLoadsPresentRows(self):
        matching = [(uuid.uuid4(), USECASE, "ctl-1"), (uuid.uuid4(), USECASE, "ctl-2")]
        other = (uuid.uuid4(), ALT_USECASE, "ctl-other")
        await self._asyncSeedControllers(matching + [other])

        await self.coll.async_loadAllControllers(session_maker=self.Session)

        for cid, _, name in matching:
            ctl = await self.coll.async_getController(session_maker=self.Session, controller_id=cid)
            self.assertEqual(ctl.getName(), name)

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getController(session_maker=self.Session, controller_id=other[0])
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_loadAllControllersHandlesEmpty(self):
        # Should not raise when nothing is present; cache remains empty.
        await self.coll.async_loadAllControllers(session_maker=self.Session)
        with self.assertRaises(OpNetError):
            await self.coll.async_getController(
                session_maker=self.Session,
                controller_id=uuid.uuid4(),
            )

    async def test_refreshControllersRemovesMissingRows(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-refresh-remove",
        )
        cid = inst.getId()

        # ensure cached
        await self.coll.async_getController(session_maker=self.Session, controller_id=cid)

        # Hard delete behind the scenes
        async with self.Session.begin() as s:
            await s.execute(
                delete(TabControllers).where(
                    (TabControllers.id == cid)
                    & (TabControllers.cluster_id == self.cluster_id)
                )
            )

        await self.coll.async_refreshControllers(
            session_maker=self.Session,
            controller_ids=[cid],
        )

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getController(session_maker=self.Session, controller_id=cid)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_getControllerMissingRaisesNotFound(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getController(
                session_maker=self.Session,
                controller_id=uuid.uuid4(),
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_getControllerSeedsCacheFromDb(self):
        cid = uuid.uuid4()
        await self._asyncSeedControllers([(cid, USECASE, "ctl-db-cache")])

        first = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=cid,
        )
        second = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=cid,
        )
        self.assertIs(first, second)

    async def test_asyncRefreshControllerUpdatesCachedInstance(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-original",
        )
        cached = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=inst.getId(),
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabControllers)
                .where(TabControllers.id == cached.getId())
                .values(name="ctl-updated")
            )

        # Cached instance should still reflect the original value.
        again = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=inst.getId(),
        )
        self.assertIs(cached, again)
        self.assertEqual(cached.getName(), "ctl-original")

        await cached.async_refresh()

        self.assertEqual(cached.getName(), "ctl-updated")

    async def test_asyncRefreshControllerRaisesWhenMissing(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-to-delete",
        )
        cached = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=inst.getId(),
        )

        async with self.Session.begin() as session:
            await session.execute(delete(TabControllers).where(TabControllers.id == cached.getId()))

        with self.assertRaises(OpNetError) as ctx:
            await cached.async_refresh()
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_createControllerPopulatesCache(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-cache",
        )
        cached = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=inst.getId(),
        )
        self.assertIs(inst, cached)

    async def test_createControllerDuplicateNameRaises(self):
        await self.coll.async_createController(
            session_maker=self.Session,
            name="dup-name",
        )

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createController(
                session_maker=self.Session,
                name="dup-name",
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.ALREADY_EXISTS)

    async def test_createControllerExistingNameDifferentUsecaseFails(self):
        await self._asyncSeedControllers([(uuid.uuid4(), ALT_USECASE, "ctl-conflict")])

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createController(
                session_maker=self.Session,
                name="ctl-conflict",
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

    async def test_createControllerIntegrityErrorNoRowRaises(self):
        """An insert refused by a constraint other than the name's (here the
        cluster foreign key: the collection's cluster has no `tab_clusters`
        row) leaves no controller behind and is FAILED_PRECONDITION, not
        ALREADY_EXISTS: the lookup after the IntegrityError finds no
        controller under the name."""
        unknownClusterId = uuid.uuid4()
        orphanCollection = OpNetControllerCollection(
            cluster_id=unknownClusterId,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        try:
            with self.assertRaises(OpNetError) as ctx:
                await orphanCollection.async_createController(
                    session_maker=self.Session,
                    name="ctl-integrity-gap",
                )
        finally:
            await orphanCollection.async_close()

        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)
        self.assertIsInstance(ctx.exception.__cause__, IntegrityError)
        async with self.Session() as session:
            persisted = (
                await session.execute(
                    select(func.count())
                    .select_from(TabControllers)
                    .where(TabControllers.name == "ctl-integrity-gap")
                )
            ).scalar_one()
        self.assertEqual(0, persisted)

    async def test_refreshControllersLoadsAllWhenIdsNone(self):
        seeded = [(uuid.uuid4(), USECASE, "ctl-refresh-all-1"), (uuid.uuid4(), USECASE, "ctl-refresh-all-2")]
        other = (uuid.uuid4(), ALT_USECASE, "ctl-refresh-all-foreign")
        await self._asyncSeedControllers(seeded + [other])

        await self.coll.async_refreshControllers(
            session_maker=self.Session,
            controller_ids=None,
        )

        for cid, _, name in seeded:
            ctl = await self.coll.async_getController(
                session_maker=self.Session,
                controller_id=cid,
            )
            self.assertEqual(ctl.getName(), name)

        with self.assertRaises(OpNetError):
            await self.coll.async_getController(
                session_maker=self.Session,
                controller_id=other[0],
            )

    async def test_refreshControllersEmptyListNoop(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-refresh-empty",
        )

        cached_before = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=inst.getId(),
        )

        await self.coll.async_refreshControllers(
            session_maker=self.Session,
            controller_ids=[],
        )

        cached_after = await self.coll.async_getController(
            session_maker=self.Session,
            controller_id=inst.getId(),
        )
        self.assertIs(cached_before, cached_after)

    async def test_stopControllerDeletesRow(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-stop",
        )
        cid = inst.getId()

        await self.coll.async_stopController(
            session_maker=self.Session,
            controller_id=cid,
        )

        # DB no longer has the row
        async with self.Session() as s:
            count = (
                await s.execute(
                    select(func.count())
                    .select_from(TabControllers)
                    .where(
                        (TabControllers.id == cid)
                        & (TabControllers.cluster_id == self.cluster_id)
                    )
                )
            ).scalar_one()
            self.assertEqual(count, 0)

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getController(session_maker=self.Session, controller_id=cid)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_stopControllerAllowsRecreateWithSameName(self):
        inst = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-stop-recreate",
        )
        original_id = inst.getId()

        await self.coll.async_stopController(
            session_maker=self.Session,
            controller_id=original_id,
        )

        recreated = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-stop-recreate",
        )
        self.assertNotEqual(recreated.getId(), original_id)

        async with self.Session() as s:
            (count,) = (
                await s.execute(
                    select(func.count())
                    .select_from(TabControllers)
                    .where(
                        (TabControllers.name == "ctl-stop-recreate")
                        & (TabControllers.cluster_id == self.cluster_id)
                    )
                )
            ).one()
            self.assertEqual(count, 1)

    async def test_stopControllerMissingRaisesNotFound(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_stopController(
                session_maker=self.Session,
                controller_id=uuid.uuid4(),
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_refreshControllersIgnoresForeignUsecase(self):
        cid = uuid.uuid4()
        await self._asyncSeedControllers([(cid, ALT_USECASE, "foreign")])

        await self.coll.async_refreshControllers(
            session_maker=self.Session,
            controller_ids=[cid],
        )
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getController(session_maker=self.Session, controller_id=cid)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_concurrentCreateControllerOnlyOneSucceeds(self):
        name = "ctl-concurrent"

        async def _create():
            await self._asyncRandomSleep()
            return await self.coll.async_createController(
                session_maker=self.Session,
                name=name,
            )

        results = await asyncio.gather(*[_create() for _ in range(6)], return_exceptions=True)

        successes = [r for r in results if isinstance(r, OpNetController)]
        errors = [r for r in results if isinstance(r, OpNetError)]
        self.assertEqual(len(successes), 1)
        self.assertEqual(len(errors), 5)
        self.assertTrue(all(e.code == OpNetErrorCode.ALREADY_EXISTS for e in errors))

        async with self.Session() as s:
            (count,) = (
                await s.execute(
                    select(func.count())
                    .select_from(TabControllers)
                    .where(
                        (TabControllers.name == name)
                        & (TabControllers.cluster_id == self.cluster_id)
                    )
                )
            ).one()
            self.assertEqual(count, 1)

    async def test_asyncCaptureHeartbeatReturnsSuccessfulResponse(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-success",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-success",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)
        heartbeats = [OpNetNodeToCtlHeartbeat() for _ in range(5)]
        responses = await asyncio.gather(
            *(self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=hb) for hb in heartbeats)
        )
        for response in responses:
            self.assertTrue(response.result.ok)
            self.assertEqual(response.result.message, "")
        async with self.Session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == node.id)
            )
            ).scalar_one()
            self.assertEqual(count, len(heartbeats))

    async def _asyncSeedHeartbeat(self, node_id, ts):
        async with self.Session() as session:
            async with session.begin():
                await session.execute(
                    insert(TabNodeHeartbeats).values(
                        node_id=node_id,
                        ts=ts,
                        heartbeat=b"seeded",
                    )
                )

    async def _asyncCountHeartbeats(self, node_id) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == node_id)
                )
            ).scalar_one()

    async def test_asyncPruneHeartbeatsRemovesOnlyRowsOlderThanTheWindow(self):
        # tab_node_heartbeats is append-only. On a persistent volume it grows
        # without bound unless the controller prunes it, so this covers the
        # retention pass directly rather than waiting on its timer.
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-retention",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-retention",
        )

        now = datetime.utcnow()
        stale = [now - timedelta(hours=3), now - timedelta(minutes=90)]
        fresh = [now - timedelta(minutes=45), now - timedelta(minutes=1)]
        for ts in stale + fresh:
            await self._asyncSeedHeartbeat(node.id, ts)
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 4)

        removed = await self.coll.async_pruneHeartbeatsOnce()

        self.assertEqual(removed, len(stale))
        self.assertEqual(await self._asyncCountHeartbeats(node.id), len(fresh))

        async with self.Session() as session:
            remaining = (
                await session.execute(
                    select(TabNodeHeartbeats.ts).where(
                        TabNodeHeartbeats.node_id == node.id
                    )
                )
            ).scalars().all()
        cutoff = now - timedelta(hours=1)
        for ts in remaining:
            self.assertGreater(ts.replace(tzinfo=None), cutoff)

    async def test_asyncPruneHeartbeatsDeletesInBatches(self):
        # A batch size below the number of stale rows must still remove all of
        # them; the loop keeps going until a short batch comes back.
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-retention-batched",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-retention-batched",
        )

        old = datetime.utcnow() - timedelta(hours=72)
        for _ in range(5):
            await self._asyncSeedHeartbeat(node.id, old)

        self.coll._heartbeat_retention_batch_size = 2
        removed = await self.coll.async_pruneHeartbeatsOnce()

        self.assertEqual(removed, 5)
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 0)

    # ---- latest-heartbeat row and retention (operator scaling design §13) ----

    async def _async_createConnectedNode(self, name: str):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name=f"ctl-{name}",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name=f"node-{name}",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)
        return node

    async def _async_latestRows(self, node_id: uuid.UUID) -> list[TabNodeLatestHeartbeats]:
        async with self.Session() as session:
            return list(
                (
                    await session.execute(
                        select(TabNodeLatestHeartbeats).where(
                            TabNodeLatestHeartbeats.node_id == node_id
                        )
                    )
                ).scalars().all()
            )

    async def _async_backdateHistory(self, node_id: uuid.UUID, age: timedelta) -> None:
        async with self.Session.begin() as session:
            await session.execute(
                update(TabNodeHeartbeats)
                .where(TabNodeHeartbeats.node_id == node_id)
                .values(ts=func.now() - age)
            )

    async def test_heartbeatUpsertsLatestRow(self):
        node = await self._async_createConnectedNode("latest-upsert")
        first = OpNetNodeToCtlHeartbeat(
            operator_status=OperatorStatus.NOT_STARTED,
            operator_status_message="first",
        )
        second = OpNetNodeToCtlHeartbeat(
            operator_status=OperatorStatus.RUNNING,
            operator_status_message="second",
        )
        # Each capture awaits its own batch's persistence, so these are two
        # separate batches.
        response = await self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=first)
        self.assertTrue(response.result.ok)
        response = await self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=second)
        self.assertTrue(response.result.ok)

        latest_rows = await self._async_latestRows(node.id)
        self.assertEqual(len(latest_rows), 1)
        stored = OpNetNodeToCtlHeartbeat()
        stored.ParseFromString(latest_rows[0].heartbeat)
        self.assertEqual(stored, second)
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 2)

    async def test_heartbeatBatchWithRepeatedNodeKeepsLastPayload(self):
        node = await self._async_createConnectedNode("latest-repeated")
        loop = asyncio.get_running_loop()
        payloads = [
            OpNetNodeToCtlHeartbeat(
                operator_status=OperatorStatus.NOT_STARTED,
                operator_status_message="earlier",
            ),
            OpNetNodeToCtlHeartbeat(
                operator_status=OperatorStatus.RUNNING,
                operator_status_message="last",
            ),
        ]
        batch = [
            _HeartbeatSubmission(
                heartbeat=payload,
                node_id=node.id,
                response_future=loop.create_future(),
            )
            for payload in payloads
        ]

        # One transaction for the whole batch against the real database: a
        # second ON CONFLICT hit on the same row in one statement would fail it.
        async with self.Session() as session:
            result = await self.coll._async_tryPersistBatch(session, batch)

        self.assertIsNotNone(result)
        self.assertTrue(result.success, f"batch persistence failed: {result.reason}")
        latest_rows = await self._async_latestRows(node.id)
        self.assertEqual(len(latest_rows), 1)
        stored = OpNetNodeToCtlHeartbeat()
        stored.ParseFromString(latest_rows[0].heartbeat)
        self.assertEqual(stored, payloads[-1])
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 2)

    async def test_nodeStatusesReadLatestRow(self):
        node = await self._async_createConnectedNode("latest-status")
        await self.coll.async_captureHeartbeat(
            node_id=node.id,
            heartbeat=OpNetNodeToCtlHeartbeat(operator_status=OperatorStatus.NOT_STARTED),
        )
        await self.coll.async_captureHeartbeat(
            node_id=node.id,
            heartbeat=OpNetNodeToCtlHeartbeat(
                operator_status=OperatorStatus.RUNNING,
                operator_status_message="running",
            ),
        )
        async with self.Session.begin() as session:
            await session.execute(
                delete(TabNodeHeartbeats).where(TabNodeHeartbeats.node_id == node.id)
            )
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 0)

        snapshots = await self.coll.async_getNodeStatuses(
            session_maker=self.Session,
            node_ids=[node.id],
        )

        snapshot = snapshots[node.id]
        self.assertTrue(snapshot.has_heartbeat)
        self.assertEqual(snapshot.status, OperatorStatus.RUNNING)
        self.assertEqual(snapshot.message, "running")
        self.assertEqual(
            snapshot.status_source,
            opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PAYLOAD,
        )
        latest_rows = await self._async_latestRows(node.id)
        self.assertEqual(
            snapshot.heartbeat_unix_ms,
            int(latest_rows[0].ts.timestamp() * 1000),
        )
        # Age is measured against database time; the row was just written.
        self.assertGreaterEqual(snapshot.heartbeat_age_ms, 0)
        self.assertLess(snapshot.heartbeat_age_ms, 60_000)

    async def test_pruneKeepsLatestRowAndDropsOldHistory(self):
        node = await self._async_createConnectedNode("latest-prune")
        for _ in range(2):
            response = await self.coll.async_captureHeartbeat(
                node_id=node.id,
                heartbeat=OpNetNodeToCtlHeartbeat(operator_status=OperatorStatus.RUNNING),
            )
            self.assertTrue(response.result.ok)
        await self._async_backdateHistory(node.id, timedelta(hours=2))

        removed = await self.coll.async_pruneHeartbeatsOnce()

        self.assertEqual(removed, 2)
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 0)
        self.assertEqual(len(await self._async_latestRows(node.id)), 1)
        snapshots = await self.coll.async_getNodeStatuses(
            session_maker=self.Session,
            node_ids=[node.id],
        )
        self.assertEqual(snapshots[node.id].status, OperatorStatus.RUNNING)

    async def test_pruneStopsAtBatchCap(self):
        node = await self._async_createConnectedNode("latest-prune-cap")
        old = datetime.utcnow() - timedelta(hours=3)
        for _ in range(7):
            await self._asyncSeedHeartbeat(node.id, old)
        self.coll._heartbeat_retention_batch_size = 2
        self.coll._heartbeat_retention_max_batches_per_run = 2

        with _captureOpNetControllerLogs(level=logging.INFO) as captured:
            first_removed = await self.coll.async_pruneHeartbeatsOnce()

        self.assertEqual(first_removed, 4)
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 3)
        self.assertTrue(
            any(
                "stopped at batch cap" in record.getMessage()
                and "removed=4" in record.getMessage()
                for record in captured.records
            )
        )

        second_removed = await self.coll.async_pruneHeartbeatsOnce()

        self.assertEqual(second_removed, 3)
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 0)

    async def test_retentionDelayIsJittered(self):
        def _build(seed: int) -> OpNetControllerCollection:
            return OpNetControllerCollection(
                cluster_id=self.cluster_id,
                usecase=USECASE,
                substrateConfig=self.substrateConfig,
                node_collection=self.node_collection,
                node_session_maker=self.Session,
                heartbeat_retention_rng=random.Random(seed),
            )

        coll_a = _build(0)
        coll_b = _build(1)
        try:
            # No await since construction, so neither retention loop has drawn
            # from its RNG yet.
            first_a = coll_a._nextRetentionDelayS(first=True)
            first_b = coll_b._nextRetentionDelayS(first=True)
            self.assertGreaterEqual(first_a, 0.0)
            self.assertLess(first_a, 900.0)
            self.assertNotEqual(first_a, first_b)
            later = [coll_a._nextRetentionDelayS(first=False) for _ in range(50)]
            for delay in later:
                self.assertGreaterEqual(delay, 810.0)
                self.assertLessEqual(delay, 990.0)
            self.assertGreater(len(set(later)), 1)
        finally:
            await coll_a.async_close()
            await coll_b.async_close()

    async def test_retentionLoopDrawsFirstThenPeriodicJitter(self):
        """Checks which jitter draw the loop makes and in what order; test_retentionDelayIsJittered covers the delay arithmetic."""
        class _RecordingRandom(random.Random):
            """Records every uniform() call; returns 0.01 first, then 1.0."""

            def __init__(self) -> None:
                super().__init__(0)
                self.calls: list[tuple[float, float]] = []

            def uniform(self, a, b):
                self.calls.append((a, b))
                return 0.01 if len(self.calls) == 1 else 1.0

        node = await self._async_createConnectedNode("retention-loop")
        await self._asyncSeedHeartbeat(node.id, datetime.utcnow())
        await self._async_backdateHistory(node.id, timedelta(hours=2))
        self.assertEqual(await self._asyncCountHeartbeats(node.id), 1)

        rng = _RecordingRandom()
        # The constructor starts the retention loop; this is its production path.
        coll = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_collection=self.node_collection,
            node_session_maker=self.Session,
            heartbeat_retention_interval_s=0.05,
            heartbeat_retention_rng=rng,
        )
        try:
            deadline = asyncio.get_running_loop().time() + 2.0
            pruned = False
            while asyncio.get_running_loop().time() < deadline:
                if await self._asyncCountHeartbeats(node.id) == 0 and len(rng.calls) >= 2:
                    pruned = True
                    break
                await asyncio.sleep(0.02)

            self.assertTrue(pruned, f"backdated row not pruned; rng calls={rng.calls}")
            self.assertEqual(rng.calls[0], (0, 0.05))
            later = rng.calls[1:]
            self.assertGreaterEqual(len(later), 1)
            for call in later:
                self.assertEqual(call, (0.9, 1.1))
        finally:
            await coll.async_close()
        self.assertIsNone(coll._heartbeat_retention_task)

    async def test_nodesWithoutHeartbeatsUsesLatestRow(self):
        stale_node = await self._async_createConnectedNode("latest-stale")
        fresh_node = await self._async_createConnectedNode("latest-fresh")
        for node in (stale_node, fresh_node):
            response = await self.coll.async_captureHeartbeat(
                node_id=node.id,
                heartbeat=OpNetNodeToCtlHeartbeat(operator_status=OperatorStatus.RUNNING),
            )
            self.assertTrue(response.result.ok)
        async with self.Session.begin() as session:
            await session.execute(
                update(TabNodeLatestHeartbeats)
                .where(TabNodeLatestHeartbeats.node_id == stale_node.id)
                .values(ts=func.now() - timedelta(minutes=11))
            )

        node_ids = await self.coll.async_getNodesWithoutHeartbeats(session_maker=self.Session)

        self.assertIn(stale_node.id, node_ids)
        self.assertNotIn(fresh_node.id, node_ids)

    async def test_asyncCaptureHeartbeatRejectsWhenNodeDisconnected(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-disconnected",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-disconnected",
        )
        response = await self.coll.async_captureHeartbeat(
            node_id=node.id,
            heartbeat=OpNetNodeToCtlHeartbeat(),
        )
        self.assertFalse(response.result.ok)
        self.assertIn("not connected", response.result.message)
        async with self.Session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == node.id)
                )
            ).scalar_one()
            self.assertEqual(count, 0)

    async def test_asyncCaptureHeartbeatRefreshesDisconnectedCache(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-refresh",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-refresh",
        )
        await self._asyncMarkNodeConnected(node.id)
        node.connection_status = "DISCONNECTED"  # simulate stale cache entry

        response = await self.coll.async_captureHeartbeat(
            node_id=node.id,
            heartbeat=OpNetNodeToCtlHeartbeat(),
        )

        self.assertTrue(response.result.ok)
        refreshed = self.node_collection.getCachedNode(node.id)
        self.assertIsNotNone(refreshed)
        self.assertEqual(refreshed.connection_status, "CONNECTED")
        async with self.Session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == node.id)
                )
            ).scalar_one()
            self.assertEqual(count, 1)

    async def test_asyncCaptureHeartbeatMixedConnectedAndDisconnected(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-mixed",
        )
        connected_node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-connected",
        )
        disconnected_node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-disconnected-mixed",
        )
        await self._asyncMarkNodeConnected(connected_node.id, node_obj=connected_node)

        hb_connected = OpNetNodeToCtlHeartbeat()
        hb_disconnected = OpNetNodeToCtlHeartbeat()
        response_connected = await self.coll.async_captureHeartbeat(
            node_id=connected_node.id,
            heartbeat=hb_connected,
        )
        response_disconnected = await self.coll.async_captureHeartbeat(
            node_id=disconnected_node.id,
            heartbeat=hb_disconnected,
        )

        self.assertTrue(response_connected.result.ok)
        self.assertFalse(response_disconnected.result.ok)
        self.assertIn("not connected", response_disconnected.result.message)
        async with self.Session() as session:
            count_connected = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == connected_node.id)
                )
            ).scalar_one()
            count_disconnected = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == disconnected_node.id)
                )
            ).scalar_one()
        self.assertEqual(count_connected, 1)
        self.assertEqual(count_disconnected, 0)

    async def test_asyncGetNodeStatusesReturnsLatestHeartbeat(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-latest",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-latest",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)

        first = OpNetNodeToCtlHeartbeat(operator_status=OperatorStatus.NOT_STARTED)
        await self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=first)
        await asyncio.sleep(0.01)

        latest = OpNetNodeToCtlHeartbeat(
            operator_status=OperatorStatus.RUNNING,
            operator_status_message="running",
        )
        await self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=latest)

        snapshots = await self.coll.async_getNodeStatuses(
            session_maker=self.Session,
            node_ids=[node.id],
        )
        snapshot = snapshots[node.id]
        self.assertTrue(snapshot.has_heartbeat)
        self.assertEqual(snapshot.status, OperatorStatus.RUNNING)
        self.assertEqual(snapshot.message, "running")
        self.assertGreater(snapshot.heartbeat_unix_ms, 0)
        self.assertGreaterEqual(snapshot.heartbeat_age_ms, 0)
        self.assertEqual(
            snapshot.status_source,
            opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PAYLOAD,
        )
        self.assertEqual(snapshot.detail_message, "running")

    async def test_asyncGetNodeStatusesReturnsRecordedHeartbeat(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-min",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-min",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)

        heartbeat = OpNetNodeToCtlHeartbeat(operator_status=OperatorStatus.RUNNING)
        await self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=heartbeat)

        snapshots = await self.coll.async_getNodeStatuses(
            session_maker=self.Session,
            node_ids=[node.id],
        )
        snapshot = snapshots[node.id]
        self.assertTrue(snapshot.has_heartbeat)
        self.assertEqual(snapshot.status, OperatorStatus.RUNNING)
        self.assertGreater(snapshot.heartbeat_unix_ms, 0)
        self.assertGreaterEqual(snapshot.heartbeat_age_ms, 0)

    async def test_asyncGetNodeStatusesReturnsParseFailureMetadata(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-parse-failure",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-parse-failure",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)

        async with self.Session() as session:
            await session.execute(
                insert(TabNodeLatestHeartbeats).values(
                    node_id=node.id,
                    ts=func.now(),
                    heartbeat=b"not-a-proto",
                )
            )
            await session.commit()

        snapshots = await self.coll.async_getNodeStatuses(
            session_maker=self.Session,
            node_ids=[node.id],
        )
        snapshot = snapshots[node.id]
        self.assertTrue(snapshot.has_heartbeat)
        self.assertEqual(snapshot.status, OperatorStatus.OPERATOR_STATUS_UNSPECIFIED)
        self.assertEqual(snapshot.message, "failed to parse heartbeat payload")
        self.assertGreater(snapshot.heartbeat_unix_ms, 0)
        self.assertGreaterEqual(snapshot.heartbeat_age_ms, 0)
        self.assertEqual(
            snapshot.status_source,
            opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PARSE_FAILURE,
        )
        self.assertEqual(snapshot.detail_message, "failed to parse heartbeat payload")

    async def test_asyncCaptureHeartbeatUsesOverrideResponse(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-override",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-override",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)

        override_response = OpNetCtlToNodeHeartbeat(
            result=Result(ok=False, message="override-response"),
        )
        async with self.Session() as session:
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node.id,
                    resp_override=override_response.SerializeToString(),
                )
            )
            await session.commit()

        heartbeats = [OpNetNodeToCtlHeartbeat() for _ in range(3)]
        responses = await asyncio.gather(
            *(self.coll.async_captureHeartbeat(node_id=node.id, heartbeat=hb) for hb in heartbeats)
        )

        expected_bytes = override_response.SerializeToString()
        for response in responses:
            self.assertEqual(response.SerializeToString(), expected_bytes)

        await self._assertDeliveriesEventually(node_id=node.id, expected=len(heartbeats))

    async def test_asyncCaptureHeartbeatUsesOverrideResponseForMultipleNodes(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-override-multi",
        )
        node_a = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-override-a",
        )
        node_b = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-override-b",
        )
        await self._asyncMarkNodeConnected(node_a.id, node_obj=node_a)
        await self._asyncMarkNodeConnected(node_b.id, node_obj=node_b)

        override_a = OpNetCtlToNodeHeartbeat(result=Result(ok=False, message="override-a"))
        override_b = OpNetCtlToNodeHeartbeat(result=Result(ok=True, message="override-b"))

        async with self.Session() as session:
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node_a.id,
                    resp_override=override_a.SerializeToString(),
                )
            )
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node_b.id,
                    resp_override=override_b.SerializeToString(),
                )
            )
            await session.commit()

        heartbeats_a = [OpNetNodeToCtlHeartbeat() for _ in range(2)]
        heartbeats_b = [OpNetNodeToCtlHeartbeat() for _ in range(3)]

        responses = await asyncio.gather(
            *(
                self.coll.async_captureHeartbeat(node_id=node_a.id, heartbeat=hb)
                for hb in heartbeats_a
            ),
            *(
                self.coll.async_captureHeartbeat(node_id=node_b.id, heartbeat=hb)
                for hb in heartbeats_b
            ),
        )

        expected_bytes = {
            node_a.id: override_a.SerializeToString(),
            node_b.id: override_b.SerializeToString(),
        }
        node_response_counts = {node_a.id: len(heartbeats_a), node_b.id: len(heartbeats_b)}

        actual_counts = {node_a.id: 0, node_b.id: 0}
        for response in responses:
            serialized = response.SerializeToString()
            if serialized == expected_bytes[node_a.id]:
                actual_counts[node_a.id] += 1
            elif serialized == expected_bytes[node_b.id]:
                actual_counts[node_b.id] += 1
            else:
                self.fail("Observed response that does not match any override payload.")

        self.assertEqual(actual_counts, node_response_counts)

        await self._assertDeliveriesEventually(node_id=node_a.id, expected=len(heartbeats_a))
        await self._assertDeliveriesEventually(node_id=node_b.id, expected=len(heartbeats_b))

    async def test_asyncSetHeartbeatRespResetsDeliveryCount(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-set-heartbeat-resp-reset",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-set-heartbeat-resp-reset",
        )

        async with self.Session() as session:
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node.id,
                    resp_override=OpNetCtlToNodeHeartbeat(
                        result=Result(ok=True, message="before")
                    ).SerializeToString(),
                    num_deliveries=9,
                )
            )
            await session.commit()

        await self.coll.async_setHeartbeatResp(
            session_maker=self.Session,
            entries=[
                (
                    node.id,
                    OpNetCtlToNodeHeartbeat(result=Result(ok=False, message="after")),
                )
            ],
        )

        async with self.Session() as session:
            row = (
                await session.execute(
                    select(
                        TabHeartbeatResponseOverrides.resp_override,
                        TabHeartbeatResponseOverrides.num_deliveries,
                    ).where(TabHeartbeatResponseOverrides.node_id == node.id)
                )
            ).one()
        resp_override, num_deliveries = row
        response_proto = OpNetCtlToNodeHeartbeat()
        response_proto.ParseFromString(resp_override)
        self.assertFalse(response_proto.result.ok)
        self.assertEqual(response_proto.result.message, "after")
        self.assertEqual(num_deliveries, 0)

    async def test_asyncSetHeartbeatRespRejectsDuplicateNodeIds(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-set-heartbeat-resp-duplicates",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-set-heartbeat-resp-duplicates",
        )

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_setHeartbeatResp(
                session_maker=self.Session,
                entries=[
                    (node.id, OpNetCtlToNodeHeartbeat()),
                    (node.id, OpNetCtlToNodeHeartbeat()),
                ],
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.INVALID_ARGUMENT)
        self.assertIn("duplicate", ctx.exception.message)

    async def test_asyncSetHeartbeatRespMissingNodeFails(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_setHeartbeatResp(
                session_maker=self.Session,
                entries=[(uuid.uuid4(), OpNetCtlToNodeHeartbeat())],
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_asyncGetNumHeartbeatDeliveriesReturnsCounts(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-get-deliveries",
        )
        node_a = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-get-deliveries-a",
        )
        node_b = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-get-deliveries-b",
        )
        async with self.Session() as session:
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node_a.id,
                    resp_override=OpNetCtlToNodeHeartbeat().SerializeToString(),
                    num_deliveries=3,
                )
            )
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node_b.id,
                    resp_override=OpNetCtlToNodeHeartbeat().SerializeToString(),
                    num_deliveries=7,
                )
            )
            await session.commit()

        counts = await self.coll.async_getNumHeartbeatDeliveries(
            session_maker=self.Session,
            node_ids=[node_a.id, node_b.id],
        )
        self.assertEqual(counts[node_a.id], 3)
        self.assertEqual(counts[node_b.id], 7)

    async def test_asyncGetNumHeartbeatDeliveriesMissingOverrideFails(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-get-deliveries-missing-override",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-get-deliveries-missing-override",
        )

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getNumHeartbeatDeliveries(
                session_maker=self.Session,
                node_ids=[node.id],
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def _assertDeliveriesEventually(self, *, node_id: uuid.UUID, expected: int) -> None:
        """Retry-check num_deliveries to avoid racing the override counter update."""
        attempts = 4  # initial read + 3 retries
        for i in range(attempts):
            async with self.Session() as session:
                deliveries = (
                    await session.execute(
                        select(TabHeartbeatResponseOverrides.num_deliveries).where(
                            TabHeartbeatResponseOverrides.node_id == node_id
                        )
                    )
                ).scalar_one()
            if deliveries >= expected:
                self.assertEqual(deliveries, expected)
                return
            if i == attempts - 1:
                self.assertEqual(deliveries, expected)
                return
            await asyncio.sleep(0.5)

    async def test_asyncCaptureHeartbeatWithoutOverrideLeavesCountersUntouched(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-no-override",
        )
        node_with_override = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-with-override",
        )
        node_without_override = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-without-override",
        )
        await self._asyncMarkNodeConnected(node_with_override.id, node_obj=node_with_override)
        await self._asyncMarkNodeConnected(node_without_override.id, node_obj=node_without_override)

        override_proto = OpNetCtlToNodeHeartbeat(result=Result(ok=False, message="unused"))
        async with self.Session() as session:
            await session.execute(
                insert(TabHeartbeatResponseOverrides).values(
                    node_id=node_with_override.id,
                    resp_override=override_proto.SerializeToString(),
                )
            )
            await session.commit()

        response = await self.coll.async_captureHeartbeat(
            node_id=node_without_override.id,
            heartbeat=OpNetNodeToCtlHeartbeat(),
        )
        self.assertTrue(response.result.ok)

        async with self.Session() as session:
            deliveries = (
                await session.execute(
                    select(TabHeartbeatResponseOverrides.num_deliveries).where(
                        TabHeartbeatResponseOverrides.node_id == node_with_override.id
                    )
                )
            ).scalar_one()
            self.assertEqual(deliveries, 0)

            persisted = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == node_without_override.id)
                )
            ).scalar_one()
            self.assertEqual(persisted, 1)

    async def test_asyncCaptureHeartbeatMissingNodeReturnsError(self):
        missing_node_id = uuid.uuid4()
        heartbeat = OpNetNodeToCtlHeartbeat()
        response = await self.coll.async_captureHeartbeat(
            node_id=missing_node_id,
            heartbeat=heartbeat,
        )
        self.assertFalse(response.result.ok)
        self.assertIn("Node not found", response.result.message)
        async with self.Session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id == missing_node_id)
                )
            ).scalar_one()
            self.assertEqual(count, 0)

    async def test_getNodeCollectionDefaultsWhenNotProvided(self):
        coll = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        try:
            returned = coll.getNodeCollection()
            self.assertIsInstance(returned, OpNetNodeCollection)
        finally:
            await coll.async_close()

    async def test_getLinkCollectionDefaultsWhenNotProvided(self):
        coll = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        try:
            returned = coll.getLinkCollection()
            self.assertIsInstance(returned, OpNetLinkCollection)
        finally:
            await coll.async_close()

    async def test_asyncCaptureHeartbeatHandlesNodeDeletedDuringInsert(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-deleted",
        )
        deleted_node_ids: list[uuid.UUID] = []

        async def _launch_and_maybe_fail() -> None:
            node = await self.node_collection.async_createNode(
                session_maker=self.Session,
                controller_id=controller.getId(),
                name=f"node-heartbeat-deleted-{uuid.uuid4()}",
            )
            await self._asyncMarkNodeConnected(node.id, node_obj=node)
            deleted_node_ids.append(node.id)
            tasks = [
                asyncio.create_task(
                    self.coll.async_captureHeartbeat(
                        node_id=node.id,
                        heartbeat=OpNetNodeToCtlHeartbeat(),
                    )
                )
                for _ in range(5)
            ]
            await asyncio.sleep(0)
            await self.node_collection.async_removeNode(
                session_maker=self.Session,
                node_id=node.id,
            )

            results = await asyncio.gather(*tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    self.fail(f"Heartbeat task raised unexpected exception: {result!r}")
                if result.result.ok:
                    continue
                self.assertFalse(
                    result.result.ok,
                    "Expected at least one heartbeat delivery to fail when node is deleted.",
                )
                self.assertTrue(
                    result.result.message,
                    "Failed heartbeat should provide an explanatory message.",
                )

        await _launch_and_maybe_fail()

        async with self.Session() as session:
            count = (
                await session.execute(
                    select(func.count())
                    .select_from(TabNodeHeartbeats)
                    .where(TabNodeHeartbeats.node_id.in_(deleted_node_ids))
                )
            ).scalar_one()
            self.assertEqual(count, 0)

    async def test_tryPersistBatchRetriesSerializationOnce(self):
        node_id = uuid.uuid4()
        submission = _HeartbeatSubmission(
            heartbeat=OpNetNodeToCtlHeartbeat(),
            node_id=node_id,
            response_future=asyncio.get_running_loop().create_future(),
        )
        db_error = DBAPIError("stmt", None, self._SerializationError())
        session = self._FakeSession(select_ids=[node_id], effects=[db_error, None])

        result = await self.coll._async_tryPersistBatch(session, [submission])

        self.assertTrue(result.success)
        self.assertEqual(session.rollback_calls, 1)
        self.assertEqual(session.commit_calls, 1)

    async def test_tryPersistBatchIdentifiesMissingNodeOnIntegrityError(self):
        node_id = uuid.uuid4()
        submission = _HeartbeatSubmission(
            heartbeat=OpNetNodeToCtlHeartbeat(),
            node_id=node_id,
            response_future=asyncio.get_running_loop().create_future(),
        )
        integrity_error = IntegrityError("stmt", None, None)
        session = self._FakeSession(select_ids=[node_id], effects=[integrity_error])

        result = await self.coll._async_tryPersistBatch(session, [submission])

        self.assertFalse(result.success)
        self.assertEqual(result.reason, "missing_node")
        self.assertEqual(session.rollback_calls, 1)
        self.assertEqual(session.commit_calls, 0)

    async def test_tryPersistBatchReportsSerializationExhausted(self):
        node_id = uuid.uuid4()
        submission = _HeartbeatSubmission(
            heartbeat=OpNetNodeToCtlHeartbeat(),
            node_id=node_id,
            response_future=asyncio.get_running_loop().create_future(),
        )
        db_error = DBAPIError("stmt", None, self._SerializationError())
        session = self._FakeSession(select_ids=[node_id], effects=[db_error] * 5)

        result = await self.coll._async_tryPersistBatch(session, [submission])

        self.assertFalse(result.success)
        self.assertEqual(result.reason, "serialization_exhausted")
        self.assertEqual(session.rollback_calls, 5)

    async def test_tryPersistBatchTreatsCockroachSerializationAsRetryable(self):
        node_id = uuid.uuid4()
        submission = _HeartbeatSubmission(
            heartbeat=OpNetNodeToCtlHeartbeat(),
            node_id=node_id,
            response_future=asyncio.get_running_loop().create_future(),
        )
        db_error = DBAPIError(
            "stmt",
            None,
            self._CockroachReadWithinUncertaintyError(),
        )
        session = self._FakeSession(select_ids=[node_id], effects=[db_error, None])

        result = await self.coll._async_tryPersistBatch(session, [submission])

        self.assertTrue(result.success)
        self.assertEqual(session.rollback_calls, 1)
        self.assertEqual(session.commit_calls, 1)

    async def test_asyncPersistHeartbeatsMapsMissingNodeReason(self):
        node_id = uuid.uuid4()
        submission = _HeartbeatSubmission(
            heartbeat=OpNetNodeToCtlHeartbeat(),
            node_id=node_id,
            response_future=asyncio.get_running_loop().create_future(),
        )

        with patch.object(
            self.coll,
            "_async_tryPersistBatch",
            AsyncMock(return_value=_HeartbeatPersistResult(success=False, reason="missing_node")),
        ):
            await self.coll._async_persistHeartbeats([submission])

        response = submission.response_future.result()
        self.assertFalse(response.result.ok)
        self.assertIn("Node not found", response.result.message)

    async def test_asyncPersistHeartbeatsMapsSerializationExhaustedReason(self):
        node_id = uuid.uuid4()
        submission = _HeartbeatSubmission(
            heartbeat=OpNetNodeToCtlHeartbeat(),
            node_id=node_id,
            response_future=asyncio.get_running_loop().create_future(),
        )

        with patch.object(
            self.coll,
            "_async_tryPersistBatch",
            AsyncMock(
                return_value=_HeartbeatPersistResult(
                    success=False, reason="serialization_exhausted"
                )
            ),
        ):
            await self.coll._async_persistHeartbeats([submission])

        response = submission.response_future.result()
        self.assertFalse(response.result.ok)
        self.assertIn("after retries", response.result.message)

    async def test_asyncCaptureHeartbeatLoadsNodeFromDbOnCacheMiss(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-db",
        )
        node_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabNodes).values(
                    id=node_id,
                    name="node-heartbeat-db",
                    controller_id=controller.getId(),
                    connection_status="CONNECTED",
                )
            )

        fresh_node_collection = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )
        coll = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_collection=fresh_node_collection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=0.01,
        )
        try:
            response = await coll.async_captureHeartbeat(
                node_id=node_id,
                heartbeat=OpNetNodeToCtlHeartbeat(),
            )
            self.assertTrue(response.result.ok)
            async with self.Session() as session:
                count = (
                    await session.execute(
                        select(func.count())
                        .select_from(TabNodeHeartbeats)
                        .where(TabNodeHeartbeats.node_id == node_id)
                    )
                ).scalar_one()
                self.assertEqual(count, 1)
        finally:
            await coll.async_close()

    async def test_asyncCaptureHeartbeatLogsPeriodicSummary(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-summary",
        )
        node = await self.node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-summary",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)
        self.coll._heartbeat_summary_interval_s = 0.0

        with _captureOpNetControllerLogs(level=logging.INFO) as captureHandler:
            response = await self.coll.async_captureHeartbeat(
                node_id=node.id,
                heartbeat=OpNetNodeToCtlHeartbeat(),
            )
            await asyncio.sleep(0.05)

        self.assertTrue(response.result.ok)
        recordsByEvent = {
            record.__dict__.get(lumesof_logging.EVENT): record
            for record in captureHandler.records
            if lumesof_logging.EVENT in record.__dict__
        }
        summaryRecord = recordsByEvent["lumeflow.opnet.heartbeat.summary"]
        self.assertEqual(
            summaryRecord.__dict__[lumesof_logging.LUMESOF_CLUSTER_ID],
            str(self.cluster_id),
        )
        self.assertEqual(summaryRecord.__dict__[lumesof_logging.LUMESOF_USECASE], USECASE)
        self.assertEqual(summaryRecord.__dict__["heartbeat.batch_count"], 1)
        self.assertEqual(summaryRecord.__dict__["heartbeat.heartbeat_count"], 1)
        self.assertEqual(summaryRecord.__dict__["heartbeat.persisted_count"], 1)
        self.assertEqual(summaryRecord.__dict__["heartbeat.failure_count"], 0)

    async def test_asyncCaptureHeartbeatLogsFailingNodeId(self):
        missingNodeId = uuid.uuid4()
        with _captureOpNetControllerLogs(level=logging.WARNING) as captureHandler:
            response = await self.coll.async_captureHeartbeat(
                node_id=missingNodeId,
                heartbeat=OpNetNodeToCtlHeartbeat(),
            )

        self.assertFalse(response.result.ok)
        recordsByEvent = {
            record.__dict__.get(lumesof_logging.EVENT): record
            for record in captureHandler.records
            if lumesof_logging.EVENT in record.__dict__
        }
        rejectedRecord = recordsByEvent["lumeflow.opnet.heartbeat.rejected"]
        self.assertEqual(
            rejectedRecord.__dict__[lumesof_logging.LUMESOF_NODE_ID],
            str(missingNodeId),
        )
        self.assertEqual(
            rejectedRecord.__dict__[lumesof_logging.EXCEPTION],
            "Node not found in this collection.",
        )

    async def test_constructorRejectsNonPositiveHeartbeatBatchingInterval(self):
        with self.assertRaises(ValueError):
            OpNetControllerCollection(
                cluster_id=self.cluster_id,
                usecase=USECASE,
                substrateConfig=self.substrateConfig,
                node_collection=self.node_collection,
                node_session_maker=self.Session,
                heartbeat_batching_interval_s=0.0,
            )

    async def test_asyncCloseCancelsPendingHeartbeats(self):
        controller = await self.coll.async_createController(
            session_maker=self.Session,
            name="ctl-heartbeat-cancel",
        )
        temp_node_collection = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )
        node = await temp_node_collection.async_createNode(
            session_maker=self.Session,
            controller_id=controller.getId(),
            name="node-heartbeat-cancel-temp",
        )
        await self._asyncMarkNodeConnected(node.id, node_obj=node)
        coll = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_collection=temp_node_collection,
            node_session_maker=self.Session,
            heartbeat_batching_interval_s=3600.0,
        )
        try:
            heartbeats = [OpNetNodeToCtlHeartbeat() for _ in range(3)]
            tasks = [
                asyncio.create_task(coll.async_captureHeartbeat(node_id=node.id, heartbeat=hb))
                for hb in heartbeats
            ]
            await asyncio.sleep(0)
            await coll.async_close()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            self.assertTrue(all(isinstance(r, asyncio.CancelledError) for r in results))
        finally:
            await coll.async_close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
