import asyncio
import logging
import unittest
import uuid
import random

from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from sqlalchemy import delete, insert, select, func, update
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool
from sqlalchemy.exc import DBAPIError, IntegrityError

from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.crdb.schemas.flow.db_orm_models import (
    TabClusters,
    TabControllers,
    TabLinks,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_error import OpNetError, OpNetErrorCode
from lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate import (
    OpNetLink,
    OpNetLinkCollection,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig

logger = logging.getLogger(__name__)

USECASE = "OPERATORS"
ALT_USECASE = "VIRTUAL_MACHINES"
_BRAFT_GROUP_ID = "opnet-substrate-test"


class OpNetLinkTests(IsolatedAsyncioTestCase):
    _SerializationError = type("FakeLinkSerializationError", (Exception,), {"sqlstate": "40001"})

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
        self.coll = OpNetLinkCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )

    async def asyncTearDown(self):
        await self.engine.dispose()

    async def _asyncSeedCluster(self, cluster_id: uuid.UUID, name: str) -> None:
        async with self.Session.begin() as s:
            await s.execute(insert(TabClusters).values(id=cluster_id, name=name))

    async def _asyncSeedControllers(self, items: list[tuple[uuid.UUID, str, str]]) -> None:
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

    async def _asyncSeedLinks(self, items: list[tuple[uuid.UUID, uuid.UUID, str, bytes]]) -> None:
        if not items:
            return
        async with self.Session.begin() as s:
            for lid, cid, name, payload in items:
                await s.execute(
                    insert(TabLinks).values(
                        id=lid,
                        controller_id=cid,
                        link_name=name,
                        payload_type=payload,
                    )
                )

    async def _asyncRandomSleep(self, lo_ms: int = 0, hi_ms: int = 15):
        await asyncio.sleep(random.uniform(lo_ms / 1000.0, hi_ms / 1000.0))

    async def test_loadAllLinksLoadsPresentRows(self):
        l1 = uuid.uuid4()
        l2 = uuid.uuid4()
        l3 = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (l1, self.controller_a, "orders.in", b"t1"),
                (l2, self.controller_a, "orders.out", b"t2"),
                (l3, self.controller_b, "metrics", b"t3"),
            ]
        )

        await self.coll.async_loadAllLinks(session_maker=self.Session)

        got1 = await self.coll.async_getLink(session_maker=self.Session, link_id=l1)
        got2 = await self.coll.async_getLink(session_maker=self.Session, link_id=l2)
        got3 = await self.coll.async_getLink(session_maker=self.Session, link_id=l3)

        self.assertEqual(got1.getName(), "orders.in")
        self.assertEqual(got2.getControllerId(), self.controller_a)
        self.assertEqual(got3.getControllerId(), self.controller_b)

    async def test_loadAllLinksHandlesEmpty(self):
        await self.coll.async_loadAllLinks(session_maker=self.Session)

        with self.assertRaises(OpNetError):
            await self.coll.async_getLink(
                session_maker=self.Session,
                link_id=uuid.uuid4(),
            )

    async def test_refreshLinksRemovesMissing(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="link-x",
            payload_type=b"payload",
        )
        lid = inst.getId()

        await self.coll.async_getLink(session_maker=self.Session, link_id=lid)

        async with self.Session.begin() as s:
            await s.execute(delete(TabLinks).where(TabLinks.id == lid))

        await self.coll.async_refreshLinks(session_maker=self.Session, link_ids=[lid])

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getLink(session_maker=self.Session, link_id=lid)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_getLinkMissingRaisesNotFound(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getLink(
                session_maker=self.Session,
                link_id=uuid.uuid4(),
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_getLinkSeedsCacheFromDb(self):
        lid = uuid.uuid4()
        await self._asyncSeedLinks([(lid, self.controller_a, "db-link", b"payload")])

        first = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=lid,
        )
        second = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=lid,
        )
        self.assertIs(first, second)

    async def test_createLinkPopulatesCache(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="cache-link",
            payload_type=b"payload",
        )
        cached = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=inst.getId(),
        )
        self.assertIs(inst, cached)

    async def test_createGathererSublinkPersistsMetadata(self):
        parent = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="gather-root",
            payload_type=b"parent",
        )
        gathererSublink = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="gather-root/left",
            payload_type=b"child",
            link_class="GATHERER_SUBLINK",
            parent_link_id=parent.getId(),
            group_subport="left",
        )

        self.assertEqual(gathererSublink.getLinkClass(), "GATHERER_SUBLINK")
        self.assertEqual(gathererSublink.getParentLinkId(), parent.getId())
        self.assertEqual(gathererSublink.getGroupSubport(), "left")

        async with self.Session.begin() as session:
            row = (
                await session.execute(
                    select(
                        TabLinks.link_class,
                        TabLinks.parent_link_id,
                        TabLinks.group_subport,
                    ).where(TabLinks.id == gathererSublink.getId())
                )
            ).one()
        self.assertEqual(row[0], "GATHERER_SUBLINK")
        self.assertEqual(row[1], parent.getId())
        self.assertEqual(row[2], "left")

    async def test_createGathererSublinkRejectsMissingParent(self):
        with self.assertRaises(OpNetError) as caught:
            await self.coll.async_createLink(
                session_maker=self.Session,
                controller_id=self.controller_a,
                link_name="gather-root/right",
                payload_type=b"child",
                link_class="GATHERER_SUBLINK",
                group_subport="right",
            )
        self.assertEqual(caught.exception.code, OpNetErrorCode.INVALID_ARGUMENT)

    async def test_asyncRefreshLinkUpdatesCachedInstance(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="link-original",
            payload_type=b"payload-1",
        )
        cached = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=inst.getId(),
        )

        async with self.Session.begin() as session:
            await session.execute(
                update(TabLinks)
                .where(TabLinks.id == cached.getId())
                .values(link_name="link-updated", payload_type=b"payload-2")
            )

        again = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=inst.getId(),
        )
        self.assertIs(again, cached)
        self.assertEqual(cached.getName(), "link-original")
        self.assertEqual(cached.getPayloadType(), b"payload-1")

        await cached.async_refresh()

        self.assertEqual(cached.getName(), "link-updated")
        self.assertEqual(cached.getPayloadType(), b"payload-2")

    async def test_asyncRefreshLinkRaisesWhenMissing(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="link-delete",
            payload_type=b"payload",
        )
        cached = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=inst.getId(),
        )

        async with self.Session.begin() as session:
            await session.execute(delete(TabLinks).where(TabLinks.id == cached.getId()))

        with self.assertRaises(OpNetError) as ctx:
            await cached.async_refresh()
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_createLinkNameConflictRaises(self):
        await self._asyncSeedLinks([(uuid.uuid4(), self.controller_a, "dup-name", b"p")])

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createLink(
                session_maker=self.Session,
                controller_id=self.controller_a,
                link_name="dup-name",
                payload_type=b"p",
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.ALREADY_EXISTS)

    async def test_createLinkControllerOutOfScopeFails(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createLink(
                session_maker=self.Session,
                controller_id=self.controller_other,
                link_name="out-of-scope",
                payload_type=b"p",
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

    async def test_createLinkIntegrityErrorNoRowRaises(self):
        class _ScalarResult:
            def __init__(self, value):
                self._value = value

            def scalar_one_or_none(self):
                return self._value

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
                if visit == "insert":
                    raise IntegrityError("insert", None, Exception("boom"))
                if visit == "select" and self.stage == 0:
                    self.stage += 1
                    return _ScalarResult(self.controller_id)
                return _EmptyResult()

            async def commit(self):  # pragma: no cover - should not be hit
                raise AssertionError("commit should not be called")

            async def rollback(self):
                self.rollback_called = True

        class _EmptyResult:
            def one_or_none(self):
                return None

            def scalar_one_or_none(self):
                return None

        fake_session = _ErroringSession()
        fake_session.controller_id = self.controller_a
        fake_session_maker = lambda: fake_session

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_createLink(
                session_maker=fake_session_maker,
                controller_id=self.controller_a,
                link_name="ctl-integrity-gap",
                payload_type=b"payload",
            )

        self.assertTrue(fake_session.rollback_called)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.FAILED_PRECONDITION)

    async def test_removeLinkDeletesRow(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="removable",
            payload_type=b"payload",
        )
        self.assertEqual(inst.getName(), "removable")

        lid = inst.getId()

        await self.coll.async_removeLink(session_maker=self.Session, link_id=lid)

        async with self.Session() as s:
            remaining = (
                await s.execute(
                    select(func.count()).select_from(TabLinks).where(TabLinks.id == lid)
                )
            ).scalar_one()
            self.assertEqual(remaining, 0)

        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_getLink(session_maker=self.Session, link_id=lid)
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_removeMissingRaisesNotFound(self):
        with self.assertRaises(OpNetError) as ctx:
            await self.coll.async_removeLink(
                session_maker=self.Session,
                link_id=uuid.uuid4(),
            )
        self.assertEqual(ctx.exception.code, OpNetErrorCode.NOT_FOUND)

    async def test_removeLinkAllowsRecreateWithSameName(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="reusable",
            payload_type=b"payload",
        )
        original_id = inst.getId()

        await self.coll.async_removeLink(
            session_maker=self.Session,
            link_id=original_id,
        )

        recreated = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="reusable",
            payload_type=b"payload",
        )
        self.assertNotEqual(recreated.getId(), original_id)

        async with self.Session() as s:
            (count,) = (
                await s.execute(
                    select(func.count())
                    .select_from(TabLinks)
                    .where(
                        (TabLinks.link_name == "reusable")
                        & (TabLinks.controller_id == self.controller_a)
                    )
                )
            ).one()
            self.assertEqual(count, 1)

    async def test_filters_by_controller_and_prefix(self):
        l1 = uuid.uuid4()
        l2 = uuid.uuid4()
        l3 = uuid.uuid4()
        l4 = uuid.uuid4()
        await self._asyncSeedLinks(
            [
                (l1, self.controller_a, "orders.in", b"a"),
                (l2, self.controller_a, "orders.out", b"a"),
                (l3, self.controller_b, "orders.audit", b"b"),
                (l4, self.controller_b, "metrics", b"b"),
            ]
        )

        await self.coll.async_loadAllLinks(
            session_maker=self.Session,
            controller_ids=[self.controller_a],
            name_prefix=None,
        )
        got1 = await self.coll.async_getLink(session_maker=self.Session, link_id=l1)
        got2 = await self.coll.async_getLink(session_maker=self.Session, link_id=l2)
        self.assertEqual(got1.getControllerId(), self.controller_a)
        self.assertEqual(got2.getControllerId(), self.controller_a)

        got3 = await self.coll.async_getLink(session_maker=self.Session, link_id=l3)
        self.assertEqual(got3.getControllerId(), self.controller_b)

        await self.coll.async_loadAllLinks(
            session_maker=self.Session,
            controller_ids=None,
            name_prefix="orders.",
        )
        got4 = await self.coll.async_getLink(session_maker=self.Session, link_id=l4)
        self.assertEqual(got4.getName(), "metrics")

    async def test_refreshLinksWithControllerFilter(self):
        lids = [uuid.uuid4() for _ in range(3)]
        await self._asyncSeedLinks(
            [
                (lids[0], self.controller_a, "a-1", b"x"),
                (lids[1], self.controller_b, "b-1", b"x"),
                (lids[2], self.controller_b, "b-2", b"x"),
            ]
        )

        await self.coll.async_refreshLinks(
            session_maker=self.Session,
            link_ids=lids,
        )
        await self.coll.async_getLink(session_maker=self.Session, link_id=lids[0])
        await self.coll.async_getLink(session_maker=self.Session, link_id=lids[1])
        await self.coll.async_getLink(session_maker=self.Session, link_id=lids[2])

        # Delete one link directly and refresh that subset
        async with self.Session.begin() as s:
            await s.execute(delete(TabLinks).where(TabLinks.id == lids[2]))

        await self.coll.async_refreshLinks(
            session_maker=self.Session,
            link_ids=[lids[1], lids[2]],
        )
        await self.coll.async_getLink(session_maker=self.Session, link_id=lids[1])
        with self.assertRaises(OpNetError):
            await self.coll.async_getLink(session_maker=self.Session, link_id=lids[2])

    async def test_loadAllRespectsPrefix(self):
        lids = [uuid.uuid4() for _ in range(3)]
        await self._asyncSeedLinks(
            [
                (lids[0], self.controller_a, "prod-us", b"p"),
                (lids[1], self.controller_a, "prod-eu", b"p"),
                (lids[2], self.controller_a, "dev-us", b"p"),
            ]
        )

        await self.coll.async_loadAllLinks(
            session_maker=self.Session,
            controller_ids=None,
            name_prefix="prod",
        )

        prod_links = []
        for lid in (lids[0], lids[1]):
            prod_links.append(
                await self.coll.async_getLink(session_maker=self.Session, link_id=lid)
            )
        self.assertEqual({link.getId() for link in prod_links}, {lids[0], lids[1]})

        dev_link = await self.coll.async_getLink(session_maker=self.Session, link_id=lids[2])
        self.assertEqual(dev_link.getName(), "dev-us")

    async def test_refreshLinksLoadsAllWhenIdsNone(self):
        lids = [uuid.uuid4() for _ in range(3)]
        await self._asyncSeedLinks(
            [
                (lids[0], self.controller_a, "load-all-1", b"p"),
                (lids[1], self.controller_a, "load-all-2", b"p"),
                (lids[2], self.controller_b, "load-all-3", b"p"),
            ]
        )

        await self.coll.async_refreshLinks(
            session_maker=self.Session,
            link_ids=None,
        )

        for lid in lids:
            link = await self.coll.async_getLink(
                session_maker=self.Session,
                link_id=lid,
            )
            self.assertIsNotNone(link)

    async def test_refreshLinksEmptyListNoop(self):
        inst = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="refresh-noop",
            payload_type=b"payload",
        )
        cached_before = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=inst.getId(),
        )

        await self.coll.async_refreshLinks(
            session_maker=self.Session,
            link_ids=[],
        )

        cached_after = await self.coll.async_getLink(
            session_maker=self.Session,
            link_id=inst.getId(),
        )
        self.assertIs(cached_before, cached_after)

    async def test_concurrentCreateLinkOnlyOneSucceeds(self):
        name = "race-link"

        async def _create():
            await self._asyncRandomSleep()
            return await self.coll.async_createLink(
                session_maker=self.Session,
                controller_id=self.controller_a,
                link_name=name,
                payload_type=b"payload",
            )

        results = await asyncio.gather(*[_create() for _ in range(6)], return_exceptions=True)

        successes = [r for r in results if isinstance(r, OpNetLink)]
        errors = [r for r in results if isinstance(r, OpNetError)]
        self.assertEqual(len(successes), 1)
        self.assertEqual(len(errors), 5)
        self.assertTrue(all(e.code == OpNetErrorCode.ALREADY_EXISTS for e in errors))

        async with self.Session() as s:
            (count,) = (
                await s.execute(
                    select(func.count())
                    .select_from(TabLinks)
                    .where(
                        (TabLinks.link_name == name)
                        & (TabLinks.controller_id == self.controller_a)
                    )
                )
            ).one()
            self.assertEqual(count, 1)

    async def test_concurrentCreateVsRefresh(self):
        name = "create-refresh"
        link_id_future: asyncio.Future[uuid.UUID] = asyncio.Future()

        async def creator():
            await self._asyncRandomSleep()
            inst = await self.coll.async_createLink(
                session_maker=self.Session,
                controller_id=self.controller_a,
                link_name=name,
                payload_type=b"p",
            )
            link_id_future.set_result(inst.getId())
            return inst

        async def refresher():
            lid = await link_id_future
            for _ in range(3):
                await self._asyncRandomSleep()
                await self.coll.async_refreshLinks(
                    session_maker=self.Session,
                    link_ids=[lid],
                )

        created, _ = await asyncio.gather(creator(), refresher())
        link = await self.coll.async_getLink(session_maker=self.Session, link_id=created.getId())
        self.assertEqual(link.getName(), name)

    async def test_asyncCreateLinkRetriesSerializationOnce(self):
        commit_calls = 0
        original_commit = AsyncSession.commit
        test_self = self

        async def flaky_commit(session_self):
            nonlocal commit_calls
            commit_calls += 1
            if commit_calls == 1:
                raise DBAPIError("stmt", None, test_self._SerializationError())
            return await original_commit(session_self)

        link_name = "retry-link"
        with patch.object(AsyncSession, "commit", new=flaky_commit), patch(
            "lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate.asyncio.sleep",
            new=AsyncMock(),
        ) as sleep_mock:
            inst = await self.coll.async_createLink(
                session_maker=self.Session,
                controller_id=self.controller_a,
                link_name=link_name,
                payload_type=b"p",
            )

        self.assertEqual(commit_calls, 2)
        self.assertEqual(inst.getName(), link_name)
        sleep_mock.assert_awaited()

    async def test_asyncRemoveLinkRetriesSerializationOnce(self):
        link = await self.coll.async_createLink(
            session_maker=self.Session,
            controller_id=self.controller_a,
            link_name="remove-retry",
            payload_type=b"p",
        )

        commit_calls = 0
        original_commit = AsyncSession.commit
        test_self = self

        async def flaky_commit(session_self):
            nonlocal commit_calls
            commit_calls += 1
            if commit_calls == 1:
                raise DBAPIError("stmt", None, test_self._SerializationError())
            return await original_commit(session_self)

        with patch.object(AsyncSession, "commit", new=flaky_commit), patch(
            "lumecode.actgraph.runtime.v1.opnet.opnet_link_substrate.asyncio.sleep",
            new=AsyncMock(),
        ) as sleep_mock:
            await self.coll.async_removeLink(session_maker=self.Session, link_id=link.getId())

        self.assertEqual(commit_calls, 2)
        sleep_mock.assert_awaited()


class OpNetLinkSerializationHelperTests(unittest.TestCase):
    def test_isSerializationError_detects_sqlstate(self):
        class FakeError(Exception):
            sqlstate = "40001"

        self.assertTrue(sqldb_utils.isRetryableSerializationError(FakeError()))

    def test_isSerializationError_detects_nested(self):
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

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
