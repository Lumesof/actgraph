"""Concurrent CreateNodes for one job must all succeed against the Flow DB.

Flow Server spins up every operator of a job at once
(`_async_createOperatorInstances`, at most 40 at a time), so the OpNet manager
runs one `async_createNode` per operator concurrently. The deployed engine is
SERIALIZABLE (`createAsyncEngine`), so this test uses the same isolation level.
"""

import asyncio
import collections
import logging
import time
import unittest
import uuid

from contextlib import asynccontextmanager
from unittest import IsolatedAsyncioTestCase

from sqlalchemy import event, insert, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.flow.db_orm_models import TabClusters, TabControllers, TabLinks
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_error import OpNetError, OpNetErrorCode
from lumecode.actgraph.runtime.v1.opnet.opnet_node_substrate import OpNetNodeCollection, PortInfo
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig

logger = logging.getLogger(__name__)

USECASE = "OPERATORS"
# The tool-call smoke DAG (`lumecode/test_apps/tool_call_smoketest/smoke_flow.py`):
# seven operators. Each call edge is a CALL link bound to its callers' CALL
# ports and its callee's SERVICE port; the events link is a REGULAR link with
# five producers; the agent's request and reply ports are the DAG's bridges.
# Each entry is (link name, link class, callee operator, service port).
_TOOL_CALL_LINKS = (
    ("inject-request", "REGULAR", None, None),
    ("retrieve-reply", "REGULAR", None, None),
    ("events", "REGULAR", None, None),
    ("call-echo", "CALL", "echo", "echo"),
    ("call-sum", "CALL", "sum", "sum"),
    ("call-hold", "CALL", "hold", "hold"),
    ("call-hold-status", "CALL", "hold", "status"),
    ("call-cycle-a", "CALL", "cycle-a", "serve"),
    ("call-cycle-b", "CALL", "cycle-b", "serve"),
)
# Each operator's ports as Flow Server sends them: (port name, kind, link name).
_TOOL_CALL_PORTS = {
    "agent": (
        ("request", "INGRESS_BRIDGE", "inject-request"),
        ("reply", "EGRESS_BRIDGE", "retrieve-reply"),
        ("events", "EGRESS", "events"),
        ("echo", "CALL", "call-echo"),
        ("sum", "CALL", "call-sum"),
        ("hold", "CALL", "call-hold"),
        ("hold_status", "CALL", "call-hold-status"),
        ("cycle", "CALL", "call-cycle-a"),
    ),
    "echo": (("echo", "SERVICE", "call-echo"),),
    "sum": (
        ("sum", "SERVICE", "call-sum"),
        ("echo", "CALL", "call-echo"),
        ("events", "EGRESS", "events"),
    ),
    "hold": (
        ("hold", "SERVICE", "call-hold"),
        ("status", "SERVICE", "call-hold-status"),
        ("events", "EGRESS", "events"),
    ),
    "cycle-a": (
        ("serve", "SERVICE", "call-cycle-a"),
        ("next", "CALL", "call-cycle-b"),
        ("events", "EGRESS", "events"),
    ),
    "cycle-b": (
        ("serve", "SERVICE", "call-cycle-b"),
        ("next", "CALL", "call-cycle-a"),
        ("events", "EGRESS", "events"),
    ),
    "sink": (("events", "INGRESS", "events"),),
}
_TOOL_CALL_ROUNDS = 20
_LARGE_JOB_NODES = 100
_LARGE_JOB_LINKS = 60
_LARGE_JOB_ROUNDS = 3
# Flow Server's DEFAULT_CREATE_EXECUTORS_MAX_PARALLELISM.
_FLOW_SERVER_CREATE_PARALLELISM = 40


class _RetryRecorder(logging.Handler):
    """Counts the retries async_runWithSerializationRetries logs."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.retries = 0
        self.resolvedAfter: collections.Counter[int] = collections.Counter()
        self.gaveUpAfter: collections.Counter[int] = collections.Counter()

    def emit(self, record: logging.LogRecord) -> None:
        message = str(record.msg)
        if message.startswith("Retrying after serialization conflict"):
            self.retries += 1
        elif message.startswith("Serialization conflict resolved after"):
            self.resolvedAfter[int(record.args[0])] += 1
        elif message.startswith("Giving up after"):
            self.gaveUpAfter[int(record.args[0])] += 1


class OpNetNodeConcurrentCreateTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)
        cls.test_ci = InmemoryDevClusterFlowDb()

    @classmethod
    def tearDownClass(cls):
        cls.test_ci.tearDown()

    async def asyncSetUp(self):
        self.engine = create_async_engine(
            self.__class__.test_ci.getSqlAlchemyDialectUrl(),
            async_creator=self.__class__.test_ci.async_getAsyncPgConn,
            poolclass=NullPool,
            isolation_level="SERIALIZABLE",
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)
        self.cluster_id = uuid.uuid4()
        async with self.Session.begin() as session:
            await session.execute(insert(TabClusters).values(id=self.cluster_id, name=f"c-{self.cluster_id.hex[:8]}"))
        self.substrateConfig = SubstrateConfig(
            groupId="opnet-substrate-test",
            managerTarget="unix:///tmp/opnet-substrate-manager-1of1.sock",
            nodeTarget="unix:///tmp/opnet-substrate-node-1of1.sock",
            pendingAckMaxDurationMillis=60000,
        )
        self.coll = OpNetNodeCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
        )
        self.retryRecorder = _RetryRecorder()
        logging.getLogger(sqldb_utils.__name__).addHandler(self.retryRecorder)

    async def asyncTearDown(self):
        logging.getLogger(sqldb_utils.__name__).removeHandler(self.retryRecorder)
        await self.engine.dispose()

    async def _async_seedJob(
        self, job_name: str, links_spec: list[tuple[str, str, str | None, str | None]]
    ) -> tuple[uuid.UUID, dict[str, uuid.UUID]]:
        """The job's controller and links, as Flow Server leaves them before CreateNodes: a
        CALL link already carries the callee its RegisterCallLinks recorded."""
        controller_id = uuid.uuid4()
        links = {name: uuid.uuid4() for name, _, _, _ in links_spec}
        async with self.Session.begin() as session:
            await session.execute(
                insert(TabControllers).values(
                    id=controller_id, usecase=USECASE, name=job_name, cluster_id=self.cluster_id
                )
            )
            for name, link_class, callee_operator, service_port in links_spec:
                await session.execute(
                    insert(TabLinks).values(
                        id=links[name],
                        controller_id=controller_id,
                        link_name=name,
                        payload_type=b"payload",
                        link_class=link_class,
                        callee_operator=callee_operator,
                        service_port=service_port,
                    )
                )
        return controller_id, links

    def _toolCallPorts(self, operator: str, links: dict[str, uuid.UUID]) -> list[PortInfo]:
        return [
            PortInfo(name=port_name, kind=kind, payload_type=b"t", link_id=links[link_name])
            for port_name, kind, link_name in _TOOL_CALL_PORTS[operator]
        ]

    def _largeJobPorts(self, node_index: int, links: dict[str, uuid.UUID]) -> list[PortInfo]:
        """One to four ports per node; about two thirds of them bound to a link.

        A port bound to a CALL link is a CALL or SERVICE port, one bound to a
        REGULAR link an EGRESS or INGRESS port, as Flow Server binds them."""
        link_names = list(links)
        ports = []
        for port_index in range(1 + node_index % 4):
            bound = (node_index + port_index) % 3 != 0
            link_name = link_names[(node_index * 7 + port_index) % len(link_names)] if bound else None
            if link_name is not None and link_name.startswith("call-"):
                kind = "CALL" if port_index % 2 else "SERVICE"
            else:
                kind = "EGRESS" if port_index % 2 else "INGRESS"
            ports.append(
                PortInfo(
                    name=f"port-{port_index}",
                    kind=kind,
                    payload_type=f"t-{port_index}".encode(),
                    link_id=links[link_name] if link_name is not None else None,
                )
            )
        return ports

    async def _async_createConcurrently(
        self,
        *,
        controller_id: uuid.UUID,
        nodes: list[tuple[str, list[PortInfo], list[str]]],
        parallelism: int | None,
    ) -> list[str]:
        """Create `nodes` (name, ports, declared KV stores) at once; the failures, one line each."""
        semaphore = asyncio.Semaphore(parallelism) if parallelism is not None else None

        async def _async_createOne(name: str, ports: list[PortInfo], kv_stores: list[str]):
            if semaphore is None:
                return await self.coll.async_createNode(
                    session_maker=self.Session,
                    controller_id=controller_id,
                    name=name,
                    ports=ports,
                    kv_stores=kv_stores,
                )
            async with semaphore:
                return await self.coll.async_createNode(
                    session_maker=self.Session,
                    controller_id=controller_id,
                    name=name,
                    ports=ports,
                    kv_stores=kv_stores,
                )

        results = await asyncio.gather(
            *(_async_createOne(name, ports, kv_stores) for name, ports, kv_stores in nodes),
            return_exceptions=True,
        )
        failures = []
        for (name, ports, kv_stores), result in zip(nodes, results):
            if isinstance(result, BaseException):
                failures.append(f"node={name} {type(result).__name__}: {str(result)[:200]}")
                continue
            self.assertEqual(name, result.name)
            # Read back from the database, not the cache: every port with its
            # kind, payload type and link binding, and the declared KV stores.
            await result.async_refreshPorts()
            self.assertEqual(
                {(port.name, port.kind, port.payload_type, port.link_id) for port in ports},
                {
                    (port.name, port.kind, port.payload_type, port.link_id)
                    for port in await result.async_listPorts()
                },
            )
            self.assertEqual(
                kv_stores,
                await self.coll.async_getNodeKvStores(session_maker=self.Session, node_id=result.id),
            )
        return failures

    def _logRetryDistribution(self, label: str, calls: int, failures: int, elapsed_s: float) -> None:
        recorder = self.retryRecorder
        distribution = dict(sorted(recorder.resolvedAfter.items()))
        distribution[0] = calls - sum(recorder.resolvedAfter.values()) - sum(recorder.gaveUpAfter.values())
        logger.info(
            f"{label}: calls={calls} failures={failures} retries={recorder.retries} "
            f"succeeded_after_retries={dict(sorted(distribution.items()))} "
            f"gave_up_after_retries={dict(sorted(recorder.gaveUpAfter.items()))} wall_s={elapsed_s:.2f}"
        )

    async def test_toolCallJobCreatesWithoutConflicts(self):
        failures: list[str] = []
        started = time.monotonic()
        for round_index in range(_TOOL_CALL_ROUNDS):
            controller_id, links = await self._async_seedJob(f"tool-call-{round_index}", list(_TOOL_CALL_LINKS))
            nodes = [(f"{op}-0-1", self._toolCallPorts(op, links), []) for op in _TOOL_CALL_PORTS]
            failures.extend(
                await self._async_createConcurrently(controller_id=controller_id, nodes=nodes, parallelism=None)
            )
        self._logRetryDistribution(
            "tool-call job", _TOOL_CALL_ROUNDS * len(_TOOL_CALL_PORTS), len(failures), time.monotonic() - started
        )
        self.assertEqual([], failures)
        self.assertEqual(0, self.retryRecorder.retries)

    async def _async_runLargeJob(self, parallelism: int | None) -> None:
        failures: list[str] = []
        started = time.monotonic()
        # Every third link is a CALL link, registered to a callee as RegisterCallLinks leaves it.
        links_spec = [
            (f"call-{index}", "CALL", f"op-{index}", "port-0")
            if index % 3 == 0
            else (f"link-{index}", "REGULAR", None, None)
            for index in range(_LARGE_JOB_LINKS)
        ]
        for round_index in range(_LARGE_JOB_ROUNDS):
            controller_id, links = await self._async_seedJob(f"large-{parallelism}-{round_index}", links_spec)
            # Every fifth node declares KV stores (`tab_nodes.kv_stores`).
            nodes = [
                (
                    f"op-{index}-0-1",
                    self._largeJobPorts(index, links),
                    ["threads", f"store-{index}"] if index % 5 == 0 else [],
                )
                for index in range(_LARGE_JOB_NODES)
            ]
            failures.extend(
                await self._async_createConcurrently(
                    controller_id=controller_id, nodes=nodes, parallelism=parallelism
                )
            )
        self._logRetryDistribution(
            f"{_LARGE_JOB_NODES}-node job parallelism={parallelism or 'uncapped'}",
            _LARGE_JOB_ROUNDS * _LARGE_JOB_NODES,
            len(failures),
            time.monotonic() - started,
        )
        self.assertEqual([], failures)
        self.assertEqual(0, self.retryRecorder.retries)

    async def test_hundredNodeJobCreatesWithoutConflictsUncapped(self):
        await self._async_runLargeJob(parallelism=None)

    async def test_hundredNodeJobCreatesWithoutConflictsAtFlowServerParallelism(self):
        await self._async_runLargeJob(parallelism=_FLOW_SERVER_CREATE_PARALLELISM)

    async def test_exhaustedSerializationRetriesRaiseAborted(self):
        """A create that conflicts on every attempt surfaces as ABORTED, which Flow Server retries."""
        controller_id, links = await self._async_seedJob("always-conflicts", [("events", "REGULAR", None, None)])
        # The real database raises the real serialization failure (SQLSTATE
        # 40001) on every insert into this controller's nodes.
        async with self.Session.begin() as session:
            await session.execute(
                text(
                    "CREATE FUNCTION cn_test_force_serialization_failure() RETURNS trigger AS $$ "
                    "BEGIN RAISE EXCEPTION 'forced conflict' USING ERRCODE = '40001'; END; "
                    "$$ LANGUAGE plpgsql"
                )
            )
            await session.execute(
                text(
                    "CREATE TRIGGER cn_test_force_serialization_failure BEFORE INSERT ON tab_nodes "
                    f"FOR EACH ROW WHEN (NEW.controller_id = '{controller_id}') "
                    "EXECUTE FUNCTION cn_test_force_serialization_failure()"
                )
            )
        try:
            with self.assertRaises(OpNetError) as raised:
                await self.coll.async_createNode(
                    session_maker=self.Session,
                    controller_id=controller_id,
                    name="sink-0-1",
                    ports=[PortInfo(name="events", kind="INGRESS", payload_type=b"t", link_id=links["events"])],
                )
        finally:
            async with self.Session.begin() as session:
                await session.execute(text("DROP TRIGGER cn_test_force_serialization_failure ON tab_nodes"))
                await session.execute(text("DROP FUNCTION cn_test_force_serialization_failure()"))
        self.assertEqual(OpNetErrorCode.ABORTED, raised.exception.code)
        self.assertTrue(sqldb_utils.isRetryableSerializationError(raised.exception.__cause__))
        self.assertEqual({4: 1}, dict(self.retryRecorder.gaveUpAfter))

    @asynccontextmanager
    async def _async_failFirstPortReads(self):
        """While open, the first read of each node's ports (`tab_ports` joined
        with its link bindings, by node id) fails with a real serialization
        failure (SQLSTATE 40001); a later read of the same node succeeds.
        Yields the parameters of the reads it failed."""
        async with self.Session.begin() as session:
            await session.execute(
                text(
                    "CREATE FUNCTION cn_test_raise_conflict() RETURNS boolean AS $$ "
                    "BEGIN RAISE EXCEPTION 'forced read conflict' USING ERRCODE = '40001'; END; "
                    "$$ LANGUAGE plpgsql VOLATILE"
                )
            )
        failedPortReads: set[str] = set()

        def _failFirstPortRead(conn, cursor, statement, parameters, context, executemany):
            if (
                "FROM tab_ports LEFT OUTER JOIN join_port_link_bindings" in statement
                and "WHERE tab_ports.node_id = " in statement
                and str(parameters) not in failedPortReads
            ):
                failedPortReads.add(str(parameters))
                return f"{statement} AND cn_test_raise_conflict()", parameters
            return statement, parameters

        event.listen(self.engine.sync_engine, "before_cursor_execute", _failFirstPortRead, retval=True)
        try:
            yield failedPortReads
        finally:
            event.remove(self.engine.sync_engine, "before_cursor_execute", _failFirstPortRead)
            async with self.Session.begin() as session:
                await session.execute(text("DROP FUNCTION cn_test_raise_conflict()"))

    async def test_concurrentJobCreatesSurviveSerializationFailures(self):
        """Jobs created at once, as Flow Server creates them, all succeed when
        each one's database work hits a serialization failure (stress 6).

        The real database raises the real failure (SQLSTATE 40001) once per
        job on its controller insert, and once per node on the first read of
        the node's ports, where the stress run's "conflict out to pivot"
        failed the read after CreateNodes had committed. Before the fix both
        reached Flow Server as UNKNOWN, which it does not retry."""
        jobNames = [f"conflict_job_{index}" for index in range(6)]
        nodesPerJob = 3
        controllers = OpNetControllerCollection(
            cluster_id=self.cluster_id,
            usecase=USECASE,
            substrateConfig=self.substrateConfig,
            node_collection=self.coll,
            node_session_maker=self.Session,
        )
        async with self.Session.begin() as session:
            await session.execute(
                text(
                    "CREATE FUNCTION cn_test_controller_conflict_once() RETURNS trigger AS $$ "
                    "BEGIN "
                    "IF nextval(('cn_fail_' || NEW.name)::regclass) = 1 THEN "
                    "RAISE EXCEPTION 'forced insert conflict' USING ERRCODE = '40001'; "
                    "END IF; RETURN NEW; END; "
                    "$$ LANGUAGE plpgsql"
                )
            )
            for jobName in jobNames:
                # A sequence advances whatever the transaction does, so it
                # counts attempts across the rolled-back ones.
                await session.execute(text(f"CREATE SEQUENCE cn_fail_{jobName}"))
            await session.execute(
                text(
                    "CREATE TRIGGER cn_test_controller_conflict_once BEFORE INSERT ON tab_controllers "
                    "FOR EACH ROW WHEN (NEW.name LIKE 'conflict_job_%') "
                    "EXECUTE FUNCTION cn_test_controller_conflict_once()"
                )
            )

        async def _async_createJob(jobName: str) -> list[str]:
            try:
                controller = await controllers.async_createController(session_maker=self.Session, name=jobName)
            except Exception as exc:
                return [f"{jobName} controller: {exc!r}"]

            async def _async_createNode(index: int) -> str | None:
                try:
                    node = await self.coll.async_createNode(
                        session_maker=self.Session,
                        controller_id=controller.getId(),
                        name=f"op-{index}-0-1",
                        ports=[
                            PortInfo(name="in", kind="INGRESS", payload_type=b"t", link_id=None),
                            PortInfo(name="out", kind="EGRESS", payload_type=b"t", link_id=None),
                        ],
                    )
                except Exception as exc:
                    return f"{jobName} node {index}: {exc!r}"
                portNames = sorted(port.name for port in await node.async_listPorts())
                if portNames != ["in", "out"]:
                    return f"{jobName} node {index}: cached ports {portNames}"
                return None

            results = await asyncio.gather(*(_async_createNode(index) for index in range(nodesPerJob)))
            return [failure for failure in results if failure is not None]

        try:
            async with self._async_failFirstPortReads():
                perJob = await asyncio.gather(*(_async_createJob(jobName) for jobName in jobNames))
        finally:
            await controllers.async_close()
            async with self.Session.begin() as session:
                await session.execute(
                    text("DROP TRIGGER cn_test_controller_conflict_once ON tab_controllers")
                )
                await session.execute(text("DROP FUNCTION cn_test_controller_conflict_once()"))
                for jobName in jobNames:
                    await session.execute(text(f"DROP SEQUENCE cn_fail_{jobName}"))

        failures = [failure for jobFailures in perJob for failure in jobFailures]
        self.assertEqual([], failures)
        # Every job's controller insert conflicted once and was retried.
        self.assertGreaterEqual(self.retryRecorder.resolvedAfter[1], len(jobNames))
        self.assertEqual({}, dict(self.retryRecorder.gaveUpAfter))

    async def test_existingNodeCreateSurvivesSerializationFailure(self):
        """CreateNodes for a node that already exists (Flow Server retrying a
        create whose reply it lost) returns the node with its ports cached
        when its port read hits a serialization failure: the check, the port
        upsert and the port read retry together in one transaction."""
        controller_id, links = await self._async_seedJob("existing-conflict", [("events", "REGULAR", None, None)])
        ports = [
            PortInfo(name="in", kind="INGRESS", payload_type=b"t", link_id=links["events"]),
            PortInfo(name="out", kind="EGRESS", payload_type=b"t", link_id=None),
        ]
        created = await self.coll.async_createNode(
            session_maker=self.Session, controller_id=controller_id, name="sink-0-1", ports=ports
        )
        # A fresh collection, as after an OpNet manager restart, so the
        # returned node's ports come from this create and not the cache.
        self.coll = OpNetNodeCollection(
            cluster_id=self.cluster_id, usecase=USECASE, substrateConfig=self.substrateConfig
        )

        async with self._async_failFirstPortReads() as failedPortReads:
            node = await self.coll.async_createNode(
                session_maker=self.Session, controller_id=controller_id, name="sink-0-1", ports=ports
            )

        self.assertEqual(created.id, node.id)
        self.assertEqual(1, len(failedPortReads))
        self.assertEqual(
            [("in", links["events"]), ("out", None)],
            sorted((port.name, port.link_id) for port in await node.async_listPorts()),
        )
        self.assertEqual({1: 1}, dict(self.retryRecorder.resolvedAfter))
        self.assertEqual({}, dict(self.retryRecorder.gaveUpAfter))


if __name__ == "__main__":
    unittest.main()
