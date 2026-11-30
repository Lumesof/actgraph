"""The twelve criteria of LangGraph design §15, each checked on real OpNet:
Flow Server, substrate, sidecar, the declared `threads` KV store, and the
operator container.

Each criterion maps to one test. Criteria that `langgraph_operator_integration_test`
already checks on real OpNet map to its tests; this module adds the others.
Criteria 8, 9, and 11 need a snapshot and a restore, a lease that expires, or a
completion order the substrate does not let a test force, so they map to the
tests that force them.

| § 15 | Test | What it asserts |
|---|---|---|
| 1 | `langgraph_operator_integration_test.test_runsInterruptsResumesAndSurvivesARedeliveredDriver`, reply 1 | each of `a`, `b`, `c` runs as its own keyed Promise, made once; the reply equals the in-process output and T is released IDLE |
| 2 | `langgraph_operator_integration_test.test_failureConflictNamespaceAckAndDeadline`, item 3 | a task fulfills, then its delivery nacks; the redelivery logs `Promise task skipped` and the leaf ran once |
| 3 | `langgraph_operator_integration_test.test_runsInterruptsResumesAndSurvivesARedeliveredDriver`, reply 4 | the driver raises after `c`'s outcome; the redelivery (attempt 2) takes T over, gets the same roots back, and no leaf ran twice |
| 4 | `test_criterion04DriverEvictedDuringFutureWaitReusesPromiseOperations` | the driver raises while `c`'s stub waits on its Promise; the redelivery takes T over and re-derives the step's roots (`replayed=True`); each leaf ran once |
| 5 | `langgraph_operator_integration_test.test_runsInterruptsResumesAndSurvivesARedeliveredDriver`, replies 2, 3, 5-8 | T before each resume is SUSPENDED with no owner; the resume completes like in process |
| 6 | `langgraph_operator_test.LangGraphOperatorRunTest.test_anotherRequestIsAnsweredBusyAndTakesOverOnlyAfterTheLeaseExpires`; `langgraph_operator_integration_test.test_failureConflictNamespaceAckAndDeadline`, item 1 | a request for a RUNNING thread is answered busy (in process); on real OpNet two requests at once each complete or are busy, since ingress deliveries are serialized per replica (design §6) |
| 7 | `test_criterion07OtherOperatorCannotReadOrCancelThreadOrPromiseState` and `langgraph_operator_integration_test.test_failureConflictNamespaceAckAndDeadline`, item 2 | the sink's own `threads` store holds no record of the operator's thread; awaiting or cancelling a leaf root from the sink is NOT_FOUND, while the same calls from the owner are not; a key the sink writes in its store leaves the operator's thread unchanged, and the thread runs again from its record |
| 8 | `//lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine:promise_snapshot_test` `test_restoreWithRootsInFlightContinuesWithSameState` and `:kv_store_test` `test_snapshotRestoreRoundTripsAndContinuesIdentically` | a snapshot with roots in flight restores outcomes, waiters, and fences, and a KV store's keys, values, and versions |
| 9 | `test_criterion09LatestCheckpointReadMatchesLangGraph`; `thread_run_test.ClaimTableTest.test_anExpiredLeaseIsTakenOverAsIdleOrSuspended`; `langgraph_operator_test.LangGraphOperatorRunTest.test_anotherRequestIsAnsweredBusyAndTakesOverOnlyAfterTheLeaseExpires` and `test_theReplyGoesOutBeforeTheReleaseAndARedeliveryAfterTheReleaseOnlyAcks` | the latest checkpoint and its pending writes, read through the saver, equal `InMemorySaver`'s, and no older checkpoint is found; a stalled owner's thread is taken over once its lease expires; a redelivery after the release only acks |
| 10 | `test_criterion10WritesAfterPutKeepOrdinaryAndReservedSlotRules` | writes recorded after the checkpoint's `put` keep the first ordinary value and the last reserved value, as `InMemorySaver` does; the suspended thread's pending writes equal `InMemorySaver`'s |
| 11 | `driver_loop_test.ThreadDriverTest.test_nLeavesReplayIdenticallyInAnyCompletionOrder` and `test_aCrashedFanOutReplaysTheSameLeavesUnderTheSameKeys`; `langgraph_operator_integration_test`, reply 4 | leaves completing in either order store the same writes and state; a redelivery re-derives the same Promise keys |
| 12 | `langgraph_operator_integration_test.test_runsInterruptsResumesAndSurvivesARedeliveredDriver`, replies 5-8 | `b` interrupts twice; each resume keeps the earlier answer, a resume of an answered interrupt is CONFLICT, and the run completes like in process |

The evidence paragraph of §15: `test_unregisteredLeafResultFailsTheRun`
checks serializer rejection end to end; `checkpoint_saver_test` checks the
sync and async saver methods on the same data.

All scenarios run in one job, in `setUpClass`; each test checks its part.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import shutil
import tempfile
import time
import unittest
import uuid
from datetime import datetime, timezone
from typing import Any

from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.types import INTERRUPT
from langgraph.types import Command

from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.tests.langgraph_opnet_harness import (
    NoopPublisher,
    OperatorImage,
    ScriptedDriver,
    async_callRetryingBusy,
    buildDag,
    decodeValue,
    encodeValue,
)
from lumecode.lumesof.langgraph.v1.tests.langgraph_test_operator import buildGraph, summarizeTuple
from lumecode.lumesof.langgraph.v1.tests.operator_log import operatorLogEntries

_LATEST_THREAD = "thread-latest"
_TWICE_THREAD = "thread-twice"
_READER_THREAD = "thread-reader"
_SLOTS_THREAD = "thread-slots"
_EVICT_THREAD = "thread-evict"
_UNREGISTERED_THREAD = "thread-unregistered"
_GUARDED_THREAD = "thread-guarded"
_PROBER_THREAD = "thread-prober"
# `b` and `c` of the evicted step sleep this long, so no child finishes
# before the driver is evicted.
_EVICT_LEAF_SECONDS = 3
# google.rpc NOT_FOUND.
_NOT_FOUND = 5
_LOG_WAIT_SECONDS = 90.0

_TEST_CI: InmemoryDevClusterFlowDb | None = None


def setUpModule() -> None:
    global _TEST_CI
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", force=True)
    _TEST_CI = InmemoryDevClusterFlowDb()


def tearDownModule() -> None:
    global _TEST_CI
    try:
        if _TEST_CI is not None:
            _TEST_CI.tearDown()
    finally:
        _TEST_CI = None


def _input(threadId: str, mode: str) -> envelope.LangGraphRequest:
    return envelope.LangGraphRequest(thread_id=threadId, input=encodeValue({"mode": mode, "trail": []}))


def _resume(threadId: str, answer: str) -> envelope.LangGraphRequest:
    return envelope.LangGraphRequest(thread_id=threadId, command=envelope.LangGraphCommand(resume=encodeValue(answer)))


def _logMessages(instanceRoot: str) -> str:
    """The message of each operator log line, one per line, in `timestamp`
    order, so lines of the two operators can be ordered. A line with no
    timestamp keeps the timestamp of the line before it."""
    entries: list[tuple[datetime, str]] = []
    timestamp = datetime.min.replace(tzinfo=timezone.utc)
    for entry in operatorLogEntries(instanceRoot):
        timestamp = entry.timestamp or timestamp
        entries.append((timestamp, entry.message))
    entries.sort(key=lambda entry: entry[0])
    return "\n".join(message for _, message in entries)


async def _async_waitForLog(instanceRoot: str, pattern: str, count: int = 1) -> list[str]:
    deadline = time.time() + _LOG_WAIT_SECONDS
    while True:
        found = re.findall(pattern, _logMessages(instanceRoot))
        if len(found) >= count:
            return found
        if time.time() > deadline:
            raise AssertionError(
                f"{pattern!r} was logged {len(found)} time(s), not {count}, within {_LOG_WAIT_SECONDS}s"
            )
        await asyncio.sleep(0.5)


class ConformanceCriteriaTest(unittest.IsolatedAsyncioTestCase):
    _operatorImage: OperatorImage | None = None
    _instanceRoot = ""
    _replies: dict[str, Any] = {}
    _log = ""

    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        cls._operatorImage = OperatorImage()
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        cls._instanceRoot = tempfile.mkdtemp(prefix="langgraph-conformance-", dir="/tmp")
        try:
            cls._operatorImage.publish()
            asyncio.run(cls._async_runJob())
        except Exception:
            try:
                cls._logOperatorLines()
            except Exception:  # noqa: BLE001 - the job's own error is the one to raise
                logging.exception("could not read the operator logs")
            finally:
                cls.tearDownClass()
            raise
        cls._logOperatorLines()

    @classmethod
    def _logOperatorLines(cls) -> None:
        cls._log = _logMessages(cls._instanceRoot)
        for line in cls._log.splitlines():
            if "LangGraph test" in line or "Problem" in line or line.startswith(("Promise created", "LangGraph claimed")):
                logging.info(f"operator: {line}")

    @classmethod
    def tearDownClass(cls) -> None:
        if cls._operatorImage is not None:
            cls._operatorImage.close()
        shutil.rmtree(cls._instanceRoot, ignore_errors=True)

    @classmethod
    async def _async_runJob(cls) -> None:
        replies = cls._replies
        instanceRoot = cls._instanceRoot

        async def async_script(syncClient: Any) -> None:
            replies["latest"] = await async_callRetryingBusy(syncClient, _input(_LATEST_THREAD, "plain"))
            first = await async_callRetryingBusy(syncClient, _input(_TWICE_THREAD, "twice"))
            second = await async_callRetryingBusy(syncClient, _resume(_TWICE_THREAD, "yes"))
            replies["twicePartial"] = [first, second]
            # Criteria 9 and 10: read the finished thread and the suspended one.
            replies["reader"] = await async_callRetryingBusy(
                syncClient, _input(_READER_THREAD, f"reader:{_LATEST_THREAD},{_TWICE_THREAD}")
            )
            third = await async_callRetryingBusy(syncClient, _resume(_TWICE_THREAD, "sure"))
            replies["twice"] = [first, second, third]
            replies["slots"] = await async_callRetryingBusy(syncClient, _input(_SLOTS_THREAD, "slots"))
            replies["evict"] = await async_callRetryingBusy(syncClient, _input(_EVICT_THREAD, f"slow:{_EVICT_LEAF_SECONDS}"))
            replies["unregistered"] = await async_callRetryingBusy(syncClient, _input(_UNREGISTERED_THREAD, "unregistered"))
            # Criterion 7: the owner, then the sink, try the guarded thread's last leaf root.
            replies["guarded"] = await async_callRetryingBusy(syncClient, _input(_GUARDED_THREAD, "plain"))
            replies["prober"] = await async_callRetryingBusy(syncClient, _input(_PROBER_THREAD, f"probe:{_GUARDED_THREAD}"))
            await _async_waitForLog(instanceRoot, r"LangGraph test sink write ")
            # The sink's write changed nothing of the operator's: the thread runs again from its record.
            replies["guardedAgain"] = await async_callRetryingBusy(syncClient, _input(_GUARDED_THREAD, "plain"))

        driver = ScriptedDriver(
            script=async_script,
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=buildDag(
                cls._operatorImage.image,
                {"role": "streaming", "evict-while-waiting-thread": _EVICT_THREAD},
                sink=True,
            ),
            publisher=NoopPublisher(),
            testClassName=cls.__name__,
            appId=f"langgraph-conformance-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()

    def _expected(self, mode: str) -> dict[str, Any]:
        return {"mode": mode, "trail": ["a", "b", "c"]}

    def _leafRuns(self, threadId: str, node: str) -> int:
        return self._log.count(f"LangGraph test leaf ran node={node} thread={threadId}")

    async def test_criterion04DriverEvictedDuringFutureWaitReusesPromiseOperations(self) -> None:
        reply = self._replies["evict"]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(decodeValue(reply.output), self._expected(f"slow:{_EVICT_LEAF_SECONDS}"))
        evictions = re.findall(
            rf"LangGraph test driver evicted while waiting thread={_EVICT_THREAD} root_id=(\S+)", self._log
        )
        self.assertEqual(len(evictions), 1, evictions)
        # The eviction came before either leaf of the step finished.
        evictedAt = self._log.index(f"LangGraph test driver evicted while waiting thread={_EVICT_THREAD}")
        for node in ("b", "c"):
            self.assertGreater(self._log.index(f"LangGraph test leaf done node={node} thread={_EVICT_THREAD}"), evictedAt)
        # The redelivery took T over and re-derived the step's roots: `b` and
        # `c` were made twice under the same keys, the second time replayed.
        self.assertRegex(self._log, rf"LangGraph claimed thread {_EVICT_THREAD} request=\S+ attempt=2 .* takeover=True")
        roots = re.findall(
            rf"LangGraph test leaf root thread={_EVICT_THREAD} task=(\w+) root_id=(\S+) replayed=(\w+)", self._log
        )
        for task in ("b", "c"):
            made = [(rootId, replayed) for name, rootId, replayed in roots if name == task]
            self.assertEqual(len(made), 2, made)
            self.assertEqual(made[1][0], made[0][0], made)
            self.assertEqual([replayed for _, replayed in made], ["False", "True"], made)
        for node in ("a", "b", "c"):
            self.assertEqual(self._leafRuns(_EVICT_THREAD, node), 1, node)

    async def test_criterion07OtherOperatorCannotReadOrCancelThreadOrPromiseState(self) -> None:
        guarded = self._replies["guarded"]
        self.assertEqual(guarded.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, guarded)
        prober = self._replies["prober"]
        self.assertEqual(prober.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, prober)
        roots = re.findall(rf"LangGraph test leaf root thread={_GUARDED_THREAD} task=\w+ root_id=(\S+)", self._log)
        probe = r"probe root_id=(\S+) await=(\S+) cancel=(\S+)"
        (owner,) = re.findall(rf"LangGraph test owner {probe}", self._log)
        (sink,) = re.findall(rf"LangGraph test sink {probe}", self._log)
        # Both probed the last leaf root of the guarded thread's first run.
        self.assertEqual(owner[0], roots[2])
        self.assertEqual(sink[0], roots[2])
        # The sink's namespace has no such root; the owner's has.
        self.assertEqual(sink[1:], (f"refused:PromiseError:{_NOT_FOUND}",) * 2, sink)
        for outcome in owner[1:]:
            self.assertNotIn(f":{_NOT_FOUND}", outcome, owner)
        # The sink's store is its own: the guarded thread's key was absent
        # there, and writing it left the operator's thread unchanged.
        (written,) = re.findall(rf"LangGraph test sink write thread={_GUARDED_THREAD} outcome=(\S+)", self._log)
        self.assertEqual(written, "created")
        again = self._replies["guardedAgain"]
        self.assertEqual(again.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, again)
        records = re.findall(
            rf"LangGraph test record before thread={_GUARDED_THREAD} found=(\w+) status=(\w*) owner=",
            self._log,
        )
        # A request sent again while busy saw T RUNNING first.
        self.assertEqual([record for record in records if record[1] != "RUNNING"], [("False", ""), ("True", "IDLE")], records)

    def _readerLine(self, threadId: str) -> tuple[Any, Any, Any]:
        (match,) = re.findall(
            rf"LangGraph test reader thread={threadId} latest=(.*) listed=(.*) older=(.*)", self._log
        )
        return tuple(json.loads(part) for part in match)

    async def test_criterion09LatestCheckpointReadMatchesLangGraph(self) -> None:
        reply = self._replies["latest"]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        reader = self._replies["reader"]
        self.assertEqual(reader.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reader)
        saver = InMemorySaver()
        graph = buildGraph().compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "in-process", "checkpoint_ns": ""}}
        self.assertEqual(decodeValue(reply.output), graph.invoke({"mode": "plain", "trail": []}, config))
        expected = summarizeTuple(saver.get_tuple(config))

        latest, listed, older = self._readerLine(_LATEST_THREAD)
        self.assertEqual(latest, expected)
        self.assertEqual(latest["values"], decodeValue(reply.output))
        # The first tier keeps the latest checkpoint only (design §14).
        self.assertEqual(listed, [expected])
        self.assertIsNone(older)

    async def test_criterion10WritesAfterPutKeepOrdinaryAndReservedSlotRules(self) -> None:
        # Writes recorded through the saver after the checkpoint's put keep the
        # first ordinary value and the last reserved one, as `InMemorySaver` does.
        slots = self._replies["slots"]
        self.assertEqual(slots.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, slots)
        reference = InMemorySaver()
        config = {"configurable": {"thread_id": "in-process", "checkpoint_ns": ""}}
        stored = reference.put(config, empty_checkpoint(), {"source": "input", "step": -1, "parents": {}}, {})
        for writes in ([("trail", "first"), (INTERRUPT, "ask-1")], [("trail", "second"), (INTERRUPT, "ask-2")]):
            reference.put_writes(stored, writes, "slot-task", "slot-path")
        expected = sorted(tuple(write) for write in reference.get_tuple(stored).pending_writes)
        self.assertEqual(expected, [("slot-task", INTERRUPT, "ask-2"), ("slot-task", "trail", "first")])
        self.assertEqual(sorted(tuple(write) for write in decodeValue(slots.output)["pending"]), expected)

        # Leaf `b`'s interrupt, and its finished sibling `c`'s writes, are
        # pending in the suspended thread's checkpoint as in `InMemorySaver`.
        first, second, third = self._replies["twice"]
        self.assertEqual(first.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, first)
        self.assertEqual(second.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, second)
        self.assertEqual(third.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, third)
        saver = InMemorySaver()
        graph = buildGraph().compile(checkpointer=saver)
        inProcess = {"configurable": {"thread_id": "in-process", "checkpoint_ns": ""}}
        graph.invoke({"mode": "twice", "trail": []}, inProcess)
        graph.invoke(Command(resume="yes"), inProcess)
        expectedSuspended = summarizeTuple(saver.get_tuple(inProcess))
        self.assertEqual(decodeValue(third.output), graph.invoke(Command(resume="sure"), inProcess))
        suspended, _, _ = self._readerLine(_TWICE_THREAD)
        channels = [channel for channel, _ in suspended["pendingWrites"]]
        self.assertIn(INTERRUPT, channels)
        self.assertEqual(suspended, expectedSuspended)

    async def test_unregisteredLeafResultFailsTheRun(self) -> None:
        reply = self._replies["unregistered"]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, reply)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, reply)
        self.assertIn("type not in the allowlist", reply.error.message)
        self.assertIn("UnregisteredValue", reply.error.message)


if __name__ == "__main__":
    unittest.main()
