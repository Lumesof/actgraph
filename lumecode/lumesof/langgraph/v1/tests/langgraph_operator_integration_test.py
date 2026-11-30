"""The LangGraph operator end to end on real OpNet: Flow Server, substrate,
sidecar, the declared `threads` KV store, and the operator container.

One sync job of `LangGraphTestOperator` (`a` then `b` and `c` in parallel, all
registered leaves) answers nine requests in order, each in one delivery
(LangGraph design §5):

1. a run that completes;
2. a run where `b` interrupts, answered INTERRUPTED;
3. a resume of that run, answered COMPLETED;
4. a run that fails once in the driver after `c`'s outcome, so the request is
   nacked and its redelivery takes the thread over;
5. a run where `b` calls `interrupt()` twice, answered INTERRUPTED;
6. a resume of it, answered INTERRUPTED by `b`'s second interrupt;
7. a resume naming an interrupt id that was never pending, answered FAILED
   with CONFLICT (both of `b`'s interrupts share one id: LangGraph names an
   interrupt by its task);
8. a resume of the second interrupt by that id, answered COMPLETED;
9. a run where `c`'s result is about 32 KiB, over the Promise inline outcome
   limit, answered COMPLETED: the result travels in `c`'s writes key.

Each reply is checked against the same graph run in process, and the operator
log against what the run must have done.

A second job runs the operator with `--api=functional`: one entrypoint request
completes with the in-process output, and each `@task` ran once in the driver.

A third job runs the operator with the `stream` port linked to a sink
operator from the same image: one request completes, and the sink logs a
gapless list of records under one claim version, the reply's generation, the
last one `terminal` COMPLETED.

A fourth job checks failure handling (design §12, §15 items 2, 6, 7) with its
own sync calls:

1. two requests for one thread at once: ingress deliveries are serialized on
   a replica, so with one replica the second queues behind the first and
   completes; one that reaches another replica while the thread runs is
   answered CONFLICT (design §6). Each reply is COMPLETED or CONFLICT, and at
   least one is COMPLETED;
2. the sink, another operator, finds no record of that thread in its own
   `threads` store;
3. a task that fulfills its Promise and then nacks its delivery: the
   redelivery skips the task, and the leaf ran once;
4. a request whose call timeout passes while `a` runs gets no reply; its run
   still releases the thread, and a later request on it completes;
5. a 256-byte thread id runs; a 257-byte one is refused.
"""

from __future__ import annotations

import asyncio
import logging
import re
import shutil
import tempfile
import time
import unittest
import uuid
from typing import Any

from google.protobuf import any_pb2
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.graph_validation import validateLangGraphLinks
from lumecode.lumesof.langgraph.v1.tests.langgraph_opnet_harness import (
    CALL_TIMEOUT_MS as _CALL_TIMEOUT_MS,
    OPERATOR_NAME as _OPERATOR_NAME,
    NoopPublisher as _NoopPublisher,
    OperatorImage,
    ScriptedDriver as _ScriptedDriver,
    async_call as _async_call,
    async_callRetryingBusy as _async_callRetryingBusy,
    isBusy as _isBusy,
    buildDag,
    decodeValue as _decode,
    encodeValue as _value,
    operatorLogs as _operatorLogs,
)
from lumecode.lumesof.langgraph.v1.tests.langgraph_test_operator import (
    BIG_CHARS,
    buildEntrypoint,
    buildGraph,
)
from lumesof.actgraph import Test

_TEST_CI: InmemoryDevClusterFlowDb | None = None
_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"

_COMPLETE_THREAD = "thread-complete"
_INTERRUPT_THREAD = "thread-interrupt"
_REDELIVER_THREAD = "thread-redeliver"
_FUNCTIONAL_THREAD = "thread-functional"
_TWICE_THREAD = "thread-twice"
_STREAM_THREAD = "thread-stream"
_CONFLICT_THREAD = "thread-conflict"
_ACK_THREAD = "thread-ack"
_DEADLINE_THREAD = "thread-deadline"
_BIG_THREAD = "thread-big"
# 256 bytes, the longest thread id the operator takes.
_LONGEST_THREAD = "thread-longest-".ljust(256, "t")
# `a` sleeps this long in the deadline run, more than three times the call
# timeout, so `b` and `c` are created past the request's deadline, their task
# deliveries are dropped, and the run fails: its FAILED reply and final stream
# record carry the expired deadline and are dropped, so the client sees
# nothing. Its `a` step committed, so the run releases the thread at that
# checkpoint and the next request continues from it.
_DEADLINE_LEAF_SECONDS = 30
_DEADLINE_CALL_TIMEOUT_MS = 8_000
_SINK_WAIT_SECONDS = 60.0


def _inProcess(*inputs: Any) -> list[Any]:
    graph = buildGraph().compile(checkpointer=InMemorySaver())
    config = {"configurable": {"thread_id": "in-process"}}
    return [graph.invoke(item, config) for item in inputs]


def _resume(threadId: str, value: Any) -> envelope.LangGraphRequest:
    return envelope.LangGraphRequest(thread_id=threadId, command=envelope.LangGraphCommand(resume=_value(value)))


class _Requests(Test.SyncGeneratorAndVerifier):
    """Sends the nine requests in order; each resume names its interrupt by
    the id an earlier reply gave."""

    def __init__(self) -> None:
        self.replies: list[envelope.LangGraphReply] = []
        self._sent = 0
        # The last request, sent again while its thread is busy (design §6:
        # a sequential caller may see busy briefly after a reply).
        self._last: any_pb2.Any | None = None
        self._busyTries = 0

    def _request(self) -> envelope.LangGraphRequest | None:
        if self._sent == 0:
            return envelope.LangGraphRequest(thread_id=_COMPLETE_THREAD, input=_value({"mode": "plain", "trail": []}))
        if self._sent == 1:
            return envelope.LangGraphRequest(thread_id=_INTERRUPT_THREAD, input=_value({"mode": "interrupt", "trail": []}))
        if self._sent == 2:
            return _resume(_INTERRUPT_THREAD, "yes")
        if self._sent == 3:
            return envelope.LangGraphRequest(thread_id=_REDELIVER_THREAD, input=_value({"mode": "plain", "trail": []}))
        if self._sent == 4:
            return envelope.LangGraphRequest(thread_id=_TWICE_THREAD, input=_value({"mode": "twice", "trail": []}))
        if self._sent == 5:
            return _resume(_TWICE_THREAD, {self.replies[4].interrupts.items[0].id: "yes"})
        if self._sent == 6:
            # An interrupt id that was never pending on the thread.
            return _resume(_TWICE_THREAD, {"0" * 32: "late"})
        if self._sent == 7:
            return _resume(_TWICE_THREAD, {self.replies[5].interrupts.items[0].id: "sure"})
        if self._sent == 8:
            return envelope.LangGraphRequest(thread_id=_BIG_THREAD, input=_value({"mode": "big", "trail": []}))
        return None

    async def generate(self) -> any_pb2.Any | None:
        if self._busyTries:
            await asyncio.sleep(min(0.2 * 2**self._busyTries, 5.0))
            return self._last
        request = self._request()
        if request is None:
            return None
        self._sent += 1
        payload = any_pb2.Any()
        payload.Pack(request)
        self._last = payload
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        reply = envelope.LangGraphReply()
        if not message.Unpack(reply):
            return False
        if _isBusy(reply) and self._busyTries < 10:
            logging.info(f"reply {len(self.replies)} busy; sending again: {reply}")
            self._busyTries += 1
            return True
        self._busyTries = 0
        logging.info(f"reply {len(self.replies)}: {reply}")
        self.replies.append(reply)
        return True


class _OneRequest(Test.SyncGeneratorAndVerifier):
    """Sends one entrypoint request."""

    def __init__(self, value: int) -> None:
        self.value = value
        self.replies: list[envelope.LangGraphReply] = []
        self._sent = False

    async def generate(self) -> any_pb2.Any | None:
        if self._sent:
            return None
        self._sent = True
        payload = any_pb2.Any()
        payload.Pack(envelope.LangGraphRequest(thread_id=_FUNCTIONAL_THREAD, input=_value(self.value)))
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        reply = envelope.LangGraphReply()
        if not message.Unpack(reply):
            return False
        logging.info(f"functional reply: {reply}")
        self.replies.append(reply)
        return True


class _StreamRequest(Test.SyncGeneratorAndVerifier):
    """Sends one request, then waits until the sink logged a `terminal`
    record for its thread, because the terminal record follows the reply."""

    def __init__(self, instanceRoot: str) -> None:
        self.replies: list[envelope.LangGraphReply] = []
        self._instanceRoot = instanceRoot
        self._sent = False

    async def generate(self) -> any_pb2.Any | None:
        if self._sent:
            deadline = time.time() + _SINK_WAIT_SECONDS
            marker = f"LangGraph test stream record thread={_STREAM_THREAD} "
            while time.time() < deadline:
                if any(marker in line and "kind=terminal" in line for line in _operatorLogs(self._instanceRoot).splitlines()):
                    break
                await asyncio.sleep(0.5)
            return None
        self._sent = True
        payload = any_pb2.Any()
        payload.Pack(envelope.LangGraphRequest(thread_id=_STREAM_THREAD, input=_value({"mode": "plain", "trail": []})))
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        reply = envelope.LangGraphReply()
        if not message.Unpack(reply):
            return False
        logging.info(f"stream reply: {reply}")
        self.replies.append(reply)
        return True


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


class LangGraphOperatorIntegrationTest(unittest.IsolatedAsyncioTestCase):
    _operatorImage: OperatorImage | None = None

    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        cls._operatorImage = OperatorImage()
        try:
            cls._operatorImage.publish()
        except Exception:
            cls._operatorImage.close()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        if cls._operatorImage is not None:
            cls._operatorImage.close()

    def _buildDag(self, initArgs: dict[str, str], *, sink: bool = False):
        return buildDag(self.__class__._operatorImage.image, initArgs, sink=sink)

    async def test_runsInterruptsResumesAndSurvivesARedeliveredDriver(self) -> None:
        requests = _Requests()
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        instanceRoot = tempfile.mkdtemp(prefix="langgraph-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        driver = Test.StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=self._buildDag({"raise-once-thread": _REDELIVER_THREAD}),
            publisher=_NoopPublisher(),
            generatorAndVerifier=requests,
            testClassName=self.__class__.__name__,
            appId=f"langgraph-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()

        operatorLog = _operatorLogs(instanceRoot)

        for line in operatorLog.splitlines():
            if _REDELIVER_THREAD in line or "LangGraph test leaf root" in line or "LangGraph claimed" in line:
                logging.info(f"operator: {line}")
        self.assertEqual(len(requests.replies), 9, requests.replies)
        completed, interrupted, resumed, redelivered = requests.replies[:4]
        plain = {"mode": "plain", "trail": []}
        (expectedPlain,) = _inProcess(plain)
        _, expectedResumed = _inProcess({"mode": "interrupt", "trail": []}, Command(resume="yes"))

        # 1. The run completes with the in-process output in one delivery, and
        # T is IDLE at the reply's checkpoint.
        self.assertEqual(completed.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, completed)
        self.assertEqual(_decode(completed.output), expectedPlain)
        self.assertRegex(
            operatorLog,
            rf"LangGraph thread {_COMPLETE_THREAD} finished IDLE version=\d+ request=\S+",
        )
        self.assertGreater(completed.generation, 0)
        # Each leaf ran once, as its own Promise, made once.
        for node in ("a", "b", "c"):
            self.assertEqual(
                operatorLog.count(f"LangGraph test leaf ran node={node} thread={_COMPLETE_THREAD}"), 1, node
            )
        roots = re.findall(
            rf"LangGraph test leaf root thread={_COMPLETE_THREAD} task=(\w+) root_id=(\S+) replayed=(\w+)", operatorLog
        )
        self.assertEqual(sorted(task for task, _, _ in roots), ["a", "b", "c"], roots)
        self.assertEqual(len({rootId for _, rootId, _ in roots}), 3, roots)
        self.assertEqual({replayed for _, _, replayed in roots}, {"False"}, roots)

        # 2 and 3. The interrupt replies INTERRUPTED; the resume completes.
        self.assertEqual(interrupted.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, interrupted)
        self.assertEqual([_decode(item.value) for item in interrupted.interrupts.items], ["approve b?"])
        self.assertEqual(resumed.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, resumed)
        self.assertEqual(_decode(resumed.output), expectedResumed)
        self.assertGreater(resumed.generation, interrupted.generation)
        # `b` ran again on the resume; `c` finished before the interrupt and did not.
        self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node=b thread={_INTERRUPT_THREAD}"), 2)
        self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node=c thread={_INTERRUPT_THREAD}"), 1)
        # Before the resume T was SUSPENDED with one pending interrupt (a
        # request sent again while busy saw it RUNNING first).
        self.assertRegex(
            operatorLog,
            rf"LangGraph test record before thread={_INTERRUPT_THREAD} found=True status=SUSPENDED owner=\S* interrupts=1",
        )

        # 4. The redelivery takes T over: it gets the same leaf roots back, and
        # no leaf ran twice.
        self.assertIn(f"LangGraph test driver raises once for thread {_REDELIVER_THREAD}", operatorLog)
        self.assertEqual(redelivered.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, redelivered)
        self.assertEqual(_decode(redelivered.output), expectedPlain)
        for node in ("a", "b", "c"):
            self.assertEqual(
                operatorLog.count(f"LangGraph test leaf ran node={node} thread={_REDELIVER_THREAD}"), 1, node
            )
        self.assertRegex(
            operatorLog, rf"LangGraph claimed thread {_REDELIVER_THREAD} request=\S+ attempt=2 .* takeover=True"
        )
        redeliveredRoots = re.findall(
            rf"LangGraph test leaf root thread={_REDELIVER_THREAD} task=(\w+) root_id=(\S+) replayed=(\w+)", operatorLog
        )
        byTask: dict[str, list[tuple[str, str]]] = {}
        for task, rootId, replayed in redeliveredRoots:
            byTask.setdefault(task, []).append((rootId, replayed))
        # `b` and `c` were made by both deliveries under the same keys, so the
        # second delivery got the first one's roots back.
        for task in ("b", "c"):
            (firstRoot, firstReplayed), (secondRoot, secondReplayed) = byTask[task]
            self.assertEqual(secondRoot, firstRoot, task)
            self.assertEqual((firstReplayed, secondReplayed), ("False", "True"), task)
        self._assertInterruptResumeInterrupt(requests.replies[4:8], operatorLog)

        # 9. `c`'s result is over the Promise inline outcome limit; it is read
        # from `c`'s writes key, and the run completes like in process.
        big = requests.replies[8]
        (expectedBig,) = _inProcess({"mode": "big", "trail": []})
        self.assertEqual(big.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, big)
        self.assertEqual(_decode(big.output), expectedBig)
        self.assertIn("c" * BIG_CHARS, expectedBig["trail"])
        for node in ("a", "b", "c"):
            self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node={node} thread={_BIG_THREAD}"), 1, node)

    def _assertInterruptResumeInterrupt(self, replies: list[envelope.LangGraphReply], operatorLog: str) -> None:
        first, second, stale, completed = replies
        twice = {"mode": "twice", "trail": []}
        *_, expected = _inProcess(twice, Command(resume="yes"), Command(resume="sure"))

        # 5 and 6. `b` ran again from its start, kept "yes", and stopped at its second interrupt.
        self.assertEqual(first.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, first)
        self.assertEqual([_decode(item.value) for item in first.interrupts.items], ["approve b?"])
        self.assertEqual(second.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, second)
        self.assertEqual([_decode(item.value) for item in second.interrupts.items], ["confirm b after yes?"])
        self.assertGreater(second.generation, first.generation)

        # Both interrupts of `b` carry the same id: LangGraph names an interrupt by its task.
        self.assertEqual(second.interrupts.items[0].id, first.interrupts.items[0].id)

        # 7. A resume naming an interrupt that was never pending is refused.
        self.assertEqual(stale.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, stale)
        self.assertEqual(stale.error.code, envelope.LANGGRAPH_ERROR_CODE_CONFLICT, stale)

        # 8. The run completes like in process.
        self.assertEqual(completed.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, completed)
        self.assertEqual(_decode(completed.output), expected)
        self.assertEqual(expected["trail"], ["a", "b:yes:sure", "c"])
        self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node=b thread={_TWICE_THREAD}"), 3)
        self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node=c thread={_TWICE_THREAD}"), 1)

        # Before each resume T was SUSPENDED with one pending interrupt; the
        # refused resume left it as it was. A request sent again while busy
        # saw T RUNNING first.
        records = re.findall(
            rf"LangGraph test record before thread={_TWICE_THREAD} found=True status=(\S+) owner=\S* interrupts=(\d+)",
            operatorLog,
        )
        self.assertEqual([record for record in records if record[0] != "RUNNING"], [("SUSPENDED", "1")] * 3, records)

        # Each reply went to the request that sent it: the reply's request id
        # names a request on this thread, and the reply carries that request's trace.
        requestTraces = dict(
            re.findall(
                rf"LangGraph test request thread={_TWICE_THREAD} body=\S+ request_id=(\S+) trace_id=(\S+)", operatorLog
            )
        )
        replies = [
            (status, requestId, trace)
            for status, busy, requestId, trace in re.findall(
                rf"LangGraph test reply thread={_TWICE_THREAD} status=(\S+) generation=\d+ busy=(\w+) "
                rf"request_id=(\S+) trace_id=(\S+)",
                operatorLog,
            )
            if busy == "False"
        ]
        self.assertEqual(
            [status for status, _, _ in replies],
            [
                "LANGGRAPH_REPLY_STATUS_INTERRUPTED",
                "LANGGRAPH_REPLY_STATUS_INTERRUPTED",
                "LANGGRAPH_REPLY_STATUS_FAILED",
                "LANGGRAPH_REPLY_STATUS_COMPLETED",
            ],
        )
        self.assertEqual(len({requestId for _, requestId, _ in replies}), 4, replies)
        for status, requestId, trace in replies:
            self.assertIn(requestId, requestTraces, (status, requestId))
            self.assertEqual(trace, requestTraces[requestId], (status, requestId))

    async def test_functionalEntrypointCompletes(self) -> None:
        requests = _OneRequest(3)
        instanceRoot = tempfile.mkdtemp(prefix="langgraph-functional-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        driver = Test.StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=self._buildDag({"api": "functional"}),
            publisher=_NoopPublisher(),
            generatorAndVerifier=requests,
            testClassName=self.__class__.__name__,
            appId=f"langgraph-functional-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()

        operatorLog = _operatorLogs(instanceRoot)
        expected = buildEntrypoint().copy({"checkpointer": InMemorySaver()}).invoke(
            3, {"configurable": {"thread_id": "in-process"}}
        )

        self.assertEqual(len(requests.replies), 1, requests.replies)
        (reply,) = requests.replies
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        self.assertEqual(expected, "big6")
        # One delivery ran the entrypoint and its tasks, and each task ran once.
        self.assertRegex(operatorLog, rf"LangGraph thread {_FUNCTIONAL_THREAD} finished IDLE ")
        for name in ("double", "describe"):
            self.assertEqual(operatorLog.count(f"LangGraph test task ran name={name}"), 1, name)


    async def test_streamSinkGetsGaplessRecordsEndingWithTerminal(self) -> None:
        instanceRoot = tempfile.mkdtemp(prefix="langgraph-stream-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        requests = _StreamRequest(instanceRoot)
        dag = self._buildDag({"role": "streaming"}, sink=True)
        validateLangGraphLinks(dag, _OPERATOR_NAME)
        driver = Test.StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            generatorAndVerifier=requests,
            testClassName=self.__class__.__name__,
            appId=f"langgraph-stream-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()

        (reply,) = requests.replies
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        (expected,) = _inProcess({"mode": "plain", "trail": []})
        self.assertEqual(_decode(reply.output), expected)

        # Delivery is at least once: the sink keeps one record per identity.
        records: dict[tuple[int, int], tuple[str, str]] = {}
        for match in re.finditer(
            rf"LangGraph test stream record thread={_STREAM_THREAD} claim_version=(\d+) sequence=(\d+) "
            rf"kind=(\w+)(?: status=(\w+))?",
            _operatorLogs(instanceRoot),
        ):
            records[(int(match.group(1)), int(match.group(2)))] = (match.group(3), match.group(4) or "")
        logging.info(f"sink records: {sorted(records.items())}")
        # One claim, one delivery: every record carries the reply's generation.
        self.assertEqual({claim for claim, _ in records}, {reply.generation})
        sequences = sorted(sequence for _, sequence in records)
        self.assertEqual(sequences, list(range(len(sequences))))
        last = max(records)
        self.assertEqual(records[last], ("terminal", "LANGGRAPH_REPLY_STATUS_COMPLETED"))
        self.assertEqual([kind for kind, _ in records.values()].count("terminal"), 1)
        kinds = {kind for kind, _ in records.values()}
        # Each leaf writes one custom record in its Promise task.
        self.assertEqual(kinds, {"values", "updates", "checkpoint_event", "task_event", "custom", "terminal"})
        self.assertEqual([kind for kind, _ in records.values()].count("custom"), 3)
        self.assertEqual([kind for kind, _ in records.values()].count("values"), 1)

    async def test_failureConflictNamespaceAckAndDeadline(self) -> None:
        instanceRoot = tempfile.mkdtemp(prefix="langgraph-failure-", dir="/tmp")
        self.addCleanup(shutil.rmtree, instanceRoot, ignore_errors=True)
        results: dict[str, Any] = {}

        async def async_script(syncClient: Any) -> None:
            slow = _value({"mode": "sleep:3", "trail": []})
            results["conflict"] = await asyncio.gather(
                _async_call(syncClient, envelope.LangGraphRequest(thread_id=_CONFLICT_THREAD, input=slow)),
                _async_call(syncClient, envelope.LangGraphRequest(thread_id=_CONFLICT_THREAD, input=slow)),
            )
            results["ack"] = await _async_callRetryingBusy(
                syncClient, envelope.LangGraphRequest(thread_id=_ACK_THREAD, input=_value({"mode": "plain", "trail": []}))
            )
            # The longest thread id the operator takes runs at the default
            # inline outcome limit; one byte more is refused.
            results["longestThreadId"] = await _async_callRetryingBusy(
                syncClient,
                envelope.LangGraphRequest(thread_id=_LONGEST_THREAD, input=_value({"mode": "plain", "trail": []})),
            )
            results["threadIdTooLong"] = await _async_call(
                syncClient,
                envelope.LangGraphRequest(thread_id=f"{_LONGEST_THREAD}t", input=_value({"mode": "plain", "trail": []})),
            )
            late = envelope.LangGraphRequest(
                thread_id=_DEADLINE_THREAD, input=_value({"mode": f"sleep:{_DEADLINE_LEAF_SECONDS}", "trail": []})
            )
            with self.assertRaises(TimeoutError):
                await _async_call(syncClient, late, timeoutMs=_DEADLINE_CALL_TIMEOUT_MS)
            # The timed-out run still owns T until it releases it; meanwhile a
            # request on the thread is answered busy. Retry until one completes.
            again = envelope.LangGraphRequest(thread_id=_DEADLINE_THREAD, input=_value({"mode": "plain", "trail": []}))
            replies = []
            for _ in range(60):
                reply = await _async_call(syncClient, again)
                replies.append(reply)
                if reply.status == envelope.LANGGRAPH_REPLY_STATUS_COMPLETED:
                    break
                await asyncio.sleep(2.0)
            else:
                raise AssertionError(f"no request on {_DEADLINE_THREAD} completed after {len(replies)} tries")
            results["deadline"] = replies
            # The sink reads the conflict thread's head after its terminal record.
            marker = f"LangGraph test sink read thread={_CONFLICT_THREAD} "
            deadline = time.time() + _SINK_WAIT_SECONDS
            while time.time() < deadline and marker not in _operatorLogs(instanceRoot):
                await asyncio.sleep(0.5)

        dag = self._buildDag({"role": "streaming", "nack-after-fulfill-thread": _ACK_THREAD}, sink=True)
        driver = _ScriptedDriver(
            script=async_script,
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=dag,
            publisher=_NoopPublisher(),
            testClassName=self.__class__.__name__,
            appId=f"langgraph-failure-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=instanceRoot,
        )
        await driver.async_run()
        operatorLog = _operatorLogs(instanceRoot)
        for line in operatorLog.splitlines():
            if any(thread in line for thread in (_CONFLICT_THREAD, _ACK_THREAD, _DEADLINE_THREAD)) or "Promise task skipped" in line:
                logging.info(f"operator: {line}")
        (expectedPlain,) = _inProcess({"mode": "plain", "trail": []})

        # 1. Each request completes, or is answered busy when it reached
        # another replica while the thread ran; with one replica they queue.
        # Busy itself is covered in process (langgraph_operator_test).
        statuses = [(reply.status, reply.error.code) for reply in results["conflict"]]
        completed = (envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, envelope.LANGGRAPH_ERROR_CODE_UNSPECIFIED)
        busy = (envelope.LANGGRAPH_REPLY_STATUS_FAILED, envelope.LANGGRAPH_ERROR_CODE_CONFLICT)
        self.assertTrue(all(status in (completed, busy) for status in statuses), results["conflict"])
        self.assertIn(completed, statuses, results["conflict"])
        self.assertEqual(
            operatorLog.count(f"LangGraph test leaf ran node=a thread={_CONFLICT_THREAD}"), statuses.count(completed)
        )

        # 2. The sink's own `threads` store has no record of that thread.
        sinkReads = re.findall(rf"LangGraph test sink read thread={_CONFLICT_THREAD} (.*)", operatorLog)
        self.assertTrue(sinkReads)
        self.assertEqual({read.strip() for read in sinkReads}, {"found=False"})

        # 3. The task fulfilled, its delivery was nacked, and the redelivery
        # skipped it: the leaf ran once and the run completed.
        ack = results["ack"]
        self.assertEqual(ack.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, ack)
        self.assertEqual(_decode(ack.output), expectedPlain)
        (rootId, index, epoch) = re.findall(
            rf"LangGraph test task fulfilled then nacks thread={_ACK_THREAD} root_id=(\S+) index=(\d+) epoch=(\d+)",
            operatorLog,
        )[0]
        self.assertRegex(
            operatorLog, rf"Promise task skipped root_id={re.escape(rootId)} index={index} epoch={int(epoch) + 1} "
        )
        for node in ("a", "b", "c"):
            self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node={node} thread={_ACK_THREAD}"), 1, node)

        # 4. The timed-out run is stopped at its deadline: the operator SDK
        # stops renewing the driver's delivery and cancels its handler while
        # `a` still sleeps, so no checkpoint after `a` is written and the run
        # releases T without one. The next request (busy answers first, if
        # any) runs the whole graph from the start.
        *busy, started = results["deadline"]
        self.assertTrue(all(reply.error.code == envelope.LANGGRAPH_ERROR_CODE_CONFLICT for reply in busy), busy)
        self.assertEqual(started.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, started)
        self.assertEqual(_decode(started.output), expectedPlain)
        self.assertIn("passed its deadline; renewal stopped and its handler is cancelled", operatorLog)
        # `a` started in both runs; `b` and `c` only in the second.
        self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node=a thread={_DEADLINE_THREAD}"), 2)
        for node in ("b", "c"):
            self.assertEqual(operatorLog.count(f"LangGraph test leaf ran node={node} thread={_DEADLINE_THREAD}"), 1, node)
            self.assertEqual(
                operatorLog.count(f"LangGraph test leaf root thread={_DEADLINE_THREAD} task={node} "), 1, node
            )
        self.assertNotIn(f"Driver run of thread {_DEADLINE_THREAD} failed in dispatch", operatorLog)

        # 5. A 256-byte thread id runs; a 257-byte one is refused before it starts.
        longest = results["longestThreadId"]
        self.assertEqual(longest.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, longest)
        self.assertEqual(_decode(longest.output), expectedPlain)
        tooLong = results["threadIdTooLong"]
        self.assertEqual(tooLong.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, tooLong)
        self.assertEqual(tooLong.error.code, envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, tooLong)
        self.assertNotIn(f"LangGraph test leaf ran node=a thread={_LONGEST_THREAD}t", operatorLog)


if __name__ == "__main__":
    unittest.main()
