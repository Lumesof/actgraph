"""The LangGraph operator, one request per delivery, on the `threads` KV store
(LangGraph design §2, §5, §6, §10, §13).

Each request is delivered through the SDK's own delivery path; KV calls reach
the SDK's `KvStore` client and get real `KvResponse` protos; Promise calls and
publishes stop at `FakeOpNet` (see its docstring). The graph, saver, driver,
claim, executor, and serializer are real. The same protocol runs on real
OpNet in `langgraph_operator_integration_test`.
"""

from __future__ import annotations

import asyncio
import collections
import logging
import operator
import unittest
from dataclasses import dataclass, replace
from typing import Annotated, Any, Mapping, TypedDict

from grpclib.exceptions import StreamTerminatedError
from langgraph.checkpoint.memory import InMemorySaver
from pydantic import BaseModel
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.config import get_stream_writer
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.actgraph_compile import compile_on_actgraph, registered_leaf
from lumecode.lumesof.langgraph.v1.langgraph_operator import LangGraphOperator, StreamingLangGraphOperator
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.tests.fake_opnet import FakeOpNet
from lumesof import actgraph
from lumesof.actgraph import opnet_types_pb2

logging.basicConfig(level=logging.INFO)

_TYPE_PREFIX = "type.googleapis.com/"
_CONTEXT = opnet_types_pb2.MessageContext(trace_id="trace-42", deadline_ts=1_700_000_000_000_000)
_THREAD = "thread-1"
_CONFIG = {"configurable": {"thread_id": _THREAD, "checkpoint_ns": ""}}

# Calls of each node callable, by node name.
_CALLS: collections.Counter[str] = collections.Counter()


class _State(TypedDict):
    count: int
    trail: Annotated[list[str], operator.add]


def _first(state: _State) -> dict[str, Any]:
    _CALLS["first"] += 1
    get_stream_writer()({"note": "first"})
    return {"count": state["count"] + 1, "trail": ["first"]}


def _second(state: _State) -> dict[str, Any]:
    _CALLS["second"] += 1
    return {"trail": ["second"]}


def _ask(state: _State) -> dict[str, Any]:
    _CALLS["ask"] += 1
    answer = interrupt(f"question{state['count']}")
    return {"trail": [f"answer:{answer}"]}


def _side(state: _State) -> dict[str, Any]:
    _CALLS["side"] += 1
    return {"trail": ["side"]}


def _fragileAsk(state: _State) -> dict[str, Any]:
    _CALLS["fragileAsk"] += 1
    answer = interrupt("go?")
    if answer == "boom":
        raise ValueError("the resumed node fails")
    return {"trail": [f"answer:{answer}"]}


def _fragileAskBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("fragileAsk", registered_leaf(_fragileAsk))
    builder.add_edge(START, "fragileAsk")
    builder.add_edge("fragileAsk", END)
    return builder


def _bigQuestion(state: _State) -> dict[str, Any]:
    _CALLS["bigQuestion"] += 1
    answer = interrupt("q" * 6000)
    return {"trail": [f"answer:{answer}"]}


def _chainBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("first", registered_leaf(_first))
    builder.add_node("second", registered_leaf(_second))
    builder.add_edge(START, "first")
    builder.add_edge("first", "second")
    builder.add_edge("second", END)
    return builder


def _interruptBuilder() -> StateGraph:
    """`first`, then `ask`, which interrupts, beside `side`, which finishes."""
    builder = StateGraph(_State)
    builder.add_node("first", registered_leaf(_first))
    builder.add_node("ask", registered_leaf(_ask))
    builder.add_node("side", registered_leaf(_side))
    builder.add_edge(START, "first")
    builder.add_edge("first", "ask")
    builder.add_edge("first", "side")
    builder.add_edge("ask", END)
    builder.add_edge("side", END)
    return builder


def _bigQuestionBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("bigQuestion", registered_leaf(_bigQuestion))
    builder.add_edge(START, "bigQuestion")
    builder.add_edge("bigQuestion", END)
    return builder


@dataclass
class _Unlisted:
    """A type outside the serializer's allowlist."""

    name: str


_INPUT = {"count": 0, "trail": []}
_SERDE = StrictSerializer()


def _value(value: Any) -> envelope.LangGraphValue:
    valueType, data = _SERDE.dumps_typed(value)
    return envelope.LangGraphValue(type=valueType, data=data)


def _decode(value: envelope.LangGraphValue) -> Any:
    return _SERDE.loads_typed((value.type, value.data))


def _inputRequest(threadId: str = _THREAD, value: Any = None) -> envelope.LangGraphRequest:
    return envelope.LangGraphRequest(thread_id=threadId, input=_value(_INPUT if value is None else value))


def _resumeRequest(resume: Any, threadId: str = _THREAD) -> envelope.LangGraphRequest:
    return envelope.LangGraphRequest(thread_id=threadId, command=envelope.LangGraphCommand(resume=_value(resume)))


async def _async_inProcess(builder: StateGraph, *inputs: Any) -> list[Any]:
    graph = builder.compile(checkpointer=InMemorySaver())
    return [await graph.ainvoke(item, _CONFIG) for item in inputs]


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


def _operator(
    builder: StateGraph,
    opnet: FakeOpNet,
    *,
    operatorClass: type[LangGraphOperator] = LangGraphOperator,
    **kwargs: Any,
) -> LangGraphOperator:
    instance = operatorClass(graph=compile_on_actgraph(builder), **kwargs)
    opnet.install(instance)
    return instance


def _portTypes(section: Mapping[str, Any]) -> dict[str, str]:
    return {name: spec["type_url"] for name, spec in section.items()}


class LangGraphOperatorPortTest(unittest.TestCase):
    def test_declaresRequestReplyAndTheThreadsStore(self) -> None:
        contract = LangGraphOperator.operatorPorts()
        self.assertEqual(
            _portTypes(contract.ingress), {"request": f"{_TYPE_PREFIX}{envelope.LangGraphRequest.DESCRIPTOR.full_name}"}
        )
        self.assertEqual(
            _portTypes(contract.egress), {"reply": f"{_TYPE_PREFIX}{envelope.LangGraphReply.DESCRIPTOR.full_name}"}
        )
        self.assertEqual(tuple(contract.kv), ("threads",))

    def test_streamingDeclaresStream(self) -> None:
        contract = StreamingLangGraphOperator.operatorPorts()
        self.assertEqual(
            _portTypes(contract.egress),
            {
                "reply": f"{_TYPE_PREFIX}{envelope.LangGraphReply.DESCRIPTOR.full_name}",
                "stream": f"{_TYPE_PREFIX}{envelope.LangGraphStreamRecord.DESCRIPTOR.full_name}",
            },
        )
        self.assertEqual(tuple(contract.kv), ("threads",))


class LangGraphOperatorRequestTest(unittest.IsolatedAsyncioTestCase):
    """Requests answered `FAILED/INVALID_REQUEST` before anything is stored."""

    async def _async_assertRefused(self, request: envelope.LangGraphRequest, fragment: str) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        self.assertTrue(await opnet.async_deliver(instance, request, messageId="request-refused"))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, reply)
        self.assertIn(fragment, reply.error.message)
        self.assertEqual(reply.generation, 0)
        self.assertEqual(opnet.kv.snapshot(), {})

    async def test_threadIdOver256BytesIsRefused(self) -> None:
        # Each "é" is two UTF-8 bytes, so the limit counts bytes.
        await self._async_assertRefused(_inputRequest(threadId="é" * 128 + "x"), "257 bytes")

    async def test_threadIdOf256BytesRuns(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        longest = "é" * 128
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(threadId=longest), messageId="request-long"))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(reply.thread_id, longest)

    async def test_threadIdWithASlashIsRefused(self) -> None:
        await self._async_assertRefused(_inputRequest(threadId="team/thread"), "must not contain '/'")

    async def test_nonEmptyCheckpointNsIsRefused(self) -> None:
        request = _inputRequest()
        request.checkpoint_ns = "sub"
        await self._async_assertRefused(request, "checkpoint_ns")

    async def test_commandInputIsRefused(self) -> None:
        await self._async_assertRefused(_inputRequest(value=Command(goto="second")), "must not be a Command")

    async def test_inputOutsideTheAllowlistIsRefused(self) -> None:
        valueType, data = JsonPlusSerializer(pickle_fallback=False).dumps_typed(_Unlisted(name="x"))
        request = envelope.LangGraphRequest(thread_id=_THREAD, input=envelope.LangGraphValue(type=valueType, data=data))
        await self._async_assertRefused(request, "input does not decode")

    async def test_malformedResumeIsRefused(self) -> None:
        # 0xc1 is not a msgpack type byte.
        request = envelope.LangGraphRequest(
            thread_id=_THREAD,
            command=envelope.LangGraphCommand(resume=envelope.LangGraphValue(type="msgpack", data=b"\xc1")),
        )
        await self._async_assertRefused(request, "command.resume does not decode")

    async def test_resumeWithGotoIsRefused(self) -> None:
        request = _resumeRequest("yes")
        request.command.goto.append("second")
        await self._async_assertRefused(request, "no update or goto")

    async def test_requestWithNeitherInputNorResumeIsRefused(self) -> None:
        await self._async_assertRefused(envelope.LangGraphRequest(thread_id=_THREAD), "needs input or command.resume")


class LangGraphOperatorRunTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        _CALLS.clear()

    async def test_aRequestRunsEveryStepInOneDeliveryAsKeyedPromises(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-1", context=_CONTEXT))

        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        self.assertEqual(dict(_CALLS), {"first": 1, "second": 1})
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.IDLE)
        self.assertIsNone(record.owner)
        self.assertEqual(record.recentFinished, ("request-1",))
        self.assertEqual(reply.checkpoint_id, record.checkpoint.checkpointId)
        # The generation is T's version at the claim, the first write of T.
        claimWrite = next(index for index, item in enumerate(opnet.log) if item[:2] == ("kv", "create_if_absent"))
        self.assertEqual(opnet.log[claimWrite][2], objects.threadKey(_THREAD, ""))
        self.assertGreater(reply.generation, 0)
        self.assertLess(reply.generation, opnet.kv.get(objects.threadKey(_THREAD, "")).version)
        # Each leaf was its own Promise, keyed `<checkpoint_id>/<task_id>` under the request.
        self.assertEqual(len(opnet.roots), 2)
        for rootId, root in opnet.roots.items():
            messageId, key = rootId.split("|")
            self.assertEqual(messageId, "request-1")
            checkpointId, taskId = key.split("/")
            self.assertTrue(objects.isCheckpointId(checkpointId), key)
            self.assertTrue(objects.isCheckpointId(taskId), key)
        # Every root is retired after the finish, and the older checkpoints' writes are gone.
        self.assertEqual(sorted(opnet.retired), sorted(opnet.roots))
        self.assertEqual([key for key in opnet.kv.snapshot() if "/writes/" in key], [])
        # The reply has the delivery's deterministic id and went out before T was released.
        replyIndex = next(index for index, item in enumerate(opnet.log) if item[:2] == ("emit", "reply"))
        releaseIndex = next(index for index, item in enumerate(opnet.log) if item[-1] == objects.IDLE)
        self.assertLess(replyIndex, releaseIndex)

    async def test_interruptSuspendsTheThreadAndAResumeByIdCompletesIt(self) -> None:
        inProcess = _interruptBuilder().compile(checkpointer=InMemorySaver())
        await inProcess.ainvoke(_INPUT, _CONFIG)
        expected = await inProcess.ainvoke(Command(resume="yes"), _CONFIG)
        inProcessCalls = dict(_CALLS)
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_interruptBuilder(), opnet)

        await opnet.async_deliver(instance, _inputRequest(), messageId="request-start")
        (interrupted,) = opnet.replies()
        self.assertEqual(interrupted.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, interrupted)
        (pending,) = interrupted.interrupts.items
        self.assertEqual(_decode(pending.value), "question1")
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.SUSPENDED)
        self.assertEqual(record.interruptIds, (pending.id,))
        # No Promise or process waits while suspended: every root is retired.
        self.assertEqual(sorted(opnet.retired), sorted(opnet.roots))

        # A reader sees the suspended checkpoint and its pending writes: the
        # interrupt, and the finished sibling's writes.
        state = await instance.graph.aget_state(_CONFIG)
        self.assertEqual(state.next, ("ask",))
        self.assertEqual([item.id for item in state.interrupts], [pending.id])
        stored = await instance.saver.aget_tuple(_CONFIG)
        self.assertEqual(stored.config["configurable"]["checkpoint_id"], interrupted.checkpoint_id)
        channels = collections.Counter(channel for _, channel, _ in stored.pending_writes)
        self.assertEqual(channels["__interrupt__"], 1)
        self.assertIn(("trail", ["side"]), [(channel, value) for _, channel, value in stored.pending_writes])

        await opnet.async_deliver(instance, _resumeRequest({pending.id: "yes"}), messageId="request-resume")
        _, completed = opnet.replies()
        self.assertEqual(completed.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, completed)
        self.assertEqual(_decode(completed.output), expected)
        self.assertGreater(completed.generation, interrupted.generation)
        self.assertEqual(dict(_CALLS), inProcessCalls)
        self.assertEqual(opnet.record(_THREAD).status, objects.IDLE)

    async def test_aRedeliveredAttemptTakesTheThreadOverAndReusesFinishedLeaves(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        # The delivery dies at its third checkpoint write: after `first`'s step.
        writes = []

        def thirdCheckpoint(key: str, value: bytes) -> bool:
            writes.append(key)
            return len(writes) == 3

        opnet.crashKv("compare_and_set", thirdCheckpoint)

        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-crash"))
        self.assertEqual(opnet.replies(), [])
        crashed = opnet.record(_THREAD)
        self.assertEqual(crashed.status, objects.RUNNING)
        self.assertEqual((crashed.owner.messageId, crashed.owner.attempt), ("request-crash", 1))
        self.assertEqual(dict(_CALLS), {"first": 1})

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-crash", attempt=2))

        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        # `first` stored its result before the crash and did not run again.
        self.assertEqual(dict(_CALLS), {"first": 1, "second": 1})
        # The takeover kept the claim's version, so the generation is the first claim's.
        self.assertEqual(reply.generation, crashed.owner.claimVersion)
        self.assertEqual(opnet.record(_THREAD).status, objects.IDLE)

    async def test_anotherRequestIsAnsweredBusyAndTakesOverOnlyAfterTheLeaseExpires(self) -> None:
        clock = _Clock()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, clock=clock, leaseDuration=60.0)
        opnet.holdTask = "second"
        owner = asyncio.ensure_future(opnet.async_deliver(instance, _inputRequest(), messageId="request-owner"))
        await opnet.held.wait()

        # A live lease: busy at once, and nothing changes.
        before = opnet.kv.get(objects.threadKey(_THREAD, "")).version
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-busy"))
        (busy,) = opnet.replies()
        self.assertEqual(busy.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED)
        self.assertEqual(busy.error.code, envelope.LANGGRAPH_ERROR_CODE_CONFLICT, busy)
        self.assertEqual(opnet.kv.get(objects.threadKey(_THREAD, "")).version, before)

        # The owner stalls past its lease: another request takes T over as IDLE.
        clock.now += 61.0
        opnet.holdTask = None
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-next"))
        _, taken = opnet.replies()
        self.assertEqual(taken.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, taken)
        self.assertEqual(opnet.record(_THREAD).recentFinished, ("request-next",))

        # The stalled owner wakes up: its next write conflicts, so it stops with
        # no reply and is nacked. A takeover by another request leaves this
        # delivery pending, so OpNet may accept the nack, and its redelivery
        # claims T by the design §6 table; that is why a run never nacks after
        # its reply.
        opnet.release.set()
        self.assertFalse(await owner)
        self.assertEqual(len(opnet.replies()), 2)
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.IDLE)
        self.assertEqual(record.recentFinished, ("request-next",))

    async def test_theReplyGoesOutBeforeTheReleaseAndARedeliveryAfterTheReleaseOnlyAcks(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        # The process dies at the finish write, after the reply went out.
        opnet.crashKv("compare_and_set", lambda key, value: opnet._status(value) == objects.IDLE)

        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-finish"))
        (first,) = opnet.published
        self.assertEqual(first.port, "reply")
        self.assertEqual(opnet.record(_THREAD).status, objects.RUNNING)

        # The redelivery takes T over at the last checkpoint and finishes again.
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-finish", attempt=2))
        _, second = opnet.published
        self.assertEqual(second.messageId, first.messageId)
        self.assertEqual(second.message, first.message)
        self.assertEqual(opnet.record(_THREAD).status, objects.IDLE)
        self.assertEqual(dict(_CALLS), {"first": 1, "second": 1})

        # A crash between the release and the ack: the next delivery only acks.
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-finish", attempt=3))
        self.assertEqual(len(opnet.published), 2)

    async def test_aTaskThatDiesBeforeItsFulfilRunsItsCallableOnce(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        opnet.crashTask = "first"
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-task")
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual([attempt for name, attempt in opnet.taskRuns if name == "first"], [1, 2])
        self.assertEqual(_CALLS["first"], 1)

    async def test_claimRefusalsAnswerWithTheirCodes(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_interruptBuilder(), opnet)
        # A resume on a thread that has no pending interrupt.
        await opnet.async_deliver(instance, _resumeRequest("yes"), messageId="request-early-resume")
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-start")
        interrupted = opnet.replies()[-1]
        self.assertEqual(interrupted.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED)
        # Input on a suspended thread; a resume naming another interrupt; an empty resume map.
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-input")
        await opnet.async_deliver(instance, _resumeRequest({"0" * 32: "yes"}), messageId="request-other")
        await opnet.async_deliver(instance, _resumeRequest({}), messageId="request-empty")
        # Another graph on the same thread.
        other = _operator(_chainBuilder(), opnet)
        await opnet.async_deliver(other, _resumeRequest("yes"), messageId="request-other-graph")

        codes = [reply.error.code for reply in opnet.replies() if reply.status == envelope.LANGGRAPH_REPLY_STATUS_FAILED]
        self.assertEqual(
            codes,
            [
                envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST,
                envelope.LANGGRAPH_ERROR_CODE_CONFLICT,
                envelope.LANGGRAPH_ERROR_CODE_CONFLICT,
                envelope.LANGGRAPH_ERROR_CODE_CONFLICT,
                envelope.LANGGRAPH_ERROR_CODE_GRAPH_HASH_MISMATCH,
            ],
        )
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.SUSPENDED)
        self.assertEqual(record.interruptIds, (interrupted.interrupts.items[0].id,))

    async def test_anInterruptOverTheInlineOutcomeLimitFailsTheLeaf(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_bigQuestionBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-big")
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, reply)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED)
        self.assertIn("4096-byte inline Promise outcome limit", reply.error.message)
        self.assertEqual(opnet.record(_THREAD).status, objects.IDLE)
        self.assertEqual([key for key in opnet.kv.snapshot() if "/writes/" in key], [])


def _askTwice(state: _State) -> dict[str, Any]:
    _CALLS["askTwice"] += 1
    first = interrupt("first?")
    second = interrupt(f"second after {first}?")
    return {"trail": [f"twice:{first}:{second}"]}


def _askTwiceBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("askTwice", registered_leaf(_askTwice))
    builder.add_edge(START, "askTwice")
    builder.add_edge("askTwice", END)
    return builder


class LangGraphOperatorInterruptIdTest(unittest.IsolatedAsyncioTestCase):
    async def test_twoInterruptsInOneLeafShareOneIdAndResumingByItAnswersTheSecond(self) -> None:
        inProcess = _askTwiceBuilder().compile(checkpointer=InMemorySaver())
        await inProcess.ainvoke(_INPUT, _CONFIG)
        await inProcess.ainvoke(Command(resume="yes"), _CONFIG)
        expected = await inProcess.ainvoke(Command(resume="sure"), _CONFIG)
        opnet = FakeOpNet()
        instance = _operator(_askTwiceBuilder(), opnet)

        await opnet.async_deliver(instance, _inputRequest(), messageId="request-twice")
        (first,) = opnet.replies()[-1].interrupts.items
        self.assertEqual(_decode(first.value), "first?")
        await opnet.async_deliver(instance, _resumeRequest({first.id: "yes"}), messageId="request-yes")
        second = opnet.replies()[-1]
        self.assertEqual(second.status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED, second)
        (pending,) = second.interrupts.items
        # LangGraph names an interrupt by its task: the second interrupt has the first's id.
        self.assertEqual(pending.id, first.id)
        self.assertEqual(_decode(pending.value), "second after yes?")

        # An id that was never pending is refused; the thread stays suspended.
        await opnet.async_deliver(instance, _resumeRequest({"0" * 32: "late"}), messageId="request-unknown")
        refused = opnet.replies()[-1]
        self.assertEqual(refused.error.code, envelope.LANGGRAPH_ERROR_CODE_CONFLICT, refused)
        self.assertEqual(opnet.record(_THREAD).status, objects.SUSPENDED)

        # Resuming by the shared id answers the second interrupt.
        await opnet.async_deliver(instance, _resumeRequest({first.id: "sure"}), messageId="request-sure")
        done = opnet.replies()[-1]
        self.assertEqual(done.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, done)
        self.assertEqual(_decode(done.output), expected)
        self.assertEqual(_decode(done.output)["trail"], ["twice:yes:sure"])


class LangGraphOperatorRobustnessTest(unittest.IsolatedAsyncioTestCase):
    """Cleanup under the hold, write retries, the lease, and the release rule."""

    def setUp(self) -> None:
        _CALLS.clear()

    def _index(self, opnet: FakeOpNet, predicate: Any) -> list[int]:
        return [index for index, item in enumerate(opnet.log) if predicate(item)]

    async def test_cleanupDeletesOnlyReplacedCheckpointsWritesWhileTheThreadIsHeld(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        # A writes key of a checkpoint this run never held, as a later request's would be.
        foreign = objects.writesKey(_THREAD, "", "1f1e0000-0000-6000-8000-00000000ffff", "task-later")
        entry = objects.TaskEntry(_THREAD, "", "1f1e0000-0000-6000-8000-00000000ffff", "task-later", "p", b"r")
        opnet.kv.createIfAbsent(foreign, objects.encodeTaskEntry(StrictSerializer(), entry))

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-clean"))

        self.assertIsNotNone(opnet.kv.get(foreign))
        deletes = self._index(opnet, lambda item: item[:2] == ("kv", "delete"))
        retires = self._index(opnet, lambda item: item[0] == "retire")
        (release,) = self._index(opnet, lambda item: item[-1] == objects.IDLE)
        (reply,) = self._index(opnet, lambda item: item[:2] == ("emit", "reply"))
        (ack,) = self._index(opnet, lambda item: item[0] == "ack")
        self.assertTrue(deletes)
        self.assertEqual(len(retires), 2)
        # reply -> delete replaced writes keys -> release -> retire roots -> ack.
        self.assertTrue(all(reply < index < release for index in deletes), opnet.log)
        self.assertTrue(all(release < index < ack for index in retires), opnet.log)
        deletedCheckpoints = {opnet.log[index][2].split("/writes/")[1].split("/")[0] for index in deletes}
        self.assertNotIn("1f1e0000-0000-6000-8000-00000000ffff", deletedCheckpoints)
        self.assertEqual([key for key in opnet.kv.snapshot() if "/writes/" in key], [foreign])

    async def test_aTakeoverAfterTheCleanupAndBeforeTheReleaseCompletes(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_interruptBuilder(), opnet)
        # The process dies at the release write: the interrupt it holds never
        # reached T, so the takeover runs the interrupted step again with the
        # same leaf keys.
        opnet.crashKv("compare_and_set", lambda key, value: opnet._status(value) == objects.SUSPENDED)
        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-crash-release"))
        self.assertEqual(opnet.record(_THREAD).status, objects.RUNNING)

        self.assertTrue(
            await opnet.async_deliver(instance, _inputRequest(), messageId="request-crash-release", attempt=2)
        )
        replies = opnet.replies()
        self.assertEqual(
            [reply.status for reply in replies], [envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED] * 2, replies
        )
        self.assertEqual(replies[1], replies[0])
        self.assertEqual(opnet.record(_THREAD).status, objects.SUSPENDED)
        self.assertNotIn("make-obsolete", [item[0] for item in opnet.log])
        # `side` finished once; its stored result was reused.
        self.assertEqual(_CALLS["side"], 1)

    async def test_aStepWriteWithNoAnswerIsRetried(self) -> None:
        for afterApply in (False, True):
            with self.subTest(afterApply=afterApply):
                _CALLS.clear()
                opnet = FakeOpNet()
                instance = _operator(_chainBuilder(), opnet)
                writes: list[str] = []

                def third(key: str, value: bytes) -> bool:
                    writes.append(key)
                    return len(writes) == 3

                opnet.failKv("compare_and_set", third, afterApply=afterApply)
                self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-retry"))
                (reply,) = opnet.replies()
                self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
                self.assertEqual(dict(_CALLS), {"first": 1, "second": 1})
                self.assertEqual(opnet.record(_THREAD).status, objects.IDLE)
                self.assertIn(("kv-unavailable", "compare_and_set", objects.threadKey(_THREAD, "")), opnet.log)

    async def test_ownCreateCommittedThenConflictIsRedeliveredAndCompletes(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        key = objects.threadKey(_THREAD, "")
        # The claim's create commits, and its resend answers KEY_EXISTS.
        opnet.resendConflictKv("create_if_absent", lambda writtenKey, value: writtenKey == key)

        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-resent", attempt=1))
        self.assertEqual(opnet.replies(), [])
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId, record.owner.attempt), (objects.RUNNING, "request-resent", 1))

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-resent", attempt=2))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.IDLE)
        self.assertEqual(record.recentFinished, ("request-resent",))

    async def test_ownCheckpointWriteCommittedThenMismatchIsRedeliveredAndCompletes(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        key = objects.threadKey(_THREAD, "")
        # The run's first step write (the claim was a create) commits, and its
        # resend answers VERSION_MISMATCH at the version it wrote.
        opnet.resendConflictKv(
            "compare_and_set",
            lambda writtenKey, value: writtenKey == key and opnet._status(value) == objects.RUNNING,
        )

        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-resent", attempt=1))
        self.assertEqual(opnet.replies(), [])
        self.assertIn(("kv-resend-conflict", "compare_and_set", key), opnet.log)
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId, record.owner.attempt), (objects.RUNNING, "request-resent", 1))
        self.assertIsNotNone(record.checkpoint)

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-resent", attempt=2))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.IDLE)
        self.assertEqual(record.recentFinished, ("request-resent",))

    async def test_aClaimWhoseSecondWriteIsResentAfterALostRaceIsRedeliveredAndCompletes(self) -> None:
        first, second = await _async_inProcess(_chainBuilder(), _INPUT, _INPUT)
        # Request B runs the same input on the thread to the end elsewhere.
        other = FakeOpNet()
        self.assertTrue(await other.async_deliver(_operator(_chainBuilder(), other), _inputRequest(), messageId="request-b"))
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        key = objects.threadKey(_THREAD, "")
        raced: list[bool] = []

        def bFinishesFirst(writtenKey: str, value: bytes) -> bool:
            # B claims and finishes between this claim's read and its create.
            if writtenKey == key and not raced:
                raced.append(True)
                page = other.kv.list("")
                assert not page.nextPageToken, "B's keys fit one page"
                for entry in page.entries:
                    opnet.kv.createIfAbsent(entry.key, entry.value)
            return False

        opnet.failKv("create_if_absent", bFinishesFirst)
        # The re-read finds B finished; the second write commits, and its resend
        # answers VERSION_MISMATCH.
        opnet.resendConflictKv(
            "compare_and_set",
            lambda writtenKey, value: writtenKey == key and opnet._status(value) == objects.RUNNING,
        )

        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-x", attempt=1))
        self.assertEqual(raced, [True])
        self.assertEqual(opnet.replies(), [])
        self.assertIn(("kv-resend-conflict", "compare_and_set", key), opnet.log)
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId, record.owner.attempt), (objects.RUNNING, "request-x", 1))

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-x", attempt=2))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), second)
        self.assertNotEqual(second, first)
        record = opnet.record(_THREAD)
        self.assertEqual(record.status, objects.IDLE)
        self.assertEqual(record.recentFinished, ("request-b", "request-x"))

    async def test_aResentHeartbeatStopsTheRunForANackAndTheRedeliveryCompletes(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        # A heartbeat falls due 2 s after the last write while `second` is held.
        instance = _operator(_chainBuilder(), opnet, leaseDuration=4.0)
        key = objects.threadKey(_THREAD, "")
        opnet.holdTask = "second"
        delivering = asyncio.ensure_future(
            opnet.async_deliver(instance, _inputRequest(), messageId="request-beat", attempt=1)
        )
        await opnet.held.wait()
        # While `second` is held, the only write of T is the heartbeat: it
        # commits, and its resend answers VERSION_MISMATCH.
        opnet.resendConflictKv(
            "compare_and_set",
            lambda writtenKey, value: writtenKey == key and opnet._status(value) == objects.RUNNING,
        )
        done, _ = await asyncio.wait({delivering}, timeout=60)
        self.assertEqual(done, {delivering})
        self.assertFalse(delivering.result())
        self.assertFalse(opnet.release.is_set())
        self.assertEqual(opnet.replies(), [])
        self.assertIn(("kv-resend-conflict", "compare_and_set", key), opnet.log)
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId, record.owner.attempt), (objects.RUNNING, "request-beat", 1))

        opnet.holdTask = None
        opnet.release.set()
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-beat", attempt=2))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        self.assertEqual(opnet.record(_THREAD).recentFinished, ("request-beat",))

    async def test_aResentFinishWriteIsAckedAndRepliesOnce(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        key = objects.threadKey(_THREAD, "")
        # The finish (T to IDLE) commits after the reply, and its resend answers
        # VERSION_MISMATCH: the delivery is acked, never run again.
        opnet.resendConflictKv(
            "compare_and_set",
            lambda writtenKey, value: writtenKey == key and opnet._status(value) == objects.IDLE,
        )

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-fin", attempt=1))
        self.assertIn(("kv-resend-conflict", "compare_and_set", key), opnet.log)
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner), (objects.IDLE, None))
        self.assertEqual(record.recentFinished, ("request-fin",))

        # A redelivery anyway finds the request finished and only acks.
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-fin", attempt=2))
        self.assertEqual(len(opnet.replies()), 1)

    async def test_aHeartbeatThatConflictsAfterTheDriverReturnsNacksBeforeAnyReply(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        opnet = FakeOpNet()
        # A heartbeat falls due 2 s after the last write.
        instance = _operator(_chainBuilder(), opnet, operatorClass=StreamingLangGraphOperator, leaseDuration=4.0)
        key = objects.threadKey(_THREAD, "")
        emit = instance.async_emit
        heartbeatSent = asyncio.Event()
        gated: list[asyncio.Task] = []

        async def async_heartbeatInTransport() -> None:
            # The heartbeat is on the wire until the driver has returned.
            heartbeatSent.set()
            await asyncio.wait({gated[0]})

        async def async_gatedEmit(*, output_port: str, message: Any, **kwargs: Any) -> None:
            if output_port == "stream" and message.HasField("values") and not gated:
                # The run's end, after its last checkpoint write: the send
                # stalls until a heartbeat is on the wire, whose resend
                # answers VERSION_MISMATCH once the driver has returned.
                gated.append(asyncio.current_task())
                opnet.resendConflictKv(
                    "compare_and_set",
                    lambda writtenKey, value: writtenKey == key and opnet._status(value) == objects.RUNNING,
                    gate=async_heartbeatInTransport,
                )
                await asyncio.wait_for(heartbeatSent.wait(), timeout=60)
            await emit(output_port=output_port, message=message, **kwargs)

        instance.async_emit = async_gatedEmit
        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-late", attempt=1))
        self.assertTrue(gated[0].done())
        self.assertIn(("kv-resend-conflict", "compare_and_set", key), opnet.log)
        self.assertEqual(opnet.replies(), [])
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId, record.owner.attempt), (objects.RUNNING, "request-late", 1))

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-late", attempt=2))
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        self.assertEqual(opnet.record(_THREAD).recentFinished, ("request-late",))

    async def test_aFinishThatLosesTheLeaseAfterTheReplyIsAcked(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        _CALLS.clear()
        clock = _Clock()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, clock=clock, leaseDuration=60.0)
        key = objects.threadKey(_THREAD, "")

        def unanswered(writtenKey: str, value: bytes) -> bool:
            # The store stops answering the finish, and 31 s pass per attempt.
            if writtenKey == key and opnet._status(value) == objects.IDLE:
                clock.now += 31.0
                return True
            return False

        opnet.failKv("compare_and_set", unanswered, times=10_000)
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-lost", attempt=1))
        self.assertIn(("kv-unavailable", "compare_and_set", key), opnet.log)
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        # The finish never landed; the acked request is not run again.
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId), (objects.RUNNING, "request-lost"))
        self.assertEqual(record.recentFinished, ())

    async def test_aTerminalRecordThatFailsAfterTheReplyIsAckedAndTheThreadReleased(self) -> None:
        (expected,) = await _async_inProcess(_chainBuilder(), _INPUT)
        # The run's stream publishes, counted on a run that sends them all.
        _CALLS.clear()
        counting = FakeOpNet()
        self.assertTrue(
            await counting.async_deliver(
                _operator(_chainBuilder(), counting, operatorClass=StreamingLangGraphOperator),
                _inputRequest(),
                messageId="request-count",
            )
        )
        sent = counting.records()
        self.assertTrue(sent[-1].HasField("terminal"), sent[-1])
        _CALLS.clear()
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, operatorClass=StreamingLangGraphOperator)
        # The last stream publish, the terminal record after the reply, fails.
        opnet.failEmit("stream", len(sent))

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-term", attempt=1))
        self.assertIn("emit-failed", [item[0] for item in opnet.log])
        (reply,) = opnet.replies()
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED, reply)
        self.assertEqual(_decode(reply.output), expected)
        self.assertFalse(any(record.HasField("terminal") for record in opnet.records()))
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner), (objects.IDLE, None))
        self.assertEqual(record.recentFinished, ("request-term",))

    async def test_aWriteThatCannotLandBeforeTheLeaseLapsesNacksTheDelivery(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, leaseDuration=0.3)
        opnet.failKv("compare_and_set", times=10_000)
        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-lapse"))
        self.assertEqual(opnet.replies(), [])
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId), (objects.RUNNING, "request-lapse"))

    async def test_aHeartbeatThatCannotRenewStopsTheRun(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, leaseDuration=0.6)
        opnet.holdTask = "second"
        delivering = asyncio.ensure_future(opnet.async_deliver(instance, _inputRequest(), messageId="request-beat"))
        await opnet.held.wait()
        # Every later write of T fails while `second` runs: the heartbeat gives up.
        opnet.failKv("compare_and_set", times=10_000)
        # The run stops on its own while `second` is still held, and is nacked.
        done, _ = await asyncio.wait({delivering}, timeout=5)
        self.assertEqual(done, {delivering})
        self.assertFalse(delivering.result())
        self.assertFalse(opnet.release.is_set())
        self.assertEqual(opnet.replies(), [])
        opnet.release.set()

    async def test_aResumeThatFailsBeforeAnyStepWritePutsTheThreadBackAsClaimed(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_fragileAskBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-ask")
        (interrupted,) = opnet.replies()
        before = opnet.record(_THREAD)
        self.assertEqual(before.status, objects.SUSPENDED)

        await opnet.async_deliver(instance, _resumeRequest("boom"), messageId="request-boom")
        _, failed = opnet.replies()
        self.assertEqual(failed.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, failed)
        after = opnet.record(_THREAD)
        self.assertEqual((after.status, after.interruptIds), (objects.SUSPENDED, before.interruptIds))
        self.assertEqual(after.checkpoint, before.checkpoint)

        # The thread still takes a resume.
        await opnet.async_deliver(instance, _resumeRequest("fine"), messageId="request-fine")
        self.assertEqual(opnet.replies()[-1].status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED)

    async def test_aCancelledLeafReleasesTheThreadWithNoReply(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        opnet.holdTask = "second"
        delivering = asyncio.ensure_future(opnet.async_deliver(instance, _inputRequest(), messageId="request-cancel"))
        await opnet.held.wait()
        (rootId,) = [rootId for rootId, root in opnet.roots.items() if root.taskName == "second"]
        await opnet.async_cancelFuture(actgraph.Future(rootId=rootId))
        self.assertTrue(await asyncio.wait_for(delivering, timeout=10))
        self.assertEqual(opnet.replies(), [])
        record = opnet.record(_THREAD)
        # `first`'s step was written, so T is released at that checkpoint.
        self.assertEqual((record.status, record.owner), (objects.IDLE, None))
        opnet.release.set()

    async def test_aStoreReadFailureInTheRunNacksInsteadOfFailingTheRun(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-first")
        lists: list[str] = []

        def second(key: str, value: bytes) -> bool:
            # The driver's own read is the first; LangGraph's load inside the stream the second.
            lists.append(key)
            return len(lists) == 2

        opnet.failKv("list", second)
        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-read"))
        self.assertEqual(len(opnet.replies()), 1)
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-read", attempt=2))
        self.assertEqual(opnet.replies()[-1].status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED)


class LangGraphOperatorReadFailureTest(unittest.IsolatedAsyncioTestCase):
    async def test_aRecordThatDoesNotDecodeFailsTheRunWithAReply(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-first")
        latest = opnet.record(_THREAD).checkpoint.checkpointId
        serde = StrictSerializer()
        # A task entry of the latest checkpoint whose fields are missing.
        opnet.kv.createIfAbsent(
            objects.writesKey(_THREAD, "", latest, "task-corrupt"), objects.encodeValue(serde, {"kind": "task", "v": 2})
        )
        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-corrupt"))
        reply = opnet.replies()[-1]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, reply)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, reply)
        self.assertIn("does not read", reply.error.message)
        # Nothing was written: T is back as it was claimed.
        self.assertEqual(opnet.record(_THREAD).status, objects.IDLE)


class _Counted(BaseModel):
    count: int


def _countUp(state: _Counted) -> dict[str, Any]:
    return {"count": state.count + 1}


def _askCount(state: _Counted) -> dict[str, Any]:
    interrupt("more?")
    return {"count": state.count + 10}


def _pydanticBuilder() -> StateGraph:
    builder = StateGraph(_Counted)
    builder.add_node("countUp", _countUp)
    builder.add_node("askCount", _askCount)
    builder.add_edge(START, "countUp")
    builder.add_edge("countUp", "askCount")
    builder.add_edge("askCount", END)
    return builder


def _writeBadCount(state: _Counted) -> dict[str, Any]:
    # LangGraph stores the update unchecked; the next input check of the state fails.
    return {"count": "abc"}


def _askAfter(state: _Counted) -> dict[str, Any]:
    interrupt("more?")
    return {}


def _badThenAskBuilder() -> StateGraph:
    """`writeBadCount` commits a state that fails the next input check, so the
    run fails preparing `askAfter`, and every later read of the thread's state
    (with `askAfter` pending) fails the same way."""
    builder = StateGraph(_Counted)
    builder.add_node("writeBadCount", _writeBadCount)
    builder.add_node("askAfter", _askAfter)
    builder.add_edge(START, "writeBadCount")
    builder.add_edge("writeBadCount", "askAfter")
    builder.add_edge("askAfter", END)
    return builder


class LangGraphOperatorInfrastructureTest(unittest.IsolatedAsyncioTestCase):
    """Run infrastructure I/O fails: nack. Anything else: FAILED/TASK_FAILED."""

    async def test_aStreamPublishFailureMidRunNacks(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, operatorClass=StreamingLangGraphOperator)
        # The first stream record goes out before `first`'s step is written.
        opnet.failEmit("stream", 1)
        self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-publish"))
        self.assertEqual(opnet.replies(), [])
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner.messageId), (objects.RUNNING, "request-publish"))
        self.assertTrue(
            await opnet.async_deliver(instance, _inputRequest(), messageId="request-publish", attempt=2)
        )
        self.assertEqual(opnet.replies()[-1].status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED)

    async def test_theEndOfRunStateReadFailsTheRunAsTheStartReadDoes(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_badThenAskBuilder(), opnet, operatorClass=StreamingLangGraphOperator)
        self.assertTrue(
            await opnet.async_deliver(instance, _inputRequest(value={"count": 1}), messageId="request-bad-state")
        )
        reply = opnet.replies()[-1]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, reply)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, reply)
        self.assertEqual(opnet.record(_THREAD).owner, None)


class LangGraphOperatorStartReadTest(unittest.IsolatedAsyncioTestCase):
    """A start read that fails for a reason that is not the store's fails the run."""

    def _rewrite(self, opnet: FakeOpNet, change: Any) -> None:
        serde = StrictSerializer()
        entry = opnet.kv.get(objects.threadKey(_THREAD, ""))
        record = objects.decodeRecord(serde, entry.value)
        changed = replace(record, checkpoint=replace(record.checkpoint, checkpoint=change(dict(record.checkpoint.checkpoint))))
        opnet.kv.compareAndSet(entry.key, entry.version, objects.encodeRecord(serde, changed))

    async def test_aStateThatFailsCoercionAtTheStartReadRepliesTaskFailed(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_pydanticBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(value={"count": 1}), messageId="request-ask")
        self.assertEqual(opnet.replies()[-1].status, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED)
        before = opnet.record(_THREAD)
        # A stored value of the wrong type: reading the pending task's input fails validation.
        self._rewrite(opnet, lambda checkpoint: {**checkpoint, "channel_values": {**checkpoint["channel_values"], "count": "abc"}})

        self.assertTrue(await opnet.async_deliver(instance, _resumeRequest("yes"), messageId="request-coerce"))
        reply = opnet.replies()[-1]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, reply)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, reply)
        self.assertIn("ValidationError", reply.error.message)
        after = opnet.record(_THREAD)
        # Released as claimed.
        self.assertEqual((after.status, after.interruptIds, after.owner), (objects.SUSPENDED, before.interruptIds, None))
        self.assertIn("request-coerce", after.recentFinished)

    async def test_aStoredCheckpointWithNoIdRepliesTaskFailed(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-first")
        self._rewrite(opnet, lambda checkpoint: {key: value for key, value in checkpoint.items() if key != "id"})

        self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-noid"))
        reply = opnet.replies()[-1]
        self.assertEqual(reply.status, envelope.LANGGRAPH_REPLY_STATUS_FAILED, reply)
        self.assertEqual(reply.error.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, reply)
        record = opnet.record(_THREAD)
        self.assertEqual((record.status, record.owner), (objects.IDLE, None))


class LangGraphOperatorTransportFailureTest(unittest.IsolatedAsyncioTestCase):
    async def test_aTransportFailureOfAReadInTheRunNacksAndKeepsTheThread(self) -> None:
        # The driver's own read of the start state is the first list; LangGraph's
        # load inside the stream the second.
        for which in (1, 2):
            with self.subTest(read=which):
                opnet = FakeOpNet()
                instance = _operator(_chainBuilder(), opnet)
                await opnet.async_deliver(instance, _inputRequest(), messageId="request-first")
                lists: list[str] = []

                def nth(key: str, value: bytes) -> bool:
                    lists.append(key)
                    return len(lists) == which

                opnet.raiseKv("list", nth, StreamTerminatedError("Connection lost"))
                self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-lost"))
                self.assertIn(("kv-raise", "list", objects.writesPrefix(_THREAD, "", opnet.record(_THREAD).checkpoint.checkpointId)), opnet.log)
                self.assertEqual(len(opnet.replies()), 1)
                record = opnet.record(_THREAD)
                self.assertEqual((record.status, record.owner.messageId), (objects.RUNNING, "request-lost"))
                self.assertNotIn("request-lost", record.recentFinished)
                # The redelivery takes the thread over and completes.
                self.assertTrue(await opnet.async_deliver(instance, _inputRequest(), messageId="request-lost", attempt=2))
                self.assertEqual(opnet.replies()[-1].status, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED)


class LangGraphOperatorStreamTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        _CALLS.clear()

    async def test_recordsAreGaplessKeyedByTheClaimAndEndWithTerminal(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet, operatorClass=StreamingLangGraphOperator)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-stream")

        (reply,) = opnet.replies()
        records = opnet.records()
        self.assertEqual([record.sequence for record in records], list(range(len(records))))
        self.assertEqual({record.claim_version for record in records}, {reply.generation})
        self.assertEqual(records[-1].WhichOneof("body"), "terminal")
        self.assertEqual(records[-1].terminal, envelope.LANGGRAPH_REPLY_STATUS_COMPLETED)
        self.assertEqual(records[-2].WhichOneof("body"), "values")
        self.assertEqual(_decode(records[-2].values), _decode(reply.output))
        kinds = collections.Counter(record.WhichOneof("body") for record in records)
        self.assertEqual(kinds["terminal"], 1)
        self.assertEqual(kinds["custom"], 1)
        self.assertGreaterEqual(kinds["updates"], 2)
        self.assertGreaterEqual(kinds["checkpoint_event"], 2)
        custom = next(record for record in records if record.WhichOneof("body") == "custom")
        self.assertEqual(_decode(custom.custom), {"note": "first"})
        # `terminal` is the last emit and follows the reply.
        self.assertEqual([item.port for item in opnet.published][-2:], ["reply", "stream"])

    async def test_aTakeoverResendsTheSameRecordsUnderTheSameClaim(self) -> None:
        for crashAt in ("step", "finish"):
            with self.subTest(crashAt=crashAt):
                opnet = FakeOpNet()
                instance = _operator(_chainBuilder(), opnet, operatorClass=StreamingLangGraphOperator)
                writes: list[str] = []

                def crashes(key: str, value: bytes) -> bool:
                    if crashAt == "finish":
                        return opnet._status(value) == objects.IDLE
                    writes.append(key)
                    return len(writes) == 3

                opnet.crashKv("compare_and_set", crashes)
                self.assertFalse(await opnet.async_deliver(instance, _inputRequest(), messageId="request-again"))
                first = [(record.claim_version, record.sequence, record.SerializeToString()) for record in opnet.records()]
                opnet.published.clear()

                self.assertTrue(
                    await opnet.async_deliver(instance, _inputRequest(), messageId="request-again", attempt=2)
                )
                second = [
                    (record.claim_version, record.sequence, record.SerializeToString()) for record in opnet.records()
                ]
                # The takeover resumed numbering from the last checkpoint's
                # sequence and re-sent what the first delivery sent after it
                # under the same identities, with the same content.
                self.assertTrue(second)
                resent = [item for item in first if item[1] >= second[0][1]]
                self.assertEqual(second[: len(resent)], resent)
                self.assertEqual(second[-1][2], opnet.records()[-1].SerializeToString())
                self.assertEqual(opnet.records()[-1].WhichOneof("body"), "terminal")
                sequences = [sequence for _, sequence, _ in first if sequence < second[0][1]] + [
                    sequence for _, sequence, _ in second
                ]
                self.assertEqual(sequences, list(range(len(sequences))))

    async def test_anOperatorWithoutTheStreamPortSendsNoRecords(self) -> None:
        opnet = FakeOpNet()
        instance = _operator(_chainBuilder(), opnet)
        await opnet.async_deliver(instance, _inputRequest(), messageId="request-quiet")
        self.assertEqual(opnet.records(), [])
        self.assertEqual(len(opnet.replies()), 1)


if __name__ == "__main__":
    unittest.main()
