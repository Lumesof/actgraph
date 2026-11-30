"""`TaskExecutor` against LangGraph's own runner on `InMemorySaver`, with an
`InMemoryThreadKv` as the `threads` store.

Each parity test runs a graph on `InMemorySaver`, reads the pending writes
LangGraph recorded for one task, then runs the same task through the executor
with the input the node received and compares the writes the executor returns
with them: channels, slots, values, and order. A finished run stores its result
and every write in the task's writes key; an interrupted or failed run stores
nothing and returns its result (LangGraph design §5, §11).
"""

from __future__ import annotations

import dataclasses
import functools
import logging
import operator
import unittest
from typing import Annotated, Any, Callable, Literal, Sequence, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph._internal._constants import ERROR_SOURCE_NODE
from langgraph.checkpoint.serde.types import ERROR, INTERRUPT, RESUME
from langgraph.config import get_config, get_stream_writer
from langgraph.errors import ParentCommand
from langgraph.graph import END, START, StateGraph
from langgraph.pregel._algo import PUSH_TRIGGER
from langgraph.types import Command, Send, interrupt

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1.executor_protocol import (
    ExecutorScratchpad,
    InterruptRecord,
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    RegisteredException,
    decodeRequest,
    decodeResult,
    encodeRequest,
)
from lumecode.lumesof.langgraph.v1.executor_protocol import ExecutorWrite
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.task_executor import TaskExecutor, TaskOutcome, splitNodeWriters
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv
from lumesof import actgraph

_THREAD = "thread-1"

_LANGGRAPH_METADATA_KEYS = (
    "langgraph_step",
    "langgraph_node",
    "langgraph_triggers",
    "langgraph_path",
    "langgraph_checkpoint_ns",
)


@dataclasses.dataclass
class _Unregistered:
    """A type the test serializer does not allow."""

    value: int


class _RefusingKv(InMemoryThreadKv):
    """The in-memory store, except that each create is answered with `code`
    before it applies: RESOURCE_EXHAUSTED for a store at its key count,
    UNAVAILABLE for a substrate that did not answer."""

    def __init__(self, code: int) -> None:
        super().__init__()
        self._code = code
        self.creates = 0

    def createIfAbsent(self, key: str, value: bytes) -> int:
        self.creates += 1
        raise actgraph.KvRequestError("injected refusal", kvName=self.name, code=self._code)


class _State(TypedDict):
    count: int
    trail: Annotated[list[str], operator.add]


def _node(body: Any) -> Any:
    """Wraps a node body so the node keeps each input it receives; the number
    of inputs is the number of calls. The wrapper keeps the body's return
    annotation, which `StateGraph` reads for `Command` destinations."""

    @functools.wraps(body)
    def node(state: Any) -> Any:
        node.inputs.append(state)
        return body(state)

    node.inputs = []
    return node


def _graph(nodes: dict[str, Any], edges: Sequence[tuple[str, str]], checkpointer: Any = None, branch: Any = None) -> Any:
    builder = StateGraph(_State)
    for name, fn in nodes.items():
        builder.add_node(name, fn)
    for start, end in edges:
        builder.add_edge(start, end)
    if branch is not None:
        builder.add_conditional_edges(*branch)
    return builder.compile(checkpointer=checkpointer)


class _Upstream:
    """The task of `nodeName` in the first checkpoint that schedules it, and
    the writes `InMemorySaver` holds for it as (channel, idx, value)."""

    def __init__(self, saver: InMemorySaver, graph: Any, nodeName: str) -> None:
        config = {"configurable": {"thread_id": _THREAD}}
        snapshot = next(
            snapshot
            for snapshot in reversed(list(graph.get_state_history(config)))
            if any(task.name == nodeName for task in snapshot.tasks)
        )
        task = next(task for task in snapshot.tasks if task.name == nodeName)
        self.checkpointId = snapshot.config["configurable"]["checkpoint_id"]
        # The loop runs a checkpoint's tasks in the step after the checkpoint's.
        self.step = snapshot.metadata["step"] + 1
        self.taskId = task.id
        self.writes: list[tuple[str, int, Any]] = []
        self.taskPath = ""
        for (taskId, idx), (_, channel, value, taskPath) in saver.writes[
            (_THREAD, "", self.checkpointId)
        ].items():
            if taskId == task.id:
                self.writes.append((channel, idx, saver.serde.loads_typed(value)))
                self.taskPath = taskPath


class TaskExecutorTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.serde = StrictSerializer()
        self.kv = InMemoryThreadKv()

    def _executor(self, graph: Any, **kwargs: Any) -> TaskExecutor:
        return TaskExecutor(dict(graph.nodes), self.kv, self.serde, **kwargs)

    def _request(self, upstream: _Upstream, nodeName: str, nodeInput: Any, **scratchpad: Any) -> bytes:
        return encodeRequest(
            self.serde,
            LangGraphExecutorRequest(
                registrationId=nodeName,
                taskName=nodeName,
                threadId=_THREAD,
                checkpointNs="",
                checkpointId=upstream.checkpointId,
                taskId=upstream.taskId,
                taskPath=upstream.taskPath,
                checkpointMap={"": upstream.checkpointId},
                invocationId="invocation-1",
                input=objects.encodeValue(self.serde, nodeInput),
                runtimeContext=b"",
                scratchpad=ExecutorScratchpad(step=upstream.step, stop=upstream.step + 25, **scratchpad),
            ),
        )

    def _entry(self, upstream: _Upstream) -> objects.TaskEntry | None:
        entry = self.kv.get(objects.writesKey(_THREAD, "", upstream.checkpointId, upstream.taskId))
        return None if entry is None else objects.decodeTaskEntry(self.serde, entry.value)

    def _result(self, upstream: _Upstream, outcome: TaskOutcome) -> LangGraphExecutorResult:
        """The result an outcome stands for: the writes key's when stored."""
        if outcome.stored:
            return decodeResult(self.serde, self._entry(upstream).result)
        self.assertIsNone(self._entry(upstream))
        return decodeResult(self.serde, outcome.result)

    def _decodedWrites(self, result: LangGraphExecutorResult) -> list[tuple[str, int, Any]]:
        return [(w.channel, w.idx, objects.decodeValue(self.serde, w.value)) for w in result.writes]

    async def _async_assertParity(self, nodes: dict[str, Any], edges: Sequence[tuple[str, str]], nodeName: str) -> None:
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, nodeName)
        self.assertTrue(upstream.writes)
        outcome = await self._executor(_graph(nodes, edges)).async_execute(
            self._request(upstream, nodeName, nodes[nodeName].inputs[0]), deliveryAttempt=1
        )
        self.assertTrue(outcome.stored)
        result = self._result(upstream, outcome)
        self.assertIsNone(result.exception)
        self.assertEqual(self._decodedWrites(result), upstream.writes)
        # The writes key holds every write of the result, in its slots.
        entry = self._entry(upstream)
        self.assertEqual(entry.slots, tuple((w.channel, w.idx, w.value) for w in result.writes))
        self.assertEqual(entry.taskPath, upstream.taskPath)

    async def test_plainUpdateWritesMatchLangGraph(self) -> None:
        nodes = {"a": _node(lambda s: {"count": s["count"] + 1, "trail": ["a"]})}
        await self._async_assertParity(nodes, [(START, "a"), ("a", END)], "a")

    async def test_commandUpdateAndGotoWritesMatchLangGraph(self) -> None:
        def a(state: _State) -> Command[Literal["b"]]:
            return Command(update={"trail": ["a"], "count": 7}, goto="b")

        nodes = {"a": _node(a), "b": _node(lambda s: {"trail": ["b"]})}
        await self._async_assertParity(nodes, [(START, "a"), ("b", END)], "a")

    async def test_commandSendWritesMatchLangGraph(self) -> None:
        def a(state: _State) -> Command[Literal["b"]]:
            return Command(update={"count": 2}, goto=[Send("b", {"count": 10, "trail": []})])

        nodes = {"a": _node(a), "b": _node(lambda s: {"trail": [f"b{s['count']}"]})}
        await self._async_assertParity(nodes, [(START, "a"), ("b", END)], "a")

    async def test_conditionalEdgeRunsInTheDriver(self) -> None:
        def route(state: _State) -> str:
            return "b" if state["count"] > 1 else END

        nodes = {"a": _node(lambda s: {"count": s["count"] + 1}), "b": _node(lambda s: {"trail": ["b"]})}
        branch = ("a", route, ["b", END])
        edges = [(START, "a"), ("b", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver, branch)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        branchWrites = [w for w in upstream.writes if w[0].startswith("branch:")]
        self.assertEqual([w[0] for w in branchWrites], ["branch:to:b"])

        executorGraph = _graph(nodes, edges, branch=branch)
        node = executorGraph.nodes["a"]
        plainWriters, branchWriters = splitNodeWriters(node)
        self.assertEqual(branchWriters, [node.writers[-1]])
        self.assertEqual(plainWriters, node.writers[:-1])

        outcome = await self._executor(executorGraph).async_execute(
            self._request(upstream, "a", nodes["a"].inputs[0]), deliveryAttempt=1
        )
        result = self._result(upstream, outcome)
        self.assertEqual(self._decodedWrites(result), [w for w in upstream.writes if w not in branchWrites])
        # The driver's branch writes take the positions after the executor's.
        self.assertEqual([idx for _, idx, _ in branchWrites], [len(result.writes)])

    async def test_interruptThenResume(self) -> None:
        def ask(state: _State) -> dict[str, Any]:
            return {"trail": [f"answer:{interrupt('question')}"]}

        nodes = {"ask": _node(ask)}
        edges = [(START, "ask"), ("ask", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        config = {"configurable": {"thread_id": _THREAD}}
        graph.invoke({"count": 1, "trail": []}, config)
        upstream = _Upstream(saver, graph, "ask")
        self.assertEqual([(c, i) for c, i, _ in upstream.writes], [(INTERRUPT, -3)])

        executor = self._executor(_graph(nodes, edges))
        request = self._request(upstream, "ask", nodes["ask"].inputs[0])
        outcome = await executor.async_execute(request, deliveryAttempt=1)
        # An interrupted run creates no writes key; its result travels in its Promise outcome.
        self.assertFalse(outcome.stored)
        interrupted = self._result(upstream, outcome)
        self.assertEqual(self._decodedWrites(interrupted), upstream.writes)
        [interruptValue] = upstream.writes[0][2]
        self.assertEqual(interrupted.interrupts, (InterruptRecord(id=interruptValue.id, value="question"),))
        self.assertIsNone(interrupted.returnValue)
        self.assertIsNone(interrupted.exception)

        graph.invoke(Command(resume="yes"), config)
        resumedUpstream = _Upstream(saver, graph, "ask")
        resumedOutcome = await executor.async_execute(
            self._request(upstream, "ask", nodes["ask"].inputs[0], nullResume="yes"), deliveryAttempt=1
        )
        self.assertTrue(resumedOutcome.stored)
        resumed = self._result(upstream, resumedOutcome)
        self.assertEqual(resumed.returnValue, {"trail": ["answer:yes"]})
        self.assertEqual(resumed.interrupts, ())
        self.assertEqual(self._decodedWrites(resumed), [w for w in resumedUpstream.writes if w[0] != INTERRUPT])
        self.assertEqual([(c, i) for c, i, _ in self._decodedWrites(resumed)], [(RESUME, -4), ("trail", 1)])

    async def test_exceptionIsAnErrorWriteAndStoresNothing(self) -> None:
        def fail(state: _State) -> dict[str, Any]:
            raise ValueError("boom")

        nodes = {"fail": _node(fail)}
        edges = [(START, "fail"), ("fail", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        with self.assertRaises(ValueError):
            graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "fail")
        outcome = await self._executor(_graph(nodes, edges)).async_execute(
            self._request(upstream, "fail", nodes["fail"].inputs[0]), deliveryAttempt=1
        )
        self.assertFalse(outcome.stored)
        result = self._result(upstream, outcome)
        self.assertEqual(result.exception, RegisteredException("builtins.ValueError", "boom"))
        self.assertIsNone(result.returnValue)
        self.assertEqual(self._decodedWrites(result), upstream.writes)
        self.assertEqual([(c, i) for c, i, _ in upstream.writes], [(ERROR, -1)])

    async def test_aStoredResultSkipsTheCallable(self) -> None:
        nodes = {"a": _node(lambda s: {"count": s["count"] + 1, "trail": ["a"]})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        nodeInput = nodes["a"].inputs[0]
        nodes["a"].inputs.clear()
        executor = self._executor(_graph(nodes, edges))
        request = self._request(upstream, "a", nodeInput)

        first = await executor.async_execute(request, deliveryAttempt=1)
        stored = self.kv.get(objects.writesKey(_THREAD, "", upstream.checkpointId, upstream.taskId))
        self.assertEqual(len(nodes["a"].inputs), 1)
        # A redelivery, or another request's Promise for the same task, finds the key.
        for attempt in (2, 1):
            again = await executor.async_execute(request, deliveryAttempt=attempt)
            self.assertEqual(again, first)
        self.assertEqual(len(nodes["a"].inputs), 1)
        self.assertEqual(self.kv.get(stored.key), stored)

    async def test_theFirstStoredResultWins(self) -> None:
        nodes = {"a": _node(lambda s: {"trail": [f"a{len(nodes['a'].inputs)}"]})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        nodeInput = nodes["a"].inputs[0]
        executor = self._executor(_graph(nodes, edges))
        request = self._request(upstream, "a", nodeInput)

        # Two deliveries run at once; both pass the check before either stores.
        original = self.kv.async_get

        async def async_absent(key: str) -> Any:
            return None

        self.kv.async_get = async_absent
        first = await executor.async_execute(request, deliveryAttempt=1)
        firstEntry = self._entry(upstream)
        second = await executor.async_execute(request, deliveryAttempt=2)
        self.kv.async_get = original
        self.assertTrue(first.stored and second.stored)
        self.assertEqual(self._entry(upstream), firstEntry)
        self.assertEqual(self._decodedWrites(self._result(upstream, second))[0][2], ["a2"])

    async def test_aStoreThatDidNotAnswerRaises(self) -> None:
        self.kv = _RefusingKv(code=14)
        nodes = {"a": _node(lambda s: {"count": s["count"] + 1})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        with self.assertRaisesRegex(actgraph.KvRequestError, "injected refusal"):
            await self._executor(_graph(nodes, edges)).async_execute(
                self._request(upstream, "a", nodes["a"].inputs[0]), deliveryAttempt=1
            )

    async def test_aStoreRefusalIsAFailedResult(self) -> None:
        self.kv = _RefusingKv(code=8)
        nodes = {"a": _node(lambda s: {"count": s["count"] + 1})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        outcome = await self._executor(_graph(nodes, edges)).async_execute(
            self._request(upstream, "a", nodes["a"].inputs[0]), deliveryAttempt=1
        )
        self.assertFalse(outcome.stored)
        result = decodeResult(self.serde, outcome.result)
        self.assertEqual(result.exception.typeName, "lumecode.actgraph.runtime.v1.operator.kv_store.KvRequestError")
        self.assertEqual([(w.channel, w.idx) for w in result.writes], [(ERROR, -1)])
        self.assertEqual(self.kv.creates, 1)

    async def test_unknownRegistrationIsAnError(self) -> None:
        nodes = {"a": _node(lambda s: {"count": 2})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        outcome = await TaskExecutor({}, self.kv, self.serde).async_execute(
            self._request(upstream, "a", {"count": 1}), deliveryAttempt=1
        )
        result = self._result(upstream, outcome)
        self.assertEqual(result.exception.typeName, "lumecode.lumesof.langgraph.v1.task_executor.UnknownRegistrationError")
        self.assertEqual([(w.channel, w.idx) for w in result.writes], [(ERROR, -1)])

    async def test_resultOverTheValueBoundIsAFailure(self) -> None:
        nodes = {"a": _node(lambda s: {"trail": ["x" * 4096]})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        outcome = await self._executor(_graph(nodes, edges), maxValueBytes=1024).async_execute(
            self._request(upstream, "a", nodes["a"].inputs[0]), deliveryAttempt=1
        )
        result = self._result(upstream, outcome)
        self.assertEqual(result.exception.typeName, "lumecode.lumesof.langgraph.v1.task_executor.ResultTooLargeError")
        self.assertIn("the store takes 1024", result.exception.message)
        self.assertEqual([(w.channel, w.idx) for w in result.writes], [(ERROR, -1)])
        self.assertLessEqual(len(outcome.result), 1024)

    async def test_parentCommandIsAFailure(self) -> None:
        def a(state: _State) -> dict[str, Any]:
            get_stream_writer()({"progress": 1})
            raise ParentCommand(Command(graph=Command.PARENT, goto="elsewhere", update={"x": 1}))

        nodes = {"a": _node(a)}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph({"a": _node(lambda s: {"count": 2})}, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        outcome = await self._executor(_graph(nodes, edges)).async_execute(
            self._request(upstream, "a", {"count": 1, "trail": []}), deliveryAttempt=1
        )
        result = self._result(upstream, outcome)
        self.assertEqual(result.streamRecords, ({"progress": 1},))
        self.assertEqual(
            result.exception,
            RegisteredException(
                "lumecode.lumesof.langgraph.v1.task_executor.ParentCommandNotSupportedError",
                "ParentCommand is not supported for a registered leaf in the first tier",
            ),
        )
        self.assertEqual([(w.channel, w.idx) for w in result.writes], [(ERROR, -1)])

    async def test_errorHandlerNodeRecordsTheErrorSource(self) -> None:
        def fail(state: _State) -> dict[str, Any]:
            raise ValueError("boom")

        def handle(state: _State) -> dict[str, Any]:
            return {"trail": ["handled"]}

        nodes = {"fail": _node(fail)}

        def build(checkpointer: Any = None) -> Any:
            builder = StateGraph(_State)
            builder.add_node("fail", nodes["fail"], error_handler=handle)
            builder.add_edge(START, "fail")
            builder.add_edge("fail", END)
            return builder.compile(checkpointer=checkpointer)

        saver = InMemorySaver()
        graph = build(saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "fail")
        self.assertIn(ERROR_SOURCE_NODE, [channel for channel, _, _ in upstream.writes])
        outcome = await self._executor(build()).async_execute(
            self._request(upstream, "fail", nodes["fail"].inputs[0]), deliveryAttempt=1
        )
        result = self._result(upstream, outcome)
        self.assertEqual(result.exception, RegisteredException("builtins.ValueError", "boom"))
        self.assertEqual(self._decodedWrites(result), upstream.writes)

    async def test_taskMetadataMatchesLangGraph(self) -> None:
        metadata: list[dict[str, Any]] = []

        def record(update: dict[str, Any]) -> Any:
            def body(state: _State) -> dict[str, Any]:
                config = get_config()["metadata"]
                metadata.append({key: config[key] for key in _LANGGRAPH_METADATA_KEYS})
                return update

            return body

        def a(state: _State) -> Command[Literal["b"]]:
            return Command(update=record({"trail": ["a"]})(state), goto=[Send("b", {"count": 5, "trail": []})])

        nodes = {"a": _node(a), "b": _node(record({"trail": ["b"]}))}
        edges = [(START, "a"), ("b", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        langGraphMetadata = list(metadata)
        metadata.clear()
        executor = self._executor(_graph(nodes, edges))
        for name in ("a", "b"):
            upstream = _Upstream(saver, graph, name)
            await executor.async_execute(self._request(upstream, name, nodes[name].inputs[0]), deliveryAttempt=1)
        self.assertEqual([m["langgraph_path"][0] for m in langGraphMetadata], ["__pregel_pull", "__pregel_push"])
        self.maxDiff = None
        self.assertEqual(metadata, langGraphMetadata)

    async def test_otherPushPathHasThePushTrigger(self) -> None:
        metadata: list[dict[str, Any]] = []

        def b(state: _State) -> dict[str, Any]:
            config = get_config()["metadata"]
            metadata.append({key: config[key] for key in ("langgraph_triggers", "langgraph_path")})
            return {"trail": ["b"]}

        nodes = {"a": _node(lambda s: {"count": 2}), "b": _node(b)}
        edges = [(START, "a"), ("a", "b"), ("b", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "b")
        # A functional-API push path, `(PUSH, parent path, index, id, True)` in
        # `task_path_str`.
        upstream.taskPath = "~__pregel_push, ~__pregel_pull, a, 00000000000000000000000000000002, abc, 0000000001"
        metadata.clear()
        await self._executor(_graph(nodes, edges)).async_execute(
            self._request(upstream, "b", nodes["b"].inputs[0]), deliveryAttempt=1
        )
        self.assertEqual(metadata, [{"langgraph_triggers": PUSH_TRIGGER, "langgraph_path": upstream.taskPath}])

    async def test_aRequestInputOfADisallowedTypeIsAFailureResult(self) -> None:
        nodes = {"a": _node(lambda s: {"count": 2})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph(nodes, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        # The executor registers the protocol types in the serializer.
        executor = self._executor(_graph(nodes, edges))
        request = decodeRequest(self.serde, self._request(upstream, "a", {"count": 1, "trail": []}))
        valueType, data = JsonPlusSerializer(pickle_fallback=False).dumps_typed(_Unregistered(1))
        refused = encodeRequest(
            self.serde, dataclasses.replace(request, input=valueType.encode("ascii") + b"\x00" + data)
        )
        nodes["a"].inputs.clear()
        outcome = await executor.async_execute(refused, deliveryAttempt=1)
        self.assertFalse(outcome.stored)
        result = decodeResult(self.serde, outcome.result)
        self.assertEqual(
            result.exception.typeName, "lumecode.lumesof.langgraph.v1.checkpoint_objects.CheckpointDecodeError"
        )
        self.assertEqual([(w.channel, w.idx) for w in result.writes], [(ERROR, -1)])
        self.assertEqual(nodes["a"].inputs, [])

    async def test_unregisteredReturnTypeIsAFailure(self) -> None:
        nodes = {"a": _node(lambda s: {"trail": [_Unregistered(1)]})}
        edges = [(START, "a"), ("a", END)]
        saver = InMemorySaver()
        graph = _graph({"a": _node(lambda s: {"count": 2})}, edges, saver)
        graph.invoke({"count": 1, "trail": []}, {"configurable": {"thread_id": _THREAD}})
        upstream = _Upstream(saver, graph, "a")
        outcome = await self._executor(_graph(nodes, edges)).async_execute(
            self._request(upstream, "a", {"count": 1, "trail": []}), deliveryAttempt=1
        )
        result = self._result(upstream, outcome)
        self.assertEqual(len(nodes["a"].inputs), 1)
        self.assertEqual(result.exception.typeName, "lumecode.lumesof.langgraph.v1.serializer.DisallowedTypeError")
        self.assertEqual([(w.channel, w.idx) for w in result.writes], [(ERROR, -1)])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
