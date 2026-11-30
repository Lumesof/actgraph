"""`ThreadDriver` against the real claim, saver, executor, serializer, and
`InMemoryThreadKv`, each run compared with the same graph run in process on
`InMemorySaver` (LangGraph design §5, §15 items 1, 3, 11).

The only test seams are `TaskDispatcher` wrappers around the real
`InProcessTaskDispatcher` that stop a run part way, reorder completions, or
record requests.
"""

from __future__ import annotations

import asyncio
import collections
import logging
import operator
import unittest
from typing import Annotated, Any, Callable, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.errors import NodeError
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.driver_loop import Failed, Halted, Suspended
from lumecode.lumesof.langgraph.v1.executor_protocol import LangGraphExecutorRequest, LangGraphExecutorResult
from lumecode.lumesof.langgraph.v1.task_dispatch import TaskDispatcher
from lumecode.lumesof.langgraph.v1.tests.thread_harness import (
    THREAD,
    LocalThreadRunner,
    RunResult,
    threadConfig,
)
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv
from lumecode.lumesof.langgraph.v1.thread_run import Claimed, RunInput, ThreadRun

logging.basicConfig(level=logging.INFO)


class _State(TypedDict):
    count: int
    trail: Annotated[list[str], operator.add]


# Calls of each node callable, by node name, across in-process and driver runs.
_CALLS: collections.Counter[str] = collections.Counter()


def _leaf(name: str) -> Callable[[_State], dict[str, Any]]:
    def node(state: _State) -> dict[str, Any]:
        _CALLS[name] += 1
        return {"trail": [name]}

    return node


def _agent(state: _State) -> dict[str, Any]:
    _CALLS["agent"] += 1
    return {"count": state["count"] + 1, "trail": [f"agent{state['count']}"]}


def _tools(state: _State) -> dict[str, Any]:
    _CALLS["tools"] += 1
    return {"trail": ["tools"]}


def _routeAgent(state: _State) -> str:
    return "tools" if state["count"] < 3 else END


def _ask(state: _State) -> dict[str, Any]:
    _CALLS["ask"] += 1
    answer = interrupt(f"question{state['count']}")
    return {"trail": [f"answer:{answer}"]}


def _loop(state: _State) -> dict[str, Any]:
    _CALLS["loop"] += 1
    return {"count": state["count"] + 1}


def _fragile(state: _State) -> dict[str, Any]:
    _CALLS["fragile"] += 1
    raise ValueError("boom")


def _subStep(state: _State) -> dict[str, Any]:
    _CALLS["subStep"] += 1
    return {"trail": ["subStep"]}


def _subgraph() -> Any:
    builder = StateGraph(_State)
    builder.add_node("subStep", _subStep)
    builder.add_edge(START, "subStep")
    builder.add_edge("subStep", END)
    return builder.compile()


_SUBGRAPH = _subgraph()


async def _plan(state: _State) -> dict[str, Any]:
    _CALLS["plan"] += 1
    result = await _SUBGRAPH.ainvoke(state)
    return {"trail": [f"plan:{result['trail'][-1]}"]}


def _recover(state: _State, error: NodeError) -> dict[str, Any]:
    _CALLS["recover"] += 1
    return {"trail": [f"recovered {error.node}: {error.error}"]}


def _bigLeaf(state: _State) -> dict[str, Any]:
    _CALLS["big"] += 1
    return {"trail": ["x" * 4000]}


def _fanBuilder(width: int) -> StateGraph:
    """`width` leaves that all run in one step, then `after`."""
    builder = StateGraph(_State)
    for index in range(width):
        name = f"leaf{index}"
        builder.add_node(name, _leaf(name))
        builder.add_edge(START, name)
        builder.add_edge(name, "after")
    builder.add_node("after", _leaf("after"))
    builder.add_edge("after", END)
    return builder


def _agentBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("agent", _agent)
    builder.add_node("tools", _tools)
    builder.add_edge(START, "agent")
    builder.add_conditional_edges("agent", _routeAgent, ["tools", END])
    builder.add_edge("tools", "agent")
    return builder


def _interruptBuilder() -> StateGraph:
    """`ask` interrupts while `side` finishes in the same step."""
    builder = StateGraph(_State)
    builder.add_node("ask", _ask)
    builder.add_node("side", _leaf("side"))
    builder.add_node("after", _leaf("after"))
    builder.add_edge(START, "ask")
    builder.add_edge(START, "side")
    builder.add_edge("ask", "after")
    builder.add_edge("side", "after")
    builder.add_edge("after", END)
    return builder


def _loopBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("loop", _loop)
    builder.add_edge(START, "loop")
    builder.add_edge("loop", "loop")
    return builder


def _errorHandlerBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("fragile", _fragile, error_handler=_recover)
    builder.add_edge(START, "fragile")
    builder.add_edge("fragile", END)
    return builder


def _unhandledErrorBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("fragile", _fragile)
    builder.add_edge(START, "fragile")
    builder.add_edge("fragile", END)
    return builder


def _subgraphBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("plan", _plan)
    builder.add_edge(START, "plan")
    builder.add_edge("plan", END)
    return builder


def _bigBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("big", _bigLeaf)
    builder.add_edge(START, "big")
    builder.add_edge("big", END)
    return builder


_INPUT = {"count": 0, "trail": []}


def _input(value: Any = None) -> RunInput:
    return RunInput(kind="input", value=_INPUT if value is None else value)


async def _async_inProcess(builder: StateGraph, *inputs: Any) -> list[Any]:
    graph = builder.compile(checkpointer=InMemorySaver())
    return [await graph.ainvoke(item, threadConfig()) for item in inputs]


class _Killed(Exception):
    """Stands in for the driver process dying during a run."""


class _KillAfter(TaskDispatcher):
    """Waits until `width` tasks arrived, runs the tasks named `survivors`
    through the real dispatcher, so each stores its result, then fails every
    task before the driver sees a result."""

    def __init__(self, inner: TaskDispatcher, *survivors: str, width: int = 1) -> None:
        self._inner = inner
        self._survivors = set(survivors)
        self._width = width
        self._arrived: list[str] = []
        self._allArrived = asyncio.Event()
        self._survivorsDone = asyncio.Event()
        self.keys: dict[str, str] = {}

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        self._arrived.append(request.taskName)
        self.keys[request.taskName] = f"{request.checkpointId}/{request.taskId}"
        if len(self._arrived) >= self._width:
            self._allArrived.set()
        await self._allArrived.wait()
        if request.taskName in self._survivors:
            await self._inner.async_dispatch(requestId, request)
            self._survivors.discard(request.taskName)
            if not self._survivors:
                self._survivorsDone.set()
        elif self._survivors:
            await self._survivorsDone.wait()
        raise _Killed(f"driver killed during {request.taskName}")


class _Ordered(TaskDispatcher):
    """Holds a step's `width` tasks until all arrived, then completes them in
    `order(arrival)`, and records each Promise key."""

    def __init__(self, inner: TaskDispatcher, width: int, reverse: bool) -> None:
        self._inner = inner
        self._width = width
        self._reverse = reverse
        self._waiting: list[tuple[str, LangGraphExecutorRequest, asyncio.Future]] = []
        self.keys: list[str] = []
        self.arrivalOrder: list[str] = []
        self.completionOrder: list[str] = []

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        if not request.taskName.startswith("leaf"):
            return await self._inner.async_dispatch(requestId, request)
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._waiting.append((requestId, request, future))
        self.arrivalOrder.append(request.taskName)
        self.keys.append(f"{request.checkpointId}/{request.taskId}")
        if len(self._waiting) == self._width:
            batch, self._waiting = self._waiting, []
            for waitingRequest, waiting, waiter in reversed(batch) if self._reverse else batch:
                waiter.set_result(await self._inner.async_dispatch(waitingRequest, waiting))
                self.completionOrder.append(waiting.taskName)
                await asyncio.sleep(0)
        return await future


class _Recording(TaskDispatcher):
    """Records each request's task name, null resume, and Promise key, then
    dispatches it."""

    def __init__(self, inner: TaskDispatcher) -> None:
        self._inner = inner
        self.nullResumes: list[tuple[str, Any]] = []
        self.keys: dict[str, str] = {}

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        self.nullResumes.append((request.taskName, request.scratchpad.nullResume))
        self.keys[request.taskName] = f"{request.checkpointId}/{request.taskId}"
        return await self._inner.async_dispatch(requestId, request)


class ThreadDriverTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        _CALLS.clear()
        self.kv = InMemoryThreadKv()

    def _runner(self, builder: StateGraph, *registered: str, **kwargs: Any) -> LocalThreadRunner:
        return LocalThreadRunner(builder, self.kv, registered=registered, **kwargs)

    async def test_everyStepRunsInOneDeliveryAndMatchesInProcess(self) -> None:
        (expected,) = await _async_inProcess(_agentBuilder(), _INPUT)
        inProcessCalls = dict(_CALLS)
        _CALLS.clear()
        runner = self._runner(_agentBuilder(), "agent", "tools")

        result = await runner.async_input(_INPUT)

        self.assertIsInstance(result.outcome, Halted)
        self.assertEqual(result.outcome.output, expected)
        self.assertEqual(dict(_CALLS), inProcessCalls)
        # The conditional edge on the registered `agent` ran in the driver.
        self.assertEqual(expected["trail"], ["agent0", "tools", "agent1", "tools", "agent2"])
        record = runner.record()
        self.assertEqual(record.status, objects.IDLE)
        self.assertIsNone(record.owner)
        self.assertEqual(record.checkpoint.checkpoint["channel_values"]["trail"], expected["trail"])
        self.assertEqual(record.checkpoint.checkpointId, result.outcome.checkpointId)
        # Each step's checkpoint was a compare-and-set of T: the claim, one
        # write per checkpoint, and the finish.
        self.assertGreater(runner.kv.get(objects.threadKey(THREAD, "")).version, 8)

    async def test_interruptSuspendsAndResumeHalts(self) -> None:
        inProcess = _interruptBuilder().compile(checkpointer=InMemorySaver())
        inProcess.invoke(_INPUT, threadConfig())
        from langgraph.types import Command

        expected = inProcess.invoke(Command(resume="yes"), threadConfig())
        inProcessCalls = dict(_CALLS)
        _CALLS.clear()
        runner = self._runner(_interruptBuilder(), "ask", "side", "after")

        suspended = await runner.async_input(_INPUT)
        self.assertIsInstance(suspended.outcome, Suspended)
        self.assertEqual([item.value for item in suspended.outcome.interrupts], ["question0"])
        record = runner.record()
        self.assertEqual(record.status, objects.SUSPENDED)
        self.assertEqual(record.interruptIds, tuple(item.id for item in suspended.outcome.interrupts))
        # The interrupt and the finished sibling's writes are pending in T's checkpoint.
        pendingTasks = {write.channel for write in record.checkpoint.pendingWrites}
        self.assertIn("__interrupt__", pendingTasks)
        self.assertIn("trail", pendingTasks)

        resumed = await runner.async_resume("yes")
        self.assertIsInstance(resumed.outcome, Halted)
        self.assertEqual(resumed.outcome.output, expected)
        # `ask` ran again on the resume; `side` finished before the suspend and did not.
        self.assertEqual(dict(_CALLS), inProcessCalls)
        self.assertEqual(_CALLS["side"], 1)
        self.assertEqual(runner.record().status, objects.IDLE)

    async def test_redeliveredAttemptTakesOverAndReusesTheFinishedLeaf(self) -> None:
        (expected,) = await _async_inProcess(_fanBuilder(2), _INPUT)
        _CALLS.clear()
        killing = self._runner(_fanBuilder(2), "leaf0", "leaf1", "after", wrap=lambda inner: _KillAfter(inner, "leaf0"))

        with self.assertRaises(_Killed):
            await killing.async_input(_INPUT, requestId="request-crash", attempt=1)
        self.assertEqual(dict(_CALLS), {"leaf0": 1})
        crashed = killing.record()
        self.assertEqual(crashed.status, objects.RUNNING)
        self.assertEqual((crashed.owner.messageId, crashed.owner.attempt), ("request-crash", 1))
        # The input checkpoint carries the request, so the takeover passes no input.
        self.assertEqual(crashed.checkpoint.appliedRequestId, "request-crash")

        # The redelivery runs on another process that shares OpNet's Promise state.
        redelivered = self._runner(_fanBuilder(2), "leaf0", "leaf1", "after", inner=killing.inner)
        result = await redelivered.async_input(_INPUT, requestId="request-crash", attempt=2)

        self.assertIsInstance(result.outcome, Halted)
        self.assertEqual(result.outcome.output, expected)
        # `leaf0` stored its result before the crash and did not run again.
        self.assertEqual(dict(_CALLS), {"leaf0": 1, "leaf1": 1, "after": 1})
        # The takeover kept the claim version, so its reply has the same generation.
        self.assertEqual(result.run.claimVersion, crashed.owner.claimVersion or result.run.claimVersion)
        self.assertEqual(redelivered.record().status, objects.IDLE)

    async def test_branchOfALeafFinishedBeforeACrashRunsOnTheTakeover(self) -> None:
        (expected,) = await _async_inProcess(_agentBuilder(), _INPUT)
        _CALLS.clear()
        killing = self._runner(_agentBuilder(), "agent", "tools", wrap=lambda inner: _KillAfter(inner, "agent"))
        with self.assertRaises(_Killed):
            await killing.async_input(_INPUT, requestId="request-branch")
        self.assertEqual(dict(_CALLS), {"agent": 1})

        result = await self._runner(_agentBuilder(), "agent", "tools", inner=killing.inner).async_input(
            _INPUT, requestId="request-branch", attempt=2
        )

        # The stored `agent` result was replayed through its stub, so its
        # conditional edge ran and routed to `tools`; no callable ran twice.
        self.assertEqual(result.outcome.output, expected)
        self.assertEqual(dict(_CALLS), {"agent": 3, "tools": 2})

    async def test_nLeavesReplayIdenticallyInAnyCompletionOrder(self) -> None:
        width = 5
        (expected,) = await _async_inProcess(_fanBuilder(width), _INPUT)
        leaves = tuple(f"leaf{index}" for index in range(width))
        results: dict[bool, tuple[Any, tuple[Any, ...]]] = {}
        for reverse in (False, True):
            _CALLS.clear()
            kv = InMemoryThreadKv()
            ordered: list[_Ordered] = []

            def wrap(inner: TaskDispatcher) -> TaskDispatcher:
                ordered.append(_Ordered(inner, width, reverse))
                return ordered[-1]

            runner = LocalThreadRunner(_fanBuilder(width), kv, registered=(*leaves, "after"), wrap=wrap)
            # The leaves' checkpoint id is derived from the input checkpoint,
            # which is the same only when the run starts from the same state.
            result = await runner.async_input(_INPUT, requestId="request-order")
            self.assertEqual(result.outcome.output, expected)
            arrival = ordered[0].arrivalOrder
            self.assertEqual(sorted(arrival), sorted(leaves))
            self.assertEqual(ordered[0].completionOrder, list(reversed(arrival)) if reverse else arrival)
            entries = sorted(
                (decoded.taskPath, decoded.slots)
                for decoded in (
                    objects.decodeTaskEntry(runner.serde, entry.value)
                    for key, entry in kv.snapshot().items()
                    if "/writes/" in key
                )
            )
            results[reverse] = (result.outcome.output, tuple(entries))
            self.assertEqual(dict(_CALLS), {**{leaf: 1 for leaf in leaves}, "after": 1})
        # The same state and the same stored writes, whatever the completion order.
        self.assertEqual(results[False], results[True])

    async def test_aCrashedFanOutReplaysTheSameLeavesUnderTheSameKeys(self) -> None:
        width = 4
        leaves = tuple(f"leaf{index}" for index in range(width))
        (expected,) = await _async_inProcess(_fanBuilder(width), _INPUT)
        _CALLS.clear()
        first: list[_KillAfter] = []

        def kill(inner: TaskDispatcher) -> TaskDispatcher:
            first.append(_KillAfter(inner, "leaf1", "leaf3", width=width))
            return first[0]

        killing = self._runner(_fanBuilder(width), *leaves, "after", wrap=kill)
        with self.assertRaises(_Killed):
            await killing.async_input(_INPUT, requestId="request-fan")
        self.assertEqual(dict(_CALLS), {"leaf1": 1, "leaf3": 1})
        stored = [
            objects.decodeTaskEntry(killing.serde, entry.value)
            for key, entry in self.kv.snapshot().items()
            if "/writes/" in key
        ]
        self.assertEqual(sorted(entry.taskPath for entry in stored if entry.result is not None), [
            "~__pregel_pull, leaf1", "~__pregel_pull, leaf3"
        ])

        recording: list[_Recording] = []

        def record(inner: TaskDispatcher) -> TaskDispatcher:
            recording.append(_Recording(inner))
            return recording[0]

        result = await self._runner(_fanBuilder(width), *leaves, "after", inner=killing.inner, wrap=record).async_input(
            _INPUT, requestId="request-fan", attempt=2
        )
        self.assertEqual(result.outcome.output, expected)
        # Every leaf of the step was dispatched again; only the two that had no
        # stored result ran their callable.
        self.assertEqual(sorted(name for name, _ in recording[0].nullResumes), sorted((*leaves, "after")))
        self.assertEqual(dict(_CALLS), {**{leaf: 1 for leaf in leaves}, "after": 1})
        # The redelivery re-derived the step's Promise keys, `<checkpoint_id>/<task_id>`.
        self.assertEqual(sorted(first[0].keys), sorted(leaves))
        self.assertEqual({leaf: recording[0].keys[leaf] for leaf in leaves}, first[0].keys)

    async def test_nullResumeGoesOnlyToTheInterruptedTask(self) -> None:
        recording: list[_Recording] = []

        def wrap(inner: TaskDispatcher) -> TaskDispatcher:
            recording.append(_Recording(inner))
            return recording[-1]

        runner = self._runner(_interruptBuilder(), "ask", "side", "after", wrap=wrap)
        await runner.async_input(_INPUT)
        await runner.async_resume("yes")
        resumes = dict(recording[0].nullResumes[-2:])
        self.assertEqual(resumes, {"ask": "yes", "after": None})

    async def test_stepLimitFailsWhereInProcessStops(self) -> None:
        from langgraph.errors import GraphRecursionError

        with self.assertRaises(GraphRecursionError):
            _loopBuilder().compile(checkpointer=InMemorySaver()).invoke(
                {"count": 0, "trail": []}, {**threadConfig(), "recursion_limit": 6}
            )
        inProcess = _CALLS["loop"]
        _CALLS.clear()
        runner = self._runner(_loopBuilder(), "loop", recursionLimit=6)
        result = await runner.async_input({"count": 0, "trail": []})
        self.assertIsInstance(result.outcome, Failed)
        self.assertEqual(result.outcome.code, envelope.LANGGRAPH_ERROR_CODE_INTERNAL)
        self.assertEqual(_CALLS["loop"], inProcess)
        self.assertEqual(runner.record().status, objects.IDLE)

    async def test_takeoverKeepsTheRunStepLimit(self) -> None:
        stopping: list[Any] = []

        class _StopAtThree(TaskDispatcher):
            def __init__(self, inner: TaskDispatcher) -> None:
                self._inner = inner

            async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
                if _CALLS["loop"] == 3 and not stopping:
                    stopping.append(True)
                    raise _Killed("driver killed at the fourth loop")
                return await self._inner.async_dispatch(requestId, request)

        uninterrupted = await self._runner(_loopBuilder(), "loop", recursionLimit=6).async_input(
            {"count": 0, "trail": []}, threadId="thread-uninterrupted"
        )
        self.assertIsInstance(uninterrupted.outcome, Failed)
        oneRun = _CALLS["loop"]
        _CALLS.clear()
        killing = self._runner(_loopBuilder(), "loop", recursionLimit=6, wrap=_StopAtThree)
        with self.assertRaises(_Killed):
            await killing.async_input({"count": 0, "trail": []}, requestId="request-limit")
        result = await self._runner(_loopBuilder(), "loop", recursionLimit=6, inner=killing.inner).async_input(
            {"count": 0, "trail": []}, requestId="request-limit", attempt=2
        )
        # The takeover streams again, but stops where one run would have.
        self.assertIsInstance(result.outcome, Failed)
        self.assertEqual(_CALLS["loop"], oneRun)

    async def test_errorHandlerOnALeafRoutesAsInProcess(self) -> None:
        (expected,) = await _async_inProcess(_errorHandlerBuilder(), _INPUT)
        _CALLS.clear()
        result = await self._runner(_errorHandlerBuilder(), "fragile").async_input(_INPUT)
        self.assertIsInstance(result.outcome, Halted)
        self.assertEqual(result.outcome.output, expected)
        self.assertEqual(dict(_CALLS), {"fragile": 1, "recover": 1})

    async def test_unhandledLeafErrorFailsTheRunAndKeepsTheErrorWrite(self) -> None:
        runner = self._runner(_unhandledErrorBuilder(), "fragile")
        result = await runner.async_input(_INPUT)
        self.assertIsInstance(result.outcome, Failed)
        self.assertEqual(result.outcome.code, envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED)
        self.assertIn("boom", result.outcome.message)
        record = runner.record()
        self.assertEqual(record.status, objects.IDLE)
        self.assertIn("__error__", {write.channel for write in record.checkpoint.pendingWrites})

    async def test_subgraphInTheDriverCompletes(self) -> None:
        (expected,) = await _async_inProcess(_subgraphBuilder(), _INPUT)
        _CALLS.clear()
        runner = self._runner(_subgraphBuilder())
        result = await runner.async_input(_INPUT)
        self.assertIsInstance(result.outcome, Halted)
        self.assertEqual(result.outcome.output, expected)
        # The subgraph's namespace was held for the run only.
        self.assertEqual([key for key in self.kv.snapshot() if not key.startswith(f"{THREAD}/")], [])
        self.assertEqual(
            sorted(key for key in self.kv.snapshot() if "/writes/" not in key), [objects.threadKey(THREAD, "")]
        )

    async def test_staticBreakpointIsRefused(self) -> None:
        runner = self._runner(_agentBuilder(), "agent", interrupt_before=["tools"])
        with self.assertRaisesRegex(ValueError, "static breakpoints are not supported"):
            await runner.async_input(_INPUT)

    async def test_checkpointOverTheValueBoundFailsAndKeepsTheLastOne(self) -> None:
        kv = InMemoryThreadKv(maxValueBytes=3000)
        runner = LocalThreadRunner(_bigBuilder(), kv)
        result = await runner.async_request(_input(), finish=False)
        self.assertIsInstance(result.outcome, Failed)
        self.assertEqual(result.outcome.code, envelope.LANGGRAPH_ERROR_CODE_INTERNAL)
        self.assertIn("above the limit of 3000", result.outcome.message)
        # T still holds the last checkpoint that fit.
        self.assertIsNotNone(runner.record().checkpoint)


class ThreadRunWritesTest(unittest.IsolatedAsyncioTestCase):
    async def test_aStaleRunStopsOnItsNextWrite(self) -> None:
        kv = InMemoryThreadKv()
        runner = LocalThreadRunner(_agentBuilder(), kv, registered=("agent", "tools"))
        claim = await runner.async_claim(_input(), requestId="request-zombie")
        self.assertIsInstance(claim, Claimed)
        run: ThreadRun = claim.run
        # Another delivery of the same request takes T over.
        takeover = await runner.async_claim(_input(), requestId="request-zombie", attempt=2)
        self.assertIsInstance(takeover, Claimed)
        from lumecode.lumesof.langgraph.v1.thread_run import ThreadWriteConflict

        # The stale write conflicts: the run stops, and its delivery is nacked.
        with self.assertRaises(ThreadWriteConflict):
            await run.async_heartbeat()
        self.assertTrue(run.writeConflicted)
        with self.assertRaises(ThreadWriteConflict):
            await runner.driver.async_run(runner.graph, run, _INPUT)
        self.assertEqual(runner.record().owner.attempt, 2)




if __name__ == "__main__":
    unittest.main()
