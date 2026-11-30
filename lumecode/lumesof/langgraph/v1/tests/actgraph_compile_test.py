"""`registered_leaf` and `compile_on_actgraph` (LangGraph design §4, §12, §14).

The validation tests compile real LangGraph builders. The run tests take the
`ActGraphGraph` through the real claim, `ThreadDriver`, `OpNetCheckpointSaver`,
`InMemoryThreadKv`, serializer, and `InProcessTaskDispatcher` with its
`TaskExecutor` (`thread_harness`), and compare each run with
the same builder compiled by LangGraph and run on `InMemorySaver`. The only
test seam is a dispatcher wrapper that records the requests it passes on.
"""

from __future__ import annotations

import collections
import logging
import operator
import unittest
from typing import Annotated, Any, TypedDict

from langchain_core.runnables import RunnableLambda
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.func import task
from langgraph.graph import END, START, StateGraph
from langgraph.managed import IsLastStep, RemainingSteps
from langgraph.managed.base import ManagedValue
from langgraph.types import RetryPolicy, Send

from lumecode.lumesof.langgraph.v1.driver_loop import Halted
from lumecode.lumesof.langgraph.v1.executor_protocol import LangGraphExecutorRequest, LangGraphExecutorResult
from lumecode.lumesof.langgraph.v1.actgraph_compile import ActGraphGraph, compile_on_actgraph, registered_leaf
from lumecode.lumesof.langgraph.v1.task_dispatch import TaskDispatcher
from lumecode.lumesof.langgraph.v1.tests.thread_harness import LocalThreadRunner
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv

logging.basicConfig(level=logging.INFO)

_THREAD = "thread-1"
_CONFIG = {"configurable": {"thread_id": _THREAD, "checkpoint_ns": ""}}

# Calls of each node callable, by node name.
_CALLS: collections.Counter[str] = collections.Counter()


class _State(TypedDict):
    count: int
    trail: Annotated[list[str], operator.add]


class _Item(TypedDict):
    item: int


def _first(state: _State) -> dict[str, Any]:
    _CALLS["first"] += 1
    return {"count": state["count"] + 1, "trail": ["first"]}


async def _second(state: _State) -> dict[str, Any]:
    _CALLS["second"] += 1
    return {"trail": [f"second{state['count']}"]}


def _work(item: _Item) -> dict[str, Any]:
    _CALLS["work"] += 1
    return {"trail": [f"work{item['item']}"]}


def _fanOut(state: _State) -> list[Send]:
    return [Send("work", {"item": item}) for item in range(3)]


@task
def _double(value: int) -> int:
    return value * 2


def _callsTask(state: _State) -> dict[str, Any]:
    return {"count": _double(state["count"]).result()}


def _subgraph() -> Any:
    builder = StateGraph(_State)
    builder.add_node("inner", _first)
    builder.add_edge(START, "inner")
    builder.add_edge("inner", END)
    return builder.compile()


_SUBGRAPH = _subgraph()


def _callsSubgraph(state: _State) -> dict[str, Any]:
    return {"trail": _SUBGRAPH.invoke(state)["trail"]}


# LangGraph does not list a subgraph compiled with `checkpointer=False` in `node.subgraphs`.
_UNCHECKPOINTED_SUBGRAPH = _subgraph().builder.compile(checkpointer=False)


def _callsUncheckpointedSubgraph(state: _State) -> dict[str, Any]:
    return {"trail": _UNCHECKPOINTED_SUBGRAPH.invoke(state)["trail"]}


class _OutsideContext:
    """Like a context-bound global, such as Flask's `current_app`: reading
    `config` outside its context raises."""

    @property
    def config(self) -> dict[str, int]:
        raise RuntimeError("working outside of the context")


_CONTEXT = _OutsideContext()


def _readsContext(state: _State) -> dict[str, Any]:
    return {"count": _CONTEXT.config["count"]}


def _readsContextAndCallsSubgraph(state: _State) -> dict[str, Any]:
    return {"count": _CONTEXT.config["count"], "trail": _SUBGRAPH.invoke(state)["trail"]}


class _StepCount(ManagedValue[int]):
    @staticmethod
    def get(scratchpad: Any) -> int:
        return scratchpad.step


class _Agent:
    def step(self, state: _State) -> dict[str, Any]:
        return {"count": _double(state["count"]).result()}


def _single(fn: Any, state: type = _State, **addNode: Any) -> StateGraph:
    builder = StateGraph(state)
    builder.add_node("leaf", fn, **addNode)
    builder.add_edge(START, "leaf")
    builder.add_edge("leaf", END)
    return builder


def _chain(*, secondTo: str = END) -> StateGraph:
    """`first` runs in the driver; `second` is a registered leaf."""
    builder = StateGraph(_State)
    builder.add_node("first", _first)
    builder.add_node("second", registered_leaf(_second))
    builder.add_edge(START, "first")
    builder.add_edge("first", "second")
    builder.add_edge("second", secondTo)
    return builder


def _fanOutBuilder() -> StateGraph:
    builder = StateGraph(_State)
    builder.add_node("first", _first)
    builder.add_node("work", registered_leaf(_work))
    builder.add_edge(START, "first")
    builder.add_conditional_edges("first", _fanOut, ["work"])
    builder.add_edge("work", END)
    return builder


class CompileOnActGraphValidationTest(unittest.TestCase):
    def test_retryPolicyIsRefused(self) -> None:
        # Any node: this one is not a registered leaf.
        with self.assertRaisesRegex(ValueError, r"node 'leaf' has a retry policy; ActGraph owns retries"):
            compile_on_actgraph(_single(_first, retry_policy=RetryPolicy()))

    def test_timeoutIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, r"node 'leaf' has a timeout; ActGraph owns retries"):
            compile_on_actgraph(_single(registered_leaf(_second), timeout=5.0))

    def test_deltaChannelIsRefused(self) -> None:
        class DeltaState(TypedDict):
            count: int
            trail: Annotated[list[str], DeltaChannel(lambda state, writes: state + [w for b in writes for w in b])]

        with self.assertRaisesRegex(ValueError, r"channel 'trail' is a DeltaChannel"):
            compile_on_actgraph(_single(lambda state: {"trail": ["leaf"]}, DeltaState))

    def test_runnableLeafIsRefused(self) -> None:
        sequence = RunnableLambda(_first) | RunnableLambda(lambda update: update)
        with self.assertRaisesRegex(
            ValueError, r"registered leaf 'leaf' is not a plain function or coroutine function"
        ):
            compile_on_actgraph(_single(registered_leaf(sequence)))

    def test_compiledSubgraphLeafIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, r"registered leaf 'leaf' is a compiled subgraph"):
            compile_on_actgraph(_single(registered_leaf(_subgraph())))

    def test_leafCallingASubgraphIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, r"registered leaf 'leaf' calls a compiled subgraph"):
            compile_on_actgraph(_single(registered_leaf(_callsSubgraph)))

    def test_leafCallingAnUncheckpointedSubgraphIsRefused(self) -> None:
        self.assertEqual(
            compile_on_actgraph(_single(_callsUncheckpointedSubgraph)).compiled.nodes["leaf"].subgraphs, []
        )
        with self.assertRaisesRegex(ValueError, r"registered leaf 'leaf' calls a compiled subgraph"):
            compile_on_actgraph(_single(registered_leaf(_callsUncheckpointedSubgraph)))

    def test_driverNodeCallingAnUncheckpointedSubgraphWarns(self) -> None:
        with self.assertLogs("lumecode.lumesof.langgraph.v1.actgraph_compile", level="WARNING") as logs:
            graph = compile_on_actgraph(_single(_callsUncheckpointedSubgraph))
        self.assertEqual([record.getMessage().split(" runs in")[0] for record in logs.records], ["node 'leaf'"])
        self.assertEqual(dict(graph.registry), {})

    def test_driverNodeThatIsAnUncheckpointedSubgraphWarns(self) -> None:
        with self.assertLogs("lumecode.lumesof.langgraph.v1.actgraph_compile", level="WARNING") as logs:
            graph = compile_on_actgraph(_single(_subgraph().builder.compile(checkpointer=False)))
        self.assertEqual(graph.compiled.nodes["leaf"].subgraphs, [])
        self.assertEqual([record.getMessage().split(" runs in")[0] for record in logs.records], ["node 'leaf'"])

    def test_nodeWhoseNamesRaiseWhenReadCompiles(self) -> None:
        graph = compile_on_actgraph(_single(_readsContext))
        self.assertEqual(dict(graph.registry), {})
        graph = compile_on_actgraph(_single(registered_leaf(_readsContext)))
        self.assertEqual(sorted(graph.registry), ["leaf"])

    def test_leafWhoseNamesRaiseWhenReadAndCallingASubgraphIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, r"registered leaf 'leaf' calls a compiled subgraph"):
            compile_on_actgraph(_single(registered_leaf(_readsContextAndCallsSubgraph)))

    def test_driverNodeBoundMethodCallingATaskWarns(self) -> None:
        with self.assertLogs("lumecode.lumesof.langgraph.v1.actgraph_compile", level="WARNING") as logs:
            compile_on_actgraph(_single(_Agent().step))
        self.assertEqual([record.getMessage().split(" runs in")[0] for record in logs.records], ["node 'leaf'"])

    def test_callerCheckpointerIsRefused(self) -> None:
        for checkpointer in (InMemorySaver(), False, True):
            with self.subTest(checkpointer=checkpointer):
                with self.assertRaisesRegex(ValueError, r"the operator supplies the checkpointer"):
                    compile_on_actgraph(_single(_first), checkpointer=checkpointer)
        self.assertIsNone(compile_on_actgraph(_single(_first), checkpointer=None).compiled.checkpointer)

    def test_leafCallingATaskIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, r"registered leaf 'leaf' calls a @task"):
            compile_on_actgraph(_single(registered_leaf(_callsTask)))

    def test_staticBreakpointsAreRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, r"static breakpoints are not supported.*interrupt_before=\['leaf'\]"):
            compile_on_actgraph(_single(_first), interrupt_before=["leaf"])
        with self.assertRaisesRegex(ValueError, r"static breakpoints are not supported.*interrupt_after=\['leaf'\]"):
            compile_on_actgraph(_single(_first), interrupt_after=["leaf"])

    def test_remainingStepsIsRefused(self) -> None:
        class StepsState(_State):
            remaining: RemainingSteps

        with self.assertRaisesRegex(ValueError, r"state key 'remaining' reads the managed value RemainingSteps"):
            compile_on_actgraph(_single(_first, StepsState))

    def test_isLastStepIsRefused(self) -> None:
        class StepsState(_State):
            last: IsLastStep

        with self.assertRaisesRegex(ValueError, r"state key 'last' reads the managed value IsLastStep"):
            compile_on_actgraph(_single(_first, StepsState))

    def test_userManagedValueIsRefused(self) -> None:
        class StepsState(_State):
            step: Annotated[int, _StepCount]

        with self.assertRaisesRegex(ValueError, r"state key 'step' reads the managed value _StepCount"):
            compile_on_actgraph(_single(_first, StepsState))

    def test_driverNodeCallingATaskOrSubgraphWarnsOnce(self) -> None:
        builder = StateGraph(_State)
        builder.add_node("tasks", _callsTask)
        builder.add_node("sub", _callsSubgraph)
        builder.add_edge(START, "tasks")
        builder.add_edge("tasks", "sub")
        builder.add_edge("sub", END)
        with self.assertLogs("lumecode.lumesof.langgraph.v1.actgraph_compile", level="WARNING") as logs:
            graph = compile_on_actgraph(builder)
        self.assertEqual(
            [(record.levelname, record.getMessage().split(" runs in")[0]) for record in logs.records],
            [("WARNING", "node 'tasks'"), ("WARNING", "node 'sub'")],
        )
        self.assertEqual(dict(graph.registry), {})

    def test_registeredLeafMarksACopy(self) -> None:
        # Registering `_first` for `second` leaves `_first` itself in the driver.
        builder = StateGraph(_State)
        builder.add_node("first", _first)
        builder.add_node("second", registered_leaf(_first))
        builder.add_edge(START, "first")
        builder.add_edge("first", "second")
        builder.add_edge("second", END)
        graph = compile_on_actgraph(builder)
        self.assertEqual(sorted(graph.registry), ["second"])
        self.assertIs(graph.registry["second"], graph.compiled.nodes["second"])
        # The marked copy runs in process like the function.
        _CALLS.clear()
        self.assertEqual(builder.compile().invoke({"count": 0, "trail": []})["trail"], ["first", "first"])
        self.assertEqual(_CALLS, {"first": 2})

    def test_graphHashIsStableAndFollowsEdges(self) -> None:
        builder = _chain()
        first = compile_on_actgraph(builder)
        self.assertEqual(compile_on_actgraph(builder).graphHash, first.graphHash)
        self.assertEqual(compile_on_actgraph(_chain()).graphHash, first.graphHash)
        self.assertNotEqual(compile_on_actgraph(_chain(secondTo="first")).graphHash, first.graphHash)


class _Recording(TaskDispatcher):
    """Records the task name of each request, then passes it on."""

    def __init__(self, inner: TaskDispatcher) -> None:
        self._inner = inner
        self.taskNames: list[str] = []

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        self.taskNames.append(request.taskName)
        return await self._inner.async_dispatch(requestId, request)


class _Driver:
    """Runs an `ActGraphGraph` the way the operator does (`thread_harness`):
    its compiled graph with the saver, its registry in the executor, a
    registration id per node name in the driver."""

    def __init__(self, graph: ActGraphGraph) -> None:
        recording: list[_Recording] = []

        def wrap(inner: TaskDispatcher) -> TaskDispatcher:
            recording.append(_Recording(inner))
            return recording[0]

        self.runner = LocalThreadRunner(graph, InMemoryThreadKv(), wrap=wrap)
        self.dispatcher = recording[0]

    async def async_run(self, input: Any) -> Any:
        result = await self.runner.async_input(input)
        if not isinstance(result.outcome, Halted):
            raise AssertionError(f"the run did not finish: {result.outcome!r}")
        return result.outcome.output


class CompileOnActGraphRunTest(unittest.IsolatedAsyncioTestCase):
    async def test_leafAndDriverNodeRunLikeInProcess(self) -> None:
        _CALLS.clear()
        expected = await _chain().compile(checkpointer=InMemorySaver()).ainvoke({"count": 0, "trail": []}, _CONFIG)
        _CALLS.clear()

        driver = _Driver(compile_on_actgraph(_chain()))
        output = await driver.async_run({"count": 0, "trail": []})

        self.assertEqual(output, expected)
        self.assertEqual(output, {"count": 1, "trail": ["first", "second1"]})
        # Only the registered leaf went to the dispatcher; `first` ran in the driver.
        self.assertEqual(driver.dispatcher.taskNames, ["second"])
        self.assertEqual(_CALLS, {"first": 1, "second": 1})

    async def test_sendFanOutToALeafDispatchesEachTask(self) -> None:
        _CALLS.clear()
        expected = _fanOutBuilder().compile(checkpointer=InMemorySaver()).invoke({"count": 0, "trail": []}, _CONFIG)
        _CALLS.clear()

        driver = _Driver(compile_on_actgraph(_fanOutBuilder()))
        output = await driver.async_run({"count": 0, "trail": []})

        self.assertEqual(output, expected)
        self.assertEqual(sorted(output["trail"]), ["first", "work0", "work1", "work2"])
        self.assertEqual(driver.dispatcher.taskNames, ["work", "work", "work"])
        self.assertEqual(_CALLS, {"first": 1, "work": 3})


if __name__ == "__main__":
    unittest.main()
