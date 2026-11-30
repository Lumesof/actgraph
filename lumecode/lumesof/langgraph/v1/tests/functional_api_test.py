"""`entrypoint_on_actgraph` (LangGraph design §4, §12, §14).

The run tests take the `ActGraphGraph` through the real claim, `ThreadDriver`,
`OpNetCheckpointSaver`, `InMemoryThreadKv`, serializer, and
`InProcessTaskDispatcher` (`thread_harness`), and compare each run with the
same entrypoint run by LangGraph on `InMemorySaver`.
"""

from __future__ import annotations

import collections
import logging
import unittest
from typing import Any

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.func import entrypoint, task
from langgraph.graph import END, START, StateGraph
from langgraph.types import CachePolicy, Command, RetryPolicy, interrupt

from lumecode.lumesof.langgraph.v1.checkpoint_saver import CheckpointWriteError
from lumecode.lumesof.langgraph.v1.driver_loop import Halted, Suspended
from lumecode.lumesof.langgraph.v1.actgraph_compile import entrypoint_on_actgraph
from lumecode.lumesof.langgraph.v1.tests.thread_harness import LocalThreadRunner
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv

logging.basicConfig(level=logging.INFO)

_THREAD = "thread-1"
_CONFIG = {"configurable": {"thread_id": _THREAD, "checkpoint_ns": ""}}

# Calls of each task function, by task name.
_CALLS: collections.Counter[str] = collections.Counter()


@task
def _double(value: int) -> int:
    _CALLS["double"] += 1
    return value * 2


# When set, the next `describe` raises `CheckpointWriteError`, which the
# driver raises, as when the driver dies during the call.
_KILL_NEXT_DESCRIBE = [False]


@task
def _describe(value: int) -> str:
    if _KILL_NEXT_DESCRIBE[0]:
        _KILL_NEXT_DESCRIBE[0] = False
        raise CheckpointWriteError("driver killed during describe")
    _CALLS["describe"] += 1
    return f"big{value}" if value > 4 else f"small{value}"


@task
def _ask(value: int) -> str:
    _CALLS["ask"] += 1
    answer = interrupt(f"approve {value}?")
    return f"{value}:{answer}"


def _twoTasks() -> Any:
    """Two `@task` calls; the second runs only when the first result is big."""

    @entrypoint()
    def workflow(value: int) -> str:
        doubled = _double(value).result()
        if doubled > 4:
            return _describe(doubled).result()
        return f"kept{doubled}"

    return workflow


def _asks() -> Any:
    @entrypoint()
    def asking(value: int) -> str:
        doubled = _double(value).result()
        return _ask(doubled).result()

    return asking


class EntrypointOnActGraphValidationTest(unittest.TestCase):
    def test_entrypointRetryPolicyIsRefused(self) -> None:
        @entrypoint(retry_policy=RetryPolicy())
        def retried(value: int) -> int:
            return value

        with self.assertRaisesRegex(ValueError, r"entrypoint 'retried' has a retry policy; ActGraph owns retries"):
            entrypoint_on_actgraph(retried)

    def test_taskRetryPolicyIsRefused(self) -> None:
        @task(retry_policy=RetryPolicy())
        def flaky(value: int) -> int:
            return value

        @entrypoint()
        def calling(value: int) -> int:
            return flaky(value).result()

        with self.assertRaisesRegex(ValueError, r"@task 'flaky' has a retry policy; ActGraph owns retries"):
            entrypoint_on_actgraph(calling)

    def test_nestedTaskRetryPolicyIsRefused(self) -> None:
        @task(retry_policy=RetryPolicy())
        def inner(value: int) -> int:
            return value

        @task
        def outer(value: int) -> int:
            return inner(value).result()

        @entrypoint()
        def calling(value: int) -> int:
            return outer(value).result()

        with self.assertRaisesRegex(ValueError, r"@task 'inner' has a retry policy; ActGraph owns retries"):
            entrypoint_on_actgraph(calling)

    def test_entrypointCachePolicyIsRefused(self) -> None:
        @entrypoint(cache_policy=CachePolicy())
        def cached(value: int) -> int:
            return value

        with self.assertRaisesRegex(ValueError, r"entrypoint 'cached' has a cache policy"):
            entrypoint_on_actgraph(cached)

    def test_taskCachePolicyIsRefused(self) -> None:
        @task(cache_policy=CachePolicy())
        def cachedTask(value: int) -> int:
            return value

        @entrypoint()
        def calling(value: int) -> int:
            return cachedTask(value).result()

        with self.assertRaisesRegex(ValueError, r"@task 'cachedTask' has a cache policy"):
            entrypoint_on_actgraph(calling)

    def test_staticBreakpointsAreRefused(self) -> None:
        workflow = _twoTasks()
        for key in ("interrupt_before_nodes", "interrupt_after_nodes"):
            with self.subTest(key=key):
                with self.assertRaisesRegex(ValueError, r"static breakpoints are not supported"):
                    entrypoint_on_actgraph(workflow.copy({key: ["workflow"]}))

    def test_messagesStreamModeIsRefused(self) -> None:
        workflow = _twoTasks()
        for mode in ("messages", ["values", "messages"]):
            with self.subTest(mode=mode):
                with self.assertRaisesRegex(ValueError, r"includes 'messages', which is not supported"):
                    entrypoint_on_actgraph(workflow.copy({"stream_mode": mode}))
        entrypoint_on_actgraph(workflow.copy({"stream_mode": ["values", "custom"]}))

    def test_stateGraphIsRefused(self) -> None:
        builder = StateGraph(dict)
        builder.add_node("node", lambda state: state)
        builder.add_edge(START, "node")
        builder.add_edge("node", END)
        with self.assertRaisesRegex(ValueError, r"use compile_on_actgraph for a StateGraph"):
            entrypoint_on_actgraph(builder.compile())

    def test_plainEntrypointHasEmptyRegistryAndStableHash(self) -> None:
        graph = entrypoint_on_actgraph(_twoTasks())
        self.assertEqual(dict(graph.registry), {})
        self.assertEqual(entrypoint_on_actgraph(_twoTasks()).graphHash, graph.graphHash)
        self.assertNotEqual(entrypoint_on_actgraph(_asks()).graphHash, graph.graphHash)


class EntrypointOnActGraphRunTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        _CALLS.clear()

    async def test_tasksAndBranchRunLikeInProcess(self) -> None:
        for value in (1, 3):
            with self.subTest(value=value):
                _CALLS.clear()
                expected = _twoTasks().copy({"checkpointer": InMemorySaver()}).invoke(value, _CONFIG)
                inProcessCalls = dict(_CALLS)
                _CALLS.clear()

                runner = LocalThreadRunner(entrypoint_on_actgraph(_twoTasks()), InMemoryThreadKv())
                result = await runner.async_input(value)

                # The entrypoint and all its tasks run in the one delivery.
                self.assertIsInstance(result.outcome, Halted)
                self.assertEqual(result.outcome.output, expected)
                self.assertEqual(dict(_CALLS), inProcessCalls)
        self.assertEqual(expected, "big6")
        self.assertEqual(inProcessCalls, {"double": 1, "describe": 1})

    async def test_interruptInTaskSuspendsAndResumeHalts(self) -> None:
        inProcess = _asks().copy({"checkpointer": InMemorySaver()})
        inProcess.invoke(2, _CONFIG)
        expected = inProcess.invoke(Command(resume="yes"), _CONFIG)
        inProcessCalls = dict(_CALLS)
        _CALLS.clear()

        runner = LocalThreadRunner(entrypoint_on_actgraph(_asks()), InMemoryThreadKv())
        suspended = await runner.async_input(2)
        self.assertIsInstance(suspended.outcome, Suspended)
        self.assertEqual([item.value for item in suspended.outcome.interrupts], ["approve 4?"])

        resumed = await runner.async_resume("yes")
        self.assertIsInstance(resumed.outcome, Halted)
        self.assertEqual(resumed.outcome.output, expected)
        self.assertEqual(expected, "4:yes")
        # `ask` ran again on the resume; `double` was replayed from its pending write.
        self.assertEqual(dict(_CALLS), inProcessCalls)
        self.assertEqual(dict(_CALLS), {"double": 1, "ask": 2})

    async def test_aTakeoverReplaysTheFinishedTaskCalls(self) -> None:
        # The first delivery dies after `double` finished, while `describe` runs.
        runner = LocalThreadRunner(entrypoint_on_actgraph(_twoTasks()), InMemoryThreadKv())
        claim = await runner.async_claim(_inputOf(3), requestId="request-crash")
        _KILL_NEXT_DESCRIBE[0] = True
        with self.assertRaises(CheckpointWriteError):
            await runner.driver.async_run(runner.graph, claim.run, 3)
        self.assertEqual(dict(_CALLS), {"double": 1})

        result = await runner.async_input(3, requestId="request-crash", attempt=2)
        self.assertIsInstance(result.outcome, Halted)
        self.assertEqual(result.outcome.output, "big6")
        # `double` finished before the crash: its writes key replays it (design §4).
        self.assertEqual(dict(_CALLS), {"double": 1, "describe": 1})


def _inputOf(value: Any) -> Any:
    from lumecode.lumesof.langgraph.v1.thread_run import RunInput

    return RunInput(kind="input", value=value)


if __name__ == "__main__":
    unittest.main()
