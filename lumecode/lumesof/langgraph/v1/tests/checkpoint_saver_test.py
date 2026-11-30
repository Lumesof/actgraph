"""`OpNetCheckpointSaver` over the `threads` KV store (LangGraph design §6-§8):
standalone, on `InMemoryThreadKv`, a real graph run against `InMemorySaver` at
the latest checkpoint, latest-only listing, write slot and merge rules,
interrupt, resume, and error parity, stored results, and thread deletion; and
inside a claimed run, the root namespace written through `ThreadRun`."""

from __future__ import annotations

import logging
import operator
import unittest
from typing import Annotated, Any, TypedDict

from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.types import ERROR, INTERRUPT
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Interrupt, interrupt

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1.checkpoint_saver import CheckpointWriteError, OpNetCheckpointSaver, ThreadConflictError
from lumesof.actgraph import KvVersionMismatchError
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv
from lumecode.lumesof.langgraph.v1.thread_run import Claimed, RunInput, async_claimThread

_SERDE = StrictSerializer()


class _State(TypedDict):
    count: int
    trail: Annotated[list[str], operator.add]


def _stepA(state: _State) -> dict[str, Any]:
    return {"count": state["count"] + 1, "trail": ["a"]}


def _stepB(state: _State) -> dict[str, Any]:
    return {"count": state["count"] * 10, "trail": ["b"]}


def _buildGraph(checkpointer: Any) -> Any:
    builder = StateGraph(_State)
    builder.add_node("a", _stepA)
    builder.add_node("b", _stepB)
    builder.add_edge(START, "a")
    builder.add_edge("a", "b")
    builder.add_edge("b", END)
    return builder.compile(checkpointer=checkpointer)


class _AskState(TypedDict):
    answers: Annotated[list[str], operator.add]


def _askTwice(state: _AskState) -> dict[str, Any]:
    first = interrupt("first")
    second = interrupt("second")
    return {"answers": [first, second]}


def _buildAskTwiceGraph(checkpointer: Any) -> Any:
    builder = StateGraph(_AskState)
    builder.add_node("ask", _askTwice)
    builder.add_edge(START, "ask")
    builder.add_edge("ask", END)
    return builder.compile(checkpointer=checkpointer)


def _askA(state: _AskState) -> dict[str, Any]:
    return {"answers": [f"a:{interrupt('ask-a')}"]}


def _askB(state: _AskState) -> dict[str, Any]:
    return {"answers": [f"b:{interrupt('ask-b')}"]}


def _buildParallelAskGraph(checkpointer: Any) -> Any:
    builder = StateGraph(_AskState)
    builder.add_node("a", _askA)
    builder.add_node("b", _askB)
    builder.add_edge(START, "a")
    builder.add_edge(START, "b")
    builder.add_edge("a", END)
    builder.add_edge("b", END)
    return builder.compile(checkpointer=checkpointer)


class _FailOnce:
    """A node that raises on its first call and succeeds after."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, state: _AskState) -> dict[str, Any]:
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("first call fails")
        return {"answers": ["recovered"]}


def _buildFailOnceGraph(checkpointer: Any, node: _FailOnce) -> Any:
    builder = StateGraph(_AskState)
    builder.add_node("flaky", node)
    builder.add_edge(START, "flaky")
    builder.add_edge("flaky", END)
    return builder.compile(checkpointer=checkpointer)


def _interruptValues(result: dict[str, Any]) -> list[Any]:
    return sorted(item.value for item in result.get("__interrupt__", ()))


def _withoutInterruptIds(value: Any) -> Any:
    if isinstance(value, Interrupt):
        return ("Interrupt", value.value)
    if isinstance(value, (list, tuple)):
        return [_withoutInterruptIds(item) for item in value]
    return value


def _pendingSummary(saver: Any, config: dict) -> list[tuple[str, str]]:
    """The checkpoint's pending writes without task ids or interrupt ids, which
    come from checkpoint ids and so differ between savers."""
    found = saver.get_tuple(config)
    if found is None:
        return []
    return sorted((channel, repr(_withoutInterruptIds(value))) for _, channel, value in found.pending_writes)


def _config(threadId: str = "thread-1", checkpointId: str | None = None) -> dict[str, Any]:
    configurable = {"thread_id": threadId, "checkpoint_ns": ""}
    if checkpointId is not None:
        configurable["checkpoint_id"] = checkpointId
    return {"configurable": configurable}


def _checkpoint(checkpointId: str) -> Any:
    checkpoint = empty_checkpoint()
    checkpoint["id"] = checkpointId
    return checkpoint


_IDS = ("1f1e0000-0000-6000-8000-000000000001", "1f1e0000-0000-6000-8000-000000000002")


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


class StandaloneSaverTest(unittest.TestCase):
    def setUp(self) -> None:
        self.kv = InMemoryThreadKv()
        self.saver = OpNetCheckpointSaver(kv=self.kv, serde=_SERDE)

    def test_graphRunMatchesInMemorySaverAtTheLatestCheckpoint(self) -> None:
        memory = InMemorySaver()
        expected = _buildGraph(memory).invoke({"count": 1, "trail": []}, _config())
        result = _buildGraph(self.saver).invoke({"count": 1, "trail": []}, _config())
        self.assertEqual(result, expected)
        latest = self.saver.get_tuple(_config())
        memoryLatest = memory.get_tuple(_config())
        self.assertEqual(latest.checkpoint["channel_values"], memoryLatest.checkpoint["channel_values"])
        self.assertEqual(latest.metadata, memoryLatest.metadata)
        self.assertIsNone(latest.parent_config)
        # Only the latest checkpoint is kept: there is no history to read or list.
        self.assertGreater(len(list(memory.list(_config()))), 1)
        self.assertEqual([item.config for item in self.saver.list(_config())], [latest.config])
        older = next(iter(memory.list(_config(), before=memoryLatest.config)))
        self.assertIsNone(self.saver.get_tuple(_config(checkpointId=older.config["configurable"]["checkpoint_id"])))
        # The task entries left are of older checkpoints, which no read reaches.
        latestId = latest.config["configurable"]["checkpoint_id"]
        entries = [key for key in self.kv.snapshot() if "/writes/" in key]
        self.assertTrue(entries)
        self.assertFalse([key for key in entries if f"/writes/{latestId}/" in key])

    def test_listSelectsTheLatestOfEachThreadWithFilterBeforeAndLimit(self) -> None:
        for index, threadId in enumerate(("thread-a", "thread-b")):
            self.saver.put(_config(threadId), _checkpoint(_IDS[index]), {"source": "loop", "step": index}, {})
        self.assertEqual(
            [item.config["configurable"]["thread_id"] for item in self.saver.list(None)], ["thread-b", "thread-a"]
        )
        self.assertEqual(len(list(self.saver.list(None, limit=1))), 1)
        self.assertEqual(
            [item.config["configurable"]["thread_id"] for item in self.saver.list(None, filter={"step": 0})],
            ["thread-a"],
        )
        self.assertEqual(list(self.saver.list(_config("thread-b"), before=_config("thread-b", _IDS[1]))), [])
        self.assertEqual(len(list(self.saver.list({"configurable": {"thread_id": "thread-a"}}))), 1)
        # A thread whose id extends another's is not listed with it.
        self.saver.put(_config("thread-a/x"), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        self.assertEqual(
            [item.config["configurable"]["thread_id"] for item in self.saver.list({"configurable": {"thread_id": "thread-a"}})],
            ["thread-a"],
        )

    def test_putWritesKeepTheFirstOrdinaryWriteAndTheLastReservedOne(self) -> None:
        config = self.saver.put(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        self.saver.put_writes(config, [("trail", "first"), (ERROR, "e1")], "task-b", "~__pregel_pull, b")
        self.saver.put_writes(config, [("trail", "second"), (ERROR, "e2")], "task-b", "~__pregel_pull, b")
        self.saver.put_writes(config, [("trail", "a")], "task-a", "~__pregel_pull, a")
        found = self.saver.get_tuple(_config())
        # Canonical (task_path, task_id, idx) order; ERROR's slot is -1.
        self.assertEqual(
            found.pending_writes,
            [("task-a", "trail", "a"), ("task-b", ERROR, "e2"), ("task-b", "trail", "first")],
        )
        with self.assertRaises(Exception):
            self.saver.put_writes(config, [("trail", "x")], "task-a", "~__pregel_pull, other")

    def test_getTupleJoinsTheWritesStoredInTWithTheWritesKeys(self) -> None:
        config = self.saver.put(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        self.saver.put_writes(config, [("trail", "from-key")], "task-k", "~__pregel_pull, k")
        entry = self.kv.get(objects.threadKey("thread-1", ""))
        record = objects.decodeRecord(_SERDE, entry.value)
        inline = objects.PendingWrite("task-i", "~__pregel_pull, i", INTERRUPT, -3, objects.encodeValue(_SERDE, ["q"]))
        record = objects.ThreadRecord(
            **{**record.__dict__, "checkpoint": objects.StoredCheckpoint(**{**record.checkpoint.__dict__, "pendingWrites": (inline,)})}
        )
        self.kv.compareAndSet(entry.key, entry.version, objects.encodeRecord(_SERDE, record))
        self.assertEqual(
            self.saver.get_tuple(_config()).pending_writes,
            [("task-i", INTERRUPT, ["q"]), ("task-k", "trail", "from-key")],
        )

    def test_aWriterThatAlwaysLosesTheRaceRaisesAStoreError(self) -> None:
        config = self.saver.put(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        self.saver.put_writes(config, [("trail", "x")], "task-a", "~__pregel_pull, a")
        original = self.kv.compareAndSet

        def contended(key: str, version: int, value: bytes) -> int:
            # Another writer moves the key first, every time.
            entry = self.kv.get(key)
            original(key, entry.version, entry.value)
            return original(key, version, value)

        self.kv.compareAndSet = contended
        with self.assertRaises(CheckpointWriteError) as put:
            self.saver.put(_config(), _checkpoint(_IDS[1]), {"source": "loop", "step": 1}, {})
        self.assertIsInstance(put.exception.__cause__, KvVersionMismatchError)
        with self.assertRaises(CheckpointWriteError) as writes:
            self.saver.put_writes(config, [("trail", "y")], "task-a", "~__pregel_pull, a")
        self.assertIsInstance(writes.exception.__cause__, KvVersionMismatchError)

    def test_storedResultsReadTheResultsOfTheLatestCheckpoint(self) -> None:
        self.saver.put(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        for taskId, result in (("task-a", b"result-a"), ("task-b", None)):
            entry = objects.TaskEntry("thread-1", "", _IDS[0], taskId, f"~__pregel_pull, {taskId}", result=result)
            self.kv.createIfAbsent(
                objects.writesKey("thread-1", "", _IDS[0], taskId), objects.encodeTaskEntry(_SERDE, entry)
            )
        self.assertEqual(self.saver.stored_results(_config()), {"task-a": b"result-a"})

    def test_interruptsResumeAndRetryMatchInMemorySaver(self) -> None:
        for build in (_buildAskTwiceGraph, _buildParallelAskGraph):
            with self.subTest(graph=build.__name__):
                memory = InMemorySaver()
                saver = OpNetCheckpointSaver(kv=InMemoryThreadKv(), serde=_SERDE)
                graphs = (build(memory), build(saver))
                results = [[_interruptValues(graph.invoke({"answers": []}, _config())) for graph in graphs]]
                self.assertEqual(_pendingSummary(saver, _config()), _pendingSummary(memory, _config()))
                for _ in range(2):
                    step = []
                    for graph, which in zip(graphs, (memory, saver)):
                        state = graph.get_state(_config())
                        if not state.interrupts:
                            step.append(None)
                            continue
                        resume = {item.id: f"answer-{item.value}" for item in state.interrupts[:1]}
                        step.append(graph.invoke(Command(resume=resume), _config()))
                    results.append([_withoutInterruptIds(item) for item in step])
                    self.assertEqual(_pendingSummary(saver, _config()), _pendingSummary(memory, _config()))
                self.assertEqual(results[-1][0], results[-1][1])
        memoryNode, saverNode = _FailOnce(), _FailOnce()
        memory = InMemorySaver()
        saver = OpNetCheckpointSaver(kv=InMemoryThreadKv(), serde=_SERDE)
        for checkpointer, node in ((memory, memoryNode), (saver, saverNode)):
            graph = _buildFailOnceGraph(checkpointer, node)
            with self.assertRaisesRegex(RuntimeError, "first call fails"):
                graph.invoke({"answers": []}, _config())
            self.assertEqual(graph.invoke(None, _config()), {"answers": ["recovered"]})
        self.assertEqual(memoryNode.calls, saverNode.calls)

    def test_deleteAndPutRefuseALiveRunAndDeleteRemovesEverythingOnceTheLeaseExpires(self) -> None:
        clock = _Clock()
        saver = OpNetCheckpointSaver(kv=self.kv, serde=_SERDE, clock=clock)
        config = saver.put(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        saver.put_writes(config, [("trail", "x")], "task-a", "~__pregel_pull, a")
        saver.put(_config("thread-other"), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        entry = self.kv.get(objects.threadKey("thread-1", ""))
        record = objects.decodeRecord(_SERDE, entry.value)
        running = objects.ThreadRecord(
            **{
                **record.__dict__,
                "status": objects.RUNNING,
                "owner": objects.Owner("request-1", 1, 0, int((clock.now + 60) * 1_000_000)),
            }
        )
        self.kv.compareAndSet(entry.key, entry.version, objects.encodeRecord(_SERDE, running))
        before = self.kv.snapshot()
        with self.assertRaises(ThreadConflictError):
            saver.delete_thread("thread-1")
        # Nor does a standalone put replace the checkpoint of a live run.
        with self.assertRaises(ThreadConflictError):
            saver.put(_config(), _checkpoint(_IDS[1]), {"source": "loop", "step": 1}, {})
        self.assertEqual(self.kv.snapshot(), before)
        clock.now += 61
        saver.delete_thread("thread-1")
        self.assertEqual(sorted(self.kv.snapshot()), [objects.threadKey("thread-other", "")])
        self.assertIsNone(saver.get_tuple(_config()))


class AsyncSaverTest(unittest.IsolatedAsyncioTestCase):
    async def test_syncAndAsyncMethodsReadAndWriteTheSameData(self) -> None:
        kv = InMemoryThreadKv()
        saver = OpNetCheckpointSaver(kv=kv, serde=_SERDE)
        config = await saver.aput(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
        await saver.aput_writes(config, [("trail", "x")], "task-a", "~__pregel_pull, a")
        self.assertEqual(saver.get_tuple(_config()), await saver.aget_tuple(_config()))
        self.assertEqual([item async for item in saver.alist(_config())], list(saver.list(_config())))
        self.assertEqual(await saver.astored_results(_config()), saver.stored_results(_config()))
        expected = await _buildGraph(InMemorySaver()).ainvoke({"count": 1, "trail": []}, _config("thread-2"))
        self.assertEqual(await _buildGraph(saver).ainvoke({"count": 1, "trail": []}, _config("thread-2")), expected)
        await saver.adelete_thread("thread-1")
        self.assertIsNone(saver.get_tuple(_config()))


class RunScopedSaverTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.kv = InMemoryThreadKv()
        self.saver = OpNetCheckpointSaver(kv=self.kv, serde=_SERDE)
        claim = await async_claimThread(
            self.kv,
            _SERDE,
            threadId="thread-1",
            checkpointNs="",
            requestId="request-1",
            attempt=1,
            graphHash=b"hash",
            request=RunInput(kind="input", value={}),
        )
        self.assertIsInstance(claim, Claimed)
        self.run = claim.run

    async def test_theRootNamespaceGoesThroughTheRun(self) -> None:
        with self.saver.runScope(self.run):
            before = self.kv.get(objects.threadKey("thread-1", "")).version
            config = await self.saver.aput(_config(), _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
            stored = objects.decodeRecord(_SERDE, self.kv.get(objects.threadKey("thread-1", "")).value)
            self.assertGreater(self.run.version, before)
            self.assertEqual(stored.status, objects.RUNNING)
            self.assertEqual(stored.owner.claimVersion, self.run.claimVersion)
            self.assertEqual(stored.checkpoint.appliedRequestId, "request-1")

            # A leaf's writes stay in memory; an in-process task's are merged into its writes key.
            self.run.leafTasks.add("task-leaf")
            await self.saver.aput_writes(config, [("trail", "leaf")], "task-leaf", "~__pregel_pull, leaf")
            await self.saver.aput_writes(config, [("trail", "driver")], "task-driver", "~__pregel_pull, driver")
            keys = [key for key in self.kv.snapshot() if "/writes/" in key]
            self.assertEqual(keys, [objects.writesKey("thread-1", "", _IDS[0], "task-driver")])
            # A leaf result stored by its executor is not read inside the run.
            leafEntry = objects.TaskEntry("thread-1", "", _IDS[0], "task-other", "~__pregel_pull, other", b"r", (("trail", 0, objects.encodeValue(_SERDE, "stored")),))
            self.kv.createIfAbsent(objects.writesKey("thread-1", "", _IDS[0], "task-other"), objects.encodeTaskEntry(_SERDE, leafEntry))
            inRun = await self.saver.aget_tuple(_config())
            self.assertEqual(
                sorted(inRun.pending_writes), [("task-driver", "trail", "driver"), ("task-leaf", "trail", "leaf")]
            )
            # The loaded checkpoint is a copy: changing it changes nothing the run holds.
            inRun.checkpoint["channel_values"]["changed"] = True
            self.assertNotIn("changed", (await self.saver.aget_tuple(_config())).checkpoint["channel_values"])
            self.assertIsNone(await self.saver.aget_tuple(_config(checkpointId=_IDS[1])))
            with self.assertRaisesRegex(RuntimeError, "async only"):
                self.saver.get_tuple(_config())
        # Outside the run a reader sees what T and the writes keys hold.
        outside = await self.saver.aget_tuple(_config())
        self.assertEqual(
            sorted(outside.pending_writes), [("task-driver", "trail", "driver"), ("task-other", "trail", "stored")]
        )

    async def test_aSubgraphNamespaceIsHeldForTheRunOnly(self) -> None:
        sub = {"configurable": {"thread_id": "thread-1", "checkpoint_ns": "plan:abc"}}
        with self.saver.runScope(self.run):
            config = await self.saver.aput(sub, _checkpoint(_IDS[0]), {"source": "loop", "step": 0}, {})
            await self.saver.aput_writes(config, [("trail", "x")], "task-sub", "~__pregel_pull, subStep")
            found = await self.saver.aget_tuple(sub)
            self.assertEqual(found.pending_writes, [("task-sub", "trail", "x")])
        self.assertEqual(sorted(self.kv.snapshot()), [objects.threadKey("thread-1", "")])
        self.assertIsNone(await self.saver.aget_tuple(sub))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
