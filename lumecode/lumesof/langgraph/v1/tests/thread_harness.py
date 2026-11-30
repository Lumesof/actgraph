"""Runs requests the way the operator does, in process (LangGraph design §5).

`LocalThreadRunner.async_request` claims the thread with the real
`async_claimThread`, runs it with the real `ThreadDriver`,
`OpNetCheckpointSaver`, `TaskExecutor`, and serializer, and finishes it with
the real `ThreadRun.async_finish`, all over one `InMemoryThreadKv` that
outlives any runner. Registered leaves run through `InProcessTaskDispatcher`,
whose outcomes are kept per (request id, Promise key) as OpNet keeps a keyed
Promise; a runner built with another runner's `inner` dispatcher shares that
Promise state, as a restarted replica shares OpNet's.
"""

from __future__ import annotations

import itertools
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from langgraph.graph import StateGraph
from langgraph.pregel import Pregel

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1.actgraph_compile import ActGraphGraph
from lumecode.lumesof.langgraph.v1.checkpoint_saver import OpNetCheckpointSaver
from lumecode.lumesof.langgraph.v1.driver_loop import Failed, Halted, RunOutcome, Suspended, ThreadDriver
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.task_dispatch import InProcessTaskDispatcher, TaskDispatcher
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv
from lumecode.lumesof.langgraph.v1.thread_run import Claimed, ClaimOutcome, RunInput, ThreadRun, async_claimThread

THREAD = "thread-1"

_REQUESTS = itertools.count(1)


def threadConfig(threadId: str = THREAD) -> dict[str, Any]:
    return {"configurable": {"thread_id": threadId, "checkpoint_ns": ""}}


def nextRequestId() -> str:
    return f"request-{next(_REQUESTS)}"


@dataclass
class RunResult:
    """A claimed request's outcome, and the run that held the thread."""

    outcome: RunOutcome
    run: ThreadRun


class LocalThreadRunner:
    """One driver process over `kv`. Pass a compiled `ActGraphGraph`, or a
    `StateGraph` builder with the names of its registered leaves."""

    def __init__(
        self,
        graph: ActGraphGraph | StateGraph,
        kv: InMemoryThreadKv,
        *,
        registered: Sequence[str] = (),
        wrap: Callable[[TaskDispatcher], TaskDispatcher] = lambda dispatcher: dispatcher,
        inner: InProcessTaskDispatcher | None = None,
        clock: Callable[[], float] | None = None,
        recursionLimit: int | None = None,
        **compileArgs: Any,
    ) -> None:
        self.kv = kv
        self.serde = StrictSerializer()
        self.clock = clock
        clockArgs = {"clock": clock} if clock is not None else {}
        self.saver = OpNetCheckpointSaver(kv=kv, serde=self.serde, **clockArgs)
        if isinstance(graph, ActGraphGraph):
            self.graph: Pregel = graph.compiled.copy({"checkpointer": self.saver})
            registry = dict(graph.registry)
            self.graphHash = graph.graphHash
        else:
            self.graph = graph.compile(checkpointer=self.saver, **compileArgs)
            registry = {name: self.graph.nodes[name] for name in registered}
            self.graphHash = b"test-graph"
        if recursionLimit is not None:
            self.graph = self.graph.with_config(recursion_limit=recursionLimit)
        self.inner = inner or InProcessTaskDispatcher(registry, kv, self.serde)
        self.dispatcher = wrap(self.inner)
        self.driver = ThreadDriver({name: name for name in registry}, self.dispatcher, self.serde)

    async def async_claim(
        self, request: RunInput, *, requestId: str, attempt: int = 1, threadId: str = THREAD
    ) -> ClaimOutcome:
        clockArgs = {"clock": self.clock} if self.clock is not None else {}
        return await async_claimThread(
            self.kv,
            self.serde,
            threadId=threadId,
            checkpointNs="",
            requestId=requestId,
            attempt=attempt,
            graphHash=self.graphHash,
            request=request,
            **clockArgs,
        )

    async def async_request(
        self,
        request: RunInput,
        *,
        requestId: str | None = None,
        attempt: int = 1,
        threadId: str = THREAD,
        finish: bool = True,
    ) -> RunResult | ClaimOutcome:
        """Claims, runs, and (with `finish`) finishes one delivery of a request.
        Returns the claim's outcome when it is not a claim."""
        claim = await self.async_claim(request, requestId=requestId or nextRequestId(), attempt=attempt, threadId=threadId)
        if not isinstance(claim, Claimed):
            return claim
        outcome = await self.driver.async_run(self.graph, claim.run, claim.streamInput)
        if finish:
            await async_finish(claim.run, outcome)
        return RunResult(outcome=outcome, run=claim.run)

    async def async_input(self, value: Any, **kwargs: Any) -> RunResult | ClaimOutcome:
        return await self.async_request(RunInput(kind="input", value=value), **kwargs)

    async def async_resume(self, value: Any, **kwargs: Any) -> RunResult | ClaimOutcome:
        return await self.async_request(RunInput(kind="resume", value=value, resumesAll=True), **kwargs)

    def record(self, threadId: str = THREAD) -> objects.ThreadRecord | None:
        entry = self.kv.get(objects.threadKey(threadId, ""))
        return None if entry is None else objects.decodeRecord(self.serde, entry.value)


async def async_finish(run: ThreadRun, outcome: RunOutcome) -> None:
    """The operator's finish without its reply: SUSPENDED with the interrupt
    ids, IDLE after a halt, and the release rule after a failure."""
    if isinstance(outcome, Suspended):
        await run.async_finish(objects.SUSPENDED, tuple(item.id for item in outcome.interrupts))
    elif isinstance(outcome, Halted):
        await run.async_finish(objects.IDLE)
    elif isinstance(outcome, Failed):
        await run.async_release()
    else:
        raise TypeError(f"unknown outcome {outcome!r}")
