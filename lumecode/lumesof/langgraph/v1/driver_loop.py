"""Runs a LangGraph thread for one request delivery (LangGraph design §5).

`ThreadDriver.async_run` streams the graph once, with synchronous
durability, from the checkpoint the claimed `ThreadRun` holds until the run
stops: it halts, interrupts, or fails. Every superstep runs in this one
call; the graph's `OpNetCheckpointSaver` writes each step's checkpoint into
T through the run (`ThreadRun.async_publishCheckpoint`), so a step is durable
once its compare-and-set commits.

Registered leaf nodes run through a `TaskDispatcher`. The driver runs a copy
of the graph in which each registered node's callable and plain writers are
replaced by a stub that sends the task to the dispatcher and replays the
result's writes, interrupt, or exception into the task; the node keeps its
branch writers, so conditional edges run here over the driver's channels
(design §11). Every other node runs in process unchanged.

LangGraph counts its recursion limit from the first step of each `stream`
call, and a takeover streams again from the last checkpoint, so the driver
keeps the limit itself: it stores the run's first step in each checkpoint's
metadata under `RUN_START_STEP_KEY` and gives a continued run only the steps
left, so LangGraph stops at the step where one uninterrupted run would.

A graph compiled with static breakpoints (`interrupt_before`, `interrupt_after`)
is refused; the first tier supports `interrupt()` in a node only.

With `onRecords`, the driver builds the stream records of each step
(`stream_records`) and hands them over before the step's checkpoint is
written, and those of the run's end, with one `values` record, before it
returns (design §13).

`async_run` raises, and returns no outcome, when the dispatcher or the store
fails, including `ThreadWriteConflict` when a write of T is refused as a
conflict (it may be the run's own resent write; the delivery is nacked) and
`ThreadSuperseded` when the read after an unanswered write finds another
owner, so the caller stops or retries. A node error is a `Failed` outcome. So
is a dispatcher `StepFailed` for a task that failed: the leaf stub raises it
as `TaskDispatchFailed`, a node error, so LangGraph records it in the task's
`ERROR` write and a node error handler may catch it. A `StepFailed` with the
`CANCELLED` code is raised as is, so the run stops without a finish. A
checkpoint over the store's value bound is a `Failed` outcome with
`INTERNAL`. A failure of the run's infrastructure I/O (the saver's store
calls and the run's OpNet sends: stream records, Promise calls) raises, so
the delivery is nacked; every other failure, of the start and end state reads
included, is a `Failed` outcome with `TASK_FAILED`.

The private LangGraph names used here are listed in `SHIM_SOURCES.md`.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import contextvars  # noqa: E402
import logging  # noqa: E402
from collections.abc import Awaitable, Callable, Mapping  # noqa: E402
from dataclasses import dataclass  # noqa: E402
from typing import Any  # noqa: E402

from langchain_core.runnables import RunnableConfig  # noqa: E402
from langchain_core.runnables.config import var_child_runnable_config  # noqa: E402
from langgraph._internal._config import ensure_config, merge_configs  # noqa: E402
from langgraph._internal._constants import (  # noqa: E402
    CONF,
    CONFIG_KEY_CHECKPOINT_MAP,
    CONFIG_KEY_CHECKPOINT_NS,
    CONFIG_KEY_RUNTIME,
    CONFIG_KEY_SCRATCHPAD,
    CONFIG_KEY_SEND,
    CONFIG_KEY_TASK_ID,
    CONFIG_KEY_THREAD_ID,
    ERROR,
    ERROR_SOURCE_NODE,
    INTERRUPT,
    NS_SEP,
    RESUME,
)
from langgraph._internal._runnable import RunnableCallable  # noqa: E402
from langgraph._internal._scratchpad import PregelScratchpad  # noqa: E402
from langgraph.errors import GraphBubbleUp, GraphInterrupt, GraphRecursionError  # noqa: E402
from langgraph.pregel import Pregel  # noqa: E402
from langgraph.pregel._algo import task_path_str  # noqa: E402
from langgraph.types import Interrupt  # noqa: E402

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects  # noqa: E402
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope  # noqa: E402
from lumecode.lumesof.langgraph.v1.checkpoint_saver import (  # noqa: E402
    CheckpointStoreError,
    OpNetCheckpointSaver,
    rememberWriteFailures,
)
from lumecode.lumesof.langgraph.v1.executor_protocol import (  # noqa: E402
    ExecutorScratchpad,
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    registerExecutorTypes,
)
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer  # noqa: E402
from lumecode.lumesof.langgraph.v1.stream_records import StepStreamCapture, StreamItem, stepRecords  # noqa: E402
from lumecode.lumesof.langgraph.v1.task_dispatch import StepFailed, TaskDispatcher  # noqa: E402
from lumecode.lumesof.langgraph.v1.task_executor import splitNodeWriters  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_run import CheckpointTooLargeError, ThreadRun  # noqa: E402

LOG = logging.getLogger(__name__)

# The checkpoint metadata key holding the first step of the current run.
RUN_START_STEP_KEY = "actgraph_run_start_step"

# The ids of the tasks with a pending interrupt at the checkpoint the run in
# this context starts from. Only these tasks get the run's null resume.
_interruptedTasks: contextvars.ContextVar[frozenset[str]] = contextvars.ContextVar(
    "lumesofLangGraphInterruptedTasks", default=frozenset()
)

# The run streaming in this context; the leaf stub passes its request id to
# the dispatcher and marks its task as a leaf.
_currentRun: contextvars.ContextVar[ThreadRun] = contextvars.ContextVar("lumesofLangGraphRun")

RecordSink = Callable[[list[StreamItem]], Awaitable[None]]


@dataclass(frozen=True)
class Suspended:
    """The run ended with pending interrupts at `checkpointId`."""

    checkpointId: str
    interrupts: tuple[Interrupt, ...]


@dataclass(frozen=True)
class Halted:
    """The run finished at `checkpointId`; `output` is what `graph.invoke` returns."""

    checkpointId: str
    output: Any


@dataclass(frozen=True)
class Failed:
    """The run failed. `code` is a `LangGraphErrorCode` value."""

    code: int
    message: str


RunOutcome = Halted | Suspended | Failed


class RegisteredTaskError(Exception):
    """A registered leaf raised `typeName` in its executor. `str()` is the
    original message, so error handlers see the same text as in process."""

    def __init__(self, typeName: str, message: str) -> None:
        super().__init__(message)
        self.typeName = typeName


class TaskDispatchFailed(Exception):
    """The dispatcher raised `StepFailed` for a registered leaf whose Promise
    failed, for example past the attempt cap. `code` is a `LangGraphErrorCode`
    value."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class _DispatchFailed(GraphBubbleUp):
    """The dispatcher raised something other than `StepFailed`, or a
    cancelled `StepFailed`. LangGraph records no write for a `GraphBubbleUp`
    and no error handler sees it; `async_run` raises the cause."""


class StreamSendFailed(GraphBubbleUp):
    """Sending the run's stream records failed: an OpNet send of the run, so
    the delivery is nacked, as for a store call."""


class _UnreadableState(Exception):
    """Reading the thread's state failed for a reason that is not the store's
    (the data, or the graph), so the run fails instead of being retried."""


async def _async_readState(graph: Pregel, threadConfig: RunnableConfig) -> Any:
    """`aget_state`. A store failure (`CheckpointStoreError`) raises as it is,
    so the delivery is nacked; any other failure raises `_UnreadableState`,
    which fails the run."""
    try:
        return await graph.aget_state(threadConfig)
    except CheckpointStoreError:
        raise
    except Exception as exc:  # noqa: BLE001 - not the store's: the data or the graph fails the run
        raise _UnreadableState(f"the thread's state does not read: {type(exc).__name__}: {exc}") from exc


class ThreadDriver:
    """Runs graphs one request at a time per thread. `registry` maps a node
    name to its registration id; only those nodes run through `dispatcher`.
    The graph passed to `async_run` must have an `OpNetCheckpointSaver`."""

    def __init__(self, registry: Mapping[str, str], dispatcher: TaskDispatcher, serde: StrictSerializer) -> None:
        self._registry = dict(registry)
        self._dispatcher = dispatcher
        self._serde = serde
        registerExecutorTypes(serde)
        # id(graph) -> (graph, its copy with registered nodes swapped). The graph
        # is kept so its id is not reused.
        self._swapped: dict[int, tuple[Pregel, Pregel]] = {}

    async def async_run(
        self,
        graph: Pregel,
        run: ThreadRun,
        streamInput: Any,
        *,
        onRecords: RecordSink | None = None,
    ) -> RunOutcome:
        """Runs the thread `run` holds until it stops.

        `streamInput` is the request's input, a resume `Command`, or None to
        continue from the run's checkpoint (a takeover whose input the
        checkpoint already holds). Raises when the dispatcher, the saver, or
        the store raises (module docstring); a failed node, or a dispatcher
        `StepFailed`, is a `Failed` outcome. Raises `ValueError` for a graph
        with static breakpoints.
        """
        swapped = self._swappedGraph(graph)
        saver = swapped.checkpointer
        if not isinstance(saver, OpNetCheckpointSaver):
            raise TypeError(f"the graph's checkpointer must be an OpNetCheckpointSaver, not {type(saver).__name__}")
        threadConfig: RunnableConfig = {
            CONF: {CONFIG_KEY_THREAD_ID: run.threadId, CONFIG_KEY_CHECKPOINT_NS: run.checkpointNs}
        }
        with saver.runScope(run):
            capture = StepStreamCapture() if onRecords is not None else None
            try:
                start = await _async_readState(swapped, threadConfig)
            except _UnreadableState as exc:
                return Failed(envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, str(exc))
            startCheckpointId = start.config[CONF]["checkpoint_id"] if start.metadata else None
            writtenBefore = (
                frozenset(write.taskId for write in run.pendingWrites(startCheckpointId))
                if startCheckpointId
                else frozenset()
            )
            # A new run leaves out the event of the checkpoint it starts from:
            # the run that wrote it sent it. A delivery that continues its own
            # request's run sends it, as the delivery before it did after the
            # same checkpoint, so the records keep their sequences.
            hiddenCheckpointId = startCheckpointId if streamInput is not None else None
            if onRecords is not None:
                run.beforePublish = self._recordPublisher(swapped, run, capture, onRecords, hiddenCheckpointId, writtenBefore)
            runToken = _currentRun.set(run)
            try:
                outcome = await self._async_runChecked(swapped, run, streamInput, threadConfig, start, capture)
            finally:
                _currentRun.reset(runToken)
                run.beforePublish = None
            if onRecords is not None:
                try:
                    values = (await _async_readState(swapped, threadConfig)).values
                except _UnreadableState as exc:
                    outcome, values = Failed(envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, str(exc)), None
                records = self._records(swapped, run, capture, hiddenCheckpointId, writtenBefore, values=values)
                try:
                    await onRecords(records)
                except Exception as exc:  # noqa: BLE001 - a send of the run's: the delivery is nacked
                    raise StreamSendFailed(f"stream records of thread {run.threadId} were not sent: {exc}") from exc
        return outcome

    def _recordPublisher(
        self,
        graph: Pregel,
        run: ThreadRun,
        capture: StepStreamCapture,
        onRecords: RecordSink,
        startCheckpointId: str | None,
        writtenBefore: frozenset[str],
    ) -> Callable[[str], Awaitable[int]]:
        async def publish(checkpointId: str) -> int:
            records = self._records(graph, run, capture, startCheckpointId, writtenBefore, values=None)
            try:
                await onRecords(records)
            except Exception as exc:  # noqa: BLE001 - a send of the run's: the delivery is nacked
                raise StreamSendFailed(f"stream records of thread {run.threadId} were not sent: {exc}") from exc
            return run.streamSequence

        return publish

    def _records(
        self,
        graph: Pregel,
        run: ThreadRun,
        capture: StepStreamCapture,
        startCheckpointId: str | None,
        writtenBefore: frozenset[str],
        *,
        values: Any,
    ) -> list[StreamItem]:
        """The records captured since the last call: the step's tasks, the
        checkpoint events LangGraph emitted, and `values` when it is not None."""
        segment = capture.drain()
        return stepRecords(
            segment,
            taskWrites=self._taskWrites(run, segment.taskIds()),
            writtenBefore=writtenBefore,
            outputKeys=graph.output_channels,
            streamKeys=graph.stream_channels_asis,
            values=values,
            startCheckpointId=startCheckpointId,
            hiddenMetadataKeys=(RUN_START_STEP_KEY,),
        )

    def _taskWrites(self, run: ThreadRun, taskIds: set[str]) -> dict[str, list[tuple[str, Any]]]:
        writes: dict[str, list[tuple[str, Any]]] = {}
        for write in run.allHeldWrites():
            if write.taskId in taskIds:
                writes.setdefault(write.taskId, []).append((write.channel, objects.decodeValue(self._serde, write.value)))
        return writes

    async def _async_runChecked(
        self,
        swapped: Pregel,
        run: ThreadRun,
        streamInput: Any,
        threadConfig: RunnableConfig,
        start: Any,
        capture: StepStreamCapture | None,
    ) -> RunOutcome:
        """Runs, then raises the first `put_writes` failure LangGraph dropped,
        so the caller neither finishes nor replies."""
        with rememberWriteFailures() as writeFailures:
            outcome = await self._async_stream(swapped, run, streamInput, threadConfig, start, capture)
        if writeFailures:
            LOG.info(
                f"Driver run of thread {run.threadId} lost {len(writeFailures)} write record(s); "
                f"raising instead of {type(outcome).__name__}: {writeFailures[0]}"
            )
            raise writeFailures[0]
        return outcome

    async def _async_stream(
        self,
        swapped: Pregel,
        run: ThreadRun,
        streamInput: Any,
        threadConfig: RunnableConfig,
        start: Any,
        capture: StepStreamCapture | None,
    ) -> RunOutcome:
        thread = run.threadId
        recursionLimit = ensure_config(swapped.config, threadConfig)["recursion_limit"]
        nextStep = start.metadata["step"] + 1 if start.metadata else -1
        if streamInput is None and start.metadata and RUN_START_STEP_KEY in start.metadata:
            runStart = start.metadata[RUN_START_STEP_KEY]
        else:
            runStart = nextStep
        if nextStep > runStart + recursionLimit + 1:
            LOG.info(f"Driver refuses step {nextStep} of thread {thread}: recursion limit {recursionLimit}")
            return Failed(envelope.LANGGRAPH_ERROR_CODE_INTERNAL, "recursion limit")
        streamConfig = merge_configs(
            threadConfig,
            {
                "metadata": {RUN_START_STEP_KEY: runStart},
                "recursion_limit": max(1, runStart + recursionLimit - nextStep),
            },
        )
        if capture is not None:
            streamConfig = merge_configs(streamConfig, capture.config())
        interruptedToken = _interruptedTasks.set(frozenset(task.id for task in start.tasks if task.interrupts))
        output: Any = None
        produced = False
        try:
            async for chunk in swapped.astream(
                streamInput,
                streamConfig,
                stream_mode="values",
                output_keys=swapped.output_channels,
                durability="sync",
            ):
                output, produced = chunk, True
        except _DispatchFailed as exc:
            raise exc.__cause__ from None
        except StreamSendFailed:
            raise
        except TaskDispatchFailed as exc:
            LOG.info(f"Driver run of thread {thread} failed in dispatch: {exc.message}")
            return Failed(exc.code, exc.message)
        except CheckpointStoreError as exc:
            if isinstance(exc.__cause__, CheckpointTooLargeError):
                LOG.info(f"Driver run of thread {thread} fails: {exc.__cause__}")
                return Failed(envelope.LANGGRAPH_ERROR_CODE_INTERNAL, str(exc.__cause__))
            if exc.__cause__ is not None:
                raise exc.__cause__ from None
            raise
        except GraphRecursionError as exc:
            return Failed(envelope.LANGGRAPH_ERROR_CODE_INTERNAL, f"recursion limit: {exc}")
        except Exception as exc:  # noqa: BLE001 - a node error is a run outcome
            LOG.info(f"Driver run of thread {thread} failed: {type(exc).__qualname__}: {exc}")
            return Failed(envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, str(exc))
        finally:
            _interruptedTasks.reset(interruptedToken)

        try:
            state = await _async_readState(swapped, threadConfig)
        except _UnreadableState as exc:
            return Failed(envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, str(exc))
        checkpointId = state.config[CONF]["checkpoint_id"]
        LOG.info(
            f"Driver run of thread {thread} ended at checkpoint {checkpointId} "
            f"next={state.next} interrupts={len(state.interrupts)}"
        )
        if state.interrupts:
            return Suspended(checkpointId, tuple(state.interrupts))
        if state.next:
            return Failed(
                envelope.LANGGRAPH_ERROR_CODE_INTERNAL,
                f"run ended with pending tasks {state.next} and no interrupt",
            )
        return Halted(checkpointId, output if produced else state.values)

    def _swappedGraph(self, graph: Pregel) -> Pregel:
        cached = self._swapped.get(id(graph))
        if cached is not None and cached[0] is graph:
            return cached[1]
        if graph.interrupt_before_nodes or graph.interrupt_after_nodes:
            raise ValueError(
                "static breakpoints are not supported in the first tier; use interrupt() in a node: "
                f"interrupt_before={graph.interrupt_before_nodes!r} interrupt_after={graph.interrupt_after_nodes!r}"
            )
        nodes = dict(graph.nodes)
        for name, registrationId in self._registry.items():
            node = nodes.get(name)
            if node is None:
                continue
            _, branchWriters = splitNodeWriters(node)
            stub = RunnableCallable(
                None, self._leafStub(name, registrationId), name=name, trace=False, recurse=False
            )
            nodes[name] = node.copy({"bound": stub, "writers": branchWriters})
        swapped = graph.copy({"nodes": nodes})
        self._swapped[id(graph)] = (graph, swapped)
        return swapped

    def _leafStub(self, nodeName: str, registrationId: str) -> Any:
        async def leaf(input: Any, config: RunnableConfig) -> Any:
            return await self._async_runLeaf(nodeName, registrationId, input, config)

        return leaf

    async def _async_runLeaf(
        self, nodeName: str, registrationId: str, input: Any, config: RunnableConfig
    ) -> Any:
        """Sends the task to the dispatcher and replays its result into the task
        the way the node would have produced it in process."""
        conf = config[CONF]
        scratchpad: PregelScratchpad = conf[CONFIG_KEY_SCRATCHPAD]
        request = self._request(nodeName, registrationId, input, config, scratchpad)
        run = _currentRun.get()
        if not request.checkpointNs:
            run.leafTasks.add(request.taskId)
        try:
            result = await self._dispatcher.async_dispatch(run.requestId, request)
        except StepFailed as exc:
            if exc.code == envelope.LANGGRAPH_ERROR_CODE_CANCELLED:
                raise _DispatchFailed(f"task {request.taskId} was cancelled: {exc.message}") from exc
            raise TaskDispatchFailed(exc.code, exc.message) from exc
        except Exception as exc:
            raise _DispatchFailed(f"dispatch of task {request.taskId} failed: {exc}") from exc
        if request.scratchpad.nullResume is not None and _consumedNullResume(self._serde, request, result):
            scratchpad.get_null_resume(True)
        # The executor's custom records go to the task's stream writer, as the
        # node's own writes would in process. The writer reads the task from
        # the config context, which the stub runnable (`trace=False`) does not set.
        runtime = conf.get(CONFIG_KEY_RUNTIME)
        if runtime is not None and result.streamRecords:
            token = var_child_runnable_config.set(config)
            try:
                for record in result.streamRecords:
                    runtime.stream_writer(record)
            finally:
                var_child_runnable_config.reset(token)
        send = conf[CONFIG_KEY_SEND]
        if result.exception is not None:
            # `PregelRunner.commit` adds the ERROR and ERROR_SOURCE_NODE writes.
            send(
                [
                    (write.channel, objects.decodeValue(self._serde, write.value))
                    for write in result.writes
                    if write.channel not in (ERROR, ERROR_SOURCE_NODE)
                ]
            )
            raise RegisteredTaskError(result.exception.typeName, result.exception.message)
        writes = [(write.channel, objects.decodeValue(self._serde, write.value)) for write in result.writes]
        send(writes)
        if result.interrupts:
            interrupts = next(
                (value for channel, value in writes if channel == INTERRUPT),
                tuple(Interrupt(value=record.value, id=record.id) for record in result.interrupts),
            )
            raise GraphInterrupt(tuple(interrupts))
        return result.returnValue

    def _request(
        self,
        nodeName: str,
        registrationId: str,
        input: Any,
        config: RunnableConfig,
        scratchpad: PregelScratchpad,
    ) -> LangGraphExecutorRequest:
        conf = config[CONF]
        # The task namespace is `<thread namespace>|<node>:<task id>`.
        threadNs = conf[CONFIG_KEY_CHECKPOINT_NS].rpartition(NS_SEP)[0]
        checkpointMap = dict(conf[CONFIG_KEY_CHECKPOINT_MAP])
        taskId = conf[CONFIG_KEY_TASK_ID]
        # In process only a task that calls `interrupt()` takes the null resume;
        # a task that had no pending interrupt does not get it.
        nullResume = scratchpad.get_null_resume(False) if taskId in _interruptedTasks.get() else None
        runtime = conf.get(CONFIG_KEY_RUNTIME)
        context = runtime.context if runtime is not None else None
        return LangGraphExecutorRequest(
            registrationId=registrationId,
            taskName=nodeName,
            threadId=str(conf[CONFIG_KEY_THREAD_ID]),
            checkpointNs=threadNs,
            checkpointId=checkpointMap[threadNs],
            taskId=taskId,
            taskPath=task_path_str(config["metadata"]["langgraph_path"]),
            checkpointMap=checkpointMap,
            # The OpNet dispatcher sets the logical invocation id.
            invocationId="",
            input=objects.encodeValue(self._serde, input),
            runtimeContext=objects.encodeValue(self._serde, context) if context is not None else b"",
            scratchpad=ExecutorScratchpad(
                step=scratchpad.step,
                stop=scratchpad.stop,
                resume=tuple(scratchpad.resume),
                nullResume=nullResume,
            ),
        )


def _consumedNullResume(
    serde: StrictSerializer, request: LangGraphExecutorRequest, result: LangGraphExecutorResult
) -> bool:
    """Whether the executor used the null resume: `interrupt()` appends it to the
    task's resume list and writes the list to RESUME."""
    for write in result.writes:
        if write.channel == RESUME:
            resumed = objects.decodeValue(serde, write.value)
            return len(resumed) > len(request.scratchpad.resume)
    return False
