"""Runs one registered leaf task and records its result (LangGraph design §5
step 2, §11).

`TaskExecutor.async_execute` takes an encoded `LangGraphExecutorRequest` and
returns a `TaskOutcome`:

1. When the task's writes key exists, a finished run of the task stored its
   result there: the callable is skipped and the outcome says the result is
   stored (design §5: a redelivered task whose writes key exists fulfils from
   the stored result).
2. Otherwise it runs the node's callable and its plain `ChannelWrite` writers
   with the task context rebuilt from the request, and collects the writes
   LangGraph's runner would record, interrupts, custom stream records, and a
   raised exception (with an `ERROR` write). A `ParentCommand` is not
   supported for a registered leaf and is a failure.
3. A finished run creates the writes key with its result and every write,
   with `createIfAbsent`, so the first result wins; the outcome says it is
   stored. An interrupted or failed run creates no key and returns its result
   bytes, which travel in the task's Promise outcome, so a resume or a retry
   runs the callable again.

A failure that would repeat on every run becomes a failed result with only an
`ERROR` write: the serializer refusing a value the run produced, or a result
over `maxValueBytes`, the store's value bound, or refused by the store with
`INVALID_ARGUMENT` or `RESOURCE_EXHAUSTED`. Any other store failure raises, so
the delivery is retried.

Conditional edges are branch writers on their source node. They read graph
state the driver holds, so the executor does not run them; the driver does,
and records their writes after the executor's (`splitNodeWriters`).
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import logging  # noqa: E402
from collections import deque  # noqa: E402
from collections.abc import Mapping, Sequence  # noqa: E402
from dataclasses import dataclass  # noqa: E402
from typing import Any  # noqa: E402

from langgraph._internal._config import merge_configs, patch_config  # noqa: E402
from langgraph._internal._constants import (  # noqa: E402
    CONFIG_KEY_CHECKPOINT_ID,
    CONFIG_KEY_CHECKPOINT_MAP,
    CONFIG_KEY_CHECKPOINT_NS,
    CONFIG_KEY_CHECKPOINTER,
    CONFIG_KEY_RUNTIME,
    CONFIG_KEY_SCRATCHPAD,
    CONFIG_KEY_SEND,
    CONFIG_KEY_TASK_ID,
    CONFIG_KEY_THREAD_ID,
    ERROR,
    ERROR_SOURCE_NODE,
    INTERRUPT,
    NO_WRITES,
    NS_END,
    NS_SEP,
    PULL,
    RESUME,
)
from langgraph._internal._scratchpad import PregelScratchpad  # noqa: E402
from langgraph.checkpoint.base import WRITES_IDX_MAP  # noqa: E402
from langgraph.errors import GraphBubbleUp, GraphInterrupt, ParentCommand  # noqa: E402
from langgraph.graph._branch import BranchSpec  # noqa: E402
from langgraph.pregel._algo import PUSH_TRIGGER, LazyAtomicCounter  # noqa: E402
from langgraph.pregel._read import PregelNode  # noqa: E402
from langgraph.pregel._retry import arun_with_retry  # noqa: E402
from langgraph.pregel._task_status import CONTROL_WRITES  # noqa: E402
from langgraph.pregel._write import ChannelWrite  # noqa: E402
from langgraph.runtime import ExecutionInfo, Runtime  # noqa: E402
from langgraph.types import PregelExecutableTask  # noqa: E402
from langchain_core.runnables import Runnable  # noqa: E402

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects  # noqa: E402
from lumecode.lumesof.langgraph.v1.executor_protocol import (  # noqa: E402
    ExecutorWrite,
    InterruptRecord,
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    RegisteredException,
    decodeRequest,
    decodeResult,
    encodeResult,
    registerExecutorTypes,
    slottedWrites,
)
from lumecode.lumesof.langgraph.v1.serializer import DisallowedTypeError, StrictSerializer  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_kv import DEFAULT_MAX_VALUE_BYTES, ThreadKv  # noqa: E402
from lumesof import actgraph  # noqa: E402

LOG = logging.getLogger(__name__)

# `KvRequestError` codes for a write the store refuses the same way every
# time: a value over its bound, or a store at its key count.
_GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3
_GOOGLE_RPC_CODE_RESOURCE_EXHAUSTED = 8
_REFUSED_WRITE_CODES = frozenset((_GOOGLE_RPC_CODE_INVALID_ARGUMENT, _GOOGLE_RPC_CODE_RESOURCE_EXHAUSTED))


class UnknownRegistrationError(LookupError):
    """The request names a registration this process does not have."""


class ResultTooLargeError(RuntimeError):
    """The task's writes entry would be larger than the store takes."""


class ParentCommandNotSupportedError(RuntimeError):
    """A registered leaf raised a `ParentCommand`. A leaf never runs inside a
    subgraph in the first tier, so there is no parent graph to apply it to."""


def splitNodeWriters(node: PregelNode) -> tuple[list[Runnable], list[Runnable]]:
    """Returns the node's `(plainWriters, branchWriters)`.

    Plain writers are `ChannelWrite`s; the executor runs them. Branch writers
    are the conditional edges `StateGraph.attach_branch` adds, a runnable whose
    function is a `BranchSpec` method; the driver runs them. LangGraph appends
    branch writers after the plain ones, so the driver's writes follow the
    executor's. Any other writer, or a plain writer after a branch writer,
    raises `ValueError`.
    """
    plainWriters: list[Runnable] = []
    branchWriters: list[Runnable] = []
    for writer in node.writers:
        if isinstance(writer, ChannelWrite):
            if branchWriters:
                raise ValueError(f"node has a ChannelWrite after a branch writer: {node.writers!r}")
            plainWriters.append(writer)
        elif isinstance(getattr(getattr(writer, "func", None), "__self__", None), BranchSpec):
            branchWriters.append(writer)
        else:
            raise ValueError(f"unsupported node writer {writer!r}")
    return plainWriters, branchWriters


@dataclass(frozen=True)
class TaskOutcome:
    """What one run of a task leaves. `stored`: the result is in the task's
    writes key (the task finished, in this run or an earlier one).
    Otherwise `result` holds the encoded `LangGraphExecutorResult` of an
    interrupted or failed run."""

    stored: bool
    result: bytes = b""


class TaskRecorder:
    """Reads and creates a task's writes key in the `threads` store (design §5)."""

    def __init__(self, kv: ThreadKv, serde: StrictSerializer) -> None:
        self._kv = kv
        self._serde = serde

    def key(self, request: LangGraphExecutorRequest) -> str:
        return objects.writesKey(request.threadId, request.checkpointNs, request.checkpointId, request.taskId)

    async def async_stored(self, request: LangGraphExecutorRequest) -> bytes | None:
        """The stored result of the task, or None when it has no writes key."""
        entry = await self._kv.async_get(self.key(request))
        if entry is None:
            return None
        task = objects.decodeTaskEntry(self._serde, entry.value)
        if task.result is None:
            raise objects.CheckpointObjectError(f"writes key {entry.key!r} holds no executor result")
        return task.result

    def entryBytes(self, request: LangGraphExecutorRequest, result: bytes, writes: Sequence[ExecutorWrite]) -> bytes:
        entry = objects.TaskEntry(
            threadId=request.threadId,
            checkpointNs=request.checkpointNs,
            checkpointId=request.checkpointId,
            taskId=request.taskId,
            taskPath=request.taskPath,
            result=result,
            slots=tuple((write.channel, write.idx, write.value) for write in writes),
        )
        return objects.encodeTaskEntry(self._serde, entry)

    async def async_store(self, request: LangGraphExecutorRequest, data: bytes) -> None:
        """Creates the writes key; one that exists keeps its first result."""
        try:
            await self._kv.async_createIfAbsent(self.key(request), data)
        except actgraph.KvKeyExistsError:
            LOG.info(f"Task {request.taskId} writes key exists; the first result stays")


class TaskExecutor:
    """Runs registered leaf tasks. `registry` maps a registration id to the
    `PregelNode` of the user's compiled graph. `kv` is the `threads` store.
    `serde` is the graph's serializer; the protocol types are registered in
    it. `maxValueBytes` is the store's value bound."""

    def __init__(
        self,
        registry: Mapping[str, PregelNode],
        kv: ThreadKv,
        serde: StrictSerializer,
        *,
        maxValueBytes: int = DEFAULT_MAX_VALUE_BYTES,
    ) -> None:
        self._registry = dict(registry)
        self._serde = serde
        self._recorder = TaskRecorder(kv, serde)
        self._maxValueBytes = maxValueBytes
        registerExecutorTypes(serde)

    async def async_execute(self, request: bytes, *, deliveryAttempt: int | None = None) -> TaskOutcome:
        """Runs the task, or finds its stored result, and returns the outcome.

        `deliveryAttempt`, for the log, defaults to
        `Operator.currentDeliveryAttempt()`. Raises when the store fails for a
        reason a retry may not repeat.
        """
        decoded = decodeRequest(self._serde, request)
        if deliveryAttempt is None:
            deliveryAttempt = actgraph.Operator.currentDeliveryAttempt()
        describe = f"task_id={decoded.taskId} registration={decoded.registrationId} attempt={deliveryAttempt}"
        stored = await self._recorder.async_stored(decoded)
        if stored is not None:
            decodeResult(self._serde, stored)
            LOG.info(f"Task executor reused the stored result {describe}")
            return TaskOutcome(stored=True)
        try:
            resultBytes, result = self._encodeResult(await self._async_run(decoded))
        except (DisallowedTypeError, objects.CheckpointObjectError) as exc:
            LOG.info(f"Task executor could not encode the run of {describe}: {exc}")
            resultBytes, result = self._encodedFailure(exc)
        finished = result.exception is None and not result.interrupts
        LOG.info(
            f"Task executor ran {describe} finished={finished} interrupts={len(result.interrupts)} "
            f"exception={result.exception.typeName if result.exception else None}"
        )
        if not finished:
            return TaskOutcome(stored=False, result=resultBytes)
        entry = self._recorder.entryBytes(decoded, resultBytes, result.writes)
        if len(entry) > self._maxValueBytes:
            return self._failedOutcome(
                describe,
                ResultTooLargeError(f"result too large: {len(entry)} bytes, the store takes {self._maxValueBytes}"),
            )
        try:
            await self._recorder.async_store(decoded, entry)
        except actgraph.KvRequestError as exc:
            if exc.code not in _REFUSED_WRITE_CODES:
                raise
            return self._failedOutcome(describe, exc)
        return TaskOutcome(stored=True)

    def _failedOutcome(self, describe: str, exc: BaseException) -> TaskOutcome:
        LOG.info(f"Task executor fails {describe}: {exc}")
        failedBytes, _ = self._encodedFailure(exc)
        return TaskOutcome(stored=False, result=failedBytes)

    def _encodeResult(self, result: LangGraphExecutorResult) -> tuple[bytes, LangGraphExecutorResult]:
        return encodeResult(self._serde, result), result

    def _encodedFailure(self, exc: BaseException) -> tuple[bytes, LangGraphExecutorResult]:
        """Returns a failed result for `exc` with only an `ERROR` write, and its bytes."""
        failed = self._failureResult(exc, [])
        return encodeResult(self._serde, failed), failed

    def _failureResult(
        self, exc: BaseException, writes: Sequence[tuple[str, Any]], *, errorSource: str | None = None
    ) -> LangGraphExecutorResult:
        """Returns a failed result with `writes`, then the `ERROR` write, then the
        `ERROR_SOURCE_NODE` write when `errorSource` is set."""
        failureWrites = [*writes, (ERROR, exc)]
        if errorSource is not None:
            failureWrites.append((ERROR_SOURCE_NODE, errorSource))
        return LangGraphExecutorResult(
            exception=RegisteredException(
                typeName=f"{type(exc).__module__}.{type(exc).__qualname__}", message=str(exc)
            ),
            writes=slottedWrites(self._serde, _dedupeReserved(failureWrites)),
        )

    async def _async_run(self, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        node = self._registry.get(request.registrationId)
        if node is None:
            return self._failureResult(
                UnknownRegistrationError(f"no registered node {request.registrationId!r}"), []
            )
        plainWriters, _ = splitNodeWriters(node)
        plainNode = node.copy({"writers": plainWriters})
        writes: deque[tuple[str, Any]] = deque()
        streamRecords: list[Any] = []
        task = PregelExecutableTask(
            name=request.taskName,
            input=objects.decodeValue(self._serde, request.input),
            proc=plainNode.node,
            writes=writes,
            config=self._taskConfig(request, plainNode, writes, streamRecords),
            triggers=(),
            # Retry policies and timeouts are not supported in the first tier;
            # graph validation (E-6) refuses graphs that set them.
            retry_policy=(),
            cache_key=None,
            id=request.taskId,
            path=(),
            writers=plainNode.flat_writers,
        )
        # The task's writes in the cases below follow `PregelRunner.commit`.
        try:
            returnValue = await arun_with_retry(task, None)
        except GraphInterrupt as exc:
            interrupts = tuple(exc.args[0]) if exc.args else ()
            interruptWrites: list[tuple[str, Any]] = []
            if interrupts:
                interruptWrites = [(INTERRUPT, interrupts)]
                interruptWrites.extend(write for write in writes if write[0] == RESUME)
            return LangGraphExecutorResult(
                writes=slottedWrites(self._serde, _dedupeReserved(interruptWrites)),
                interrupts=tuple(InterruptRecord(id=item.id, value=item.value) for item in interrupts),
                streamRecords=tuple(streamRecords),
            )
        except ParentCommand:
            failed = self._failureResult(
                ParentCommandNotSupportedError("ParentCommand is not supported for a registered leaf in the first tier"),
                [],
            )
            return LangGraphExecutorResult(
                exception=failed.exception, writes=failed.writes, streamRecords=tuple(streamRecords)
            )
        except GraphBubbleUp as exc:
            failed = self._failureResult(exc, [])
            return LangGraphExecutorResult(exception=failed.exception, streamRecords=tuple(streamRecords))
        except Exception as exc:  # noqa: BLE001 - a node error is a task outcome
            LOG.info(f"Task {request.taskId} raised {type(exc).__qualname__}: {exc}")
            # As in `PregelRunner.commit`, a node with an error handler that is not
            # itself a handler also records which node failed.
            errorSource = request.taskName if node.error_handler_node and not node.is_error_handler else None
            failed = self._failureResult(exc, list(writes), errorSource=errorSource)
            return LangGraphExecutorResult(
                exception=failed.exception, writes=failed.writes, streamRecords=tuple(streamRecords)
            )
        taskWrites = list(writes)
        if all(channel in CONTROL_WRITES for channel, _ in taskWrites):
            taskWrites.append((NO_WRITES, None))
        return LangGraphExecutorResult(
            returnValue=returnValue,
            writes=slottedWrites(self._serde, _dedupeReserved(taskWrites)),
            streamRecords=tuple(streamRecords),
        )

    def _taskConfig(
        self,
        request: LangGraphExecutorRequest,
        node: PregelNode,
        writes: deque[tuple[str, Any]],
        streamRecords: list[Any],
    ) -> dict[str, Any]:
        """Builds the task config the way `prepare_single_task` does, from the
        request only. There is no read function: the branch writers that use
        it run in the driver."""
        if request.checkpointNs:
            nodeNs = f"{request.checkpointNs}{NS_SEP}{request.taskName}"
        else:
            nodeNs = request.taskName
        taskNs = f"{nodeNs}{NS_END}{request.taskId}"
        context = (
            objects.decodeValue(self._serde, request.runtimeContext) if request.runtimeContext else None
        )
        runtime = Runtime(
            context=context,
            stream_writer=streamRecords.append,
            execution_info=ExecutionInfo(
                checkpoint_id=request.checkpointId,
                checkpoint_ns=taskNs,
                task_id=request.taskId,
                thread_id=request.threadId,
            ),
        )
        # A consumed null resume is gone for later interrupts, as in `_scratchpad`.
        nullResume = [request.scratchpad.nullResume]

        def getNullResume(consume: bool = False) -> Any:
            value = nullResume[0]
            if consume:
                nullResume[0] = None
            return value

        scratchpad = PregelScratchpad(
            step=request.scratchpad.step,
            stop=request.scratchpad.stop,
            call_counter=LazyAtomicCounter(),
            interrupt_counter=LazyAtomicCounter(),
            resume=list(request.scratchpad.resume),
            get_null_resume=getNullResume,
            subgraph_counter=LazyAtomicCounter(),
        )
        path, triggers = _pathAndTriggers(request, node)
        metadata = {
            **request.metadata,
            **(node.metadata or {}),
            "langgraph_step": request.scratchpad.step,
            "langgraph_node": request.taskName,
            "langgraph_triggers": triggers,
            "langgraph_path": path,
            "langgraph_checkpoint_ns": taskNs,
        }
        return patch_config(
            merge_configs({"metadata": metadata, "tags": node.tags}),
            run_name=request.taskName,
            configurable={
                CONFIG_KEY_THREAD_ID: request.threadId,
                CONFIG_KEY_TASK_ID: request.taskId,
                CONFIG_KEY_SEND: writes.extend,
                CONFIG_KEY_CHECKPOINTER: None,
                CONFIG_KEY_CHECKPOINT_MAP: dict(request.checkpointMap),
                CONFIG_KEY_CHECKPOINT_ID: None,
                CONFIG_KEY_CHECKPOINT_NS: taskNs,
                CONFIG_KEY_SCRATCHPAD: scratchpad,
                CONFIG_KEY_RUNTIME: runtime,
            },
        )


def _pathAndTriggers(request: LangGraphExecutorRequest, node: PregelNode) -> tuple[Any, tuple[str, ...]]:
    """Returns the `langgraph_path` and `langgraph_triggers` metadata
    `prepare_single_task` sets, read from the request's task path string
    (`task_path_str`). A pull task is `(PULL, name)` with the node's sorted
    triggers; a send is `(PUSH, index, False)`, written as
    `~__pregel_push, <index>, 0000000000`, with `PUSH_TRIGGER`. Any other path
    is passed on as the string, with `PUSH_TRIGGER` when it is a push path and
    the node's sorted triggers otherwise."""
    kind, _, rest = request.taskPath.removeprefix("~").partition(", ")
    index, _, called = rest.partition(", ")
    if kind == PUSH_TRIGGER[0] and index.isdigit() and called == f"{0:010d}":
        return (kind, int(index), False), PUSH_TRIGGER
    if kind == PULL:
        return (kind, rest), tuple(sorted(node.triggers))
    if kind == PUSH_TRIGGER[0]:
        return request.taskPath, PUSH_TRIGGER
    return request.taskPath, tuple(sorted(node.triggers))


def _dedupeReserved(writes: Sequence[tuple[str, Any]]) -> list[tuple[str, Any]]:
    """When every write is to a reserved channel, keeps the last write of each,
    as `PregelLoop.put_writes` does."""
    if writes and all(channel in WRITES_IDX_MAP for channel, _ in writes):
        return list({channel: (channel, value) for channel, value in writes}.values())
    return list(writes)
