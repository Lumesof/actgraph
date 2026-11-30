"""`OpNetCheckpointSaver`: a LangGraph checkpointer over the `threads` KV store
(LangGraph design §6, §7, §8).

It keeps the latest checkpoint of each thread namespace only, inline in the
namespace's record T, and each finished task's writes under its writes key
(`checkpoint_objects`). There is no history: `get_tuple` of any other
checkpoint id and `list` past the latest find nothing.

Inside a driver run (`runScope`) the root namespace belongs to the run's
`ThreadRun`:

- `put` hands the checkpoint to `ThreadRun.async_publishCheckpoint`, which
  writes it into T with `compareAndSet` from the version the run holds,
  together with the writes the run holds against it.
- `put_writes` holds the writes in the run (`ThreadRun.recordWrites`); they
  reach T with the next checkpoint write or at the finish. The writes of a
  task that ran in the driver are also merged into its writes key, so a
  delivery that takes the thread over replays a finished in-process task, a
  Functional API `@task` call included, instead of running it again (design
  §4). The input writes of the request (LangGraph's null task) and a leaf's
  writes stay in memory only: the takeover applies the input again when the
  checkpoint does not hold it, and runs a leaf's stub again.
- `get_tuple` reads the run's latest checkpoint with the writes T stores for
  it, the in-process tasks' writes keys, and the writes the run holds. It
  leaves out the leaves' writes keys: a leaf whose key exists runs its stub
  again, which takes the stored result instead of running the callable and
  lets the node's branch writers run in the driver (design §5, §11).

A subgraph namespace inside a run is held in memory for the run only; a
subgraph in the driver gets no durability (design §14).

Outside a run the saver reads and writes the store directly: `put` replaces
the checkpoint in T (refused with `ThreadConflictError` while a request runs
the namespace under a live lease), `put_writes` merges into the task's writes key, and
`get_tuple` joins T's stored writes with the writes keys under the
checkpoint. Readers such as `get_state` use this path.

Only a failure of the saver's own store I/O (an exception raised by `get`,
`list`, `createIfAbsent`, `compareAndSet`, `delete`, or the run's write of T,
and a read-modify-write that keeps losing races) is wrapped, in
`CheckpointReadError` or `CheckpointWriteError`, so the run's delivery is
nacked; anything else, a decode or processing error included, raises as it
is. Both are
`CheckpointStoreError`s, `GraphBubbleUp`s, so a node error handler never
receives them and the driver can tell them from a node error. LangGraph runs
`put_writes` in a background task
and drops a `GraphBubbleUp` raised there; inside `rememberWriteFailures` each
failure is also added to the list the block yields.

Each standalone operation is written once as a generator of store calls; the
sync methods run them on the store's sync methods (`InMemoryThreadKv`), the
async methods await the `async_` twin. Inside a run only the async methods
work.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import contextlib  # noqa: E402
import contextvars  # noqa: E402
import logging  # noqa: E402
import time  # noqa: E402
from collections.abc import AsyncIterator, Callable, Generator, Iterator, Sequence  # noqa: E402
from dataclasses import dataclass, field, replace  # noqa: E402
from typing import Any  # noqa: E402

from langchain_core.runnables import RunnableConfig  # noqa: E402
from langgraph.checkpoint.base import (  # noqa: E402
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
    get_checkpoint_metadata,
    writes_sort_key,
)
from langgraph._internal._constants import NULL_TASK_ID  # noqa: E402
from langgraph.errors import GraphBubbleUp  # noqa: E402

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects  # noqa: E402
from lumecode.lumesof.langgraph.v1.checkpoint_objects import (  # noqa: E402
    PendingWrite,
    StoredCheckpoint,
    TaskEntry,
    ThreadRecord,
)
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_kv import ThreadKv  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_run import (  # noqa: E402
    CheckpointTooLargeError,
    ThreadLeaseLost,
    ThreadRun,
    ThreadSuperseded,
    ThreadWriteConflict,
)
from lumesof.actgraph import KvConflictError, KvRequestError  # noqa: E402

LOG = logging.getLogger(__name__)

# Retries of a standalone read-modify-write that lost a race.
_WRITE_TRIES = 8
_GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3


class CheckpointStoreError(GraphBubbleUp):
    """A saver call failed in the store or the run. The cause is the error.
    `PregelRunner.commit` records nothing for a `GraphBubbleUp` and raises it
    again, so no error handler runs and the driver does not take it for a
    node error: the delivery is nacked."""


class CheckpointWriteError(CheckpointStoreError):
    """`put` or `put_writes` failed."""


class CheckpointReadError(CheckpointStoreError):
    """`get_tuple` or `list` failed in the store."""


class ThreadConflictError(RuntimeError):
    """`delete_thread` found the thread running under a live lease."""


_writeFailures: contextvars.ContextVar[list[CheckpointWriteError] | None] = contextvars.ContextVar(
    "lumesofLangGraphWriteFailures", default=None
)


@contextlib.contextmanager
def rememberWriteFailures() -> Iterator[list[CheckpointWriteError]]:
    """Yields a list that gets each `put_writes` failure of an
    `OpNetCheckpointSaver` in this context, in the order they happen, until the
    block ends."""
    failures: list[CheckpointWriteError] = []
    token = _writeFailures.set(failures)
    try:
        yield failures
    finally:
        _writeFailures.reset(token)


def _rememberWriteFailure(error: CheckpointWriteError) -> None:
    failures = _writeFailures.get()
    if failures is not None:
        failures.append(error)


@dataclass
class _SubNamespace:
    checkpoint: StoredCheckpoint | None = None
    writes: dict[str, list[PendingWrite]] = field(default_factory=dict)


@dataclass
class _RunScope:
    run: ThreadRun
    subNamespaces: dict[str, _SubNamespace] = field(default_factory=dict)


_runScope: contextvars.ContextVar[_RunScope | None] = contextvars.ContextVar("lumesofLangGraphRunScope", default=None)


@dataclass(frozen=True)
class _Call:
    """One store call. The async runner awaits `async_<method>`."""

    method: str
    args: tuple = ()
    kwargs: dict = field(default_factory=dict)


@dataclass(frozen=True)
class _Emit:
    item: CheckpointTuple


_Steps = Generator[Any, Any, Any]


def _threadConfig(threadId: str, checkpointNs: str, checkpointId: str) -> RunnableConfig:
    return {"configurable": {"thread_id": threadId, "checkpoint_ns": checkpointNs, "checkpoint_id": checkpointId}}


def _storableConfig(config: RunnableConfig) -> dict[str, Any]:
    """The scalar `configurable` entries of `config`. LangGraph passes its
    runtime objects in the same config, and those are not stored."""
    return {
        "configurable": {
            name: value
            for name, value in config.get("configurable", {}).items()
            if not name.startswith("__") and isinstance(value, (str, int, float, bool))
        }
    }


class OpNetCheckpointSaver(BaseCheckpointSaver[int]):
    """A LangGraph checkpointer over `kv`, an `actgraph.KvStore` or an
    `InMemoryThreadKv`. `clock` returns seconds; `delete_thread` reads leases
    against it."""

    def __init__(
        self,
        *,
        kv: ThreadKv,
        serde: StrictSerializer | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        super().__init__(serde=serde or StrictSerializer())
        self._kv = kv
        self._clock = clock

    @contextlib.contextmanager
    def runScope(self, run: ThreadRun) -> Iterator[None]:
        """Routes the root namespace of `run`'s thread through `run` for the
        block. LangGraph's tasks copy the context, so they see the scope."""
        token = _runScope.set(_RunScope(run=run))
        try:
            yield
        finally:
            _runScope.reset(token)

    def _scopeFor(self, threadId: str) -> _RunScope | None:
        scope = _runScope.get()
        if scope is not None and scope.run.threadId == threadId:
            return scope
        return None

    # --- LangGraph sync surface ---

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        self._refuseSyncInRun(config)
        return self._runSync(self._getTupleSteps(config), CheckpointReadError)

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        if config is not None:
            self._refuseSyncInRun(config)
        return self._iterSync(self._listSteps(config, filter, before, limit), CheckpointReadError)

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        self._refuseSyncInRun(config)
        return self._runSync(self._putSteps(config, checkpoint, metadata, new_versions), CheckpointWriteError)

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        self._refuseSyncInRun(config)
        try:
            self._runSync(self._putWritesSteps(config, writes, task_id, task_path), CheckpointWriteError)
        except CheckpointWriteError as exc:
            _rememberWriteFailure(exc)
            raise

    def delete_thread(self, thread_id: str) -> None:
        """Deletes every namespace of the thread: each one's writes keys, then
        its record, at their versions. Raises `ThreadConflictError`, and
        deletes nothing, while the root namespace runs under a live lease."""
        self._runSync(self._deleteThreadSteps(thread_id), CheckpointWriteError)

    def stored_results(self, config: RunnableConfig) -> dict[str, bytes]:
        """Each recorded task's stored executor result for the latest
        checkpoint, from its writes key (design §8)."""
        return self._runSync(self._storedResultsSteps(config), CheckpointReadError)

    # --- LangGraph async surface ---

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        scoped = await self._async_scopedTuple(config)
        if scoped is not _NOT_SCOPED:
            return scoped
        return await self._runAsync(self._getTupleSteps(config), CheckpointReadError)

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        if config is not None and config.get("configurable", {}).get("checkpoint_ns") is not None:
            scoped = await self._async_scopedTuple(_withoutCheckpointId(config))
            if scoped is not _NOT_SCOPED:
                if scoped is not None and _listed(scoped, config, filter, before) and (limit is None or limit > 0):
                    yield scoped
                return
        async for item in self._iterAsync(self._listSteps(config, filter, before, limit), CheckpointReadError):
            yield item

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        configurable = config["configurable"]
        threadId = configurable["thread_id"]
        checkpointNs = configurable.get("checkpoint_ns", "")
        scope = self._scopeFor(threadId)
        if scope is None:
            return await self._runAsync(self._putSteps(config, checkpoint, metadata, new_versions), CheckpointWriteError)
        stored = self._storedCheckpoint(config, checkpoint, metadata, new_versions)
        if checkpointNs:
            sub = scope.subNamespaces.setdefault(checkpointNs, _SubNamespace())
            # A copy, as the store would keep: LangGraph goes on changing its objects.
            sub.checkpoint = StoredCheckpoint.fromDict(
                objects.decodeValue(self.serde, objects.encodeValue(self.serde, stored.toDict()))
            )
            return _threadConfig(threadId, checkpointNs, checkpoint["id"])
        try:
            await scope.run.async_publishCheckpoint(stored)
        except (ThreadSuperseded, ThreadLeaseLost, ThreadWriteConflict, CheckpointTooLargeError) as exc:
            # The outcomes of the run's write of T: the store's answer.
            raise CheckpointWriteError(f"put of checkpoint {checkpoint['id']} failed: {exc}") from exc
        return _threadConfig(threadId, checkpointNs, checkpoint["id"])

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        try:
            configurable = config["configurable"]
            threadId = configurable["thread_id"]
            scope = self._scopeFor(threadId)
            if scope is None:
                await self._runAsync(self._putWritesSteps(config, writes, task_id, task_path), CheckpointWriteError)
                return
            checkpointNs = configurable.get("checkpoint_ns", "")
            checkpointId = configurable["checkpoint_id"]
            slotted = self._slotted(writes)
            if checkpointNs:
                sub = scope.subNamespaces.setdefault(checkpointNs, _SubNamespace())
                held = sub.writes.setdefault(checkpointId, [])
                held[:] = objects.mergeWrites(
                    held,
                    [PendingWrite(task_id, task_path, channel, idx, value) for channel, idx, value in slotted],
                )
                return
            scope.run.recordWrites(checkpointId, task_id, task_path, slotted)
            if task_id != NULL_TASK_ID and task_id not in scope.run.leafTasks:
                try:
                    await self._runAsync(
                        self._putWritesSteps(config, writes, task_id, task_path), CheckpointWriteError
                    )
                except CheckpointWriteError as exc:
                    cause = exc.__cause__
                    if not isinstance(cause, KvRequestError) or cause.code != _GOOGLE_RPC_CODE_INVALID_ARGUMENT:
                        raise
                    # Over the store's value bound: held for this delivery only,
                    # so a takeover runs the task again.
                    LOG.warning(f"LangGraph writes of task {task_id} stay in memory: {cause}")
        except CheckpointWriteError as exc:
            _rememberWriteFailure(exc)
            raise

    async def adelete_thread(self, thread_id: str) -> None:
        await self._runAsync(self._deleteThreadSteps(thread_id), CheckpointWriteError)

    async def astored_results(self, config: RunnableConfig) -> dict[str, bytes]:
        return await self._runAsync(self._storedResultsSteps(config), CheckpointReadError)

    # --- In a run ---

    def _refuseSyncInRun(self, config: RunnableConfig) -> None:
        if self._scopeFor(config.get("configurable", {}).get("thread_id")) is not None:
            raise RuntimeError("inside a driver run the saver is async only")

    async def _async_scopedTuple(self, config: RunnableConfig) -> Any:
        """The tuple a run answers for `config`, or `_NOT_SCOPED` when no run
        holds the thread."""
        configurable = config["configurable"]
        threadId = configurable["thread_id"]
        scope = self._scopeFor(threadId)
        if scope is None:
            return _NOT_SCOPED
        checkpointNs = configurable.get("checkpoint_ns", "")
        if checkpointNs:
            sub = scope.subNamespaces.get(checkpointNs)
            stored = sub.checkpoint if sub is not None else None
            pending = tuple(sub.writes.get(stored.checkpointId, ())) if stored is not None else ()
        else:
            stored = scope.run.latest
            pending = ()
            if stored is not None:
                tasks = await self._runAsync(
                    self._taskEntries(threadId, checkpointNs, stored.checkpointId), CheckpointReadError
                )
                inProcess = [write for task in tasks if task.result is None for write in task.writes()]
                pending = objects.mergeWrites(scope.run.pendingWrites(stored.checkpointId), inProcess)
        if stored is None:
            return None
        checkpointId = get_checkpoint_id(config)
        if checkpointId and checkpointId != stored.checkpointId:
            return None
        # LangGraph changes the checkpoint it loads, so it gets a copy, as a
        # read of the store would give it.
        copied = replace(
            stored,
            checkpoint=objects.decodeValue(self.serde, objects.encodeValue(self.serde, stored.checkpoint)),
            metadata=dict(stored.metadata),
        )
        return self._tuple(threadId, checkpointNs, copied, pending)

    # --- Standalone operations ---

    def _storedCheckpoint(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        newVersions: ChannelVersions,
    ) -> StoredCheckpoint:
        return StoredCheckpoint(
            checkpoint=dict(checkpoint),
            metadata=dict(get_checkpoint_metadata(config, metadata)),
            config=_storableConfig(config),
            newVersions=dict(newVersions),
        )

    def _slotted(self, writes: Sequence[tuple[str, Any]]) -> list[tuple[str, int, bytes]]:
        return [
            (channel, WRITES_IDX_MAP.get(channel, idx), objects.encodeValue(self.serde, value))
            for idx, (channel, value) in enumerate(writes)
        ]

    def _putSteps(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        newVersions: ChannelVersions,
    ) -> _Steps:
        configurable = config["configurable"]
        threadId = configurable["thread_id"]
        checkpointNs = configurable.get("checkpoint_ns", "")
        stored = self._storedCheckpoint(config, checkpoint, metadata, newVersions)
        key = objects.threadKey(threadId, checkpointNs)
        lost: KvConflictError | None = None
        for _ in range(_WRITE_TRIES):
            entry = yield _Call("get", (key,))
            try:
                if entry is None:
                    record = ThreadRecord(threadId=threadId, checkpointNs=checkpointNs, status=objects.IDLE, checkpoint=stored)
                    yield _Call("createIfAbsent", (key, objects.encodeRecord(self.serde, record)))
                else:
                    record = objects.decodeRecord(self.serde, entry.value)
                    self._refuseLiveRun(record)
                    record = replace(record, checkpoint=stored)
                    yield _Call("compareAndSet", (key, entry.version, objects.encodeRecord(self.serde, record)))
            except KvConflictError as exc:
                lost = exc
                continue
            return _threadConfig(threadId, checkpointNs, checkpoint["id"])
        # Contention: the store's answer, so a run that meets it is nacked.
        raise CheckpointWriteError(f"put of checkpoint {checkpoint['id']} lost {_WRITE_TRIES} races on {key!r}") from lost

    def _putWritesSteps(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        taskId: str,
        taskPath: str,
    ) -> _Steps:
        configurable = config["configurable"]
        threadId = configurable["thread_id"]
        checkpointNs = configurable.get("checkpoint_ns", "")
        checkpointId = configurable["checkpoint_id"]
        key = objects.writesKey(threadId, checkpointNs, checkpointId, taskId)
        slotted = self._slotted(writes)
        lost: KvConflictError | None = None
        for _ in range(_WRITE_TRIES):
            entry = yield _Call("get", (key,))
            try:
                if entry is None:
                    task = TaskEntry(
                        threadId=threadId,
                        checkpointNs=checkpointNs,
                        checkpointId=checkpointId,
                        taskId=taskId,
                        taskPath=taskPath,
                        slots=tuple(slotted),
                    )
                    yield _Call("createIfAbsent", (key, objects.encodeTaskEntry(self.serde, task)))
                else:
                    task = objects.decodeTaskEntry(self.serde, entry.value)
                    merged = objects.mergeWrites(
                        task.writes(), [PendingWrite(taskId, taskPath, channel, idx, value) for channel, idx, value in slotted]
                    )
                    task = replace(task, slots=tuple((write.channel, write.idx, write.value) for write in merged))
                    yield _Call("compareAndSet", (key, entry.version, objects.encodeTaskEntry(self.serde, task)))
            except KvConflictError as exc:
                lost = exc
                continue
            return
        raise CheckpointWriteError(f"put_writes of task {taskId} lost {_WRITE_TRIES} races on {key!r}") from lost

    def _getTupleSteps(self, config: RunnableConfig) -> _Steps:
        configurable = config["configurable"]
        threadId = configurable["thread_id"]
        checkpointNs = configurable.get("checkpoint_ns", "")
        entry = yield _Call("get", (objects.threadKey(threadId, checkpointNs),))
        if entry is None:
            return None
        record = objects.decodeRecord(self.serde, entry.value)
        stored = record.checkpoint
        if stored is None:
            return None
        checkpointId = get_checkpoint_id(config)
        if checkpointId and checkpointId != stored.checkpointId:
            return None
        return (yield from self._readTuple(threadId, checkpointNs, stored))

    def _readTuple(self, threadId: str, checkpointNs: str, stored: StoredCheckpoint) -> _Steps:
        tasks = yield from self._taskEntries(threadId, checkpointNs, stored.checkpointId)
        fromKeys = [write for task in tasks for write in task.writes()]
        return self._tuple(threadId, checkpointNs, stored, objects.mergeWrites(stored.pendingWrites, fromKeys))

    def _taskEntries(self, threadId: str, checkpointNs: str, checkpointId: str) -> _Steps:
        prefix = objects.writesPrefix(threadId, checkpointNs, checkpointId)
        entries = yield from self._listAll(prefix)
        tasks = []
        for entry in entries:
            if objects.valueKind(self.serde, entry.value) != "task":
                continue
            task = objects.decodeTaskEntry(self.serde, entry.value)
            if (task.threadId, task.checkpointNs, task.checkpointId) == (threadId, checkpointNs, checkpointId):
                tasks.append(task)
        return tasks

    def _listAll(self, prefix: str) -> _Steps:
        entries = []
        after = ""
        while True:
            page = yield _Call("list", (prefix,), {"after": after})
            entries.extend(page.entries)
            if not page.nextPageToken:
                return entries
            after = page.nextPageToken

    def _listSteps(
        self,
        config: RunnableConfig | None,
        metadataFilter: dict[str, Any] | None,
        before: RunnableConfig | None,
        limit: int | None,
    ) -> _Steps:
        if limit is not None and limit <= 0:
            return
        configurable = config["configurable"] if config else {}
        threadId = configurable.get("thread_id")
        checkpointNs = configurable.get("checkpoint_ns")
        if threadId is not None and checkpointNs is not None:
            entry = yield _Call("get", (objects.threadKey(threadId, checkpointNs),))
            records = [objects.decodeRecord(self.serde, entry.value)] if entry is not None else []
        else:
            entries = yield from self._listAll(f"{threadId}/" if threadId is not None else "")
            records = [
                objects.decodeRecord(self.serde, entry.value)
                for entry in entries
                if objects.valueKind(self.serde, entry.value) == "thread"
            ]
            if threadId is not None:
                records = [record for record in records if record.threadId == threadId]
            # Newest checkpoint first, as LangGraph lists.
            records.sort(key=lambda record: record.checkpoint.checkpointId if record.checkpoint else "", reverse=True)
        remaining = limit
        for record in records:
            if record.checkpoint is None:
                continue
            item = yield from self._readTuple(record.threadId, record.checkpointNs, record.checkpoint)
            if not _listed(item, config, metadataFilter, before):
                continue
            yield _Emit(item)
            if remaining is not None:
                remaining -= 1
                if remaining == 0:
                    return

    def _deleteThreadSteps(self, threadId: str) -> _Steps:
        entries = yield from self._listAll(f"{threadId}/")
        records = []
        tasks = []
        for entry in entries:
            kind = objects.valueKind(self.serde, entry.value)
            if kind == "thread":
                record = objects.decodeRecord(self.serde, entry.value)
                if record.threadId == threadId:
                    records.append((entry, record))
            elif kind == "task":
                task = objects.decodeTaskEntry(self.serde, entry.value)
                if task.threadId == threadId:
                    tasks.append(entry)
        for _, record in records:
            self._refuseLiveRun(record)
        for entry in tasks:
            yield _Call("delete", (entry.key, entry.version))
        for entry, _ in records:
            yield _Call("delete", (entry.key, entry.version))

    def _storedResultsSteps(self, config: RunnableConfig) -> _Steps:
        configurable = config["configurable"]
        threadId = configurable["thread_id"]
        checkpointNs = configurable.get("checkpoint_ns", "")
        checkpointId = get_checkpoint_id(config)
        if not checkpointId:
            entry = yield _Call("get", (objects.threadKey(threadId, checkpointNs),))
            if entry is None:
                return {}
            stored = objects.decodeRecord(self.serde, entry.value).checkpoint
            if stored is None:
                return {}
            checkpointId = stored.checkpointId
        tasks = yield from self._taskEntries(threadId, checkpointNs, checkpointId)
        return {task.taskId: task.result for task in tasks if task.result is not None}

    # --- Helpers ---

    def _refuseLiveRun(self, record: ThreadRecord) -> None:
        """Raises `ThreadConflictError` while a request runs the namespace
        under a live lease: only that run writes T."""
        owner = record.owner
        if record.status == objects.RUNNING and owner is not None and owner.leaseExpiresAtMicros > int(self._clock() * 1_000_000):
            raise ThreadConflictError(
                f"thread {record.threadId!r} namespace {record.checkpointNs!r} is running request {owner.messageId}"
            )

    def _tuple(
        self, threadId: str, checkpointNs: str, stored: StoredCheckpoint, pending: Sequence[PendingWrite]
    ) -> CheckpointTuple:
        ordered = sorted(pending, key=lambda write: writes_sort_key(write.taskPath, write.taskId, write.idx))
        return CheckpointTuple(
            config=_threadConfig(threadId, checkpointNs, stored.checkpointId),
            checkpoint=stored.checkpoint,
            metadata=stored.metadata,
            # The first tier keeps no history, so no parent is readable.
            parent_config=None,
            pending_writes=[
                (write.taskId, write.channel, objects.decodeValue(self.serde, write.value)) for write in ordered
            ],
        )

    # Each runner sends the generator's store calls. A call that raises is
    # thrown into the generator, which may handle it (a lost race); one that
    # leaves the generator is wrapped in `wrap`, a `CheckpointStoreError`.
    # Nothing else is wrapped.

    def _runSync(self, steps: _Steps, wrap: type[CheckpointStoreError]) -> Any:
        sent: Any = None
        error: BaseException | None = None
        storeErrors: list[BaseException] = []
        while True:
            try:
                call = steps.throw(error) if error is not None else steps.send(sent)
            except StopIteration as stop:
                return stop.value
            except Exception as exc:
                raise _wrapStoreError(exc, storeErrors, wrap)
            sent, error = None, None
            try:
                sent = getattr(self._syncKv(), call.method)(*call.args, **call.kwargs)
            except Exception as exc:
                error = exc
                storeErrors.append(exc)

    async def _runAsync(self, steps: _Steps, wrap: type[CheckpointStoreError]) -> Any:
        sent: Any = None
        error: BaseException | None = None
        storeErrors: list[BaseException] = []
        while True:
            try:
                call = steps.throw(error) if error is not None else steps.send(sent)
            except StopIteration as stop:
                return stop.value
            except Exception as exc:
                raise _wrapStoreError(exc, storeErrors, wrap)
            sent, error = None, None
            try:
                sent = await getattr(self._kv, f"async_{call.method}")(*call.args, **call.kwargs)
            except Exception as exc:
                error = exc
                storeErrors.append(exc)

    def _iterSync(self, steps: _Steps, wrap: type[CheckpointStoreError]) -> Iterator[CheckpointTuple]:
        sent: Any = None
        error: BaseException | None = None
        storeErrors: list[BaseException] = []
        while True:
            try:
                request = steps.throw(error) if error is not None else steps.send(sent)
            except StopIteration:
                return
            except Exception as exc:
                raise _wrapStoreError(exc, storeErrors, wrap)
            sent, error = None, None
            if isinstance(request, _Emit):
                yield request.item
                continue
            try:
                sent = getattr(self._syncKv(), request.method)(*request.args, **request.kwargs)
            except Exception as exc:
                error = exc
                storeErrors.append(exc)

    async def _iterAsync(self, steps: _Steps, wrap: type[CheckpointStoreError]) -> AsyncIterator[CheckpointTuple]:
        sent: Any = None
        error: BaseException | None = None
        storeErrors: list[BaseException] = []
        while True:
            try:
                request = steps.throw(error) if error is not None else steps.send(sent)
            except StopIteration:
                return
            except Exception as exc:
                raise _wrapStoreError(exc, storeErrors, wrap)
            sent, error = None, None
            if isinstance(request, _Emit):
                yield request.item
                continue
            try:
                sent = await getattr(self._kv, f"async_{request.method}")(*request.args, **request.kwargs)
            except Exception as exc:
                error = exc
                storeErrors.append(exc)

    def _syncKv(self) -> Any:
        if not hasattr(self._kv, "get"):
            raise NotImplementedError(f"{type(self._kv).__name__} has no sync surface; use the async saver methods")
        return self._kv


_NOT_SCOPED = object()


def _wrapStoreError(
    exc: Exception, storeErrors: list[BaseException], wrap: type[CheckpointStoreError]
) -> Exception:
    """`exc` wrapped in `wrap` when a store call raised it, else `exc` itself."""
    if isinstance(exc, CheckpointStoreError) or not any(exc is error for error in storeErrors):
        return exc
    error = wrap(f"{type(exc).__name__}: {exc}")
    error.__cause__ = exc
    return error


def _withoutCheckpointId(config: RunnableConfig) -> RunnableConfig:
    return {"configurable": {key: value for key, value in config["configurable"].items() if key != "checkpoint_id"}}


def _listed(
    item: CheckpointTuple,
    config: RunnableConfig | None,
    metadataFilter: dict[str, Any] | None,
    before: RunnableConfig | None,
) -> bool:
    """Whether `list` returns `item` under its selection."""
    checkpointId = item.config["configurable"]["checkpoint_id"]
    wanted = get_checkpoint_id(config) if config else None
    if wanted and checkpointId != wanted:
        return False
    beforeId = get_checkpoint_id(before) if before else None
    if beforeId and checkpointId >= beforeId:
        return False
    if metadataFilter and not all(item.metadata.get(name) == value for name, value in metadataFilter.items()):
        return False
    return True
