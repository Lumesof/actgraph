"""Claiming a thread and holding it for one request (LangGraph design §5, §6).

`async_claimThread` reads T and decides by the claim table of design §6:

| T | Claim |
|---|---|
| request id in `recentFinished` | `AlreadyFinished`: only ack. |
| `graphHash` differs | `GRAPH_HASH_MISMATCH`. |
| absent, input | `createIfAbsent` RUNNING with this delivery as owner. |
| IDLE, input | `compareAndSet` RUNNING. |
| SUSPENDED, resume whose ids are a non-empty subset of `interruptIds`, or a resume that names no id while exactly one interrupt is pending | `compareAndSet` RUNNING. |
| RUNNING, owned by this request at an older attempt | takeover: no input when the checkpoint's `appliedRequestId` is this request's, its input otherwise. |
| RUNNING, another owner whose lease expired | takeover as IDLE, or as SUSPENDED when the checkpoint is interrupted. |
| RUNNING, another owner with a live lease | busy: `CONFLICT`. |
| absent or IDLE, resume | `INVALID_REQUEST`. |
| SUSPENDED, input, a resume that does not match, or one that names no id while several interrupts are pending | `CONFLICT`. |

A claim whose write loses re-reads T once and decides again; a busy decision
from that read answers `CONFLICT`. A delivery older than the owner (the same
request at a higher attempt) is `Superseded`: it stops without a reply. After
a lost write, though, the claim raises `ThreadWriteConflict` (the delivery is
nacked) when the re-read decides `Superseded` or when the second write loses
too: after a transport retry the write that won may be the claim's own, and
the redelivery reads T and decides.

`ThreadRun` is the claimed thread for the rest of the delivery. It holds T's
version and makes one write to T at a time: a step's checkpoint
(`async_publishCheckpoint`), a lease heartbeat (`async_heartbeat`), and the
finish (`async_finish`, or `async_release` for a run that did not complete).
Each write starts from the version the last one returned and renews the
lease; the first one records the run's `claimVersion` with the owner. A write
that fails against the held version raises `ThreadWriteConflict`, and every
later write raises it too: after a transport retry the write that moved T may
be the run's own, so the delivery is nacked and its redelivery reads T and
decides. Once the reply is out the operator acks instead (`LangGraphOperator`).
A write that
gets no answer is retried with a bounded backoff while the lease has time;
after one, T is read again, and a T that already holds this delivery's write
is adopted (`_async_adoptIfOurs`). A write that cannot land before the lease
lapses raises `ThreadLeaseLost`.

Release rule: a run that does not complete puts T back as it was claimed
(status, interrupts, checkpoint) when this delivery wrote no step;
otherwise IDLE, or SUSPENDED with the pending interrupts of its latest
checkpoint.

The run also holds, in memory, the writes LangGraph records against the
latest checkpoint (`recordWrites`); they reach T inside the next checkpoint
write or at the finish.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from langgraph._internal._constants import INTERRUPT
from langgraph.types import Command

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.checkpoint_objects import Owner, PendingWrite, StoredCheckpoint, ThreadRecord
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.thread_kv import DEFAULT_MAX_VALUE_BYTES, ThreadKv
from lumesof.actgraph import KvConflictError, KvRequestError

LOG = logging.getLogger(__name__)

# The default `leaseDuration` (design §6).
DEFAULT_LEASE_SECONDS = 60.0
# How many finishing request ids T keeps (design §6).
RECENT_FINISHED_LIMIT = 64
# The backoff of a write of T that got no answer.
_RETRY_FIRST_DELAY_SECONDS = 0.05
_RETRY_MAX_DELAY_SECONDS = 2.0

_GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3

Clock = Callable[[], float]


def nowMicros(clock: Clock) -> int:
    return int(clock() * 1_000_000)


class ThreadSuperseded(RuntimeError):
    """Another delivery took the thread over; this one stops."""


class _NoAnswer(Exception):
    """A store call of a write of T raised: it may or may not have applied.
    Only the store calls raise it; everything else propagates as it is."""


class ThreadWriteConflict(RuntimeError):
    """A write of T by this delivery (its claim included) was refused as a
    conflict. After a transport retry the write that moved T may be this
    delivery's own, so the delivery stops and is nacked: its redelivery reads
    T and decides (LangGraph design §5, §6)."""


class _WriteConflict(Exception):
    """The store refused a write of T as a conflict (`KvConflictError`)."""


class ThreadLeaseLost(RuntimeError):
    """A write of T kept failing until the lease would lapse; the delivery
    stops and is nacked, so its redelivery takes the thread over."""


class CheckpointTooLargeError(RuntimeError):
    """The thread record would exceed the store's value bound."""


@dataclass(frozen=True)
class RunInput:
    """What a request asks of its thread: `input`, or a resume value with the
    interrupt ids it names (empty for a resume that names none)."""

    kind: str  # "input" or "resume"
    value: Any
    resumeIds: tuple[str, ...] = ()
    # For a resume that is not a map by interrupt id: it resumes every pending interrupt.
    resumesAll: bool = False

    def streamInput(self) -> Any:
        return Command(resume=self.value) if self.kind == "resume" else self.value


@dataclass(frozen=True)
class ClaimRefused:
    code: int
    message: str


@dataclass(frozen=True)
class AlreadyFinished:
    """The request released the thread before; its reply went out first."""


@dataclass(frozen=True)
class Superseded:
    """A later delivery of the same request owns the thread."""


@dataclass
class Claimed:
    run: ThreadRun
    # What to stream: the request's input, a resume Command, or None to continue.
    streamInput: Any
    takeover: bool


ClaimOutcome = Claimed | AlreadyFinished | Superseded | ClaimRefused


@dataclass
class _HeldTask:
    taskPath: str
    slots: dict[int, tuple[str, bytes]] = field(default_factory=dict)


class ThreadRun:
    """One request's hold on T. Build it with `async_claimThread`."""

    def __init__(
        self,
        kv: ThreadKv,
        serde: StrictSerializer,
        *,
        record: ThreadRecord,
        version: int,
        claimVersion: int,
        requestId: str,
        attempt: int,
        leaseSeconds: float,
        clock: Clock,
        maxValueBytes: int,
        streamSequence: int,
        claimedStatus: str = objects.IDLE,
        claimedRecord: ThreadRecord | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._kv = kv
        self._serde = serde
        self.record = record
        self.version = version
        self.claimVersion = claimVersion
        self.requestId = requestId
        self.attempt = attempt
        self._leaseMicros = int(leaseSeconds * 1_000_000)
        self.leaseSeconds = leaseSeconds
        self._clock = clock
        self._maxValueBytes = maxValueBytes
        self.streamSequence = streamSequence
        # The state T counted as at the claim (IDLE or SUSPENDED) and the
        # record it held then, for a release with no step write.
        self.claimedStatus = claimedStatus
        self.claimedRecord = claimedRecord
        self._claimedCheckpointId = record.checkpoint.checkpointId if record.checkpoint is not None else None
        self.stepWrites = 0
        # The checkpoints this delivery replaced in T; the finish deletes
        # their writes keys while T is still held.
        self.replacedCheckpointIds: list[str] = []
        self._sleep = sleep
        self.superseded = False
        self.leaseLost = False
        self.writeConflicted = False
        self._lock = asyncio.Lock()
        self.lastWriteAt = clock()
        self._stopHeartbeats = asyncio.Event()
        # Writes recorded against each checkpoint in this delivery, by task.
        self._held: dict[str, dict[str, _HeldTask]] = {}
        # The tasks of this delivery that ran as registered leaves.
        self.leafTasks: set[str] = set()
        # Called before each checkpoint write with its checkpoint id; returns
        # the stream sequence to store with it.
        self.beforePublish: Callable[[str], Awaitable[int]] | None = None

    @property
    def threadId(self) -> str:
        return self.record.threadId

    @property
    def checkpointNs(self) -> str:
        return self.record.checkpointNs

    @property
    def latest(self) -> StoredCheckpoint | None:
        return self.record.checkpoint

    # --- Held writes ---

    def recordWrites(self, checkpointId: str, taskId: str, taskPath: str, writes: list[tuple[str, int, bytes]]) -> None:
        """Holds a task's writes against `checkpointId` with the record rules."""
        tasks = self._held.setdefault(checkpointId, {})
        task = tasks.get(taskId)
        if task is None:
            task = tasks[taskId] = _HeldTask(taskPath=taskPath)
        elif task.taskPath != taskPath:
            raise ValueError(f"task {taskId!r} is recorded with task_path {task.taskPath!r}, not {taskPath!r}")
        for channel, idx, value in writes:
            if idx >= 0 and idx in task.slots:
                continue
            task.slots[idx] = (channel, value)

    def heldWrites(self, checkpointId: str) -> tuple[PendingWrite, ...]:
        return tuple(
            PendingWrite(taskId=taskId, taskPath=task.taskPath, channel=channel, idx=idx, value=value)
            for taskId, task in self._held.get(checkpointId, {}).items()
            for idx, (channel, value) in sorted(task.slots.items())
        )

    def allHeldWrites(self) -> tuple[PendingWrite, ...]:
        """Every write this delivery holds, across checkpoints."""
        return tuple(write for checkpointId in self._held for write in self.heldWrites(checkpointId))

    def pendingWrites(self, checkpointId: str) -> tuple[PendingWrite, ...]:
        """The writes pending against `checkpointId`: those T stores with it,
        then those this delivery holds."""
        stored = self.latest.pendingWrites if self.latest is not None and self.latest.checkpointId == checkpointId else ()
        return objects.mergeWrites(stored, self.heldWrites(checkpointId))

    # --- Writes to T ---

    def _checkHeld(self) -> None:
        if self.writeConflicted:
            raise ThreadWriteConflict(f"thread {self.threadId}: a write of T was refused as a conflict")
        if self.leaseLost:
            raise ThreadLeaseLost(f"thread {self.threadId}: the lease could not be renewed")
        if self.superseded:
            raise ThreadSuperseded(f"thread {self.threadId} was taken over")

    async def async_publishCheckpoint(self, checkpoint: StoredCheckpoint) -> None:
        """Replaces the checkpoint in T, with this delivery's held writes for
        it, after `beforePublish` sends the step's stream records."""
        self._checkHeld()
        sequence = await self.beforePublish(checkpoint.checkpointId) if self.beforePublish is not None else self.streamSequence
        stored = replace(
            checkpoint,
            appliedRequestId=self.requestId,
            pendingWrites=self.heldWrites(checkpoint.checkpointId),
            streamSequence=sequence,
        )
        async with self._lock:
            previous = self.latest.checkpointId if self.latest is not None else None
            await self._async_write(replace(self.record, checkpoint=stored), "checkpoint")
            self.stepWrites += 1
            if previous is not None and previous != stored.checkpointId and previous not in self.replacedCheckpointIds:
                self.replacedCheckpointIds.append(previous)
        LOG.info(
            f"LangGraph thread {self.threadId} published checkpoint {stored.checkpointId} version={self.version} "
            f"request={self.requestId} sequence={sequence}"
        )

    async def async_heartbeat(self) -> None:
        """Renews the lease with a write of T as it is."""
        async with self._lock:
            self._checkHeld()
            await self._async_write(self.record, "heartbeat")

    async def async_runHeartbeats(self) -> None:
        """Renews the lease whenever half of it has passed since the last
        write, until `stopHeartbeats`. A write in flight is never cancelled:
        the version it returns is the run's. Raises `ThreadWriteConflict` when
        a renewal is refused as a conflict (it may be the renewal's own
        resend; the delivery is nacked), `ThreadSuperseded` when the read after
        an unanswered renewal finds another owner, and `ThreadLeaseLost` when
        the lease could not be renewed in time; it never ends otherwise."""
        while not self._stopHeartbeats.is_set():
            self._checkHeld()
            wait = self.lastWriteAt + self.leaseSeconds / 2 - self._clock()
            if wait > 0:
                try:
                    await asyncio.wait_for(self._stopHeartbeats.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass
                continue
            await self.async_heartbeat()

    def stopHeartbeats(self) -> None:
        self._stopHeartbeats.set()

    async def async_finish(self, status: str, interruptIds: tuple[str, ...] = ()) -> None:
        """Writes T to `status` (IDLE or SUSPENDED) with no owner, the latest
        checkpoint with every write pending against it, and this request in
        `recentFinished`."""
        latest = self.latest
        if latest is not None:
            latest = replace(latest, pendingWrites=self.pendingWrites(latest.checkpointId))
        recent = (*[item for item in self.record.recentFinished if item != self.requestId], self.requestId)
        record = replace(
            self.record,
            status=status,
            interruptIds=tuple(interruptIds),
            owner=None,
            recentFinished=recent[-RECENT_FINISHED_LIMIT:],
            checkpoint=latest,
        )
        await self._async_writeFinish(record, status)

    async def async_release(self) -> str:
        """Releases T after a run that did not complete (failed, or a leaf
        Promise was cancelled) and returns the status it wrote. With no step
        write by this delivery, T goes back to how it was claimed: its status,
        interrupts, and checkpoint. Otherwise it is IDLE, or SUSPENDED when the
        latest checkpoint has pending interrupts, with their ids."""
        recent = (*[item for item in self.record.recentFinished if item != self.requestId], self.requestId)
        latest = self.latest
        unchanged = self.stepWrites == 0 and (latest.checkpointId if latest else None) == self._claimedCheckpointId
        if unchanged:
            claimed = self.claimedRecord
            record = replace(
                self.record,
                status=self.claimedStatus,
                interruptIds=claimed.interruptIds if claimed is not None and self.claimedStatus == objects.SUSPENDED else (),
                owner=None,
                recentFinished=recent[-RECENT_FINISHED_LIMIT:],
                checkpoint=claimed.checkpoint if claimed is not None else latest,
            )
            status = self.claimedStatus
        else:
            pending = self.pendingWrites(latest.checkpointId) if latest is not None else ()
            interruptIds = self._interruptIds(pending)
            status = objects.SUSPENDED if interruptIds else objects.IDLE
            record = replace(
                self.record,
                status=status,
                interruptIds=interruptIds,
                owner=None,
                recentFinished=recent[-RECENT_FINISHED_LIMIT:],
                checkpoint=replace(latest, pendingWrites=pending) if latest is not None else None,
            )
        await self._async_writeFinish(record, status)
        return status

    def _interruptIds(self, pending: tuple[PendingWrite, ...]) -> tuple[str, ...]:
        ids: list[str] = []
        for write in pending:
            if write.channel != INTERRUPT:
                continue
            value = objects.decodeValue(self._serde, write.value)
            for item in value if isinstance(value, (list, tuple)) else (value,):
                interruptId = getattr(item, "id", None)
                if interruptId and interruptId not in ids:
                    ids.append(interruptId)
        return tuple(ids)

    async def _async_writeFinish(self, record: ThreadRecord, status: str) -> None:
        async with self._lock:
            self._checkHeld()
            try:
                await self._async_write(record, "finish")
            except CheckpointTooLargeError:
                # Keep the checkpoint T already holds, with its stored writes.
                await self._async_write(replace(record, checkpoint=self.record.checkpoint), "finish")
        LOG.info(f"LangGraph thread {self.threadId} finished {status} version={self.version} request={self.requestId}")

    async def _async_write(self, record: ThreadRecord, what: str) -> None:
        """Writes `record` to T from the held version. A failure that is not
        the store's answer is retried with a bounded backoff while the lease
        has time; after one, T is read again: still this delivery's write
        (owner is this request, attempt, and claim version) means the write
        applied, and its version is adopted; any other owner means a
        takeover. Raises `ThreadWriteConflict` when the store refuses the
        write as a conflict with no unanswered attempt before it,
        `ThreadSuperseded` on a takeover found by the read, and
        `ThreadLeaseLost` when the lease would lapse first."""
        ambiguous = False
        delay = _RETRY_FIRST_DELAY_SECONDS
        while True:
            conflicted = False
            try:
                await self._async_writeOnce(record, what)
                return
            except _WriteConflict as conflict:
                if not ambiguous:
                    self._raiseForConflict(what, conflict.__cause__)
                # An earlier attempt may be the write that moved T.
                conflicted = True
            except _NoAnswer as exc:
                ambiguous = True
                LOG.warning(f"LangGraph thread {self.threadId} {what} write did not get an answer: {exc.__cause__}")
            try:
                if await self._async_adoptIfOurs(record, what):
                    return
                if conflicted:
                    raise ThreadSuperseded(f"thread {self.threadId} was taken over")
            except _NoAnswer as readError:
                LOG.warning(f"LangGraph thread {self.threadId} read after a failed write failed: {readError.__cause__}")
            leaseEnd = (self.record.owner.leaseExpiresAtMicros / 1_000_000) if self.record.owner else self._clock()
            if self._clock() + delay >= leaseEnd:
                self.leaseLost = True
                LOG.warning(f"LangGraph thread {self.threadId} {what} write gave up: the lease would lapse")
                raise ThreadLeaseLost(f"thread {self.threadId}: the {what} write failed until the lease would lapse")
            await self._sleep(delay)
            delay = min(delay * 2, _RETRY_MAX_DELAY_SECONDS)

    def _raiseForConflict(self, what: str, conflict: BaseException | None) -> None:
        """A write of T was refused as a conflict. After a transport retry the
        write that moved T may be this run's own, so the run does not decide
        from the conflict: `ThreadWriteConflict`, the delivery is nacked, and
        its redelivery reads T and decides. OpNet refuses the nack only when
        the delivery was already redelivered; otherwise the redelivery claims
        T by the design §6 table."""
        self.writeConflicted = True
        LOG.warning(f"LangGraph thread {self.threadId} {what} write conflicted ({conflict}); nacking for redelivery")
        raise ThreadWriteConflict(f"thread {self.threadId}: {what} write conflicted: {conflict}")

    async def _async_adoptIfOurs(self, record: ThreadRecord, what: str) -> bool:
        """After a write with no answer: reads T. Returns False when the write
        did not apply (T is still at the held version) and True when it did,
        adopting T's version. A step write or heartbeat applied when T's owner
        is this request, attempt, and claim version and T holds the checkpoint
        the write carried; a release applied when `recentFinished` holds this
        request, whoever owns T now. Anything else raises `ThreadSuperseded`.
        An adopted write's lease runs from when it landed, so when the next
        heartbeat would be due already, it renews at once (`ThreadLeaseLost`
        when it cannot)."""
        try:
            entry = await self._kv.async_get(objects.threadKey(self.threadId, self.checkpointNs))
        except Exception as exc:  # noqa: BLE001 - the store's call: retried
            raise _NoAnswer(exc) from exc
        if entry is None:
            self.superseded = True
            raise ThreadSuperseded(f"thread {self.threadId} is gone")
        if entry.version == self.version:
            return False
        stored = objects.decodeRecord(self._serde, entry.value)
        owner = stored.owner
        releasing = record.status != objects.RUNNING
        if releasing:
            ours = self.requestId in stored.recentFinished
        else:
            ours = (
                owner is not None
                and (owner.messageId, owner.attempt, owner.claimVersion)
                == (self.requestId, self.attempt, self.claimVersion)
                and _checkpointIdOf(stored) == _checkpointIdOf(record)
            )
        if not ours:
            self.superseded = True
            raise ThreadSuperseded(f"thread {self.threadId} was taken over at version {entry.version}")
        LOG.info(f"LangGraph thread {self.threadId} {what} write had applied; version {entry.version} adopted")
        self.superseded = False
        self.version = entry.version
        self.record = stored
        if releasing:
            self.lastWriteAt = self._clock()
            return True
        # The write renewed the lease when it landed, not now.
        self.lastWriteAt = owner.leaseExpiresAtMicros / 1_000_000 - self.leaseSeconds
        if self._clock() >= self.lastWriteAt + self.leaseSeconds / 2:
            LOG.info(f"LangGraph thread {self.threadId} renews at once: the adopted write's lease is half gone")
            await self._async_write(self.record, "heartbeat")
        return True

    async def _async_writeOnce(self, record: ThreadRecord, what: str) -> None:
        now = self._clock()
        owner = None
        if record.status == objects.RUNNING:
            owner = Owner(
                messageId=self.requestId,
                attempt=self.attempt,
                claimVersion=self.claimVersion,
                leaseExpiresAtMicros=int(now * 1_000_000) + self._leaseMicros,
            )
        record = replace(record, owner=owner)
        data = objects.encodeRecord(self._serde, record)
        if len(data) > self._maxValueBytes:
            raise CheckpointTooLargeError(
                f"thread {self.threadId} record is {len(data)} bytes, above the KV value limit of "
                f"{self._maxValueBytes} bytes"
            )
        try:
            self.version = await self._kv.async_compareAndSet(
                objects.threadKey(self.threadId, self.checkpointNs), self.version, data
            )
        except KvConflictError as exc:
            raise _WriteConflict(exc) from exc
        except KvRequestError as exc:
            if exc.code == _GOOGLE_RPC_CODE_INVALID_ARGUMENT:
                raise CheckpointTooLargeError(f"thread {self.threadId} record was refused: {exc}") from exc
            raise _NoAnswer(exc) from exc
        except Exception as exc:  # noqa: BLE001 - the store's call: it may or may not have applied
            raise _NoAnswer(exc) from exc
        # What T now holds, decoded, so later changes to the objects LangGraph
        # passed do not reach it.
        self.record = objects.decodeRecord(self._serde, data)
        self.lastWriteAt = now


def _checkpointIdOf(record: ThreadRecord) -> str | None:
    return record.checkpoint.checkpointId if record.checkpoint is not None else None


def _refused(code: int, message: str) -> ClaimRefused:
    return ClaimRefused(code=code, message=message)


async def async_claimThread(
    kv: ThreadKv,
    serde: StrictSerializer,
    *,
    threadId: str,
    checkpointNs: str,
    requestId: str,
    attempt: int,
    graphHash: bytes,
    request: RunInput,
    leaseSeconds: float = DEFAULT_LEASE_SECONDS,
    clock: Clock = time.time,
    maxValueBytes: int = DEFAULT_MAX_VALUE_BYTES,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> ClaimOutcome:
    """Claims T for one delivery of a request (module docstring)."""
    key = objects.threadKey(threadId, checkpointNs)
    for tries in range(2):
        entry = await kv.async_get(key)
        record = objects.decodeRecord(serde, entry.value) if entry is not None else None
        decision = _decide(record, requestId=requestId, attempt=attempt, graphHash=graphHash, request=request, now=nowMicros(clock))
        if tries > 0 and isinstance(decision, Superseded):
            # The claim write lost and T names this request at this attempt or
            # a later one: after a transport retry the write that won may be
            # the claim's own, so the delivery is nacked, not dropped.
            LOG.warning(
                f"LangGraph claim of thread {threadId} by request {requestId} attempt {attempt} conflicted with "
                "a record that names this request; nacking for redelivery"
            )
            raise ThreadWriteConflict(f"thread {threadId}: the claim conflicted with a record that names this request")
        if not isinstance(decision, _Write):
            LOG.info(f"LangGraph claim of thread {threadId} by request {requestId} attempt {attempt}: {decision}")
            return decision
        leaseMicros = int(leaseSeconds * 1_000_000)
        base = record or ThreadRecord(threadId=threadId, checkpointNs=checkpointNs, status=objects.RUNNING, graphHash=graphHash)
        claimVersion = decision.keepClaimVersion
        if decision.sameRequest and claimVersion is None:
            # No write after the claim recorded its version, so T's version
            # now is still the claim's.
            claimVersion = entry.version
        newRecord = replace(
            base,
            status=objects.RUNNING,
            owner=Owner(
                messageId=requestId,
                attempt=attempt,
                claimVersion=claimVersion or 0,
                leaseExpiresAtMicros=nowMicros(clock) + leaseMicros,
            ),
        )
        data = objects.encodeRecord(serde, newRecord)
        try:
            if entry is None:
                version = await kv.async_createIfAbsent(key, data)
            else:
                version = await kv.async_compareAndSet(key, entry.version, data)
        except KvConflictError as exc:
            if tries > 0:
                # The second write lost too, yet it may be the claim's own,
                # resent after a transport failure: nacked, not answered busy.
                LOG.warning(
                    f"LangGraph claim of thread {threadId} by request {requestId} attempt {attempt} conflicted again "
                    f"(try {tries + 1}): {exc}; nacking for redelivery"
                )
                raise ThreadWriteConflict(f"thread {threadId}: the claim write conflicted twice: {exc}") from exc
            LOG.info(f"LangGraph claim of thread {threadId} by request {requestId} lost a race (try {tries + 1}): {exc}")
            continue
        if claimVersion is None:
            claimVersion = version
        streamSequence = 0
        if decision.takeover and decision.sameRequest and newRecord.checkpoint is not None:
            if newRecord.checkpoint.appliedRequestId == requestId:
                streamSequence = newRecord.checkpoint.streamSequence
        run = ThreadRun(
            kv,
            serde,
            claimedStatus=decision.claimedStatus,
            claimedRecord=record,
            sleep=sleep,
            record=newRecord,
            version=version,
            claimVersion=claimVersion,
            requestId=requestId,
            attempt=attempt,
            leaseSeconds=leaseSeconds,
            clock=clock,
            maxValueBytes=maxValueBytes,
            streamSequence=streamSequence,
        )
        LOG.info(
            f"LangGraph claimed thread {threadId} request={requestId} attempt={attempt} version={version} "
            f"claimVersion={claimVersion} takeover={decision.takeover} continue={decision.streamInput is None}"
        )
        return Claimed(run=run, streamInput=decision.streamInput, takeover=decision.takeover)
    raise AssertionError("the claim's second try returns or raises")


@dataclass(frozen=True)
class _Write:
    streamInput: Any
    takeover: bool = False
    sameRequest: bool = False
    # The claim version a same-request takeover keeps; None takes the claim write's version.
    keepClaimVersion: int | None = None
    # What T counted as at the claim, IDLE or SUSPENDED.
    claimedStatus: str = objects.IDLE


def _decide(
    record: ThreadRecord | None,
    *,
    requestId: str,
    attempt: int,
    graphHash: bytes,
    request: RunInput,
    now: int,
) -> _Write | AlreadyFinished | Superseded | ClaimRefused:
    if record is None:
        if request.kind == "resume":
            return _refused(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "the thread has no pending interrupt")
        return _Write(streamInput=request.streamInput())
    if requestId in record.recentFinished:
        return AlreadyFinished()
    if record.graphHash != graphHash:
        return _refused(
            envelope.LANGGRAPH_ERROR_CODE_GRAPH_HASH_MISMATCH,
            "the thread was started by another graph",
        )
    status = record.status
    if status == objects.RUNNING:
        owner = record.owner
        if owner is not None and owner.messageId == requestId:
            if owner.attempt >= attempt:
                return Superseded()
            applied = record.checkpoint is not None and record.checkpoint.appliedRequestId == requestId
            return _Write(
                streamInput=None if applied else request.streamInput(),
                takeover=True,
                sameRequest=True,
                # The version T has now is the claim's when no write recorded it.
                keepClaimVersion=owner.claimVersion or None,
                claimedStatus=objects.SUSPENDED if record.hasPendingInterrupt() else objects.IDLE,
            )
        if owner is not None and owner.leaseExpiresAtMicros > now:
            return _refused(envelope.LANGGRAPH_ERROR_CODE_CONFLICT, f"the thread is running request {owner.messageId}")
        # The owner was dropped or abandoned: T counts as IDLE or SUSPENDED.
        status = objects.SUSPENDED if record.hasPendingInterrupt() else objects.IDLE
        decision = _decideAt(status, record, request)
        if isinstance(decision, _Write):
            return replace(decision, takeover=True)
        return decision
    return _decideAt(status, record, request)


def _decideAt(status: str, record: ThreadRecord, request: RunInput) -> _Write | ClaimRefused:
    if status == objects.IDLE:
        if request.kind == "resume":
            return _refused(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "the thread has no pending interrupt")
        return _Write(streamInput=request.streamInput())
    # SUSPENDED
    if request.kind != "resume":
        return _refused(envelope.LANGGRAPH_ERROR_CODE_CONFLICT, "the thread is suspended and needs a resume")
    if request.resumesAll and len(record.interruptIds) != 1:
        # LangGraph refuses a resume that names no interrupt when several are pending.
        return _refused(
            envelope.LANGGRAPH_ERROR_CODE_CONFLICT,
            f"the thread has {len(record.interruptIds)} pending interrupts; name them by id in the resume",
        )
    pending = set(record.interruptIds)
    named = set(record.interruptIds) if request.resumesAll else set(request.resumeIds)
    if not named or not named <= pending:
        return _refused(
            envelope.LANGGRAPH_ERROR_CODE_CONFLICT,
            f"the resume names interrupts {sorted(named)}, not a subset of the pending {sorted(pending)}",
        )
    return _Write(streamInput=request.streamInput(), claimedStatus=objects.SUSPENDED)


def resumeIdsOf(value: Any, isInterruptId: Callable[[Any], bool]) -> tuple[tuple[str, ...], bool]:
    """The interrupt ids a resume value names, and whether it resumes all."""
    if isinstance(value, Mapping) and all(isInterruptId(key) for key in value):
        return tuple(sorted(value)), False
    return (), True
