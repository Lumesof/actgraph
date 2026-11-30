"""Layout of the operator's `threads` KV store (LangGraph design §6, §7).

Two kinds of key:

    <thread_id>/<checkpoint_ns>                                       the thread record T
    <thread_id>/<checkpoint_ns>/writes/<checkpoint_id>/<task_id>      one task's writes

The thread record holds the thread's status, graph hash, interrupt ids, owner
(the running request's message id, delivery attempt, claim version and lease),
the ids of the last requests that released it, and the latest checkpoint
inline (`StoredCheckpoint`): the checkpoint with its metadata, the request
whose input it holds (`appliedRequestId`), the writes pending against it, and
the stream sequence its step reached. A task entry holds one task's executor
result and its slotted writes; a task that finished creates it once, so the
first result wins.

Both values are the package serializer's typed encoding of a dict, `<type
tag> NUL <payload>` (`encodeValue`). Each dict carries `kind` and `v`, so a
reader that lists the store can tell records from task entries.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

from langgraph._internal._constants import INTERRUPT
from langgraph.checkpoint.serde.base import SerializerProtocol

# The name the operator declares its KV store under (`"kv": ["threads"]`).
THREADS_KV = "threads"

IDLE = "IDLE"
RUNNING = "RUNNING"
SUSPENDED = "SUSPENDED"
_STATUSES = (IDLE, RUNNING, SUSPENDED)

_LAYOUT_VERSION = 2
_RECORD_KIND = "thread"
_TASK_KIND = "task"
_WRITES_DIR = "writes/"


class CheckpointObjectError(RuntimeError):
    """A stored record or task entry is missing or malformed."""


class CheckpointDecodeError(CheckpointObjectError):
    """Stored bytes did not decode into a value, record, or task entry. It is
    descriptive only: no caller routes on it."""


def threadKey(threadId: str, checkpointNs: str) -> str:
    """T: the record of the thread namespace."""
    return f"{threadId}/{checkpointNs}"


def writesPrefix(threadId: str, checkpointNs: str, checkpointId: str | None = None) -> str:
    """The prefix of every task entry of the namespace, or of one checkpoint."""
    prefix = f"{threadKey(threadId, checkpointNs)}/{_WRITES_DIR}"
    return prefix if checkpointId is None else f"{prefix}{checkpointId}/"


def writesKey(threadId: str, checkpointNs: str, checkpointId: str, taskId: str) -> str:
    return f"{writesPrefix(threadId, checkpointNs, checkpointId)}{taskId}"


def isCheckpointId(value: str) -> bool:
    """Whether `value` is a checkpoint id as LangGraph writes it: a lowercase UUID string."""
    try:
        return str(uuid.UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


@dataclass(frozen=True)
class Owner:
    """The request running the thread. `claimVersion` is 0 until the first
    write after the claim records it."""

    messageId: str
    attempt: int
    claimVersion: int
    leaseExpiresAtMicros: int

    def toDict(self) -> dict[str, Any]:
        return {
            "message_id": self.messageId,
            "attempt": self.attempt,
            "claim_version": self.claimVersion,
            "lease_expires_at_micros": self.leaseExpiresAtMicros,
        }

    @classmethod
    def fromDict(cls, value: dict[str, Any]) -> Owner:
        return cls(
            messageId=value["message_id"],
            attempt=value["attempt"],
            claimVersion=value["claim_version"],
            leaseExpiresAtMicros=value["lease_expires_at_micros"],
        )


@dataclass(frozen=True)
class PendingWrite:
    """One write slot of a task, its value in the `encodeValue` encoding."""

    taskId: str
    taskPath: str
    channel: str
    idx: int
    value: bytes

    def toList(self) -> list[Any]:
        return [self.taskId, self.taskPath, self.channel, self.idx, self.value]

    @classmethod
    def fromList(cls, value: list[Any]) -> PendingWrite:
        taskId, taskPath, channel, idx, data = value
        return cls(taskId=taskId, taskPath=taskPath, channel=channel, idx=idx, value=data)


def mergeWrites(*groups: tuple[PendingWrite, ...] | list[PendingWrite]) -> tuple[PendingWrite, ...]:
    """Merges write groups in order with the record rules: per task, an
    ordinary slot (`idx >= 0`) keeps its first value and a reserved slot
    (`idx < 0`) takes the last. Raises `ValueError` when one task comes with
    two task paths."""
    merged: dict[tuple[str, int], PendingWrite] = {}
    paths: dict[str, str] = {}
    for group in groups:
        for write in group:
            known = paths.setdefault(write.taskId, write.taskPath)
            if known != write.taskPath:
                raise ValueError(f"task {write.taskId!r} has task_path {known!r}, not {write.taskPath!r}")
            slot = (write.taskId, write.idx)
            if write.idx >= 0 and slot in merged:
                continue
            merged[slot] = write
    return tuple(merged.values())


@dataclass(frozen=True)
class StoredCheckpoint:
    """The latest checkpoint of a thread namespace, inline in its record."""

    checkpoint: dict[str, Any]
    metadata: dict[str, Any]
    config: dict[str, Any]
    newVersions: dict[str, Any]
    # The message id of the request whose input this checkpoint already holds.
    appliedRequestId: str = ""
    pendingWrites: tuple[PendingWrite, ...] = ()
    # The stream sequence the step that wrote it reached (design §13).
    streamSequence: int = 0

    @property
    def checkpointId(self) -> str:
        # Empty for a stored checkpoint with no id; LangGraph's load then fails the run.
        return self.checkpoint.get("id", "")

    def toDict(self) -> dict[str, Any]:
        return {
            "checkpoint": self.checkpoint,
            "metadata": self.metadata,
            "config": self.config,
            "new_versions": self.newVersions,
            "applied_request_id": self.appliedRequestId,
            "pending_writes": [write.toList() for write in self.pendingWrites],
            "stream_sequence": self.streamSequence,
        }

    @classmethod
    def fromDict(cls, value: dict[str, Any]) -> StoredCheckpoint:
        return cls(
            checkpoint=value["checkpoint"],
            metadata=value["metadata"],
            config=value["config"],
            newVersions=value["new_versions"],
            appliedRequestId=value["applied_request_id"],
            pendingWrites=tuple(PendingWrite.fromList(item) for item in value["pending_writes"]),
            streamSequence=value["stream_sequence"],
        )


@dataclass(frozen=True)
class ThreadRecord:
    """T: what the store holds for one thread namespace (design §6)."""

    threadId: str
    checkpointNs: str
    status: str
    graphHash: bytes = b""
    interruptIds: tuple[str, ...] = ()
    owner: Owner | None = None
    recentFinished: tuple[str, ...] = ()
    checkpoint: StoredCheckpoint | None = None

    def __post_init__(self) -> None:
        if self.status not in _STATUSES:
            raise CheckpointObjectError(f"unknown thread status {self.status!r}")

    def hasPendingInterrupt(self) -> bool:
        """Whether the latest checkpoint has a pending interrupt write."""
        if self.checkpoint is None:
            return False
        return any(write.channel == INTERRUPT for write in self.checkpoint.pendingWrites)

    def toDict(self) -> dict[str, Any]:
        return {
            "kind": _RECORD_KIND,
            "v": _LAYOUT_VERSION,
            "thread_id": self.threadId,
            "checkpoint_ns": self.checkpointNs,
            "status": self.status,
            "graph_hash": self.graphHash,
            "interrupt_ids": list(self.interruptIds),
            "owner": self.owner.toDict() if self.owner is not None else None,
            "recent_finished": list(self.recentFinished),
            "checkpoint": self.checkpoint.toDict() if self.checkpoint is not None else None,
        }

    @classmethod
    def fromDict(cls, value: dict[str, Any]) -> ThreadRecord:
        _checkKind(value, _RECORD_KIND)
        return cls(
            threadId=value["thread_id"],
            checkpointNs=value["checkpoint_ns"],
            status=value["status"],
            graphHash=value["graph_hash"],
            interruptIds=tuple(value["interrupt_ids"]),
            owner=Owner.fromDict(value["owner"]) if value["owner"] is not None else None,
            recentFinished=tuple(value["recent_finished"]),
            checkpoint=StoredCheckpoint.fromDict(value["checkpoint"]) if value["checkpoint"] is not None else None,
        )


@dataclass(frozen=True)
class TaskEntry:
    """One task's writes key: its executor result, when it finished, and its
    slotted writes."""

    threadId: str
    checkpointNs: str
    checkpointId: str
    taskId: str
    taskPath: str
    result: bytes | None = None
    # (channel, idx, encoded value) in slot order.
    slots: tuple[tuple[str, int, bytes], ...] = field(default_factory=tuple)

    def writes(self) -> tuple[PendingWrite, ...]:
        return tuple(
            PendingWrite(taskId=self.taskId, taskPath=self.taskPath, channel=channel, idx=idx, value=value)
            for channel, idx, value in self.slots
        )

    def toDict(self) -> dict[str, Any]:
        return {
            "kind": _TASK_KIND,
            "v": _LAYOUT_VERSION,
            "thread_id": self.threadId,
            "checkpoint_ns": self.checkpointNs,
            "checkpoint_id": self.checkpointId,
            "task_id": self.taskId,
            "task_path": self.taskPath,
            "result": self.result,
            "slots": [[channel, idx, value] for channel, idx, value in self.slots],
        }

    @classmethod
    def fromDict(cls, value: dict[str, Any]) -> TaskEntry:
        _checkKind(value, _TASK_KIND)
        return cls(
            threadId=value["thread_id"],
            checkpointNs=value["checkpoint_ns"],
            checkpointId=value["checkpoint_id"],
            taskId=value["task_id"],
            taskPath=value["task_path"],
            result=value["result"],
            slots=tuple((channel, idx, data) for channel, idx, data in value["slots"]),
        )


def _checkKind(value: Any, kind: str) -> None:
    if not isinstance(value, dict) or value.get("v") != _LAYOUT_VERSION or value.get("kind") != kind:
        raise CheckpointDecodeError(f"not a {kind} value of layout {_LAYOUT_VERSION}: {value!r:.200}")


def valueKind(serde: SerializerProtocol, data: bytes) -> str | None:
    """`thread`, `task`, or None for a value this layout did not write."""
    try:
        value = decodeValue(serde, data)
    except Exception:  # noqa: BLE001 - any undecodable value is foreign
        return None
    if not isinstance(value, dict) or value.get("v") != _LAYOUT_VERSION:
        return None
    kind = value.get("kind")
    return kind if kind in (_RECORD_KIND, _TASK_KIND) else None


def encodeRecord(serde: SerializerProtocol, record: ThreadRecord) -> bytes:
    return encodeValue(serde, record.toDict())


def decodeRecord(serde: SerializerProtocol, data: bytes) -> ThreadRecord:
    value = decodeValue(serde, data)
    try:
        return ThreadRecord.fromDict(value)
    except CheckpointDecodeError:
        raise
    except Exception as exc:  # noqa: BLE001 - any schema mismatch is broken data
        raise CheckpointDecodeError(f"stored thread record does not decode: {type(exc).__name__}: {exc}") from exc


def encodeTaskEntry(serde: SerializerProtocol, entry: TaskEntry) -> bytes:
    return encodeValue(serde, entry.toDict())


def decodeTaskEntry(serde: SerializerProtocol, data: bytes) -> TaskEntry:
    value = decodeValue(serde, data)
    try:
        return TaskEntry.fromDict(value)
    except CheckpointDecodeError:
        raise
    except Exception as exc:  # noqa: BLE001 - any schema mismatch is broken data
        raise CheckpointDecodeError(f"stored task entry does not decode: {type(exc).__name__}: {exc}") from exc


def encodeValue(serde: SerializerProtocol, value: Any) -> bytes:
    """Serializes `value` as `<type tag> NUL <payload>`."""
    payloadType, payload = serde.dumps_typed(value)
    return payloadType.encode("ascii") + b"\x00" + payload


def decodeValue(serde: SerializerProtocol, data: bytes) -> Any:
    """Decodes `<type tag> NUL <payload>`; raises `CheckpointDecodeError` for
    bytes that do not decode."""
    payloadType, separator, payload = data.partition(b"\x00")
    if not separator:
        raise CheckpointDecodeError("stored value has no type tag")
    try:
        return serde.loads_typed((payloadType.decode("ascii"), payload))
    except Exception as exc:  # noqa: BLE001 - any decoder failure is broken data
        raise CheckpointDecodeError(f"stored value does not decode: {type(exc).__name__}: {exc}") from exc
