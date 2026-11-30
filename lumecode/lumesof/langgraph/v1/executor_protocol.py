"""The local executor protocol between the driver and a registered leaf task
(LangGraph design §11).

The driver sends a `LangGraphExecutorRequest` as a Promise task input; the task
executor answers with a `LangGraphExecutorResult` and records the same bytes on
the thread head before it fulfills the Promise (design §5 step 4). Both are
dataclasses encoded with the package's `StrictSerializer`; call
`registerExecutorTypes` on the serializer first.

Write values in a request and a result are bytes in the `checkpoint_objects`
value encoding, the same bytes the head stores. Other values (the return value,
interrupt values, stream records) are plain values encoded with the result.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

from collections.abc import Mapping, Sequence  # noqa: E402
from dataclasses import dataclass, field  # noqa: E402
from typing import Any  # noqa: E402

from langgraph.checkpoint.base import WRITES_IDX_MAP  # noqa: E402

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects  # noqa: E402
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer  # noqa: E402


def slotIndex(channel: str, position: int) -> int:
    """Returns the write slot of a write at `position` in a task's write list.

    A channel in LangGraph's `WRITES_IDX_MAP` (`ERROR`, `SCHEDULED`,
    `INTERRUPT`, `RESUME`) has a fixed negative slot; every other write takes
    its position in the list.
    """
    return WRITES_IDX_MAP.get(channel, position)


@dataclass(frozen=True)
class ExecutorScratchpad:
    """The call and resume state of LangGraph's task scratchpad.

    `resume` holds the task's resume values in interrupt order. `nullResume`
    is the resume value not bound to a task, or None when there is none, as in
    LangGraph. The interrupt counter starts at zero on every run.
    """

    step: int
    stop: int
    resume: tuple[Any, ...] = ()
    nullResume: Any = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "resume", tuple(self.resume))


@dataclass(frozen=True)
class LangGraphExecutorRequest:
    """One registered leaf task.

    `checkpointNs` is the thread namespace the task's writes are recorded in.
    The task's own namespace is derived from it, `taskName`, and `taskId` the
    way LangGraph derives it. `input` is the node input and `runtimeContext`
    the Runtime context, each in the `checkpoint_objects` value encoding;
    `runtimeContext` is empty when there is none.
    """

    registrationId: str
    taskName: str
    threadId: str
    checkpointNs: str
    checkpointId: str
    taskId: str
    taskPath: str
    checkpointMap: Mapping[str, str]
    invocationId: str
    input: bytes
    runtimeContext: bytes
    scratchpad: ExecutorScratchpad
    metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "checkpointMap", dict(self.checkpointMap))
        object.__setattr__(self, "metadata", dict(self.metadata))


@dataclass(frozen=True)
class ExecutorWrite:
    """One write of a task: its channel, its slot (see `slotIndex`), and its
    value in the `checkpoint_objects` value encoding."""

    channel: str
    idx: int
    value: bytes


@dataclass(frozen=True)
class InterruptRecord:
    id: str
    value: Any


@dataclass(frozen=True)
class RegisteredException:
    """An exception raised by a task, by type name and message."""

    typeName: str
    message: str


@dataclass(frozen=True)
class LangGraphExecutorResult:
    """What one run of a task produced.

    `writes` are in the order LangGraph's runner records them. A task that
    raised has `exception` set and no return value.
    """

    returnValue: Any = None
    exception: RegisteredException | None = None
    writes: tuple[ExecutorWrite, ...] = ()
    interrupts: tuple[InterruptRecord, ...] = ()
    streamRecords: tuple[Any, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "writes", tuple(self.writes))
        object.__setattr__(self, "interrupts", tuple(self.interrupts))
        object.__setattr__(self, "streamRecords", tuple(self.streamRecords))


_PROTOCOL_TYPES = (
    ExecutorScratchpad,
    LangGraphExecutorRequest,
    ExecutorWrite,
    InterruptRecord,
    RegisteredException,
    LangGraphExecutorResult,
)


def registerExecutorTypes(serde: StrictSerializer) -> None:
    """Allows the protocol dataclasses in `serde`."""
    for cls in _PROTOCOL_TYPES:
        serde.registerType(cls)


def slottedWrites(serde: StrictSerializer, writes: Sequence[tuple[str, Any]]) -> tuple[ExecutorWrite, ...]:
    """Encodes a task's `(channel, value)` writes with their slots."""
    return tuple(
        ExecutorWrite(
            channel=channel,
            idx=slotIndex(channel, position),
            value=objects.encodeValue(serde, value),
        )
        for position, (channel, value) in enumerate(writes)
    )


def encodeRequest(serde: StrictSerializer, request: LangGraphExecutorRequest) -> bytes:
    return objects.encodeValue(serde, request)


def decodeRequest(serde: StrictSerializer, data: bytes) -> LangGraphExecutorRequest:
    return _decodeAs(serde, data, LangGraphExecutorRequest)


def encodeResult(serde: StrictSerializer, result: LangGraphExecutorResult) -> bytes:
    return objects.encodeValue(serde, result)


def decodeResult(serde: StrictSerializer, data: bytes) -> LangGraphExecutorResult:
    return _decodeAs(serde, data, LangGraphExecutorResult)


def _decodeAs(serde: StrictSerializer, data: bytes, cls: type) -> Any:
    value = objects.decodeValue(serde, data)
    if not isinstance(value, cls):
        raise TypeError(f"expected a {cls.__qualname__}, got {type(value).__qualname__}")
    return value
