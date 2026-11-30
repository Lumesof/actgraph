"""Types of the operator Promise and Future API (ActGraph dataflow model section 5).

`Operator` owns the calls (`async_makePromise`, `async_fulfillPromise`,
`async_awaitFuture`, ...). This module holds the values they take and return,
the registered task type, and the encoding of task specs and outcomes.
"""

from __future__ import annotations

import enum
import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Union

from google.protobuf import any_pb2
from google.protobuf.message import DecodeError, Message

from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import (
    multi_queue_common_pb2,
)

#: An outcome the caller already stored (Promise state design section 4). The
#: API takes and returns it as is; it never uploads a value.
PromiseBlobRef = multi_queue_common_pb2.MultiQueuePromiseBlobRef

PromiseValue = Union[Message, PromiseBlobRef, None]

#: The code the substrate answers for a command a retry cannot fix, such as
#: an inline outcome over its size limit.
GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3
_GOOGLE_RPC_CODE_RESOURCE_EXHAUSTED = 8
_GOOGLE_RPC_CODE_FAILED_PRECONDITION = 9
_TASK_SPEC_SEPARATOR = b"\x00"


class PromiseError(Exception):
    """The substrate refused a Promise command or read."""

    def __init__(self, message: str, *, code: int = 0) -> None:
        super().__init__(message)
        self.code = code


class PromiseQuotaError(PromiseError):
    """A Promise limit was reached (RESOURCE_EXHAUSTED). Retrying later may succeed."""


class StalePromiseError(PromiseError):
    """A command carried a delivery epoch the node no longer accepts.

    A later delivery of the same task owns the node now, so this handler must
    stop changing it.
    """


class PromiseErrorKind(enum.IntEnum):
    """Why a Promise failed (ActGraph dataflow model section 7.4).

    The values are those of `MultiQueuePromiseErrorKind`.
    """

    #: User code failed the Promise, or a service handler raised.
    APPLICATION = multi_queue_common_pb2.APPLICATION
    #: A task or call delivery passed its deadline or attempt cap.
    DROPPED = multi_queue_common_pb2.DROPPED
    #: The root or its caller was cancelled.
    CANCELLED = multi_queue_common_pb2.CANCELLED
    #: The deadlock detector aborted a starved call.
    DEADLOCK = multi_queue_common_pb2.DEADLOCK


class PromiseFailedError(Exception):
    """An awaited Promise ended with an error, was dropped, or was cancelled.

    `kind` says why. `errorType` is the exception type name an APPLICATION
    failure carries, empty when it carries none; `errorMessage` is the
    failure's message. Raised uncaught from a service handler, the error
    fails the call with the same kind, type name, and message (ActGraph
    dataflow model section 7.4). Without `kind`, `dropped` or `cancelled`
    picks DROPPED or CANCELLED, and APPLICATION otherwise.
    """

    def __init__(
        self,
        message: str,
        *,
        kind: Optional[PromiseErrorKind] = None,
        errorType: str = "",
        dropped: bool = False,
        cancelled: bool = False,
    ) -> None:
        super().__init__(message)
        if kind is None:
            if dropped:
                kind = PromiseErrorKind.DROPPED
            elif cancelled:
                kind = PromiseErrorKind.CANCELLED
            else:
                kind = PromiseErrorKind.APPLICATION
        self.kind = PromiseErrorKind(kind)
        self.errorType = errorType
        self.errorMessage = message
        self.dropped = self.kind == PromiseErrorKind.DROPPED
        self.cancelled = self.kind == PromiseErrorKind.CANCELLED


class CallDeadlockError(PromiseFailedError):
    """A call the deadlock detector aborted (ActGraph dataflow model section 7.5).

    Its kind is always DEADLOCK. Raised uncaught from a service handler, it
    fails that handler's own call with DEADLOCK too, so every frame of the
    chain sees this error.
    """

    def __init__(self, message: str, *, errorType: str = "") -> None:
        super().__init__(message, kind=PromiseErrorKind.DEADLOCK, errorType=errorType)


def promiseFailure(message: str, *, kind: PromiseErrorKind, errorType: str = "") -> PromiseFailedError:
    """Build the error class for `kind`: `CallDeadlockError` for DEADLOCK, `PromiseFailedError` otherwise."""

    if kind == PromiseErrorKind.DEADLOCK:
        return CallDeadlockError(message, errorType=errorType)
    return PromiseFailedError(message, kind=kind, errorType=errorType)


@dataclass(frozen=True)
class Promise:
    """The write side of one Promise node: `(root_id, index, epoch)`.

    `replayed` and `obsolete` describe the command that returned this value:
    `replayed` means the substrate already had it and returned the first
    result; `obsolete` means the command changed nothing because the root was
    cancelled, reclaimed, or its task already ran.
    """

    rootId: str
    index: int
    epoch: int
    replayed: bool = field(default=False, compare=False)
    obsolete: bool = field(default=False, compare=False)


@dataclass(frozen=True)
class Future:
    """The read side of one Promise root."""

    rootId: str
    replayed: bool = field(default=False, compare=False)
    obsolete: bool = field(default=False, compare=False)


@dataclass(frozen=True)
class PromiseCallResult:
    """What a fulfill, fail, cancel, or retire command did."""

    accepted: bool
    replayed: bool
    obsolete: bool


@dataclass(frozen=True)
class TaskCall:
    """A registered task bound to its input, ready to pass to a Promise call."""

    task: "RegisteredTask"
    message: Message

    def spec(self) -> bytes:
        """The task spec bytes: the task name, a NUL byte, then the serialized input."""

        return (
            self.task.name.encode("utf-8")
            + _TASK_SPEC_SEPARATOR
            + self.message.SerializeToString(deterministic=True)
        )


class RegisteredTask:
    """An operator method registered as a Promise task with `@Operator.task`.

    Calling it with an input message returns a `TaskCall`. The runtime runs
    the method as `method(self, *, promise, message)` when the task is
    delivered.
    """

    def __init__(
        self,
        *,
        name: str,
        inputType: type[Message],
        outputType: type[Message],
        func: Callable[..., Any],
    ) -> None:
        if not isinstance(name, str) or not name or "\x00" in name:
            raise TypeError("Operator.task requires a non-empty task name without NUL characters")
        for argName, messageType in (("input", inputType), ("output", outputType)):
            if not (isinstance(messageType, type) and issubclass(messageType, Message)):
                raise TypeError(f"Operator.task '{name}' requires {argName} to be a protobuf message class")
        if not inspect.iscoroutinefunction(func):
            raise TypeError(f"Operator.task '{name}' must decorate an async method")
        parameters = list(inspect.signature(func).parameters.values())
        keywordNames = [
            parameter.name
            for parameter in parameters[1:]
            if parameter.kind == inspect.Parameter.KEYWORD_ONLY
        ]
        if len(parameters) != 3 or keywordNames != ["promise", "message"]:
            raise TypeError(
                f"Operator.task '{name}' must define (self, *, promise, message)"
            )
        self.name = name
        self.inputType = inputType
        self.outputType = outputType
        self.func = func

    def __call__(self, message: Message) -> TaskCall:
        if not isinstance(message, self.inputType):
            raise TypeError(
                f"task '{self.name}' takes {self.inputType.DESCRIPTOR.full_name}, "
                f"got {type(message).__name__}"
            )
        return TaskCall(task=self, message=message)

    def __repr__(self) -> str:
        return f"RegisteredTask(name={self.name!r})"


def parseTaskSpec(spec: bytes) -> tuple[str, bytes]:
    """Split task spec bytes into the task name and the serialized input."""

    name, separator, inputBytes = spec.partition(_TASK_SPEC_SEPARATOR)
    if not separator or not name:
        raise ValueError("task spec has no task name")
    return name.decode("utf-8"), inputBytes


def encodeValue(value: PromiseValue) -> multi_queue_common_pb2.MultiQueuePromiseOutcome:
    """Encode a fulfill value.

    A message is stored inline as a serialized `Any`, so a reader that did not
    create the node can still decode it. A blob ref is stored as is. None is
    an outcome with no body.
    """

    outcome = multi_queue_common_pb2.MultiQueuePromiseOutcome()
    if value is None:
        return outcome
    if isinstance(value, PromiseBlobRef):
        outcome.blob_ref.CopyFrom(value)
        return outcome
    if isinstance(value, Message):
        packed = any_pb2.Any()
        packed.Pack(value)
        outcome.inline_bytes = packed.SerializeToString(deterministic=True)
        return outcome
    raise TypeError(
        f"a Promise value must be a protobuf message, a PromiseBlobRef, or None; got {type(value).__name__}"
    )


#: Most bytes of a fail error's text. It keeps every failure under the
#: substrate's inline outcome limit, so a task with a long error message still
#: fails its Promise and is not redelivered.
MAX_ERROR_TEXT_BYTES = 1024
_TRUNCATED_SUFFIX = "... (truncated)"


def encodeError(error: Union[BaseException, str]) -> multi_queue_common_pb2.MultiQueuePromiseOutcome:
    """Encode a fail error as its UTF-8 text, cut to `MAX_ERROR_TEXT_BYTES`.

    A longer text is cut on a character boundary and ends with "... (truncated)".
    A character UTF-8 cannot encode, such as a lone surrogate, becomes "?".
    """

    text = error if isinstance(error, str) else f"{type(error).__name__}: {error}"
    return multi_queue_common_pb2.MultiQueuePromiseOutcome(
        inline_bytes=truncateErrorText(text).encode("utf-8"),
        error_kind=multi_queue_common_pb2.APPLICATION,
    )


def truncateErrorText(text: str) -> str:
    """Cut `text` to at most `MAX_ERROR_TEXT_BYTES` of UTF-8, as `encodeError` does."""

    data = text.encode("utf-8", errors="replace")
    if len(data) > MAX_ERROR_TEXT_BYTES:
        suffix = _TRUNCATED_SUFFIX.encode("utf-8")
        head = data[: MAX_ERROR_TEXT_BYTES - len(suffix)].decode("utf-8", errors="ignore")
        data = head.encode("utf-8") + suffix
    return data.decode("utf-8")


def decodeValue(
    outcome: multi_queue_common_pb2.MultiQueuePromiseOutcome,
    resolveMessageClass: Callable[[str], Optional[type[Message]]],
) -> PromiseValue:
    """Decode a value outcome written by `encodeValue`."""

    body = outcome.WhichOneof("body")
    if body is None:
        return None
    if body == "blob_ref":
        blobRef = PromiseBlobRef()
        blobRef.CopyFrom(outcome.blob_ref)
        return blobRef
    packed = any_pb2.Any()
    try:
        packed.ParseFromString(outcome.inline_bytes)
    except DecodeError as exc:
        raise PromiseError(f"Promise value is not a serialized Any: {exc}") from exc
    typeName = packed.TypeName()
    messageClass = resolveMessageClass(typeName)
    if messageClass is None:
        raise PromiseError(f"Promise value type '{typeName}' is not known to this operator")
    message = messageClass()
    packed.Unpack(message)
    return message


def decodeFailure(
    outcome: multi_queue_common_pb2.MultiQueuePromiseOutcome,
    *,
    cancelled: bool = False,
) -> PromiseFailedError:
    """Build the error for a failed, dropped, or cancelled node.

    `cancelled` (the node state is CANCELLED) gives kind CANCELLED and the
    message "Promise was cancelled", whatever the outcome holds. Otherwise the
    outcome's `error_kind` picks the class and kind (`CallDeadlockError` for
    DEADLOCK). The message is the outcome's `error_message` when set, as for a
    failed call. Without one, a DROPPED failure reads "Promise delivery was
    dropped past its deadline or attempt cap" (for a task or a call delivery
    alike), a DEADLOCK one "call was aborted by the deadlock detector", a
    CANCELLED one "Promise was cancelled", and any other the outcome's inline
    text, as for a failed task. These texts are for people, not a contract:
    match on `kind`.
    """

    if cancelled:
        return PromiseFailedError("Promise was cancelled", kind=PromiseErrorKind.CANCELLED)
    kind = outcome.error_kind
    message = outcome.error_message
    if not message:
        if kind == multi_queue_common_pb2.DROPPED:
            message = "Promise delivery was dropped past its deadline or attempt cap"
        elif kind == multi_queue_common_pb2.DEADLOCK:
            message = "call was aborted by the deadlock detector"
        elif kind == multi_queue_common_pb2.CANCELLED:
            message = "Promise was cancelled"
        else:
            message = outcome.inline_bytes.decode("utf-8", errors="replace")
    try:
        errorKind = PromiseErrorKind(kind)
    except ValueError:
        errorKind = PromiseErrorKind.APPLICATION
    return promiseFailure(message, kind=errorKind, errorType=outcome.error_type)


def raiseForStatus(error, *, carriesEpoch: bool) -> None:
    """Raise the API error for a non-OK `google.rpc.Status` from the sidecar.

    FAILED_PRECONDITION on a command that carries a delivery epoch means the
    epoch is stale (Promise state design section 5).
    """

    if error.code == 0:
        return
    if error.code == _GOOGLE_RPC_CODE_RESOURCE_EXHAUSTED:
        raise PromiseQuotaError(error.message, code=error.code)
    if error.code == _GOOGLE_RPC_CODE_FAILED_PRECONDITION and carriesEpoch:
        raise StalePromiseError(error.message, code=error.code)
    raise PromiseError(error.message, code=error.code)
