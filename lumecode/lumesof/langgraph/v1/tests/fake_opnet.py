"""OpNet for one `LangGraphOperator` in process, at the operator's sidecar seams.

The SDK's in-test sidecar is not exported through `lumesof.actgraph`, so the
test stands in for the sidecar and the substrate at the SDK's seams; every
other part of the operator runs as deployed.

- Deliveries go through the SDK's own `_async_processDeliverRequest` with a
  real `DeliverRequest`, so the message id, delivery attempt, message context,
  deterministic output slots, and ack (`Result.ok`) are the SDK's.
- KV operations reach the sidecar stub's `Kv` as real `KvRequest` protos and
  get real `KvResponse`s from an `InMemoryThreadKv`, so the SDK's `KvStore`
  client and its typed errors run unchanged. `failKv` makes matching calls
  answer UNAVAILABLE, before or after they apply, as a lost reply does.
  `resendConflictKv` makes a matching write apply and then answer the
  conflict its own resend would get (`KEY_EXISTS`, `VERSION_MISMATCH` at the
  version it wrote), as the sidecar's stream client does when it resends a
  write that already committed across a leader change.
  `crashKv` makes the process die at a matching call, before or after it
  applies: `ProcessDied` (a `BaseException`, so no handler code catches it)
  ends the delivery, which counts as nacked.
- Promise calls (`async_makePromise`, `async_awaitFuture`,
  `async_cancelFuture`, `async_retireFuture`) keep a root per (activation
  message id, explicit key), as the arena's keyed derivation does: a second
  create in any delivery of the same message returns the same root. A
  retired root counts as reclaimed: creating it again is `obsolete`, and
  awaiting it raises `PromiseError`, as the SDK does for a reclaimed root. A root's
  task runs as a Promise task delivery in a fresh context (no delivery of the
  driver), settled the way the SDK settles a task: its return value fulfils,
  a value over `maxInlineOutcomeBytes` or a raised error fails with an
  APPLICATION error. `crashTask` names a task whose first delivery runs to the
  end and dies before its fulfil, so it is delivered again with attempt 2;
  `holdTask` names one that waits on `release` before it runs.
- `async_emit` records each publish with the message id the SDK reserves for
  its slot.

`log` holds every emit and KV write in order.
"""

from __future__ import annotations

import asyncio
import contextvars
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from google.protobuf import any_pb2

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1.executor_protocol import decodeRequest, registerExecutorTypes
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.thread_kv import DEFAULT_MAX_VALUE_BYTES, InMemoryThreadKv
from lumesof import actgraph
from lumesof.actgraph import Operator, operator_pb2, opnet_types_pb2

_UNAVAILABLE = 14
_TRANSIENT_CODES = frozenset((1, 4, 14))


@dataclass
class Published:
    port: str
    messageId: str
    message: Any


@dataclass
class _Root:
    rootId: str
    task: Any
    taskName: str
    state: str = "pending"  # pending, running, value, error, cancelled
    value: Any = None
    error: actgraph.PromiseFailedError | None = None
    attempts: int = 0
    retired: bool = False
    done: asyncio.Event = field(default_factory=asyncio.Event)
    delivery: Any = None


class _SidecarStub:
    """The sidecar's `Kv` RPC; the operator reaches nothing else through it here."""

    def __init__(self, opnet: FakeOpNet) -> None:
        self._opnet = opnet

    async def Kv(self, request: Any, *, timeout: float | None = None) -> Any:  # noqa: N802 - the RPC's name
        # The real grpclib stub's call shape: the operator bounds every KV call
        # by the activation's time left. The fake answers at once, so the
        # bound never binds here.
        return await self._opnet.async_kvCall(request)


class ProcessDied(BaseException):
    """The operator process died at this point; nothing after it runs."""


@dataclass
class _KvFailure:
    op: str
    matches: Callable[[str, bytes], bool]
    afterApply: bool
    times: int = 1
    crash: bool = False
    # Raised from the sidecar call instead of answering, when set.
    raises: BaseException | None = None
    # Applies, then answers the conflict the write's own resend would get.
    resendConflict: bool = False
    # Awaited before a `resendConflict` write applies, when set.
    gate: Callable[[], Awaitable[None]] | None = None


class FakeOpNet:
    def __init__(self, *, maxInlineOutcomeBytes: int = 4096, maxValueBytes: int = DEFAULT_MAX_VALUE_BYTES) -> None:
        self.kv = InMemoryThreadKv(maxValueBytes=maxValueBytes)
        self.maxInlineOutcomeBytes = maxInlineOutcomeBytes
        self.roots: dict[str, _Root] = {}
        self.published: list[Published] = []
        self.log: list[tuple[str, ...]] = []
        self.taskRuns: list[tuple[str, int]] = []
        self.cancelled: list[str] = []
        self.retired: list[str] = []
        self.crashTask: str | None = None
        self.holdTask: str | None = None
        self.release = asyncio.Event()
        self.held = asyncio.Event()
        self._kvFailures: list[_KvFailure] = []
        self._emitFailures: dict[str, int] = {}
        self._emitCounts: dict[str, int] = {}
        self._serde = StrictSerializer()
        registerExecutorTypes(self._serde)
        self._operator: Operator | None = None

    def install(self, operator: Operator) -> None:
        self._operator = operator
        # The SDK's `KvStore` sends each operation through the sidecar stub's `Kv`.
        operator._sidecar_stub = _SidecarStub(self)
        operator.async_makePromise = self.async_makePromise
        operator.async_awaitFuture = self.async_awaitFuture
        operator.async_cancelFuture = self.async_cancelFuture
        operator.async_retireFuture = self.async_retireFuture
        operator.async_emit = self.async_emit

    # --- Deliveries ---

    async def async_deliver(
        self,
        operator: Operator,
        message: Any,
        *,
        messageId: str,
        attempt: int = 1,
        context: opnet_types_pb2.MessageContext | None = None,
    ) -> bool:
        """Delivers `message` on `request`; returns whether the handler acked."""
        payload = any_pb2.Any()
        payload.Pack(message)
        request = operator_pb2.DeliverRequest(
            port="request", message_id=messageId, delivery_attempt=attempt, payload=payload
        )
        if context is not None:
            request.message_context.CopyFrom(context)
        try:
            result = await operator._async_processDeliverRequest(request)
        except ProcessDied:
            self.log.append(("died", messageId, str(attempt)))
            return False
        self.log.append(("ack" if result.ok else "nack", messageId, str(attempt)))
        return result.ok

    def failEmit(self, port: str, nth: int) -> None:
        """The `nth` publish on `port` (from 1) fails, as a publish stream that
        closed does."""
        self._emitFailures[port] = nth

    async def async_emit(self, *, output_port: str, message_context: Any = None, message: Any) -> None:
        messageId = self._operator._reserveOutputSlot(output_port=output_port, api_name="async_emit")
        if output_port in self._emitFailures:
            self._emitCounts[output_port] = self._emitCounts.get(output_port, 0) + 1
            if self._emitCounts[output_port] == self._emitFailures[output_port]:
                del self._emitFailures[output_port]
                self.log.append(("emit-failed", output_port, messageId))
                raise RuntimeError("injected: the publish stream closed")
        self.published.append(Published(output_port, messageId, message))
        self.log.append(("emit", output_port, messageId))

    def replies(self) -> list[Any]:
        return [item.message for item in self.published if item.port == "reply"]

    def records(self) -> list[Any]:
        return [item.message for item in self.published if item.port == "stream"]

    # --- KV ---

    def failKv(
        self,
        op: str,
        matches: Callable[[str, bytes], bool] = lambda key, value: True,
        *,
        afterApply: bool = False,
        times: int = 1,
    ) -> None:
        """Answers the next `times` `op` calls whose key and value match with
        UNAVAILABLE; with `afterApply` each write applies first."""
        self._kvFailures.append(_KvFailure(op, matches, afterApply, times))

    def raiseKv(self, op: str, matches: Callable[[str, bytes], bool], error: BaseException) -> None:
        """The next `op` call whose key and value match raises `error` from the
        sidecar call, as a transport failure does, without applying."""
        self._kvFailures.append(_KvFailure(op, matches, False, raises=error))

    def resendConflictKv(
        self,
        op: str,
        matches: Callable[[str, bytes], bool],
        *,
        gate: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        """The next `op` write whose key and value match applies, then answers
        the conflict its own resend would get: `KEY_EXISTS` for a create,
        `VERSION_MISMATCH` for a compare-and-set, at the version it wrote.
        With `gate`, the call awaits it first, as a write held up in transport."""
        self._kvFailures.append(_KvFailure(op, matches, False, resendConflict=True, gate=gate))

    def crashKv(
        self, op: str, matches: Callable[[str, bytes], bool] = lambda key, value: True, *, afterApply: bool = False
    ) -> None:
        """The process dies at the next `op` call whose key and value match;
        with `afterApply` the write applies first."""
        self._kvFailures.append(_KvFailure(op, matches, afterApply, crash=True))

    def record(self, threadId: str) -> objects.ThreadRecord | None:
        entry = self.kv.get(objects.threadKey(threadId, ""))
        return None if entry is None else objects.decodeRecord(self._serde, entry.value)

    async def async_kvCall(self, request: Any) -> Any:
        op = request.WhichOneof("op")
        body = getattr(request, op)
        key = body.key if op != "list" else body.prefix
        value = bytes(getattr(body, "value", b""))
        failure = next(
            (item for item in self._kvFailures if item.op == op and item.matches(key, value)), None
        )
        if failure is not None:
            failure.times -= 1
            if failure.times <= 0:
                self._kvFailures.remove(failure)
            if failure.resendConflict:
                if failure.gate is not None:
                    await failure.gate()
                applied = self._apply(op, body)
                if applied.outcome != operator_pb2.KV_OUTCOME_OK or applied.HasField("error"):
                    return applied
                self.log.append(("kv-resend-conflict", op, key))
                response = operator_pb2.KvResponse()
                response.outcome = (
                    operator_pb2.KV_OUTCOME_KEY_EXISTS
                    if op == "create_if_absent"
                    else operator_pb2.KV_OUTCOME_VERSION_MISMATCH
                )
                response.kv.found = True
                response.kv.current_version = applied.kv.version
                return response
            if failure.afterApply:
                self._apply(op, body)
            if failure.raises is not None:
                self.log.append(("kv-raise", op, key))
                raise failure.raises
            if failure.crash:
                self.log.append(("kv-crash", op, key))
                raise ProcessDied(f"the process died at a KV {op} of {key}")
            self.log.append(("kv-unavailable", op, key))
            response = operator_pb2.KvResponse()
            response.error.code = _UNAVAILABLE
            response.error.message = "injected: the substrate did not answer"
            return response
        return self._apply(op, body)

    def _apply(self, op: str, body: Any) -> Any:
        response = operator_pb2.KvResponse()
        response.outcome = operator_pb2.KV_OUTCOME_OK
        try:
            if op == "get":
                entry = self.kv.get(body.key)
                if entry is not None:
                    response.kv.found = True
                    response.kv.value = entry.value
                    response.kv.version = entry.version
            elif op == "create_if_absent":
                response.kv.version = self.kv.createIfAbsent(body.key, body.value)
                self.log.append(("kv", op, body.key))
            elif op == "compare_and_set":
                response.kv.version = self.kv.compareAndSet(body.key, body.expected_version, body.value)
                self.log.append(("kv", op, body.key, self._status(body.value)))
            elif op == "delete":
                self.kv.delete(body.key, body.expected_version)
                self.log.append(("kv", op, body.key))
            elif op == "list":
                page = self.kv.list(body.prefix, limit=body.limit, after=body.page_token)
                for entry in page.entries:
                    response.kv.entries.add(key=entry.key, value=entry.value, version=entry.version)
                response.kv.next_page_token = page.nextPageToken
        except actgraph.KvKeyExistsError as exc:
            response.outcome = operator_pb2.KV_OUTCOME_KEY_EXISTS
            response.kv.found = True
            response.kv.current_version = exc.currentVersion
        except actgraph.KvKeyAbsentError:
            response.outcome = operator_pb2.KV_OUTCOME_KEY_ABSENT
        except actgraph.KvVersionMismatchError as exc:
            response.outcome = operator_pb2.KV_OUTCOME_VERSION_MISMATCH
            response.kv.found = True
            response.kv.current_version = exc.currentVersion
        except actgraph.KvRequestError as exc:
            response = operator_pb2.KvResponse()
            response.error.code = exc.code
            response.error.message = str(exc)
        return response

    def _status(self, value: bytes) -> str:
        if objects.valueKind(self._serde, value) != "thread":
            return ""
        return objects.decodeRecord(self._serde, value).status

    # --- Promises ---

    async def async_makePromise(self, task: Any = None, *, key: str | None = None) -> tuple[actgraph.Promise, actgraph.Future]:
        messageId = Operator.currentMessageId()
        if messageId is None or key is None or task is None:
            raise AssertionError("the LangGraph driver makes keyed task Promises inside a delivery")
        rootId = f"{messageId}|{key}"
        replayed = rootId in self.roots
        if replayed and self.roots[rootId].retired:
            self.log.append(("make-obsolete", rootId))
            return (
                actgraph.Promise(rootId=rootId, index=0, epoch=0, replayed=True, obsolete=True),
                actgraph.Future(rootId=rootId, replayed=True, obsolete=True),
            )
        if not replayed:
            request = decodeRequest(self._serde, task.message.value)
            self.roots[rootId] = _Root(rootId=rootId, task=task, taskName=request.taskName)
        self.log.append(("make", rootId))
        return (
            actgraph.Promise(rootId=rootId, index=0, epoch=0, replayed=replayed),
            actgraph.Future(rootId=rootId, replayed=replayed),
        )

    async def async_awaitFuture(self, future: actgraph.Future, *, timeout: float | None = None) -> Any:
        root = self.roots[future.rootId]
        if root.retired:
            raise actgraph.PromiseError(f"Future root_id={future.rootId} was already reclaimed")
        if root.state == "pending":
            root.state = "running"
            # Delivered beside the waiter, so a cancel reaches the waiter at once.
            root.delivery = asyncio.ensure_future(self._async_deliverTask(root))
        await root.done.wait()
        if root.state == "value":
            return root.value
        raise root.error

    async def async_cancelFuture(self, future: actgraph.Future, reason: str | None = None) -> actgraph.PromiseCallResult:
        root = self.roots[future.rootId]
        self.cancelled.append(future.rootId)
        if root.state in ("pending", "running"):
            root.state = "cancelled"
            root.error = actgraph.PromiseFailedError("Promise was cancelled", cancelled=True)
            root.done.set()
        return actgraph.PromiseCallResult(accepted=False, replayed=False, obsolete=False)

    async def async_retireFuture(self, future: actgraph.Future) -> actgraph.PromiseCallResult:
        self.roots[future.rootId].retired = True
        self.retired.append(future.rootId)
        self.log.append(("retire", future.rootId))
        return actgraph.PromiseCallResult(accepted=False, replayed=False, obsolete=False)

    async def _async_deliverTask(self, root: _Root) -> None:
        while root.state == "running":
            root.attempts += 1
            attempt = root.attempts
            # A task delivery runs in its own context: no driver delivery is set.
            runner = asyncio.get_running_loop().create_task(
                self._async_runTask(root, attempt), context=contextvars.Context()
            )
            settled = await runner
            if settled is None:
                continue
            if root.state != "running":
                return
            state, payload = settled
            root.state = state
            if state == "value":
                root.value = payload
            else:
                root.error = payload
            root.done.set()

    async def _async_runTask(self, root: _Root, attempt: int) -> tuple[str, Any] | None:
        """One task delivery; None when it dies before its settle."""
        Operator._DELIVERY_ATTEMPT_VAR.set(attempt)
        self.taskRuns.append((root.taskName, attempt))
        if root.taskName == self.holdTask:
            self.held.set()
            await self.release.wait()
        promise = actgraph.Promise(rootId=root.rootId, index=0, epoch=attempt)
        try:
            value = await root.task.task.func(self._operator, promise=promise, message=root.task.message)
        except actgraph.KvRequestError as exc:
            if exc.code in _TRANSIENT_CODES:
                return None
            return "error", actgraph.PromiseFailedError(f"{type(exc).__name__}: {exc}")
        except Exception as exc:  # noqa: BLE001 - the SDK fails the Promise of a task that raises
            return "error", actgraph.PromiseFailedError(f"{type(exc).__name__}: {exc}")
        if root.taskName == self.crashTask and attempt == 1:
            return None
        packed = any_pb2.Any()
        packed.Pack(value)
        size = len(packed.SerializeToString(deterministic=True))
        if size > self.maxInlineOutcomeBytes:
            return "error", actgraph.PromiseFailedError(
                f"inline outcome of {size} bytes exceeds max_inline_outcome_bytes={self.maxInlineOutcomeBytes}"
            )
        return "value", value
