"""`PromiseTaskDispatcher`: runs each registered leaf task as its own Promise
(LangGraph design §4, §5 step 2, §11; dataflow model §5).

Each leaf the run dispatches is one `async_makePromise` of the registered
`executeLangGraphTask` task with the explicit key `<checkpoint_id>/<task_id>`,
and its stub awaits that root's Future; LangGraph runs a step's tasks
together, so the step's leaves are awaited together. The key makes the root
depend on the request's message id and the task only: a redelivered request
re-derives the roots of the step it resumes, in any order, and never those of
another step. A different request (a resume, or a takeover after an expired
lease) makes new roots.

The task input is the encoded `LangGraphExecutorRequest`. The task fulfils
its Promise with an empty value when the result is in the task's writes key,
which the stub then reads; an interrupted or failed run fulfils it with the
result bytes, inline. Such a result over `maxInlineOutcomeBytes`, the
substrate's inline outcome limit, fails the leaf with an `APPLICATION` error
naming the limit (design §11).

A root that failed or was dropped raises `StepFailed`, so the task fails with
an `ERROR` write, a node error handler may catch it, and otherwise the run
fails with a reply (design §12). A cancelled root raises `StepFailed` with the
`CANCELLED` code. A create refused with `PromiseQuotaError` raises out of the
driver, so the request is nacked and redelivered.

`async_endRun`, called after the release of T and before the ack, retires
every root the delivery made, after cancelling, when the run failed, those
that are not terminal yet (best effort: unstarted siblings do not run).
Before the release the roots stay live, so a redelivery that takes the thread
over gets them back.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import contextvars  # noqa: E402
import logging  # noqa: E402
from dataclasses import dataclass, field  # noqa: E402
from typing import Any  # noqa: E402

from google.protobuf import any_pb2, wrappers_pb2  # noqa: E402

from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope  # noqa: E402
from lumecode.lumesof.langgraph.v1.executor_protocol import (  # noqa: E402
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    encodeRequest,
)
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer  # noqa: E402
from lumecode.lumesof.langgraph.v1.task_dispatch import (  # noqa: E402
    StepFailed,
    TaskDispatcher,
    async_resultOf,
    promiseKey,
)
from lumecode.lumesof.langgraph.v1.task_executor import TaskOutcome  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_kv import ThreadKv  # noqa: E402
from lumesof import actgraph  # noqa: E402

LOG = logging.getLogger(__name__)

EXECUTE_TASK_NAME = "executeLangGraphTask"

# The substrate's default `--braft_opnet_state_machine_promise_max_inline_outcome_bytes`.
DEFAULT_MAX_INLINE_OUTCOME_BYTES = 4096


class InlineOutcomeTooLargeError(RuntimeError):
    """An interrupted or failed leaf's result does not fit the Promise inline
    outcome limit."""


def outcomeValue(outcome: TaskOutcome, maxInlineOutcomeBytes: int) -> wrappers_pb2.BytesValue:
    """The value a task fulfils its Promise with. Raises
    `InlineOutcomeTooLargeError` when it is over the inline limit; the SDK
    then fails the Promise with an `APPLICATION` error."""
    value = wrappers_pb2.BytesValue(value=b"" if outcome.stored else outcome.result)
    packed = any_pb2.Any()
    packed.Pack(value)
    size = len(packed.SerializeToString(deterministic=True))
    if maxInlineOutcomeBytes and size > maxInlineOutcomeBytes:
        raise InlineOutcomeTooLargeError(
            f"the leaf's interrupted or failed result is {size} bytes, above the {maxInlineOutcomeBytes}-byte "
            "inline Promise outcome limit"
        )
    return value


def _stepFailed(error: actgraph.PromiseFailedError) -> StepFailed:
    if error.cancelled:
        return StepFailed(envelope.LANGGRAPH_ERROR_CODE_CANCELLED, f"the task was cancelled: {error}")
    return StepFailed(envelope.LANGGRAPH_ERROR_CODE_TASK_FAILED, str(error))


@dataclass
class _Run:
    futures: list[tuple[str, actgraph.Future]] = field(default_factory=list)
    settled: set[str] = field(default_factory=set)


# The roots the delivery running in this context made.
_currentRun: contextvars.ContextVar[_Run | None] = contextvars.ContextVar("lumesofLangGraphPromiseRun", default=None)


class PromiseTaskDispatcher(TaskDispatcher):
    """Dispatches through the operator's Promise API. `executeTask` is the
    operator's registered `executeLangGraphTask`; `kv` is its `threads` store."""

    def __init__(self, operator: actgraph.Operator, executeTask: Any, kv: ThreadKv, serde: StrictSerializer) -> None:
        self._operator = operator
        self._executeTask = executeTask
        self._kv = kv
        self._serde = serde

    def beginRun(self) -> contextvars.Token:
        """Starts tracking the roots this delivery makes; pass the token to
        `async_endRun`'s caller's reset."""
        return _currentRun.set(_Run())

    def resetRun(self, token: contextvars.Token) -> None:
        _currentRun.reset(token)

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        key = promiseKey(request)
        _, future = await self._operator.async_makePromise(
            self._executeTask(wrappers_pb2.BytesValue(value=encodeRequest(self._serde, request))), key=key
        )
        run = _currentRun.get()
        if run is not None:
            run.futures.append((key, future))
        LOG.info(
            f"LangGraph leaf {request.taskName} task_id={request.taskId} request={requestId} key={key} "
            f"root_id={future.rootId} replayed={future.replayed}"
        )
        try:
            value = await self._operator.async_awaitFuture(future)
        except actgraph.PromiseFailedError as exc:
            if run is not None:
                run.settled.add(future.rootId)
            raise _stepFailed(exc) from exc
        if run is not None:
            run.settled.add(future.rootId)
        if not isinstance(value, wrappers_pb2.BytesValue):
            raise RuntimeError(f"root {future.rootId} of task {request.taskId} answered {type(value).__name__}")
        outcome = TaskOutcome(stored=not value.value, result=value.value)
        return await async_resultOf(self._kv, self._serde, request, outcome)

    async def async_endRun(self, *, failed: bool) -> None:
        run = _currentRun.get()
        if run is None:
            return
        for key, future in run.futures:
            try:
                if failed and future.rootId not in run.settled:
                    await self._operator.async_cancelFuture(future, "the run failed")
                await self._operator.async_retireFuture(future)
            except Exception as exc:  # noqa: BLE001 - best effort once the run has stopped
                LOG.warning(f"LangGraph could not release the root of leaf {key} ({future.rootId}): {exc}")
        run.futures.clear()
