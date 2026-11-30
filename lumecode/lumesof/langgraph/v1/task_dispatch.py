"""How the driver hands a registered leaf task to its executor (LangGraph design §5
step 2, §11).

`TaskDispatcher` is what the driver's leaf stub calls. `InProcessTaskDispatcher`
runs the task with the package's `TaskExecutor` in this process, for tests and
standalone use. The OpNet dispatcher (`promise_dispatch`) runs each task as its
own Promise instead.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import abc  # noqa: E402
from collections.abc import Mapping  # noqa: E402

from langgraph.pregel._read import PregelNode  # noqa: E402

from lumecode.lumesof.langgraph.v1.executor_protocol import (  # noqa: E402
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    decodeResult,
    encodeRequest,
)
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer  # noqa: E402
from lumecode.lumesof.langgraph.v1.task_executor import TaskExecutor, TaskOutcome, TaskRecorder  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_kv import ThreadKv  # noqa: E402


class StepFailed(Exception):
    """Raised by a dispatcher when the task cannot finish, for example when its
    Promise failed after its last attempt. The driver fails the task with it,
    as a node error; when no error handler takes it, the run ends with a
    `Failed` outcome carrying `code`, a `LangGraphErrorCode` value, and
    `message`. With the `CANCELLED` code no error handler sees it, and the run
    stops without a finish."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def promiseKey(request: LangGraphExecutorRequest) -> str:
    """The explicit Promise key of a leaf: `<checkpoint_id>/<task_id>` (design §5)."""
    return f"{request.checkpointId}/{request.taskId}"


async def async_resultOf(
    kv: ThreadKv, serde: StrictSerializer, request: LangGraphExecutorRequest, outcome: TaskOutcome
) -> LangGraphExecutorResult:
    """The executor result an outcome stands for: read from the task's writes
    key when it is stored, else the outcome's own bytes."""
    if not outcome.stored:
        return decodeResult(serde, outcome.result)
    stored = await TaskRecorder(kv, serde).async_stored(request)
    if stored is None:
        raise RuntimeError(f"task {request.taskId} reported a stored result but its writes key is absent")
    return decodeResult(serde, stored)


class TaskDispatcher(abc.ABC):
    @abc.abstractmethod
    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        """Runs the task, or reuses its result, and returns the result.
        `requestId` names the request whose delivery runs the step; a
        redelivery passes the same id and reuses the outcome of a task it
        dispatched before. Raises `StepFailed` when the task must fail.
        Raises anything else when the task could not be run; the driver does
        not record that as a task failure."""

    async def async_endRun(self, *, failed: bool) -> None:
        """Called once the run has finished. Does nothing by default."""


class InProcessTaskDispatcher(TaskDispatcher):
    """Runs each task with a `TaskExecutor` over `kv`. `registry` maps a
    registration id to the node of the user's compiled graph.

    It keeps each task's outcome by `(requestId, promise key)`, as OpNet keeps
    a keyed Promise per request message: a redelivery of the request, given the
    same dispatcher, gets the outcome back without the executor, interrupted
    and failed outcomes included. A task dispatched before without an outcome
    runs with the next attempt. A new request is a new Promise and runs the
    executor, which skips a task whose writes key exists.
    """

    def __init__(self, registry: Mapping[str, PregelNode], kv: ThreadKv, serde: StrictSerializer) -> None:
        self._kv = kv
        self._serde = serde
        self._executor = TaskExecutor(registry, kv, serde)
        self._outcomes: dict[tuple[str, str], TaskOutcome] = {}
        self._attempts: dict[tuple[str, str], int] = {}

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        key = (requestId, promiseKey(request))
        outcome = self._outcomes.get(key)
        if outcome is None:
            attempt = self._attempts.get(key, 0) + 1
            self._attempts[key] = attempt
            outcome = await self._executor.async_execute(encodeRequest(self._serde, request), deliveryAttempt=attempt)
            self._outcomes[key] = outcome
        return await async_resultOf(self._kv, self._serde, request, outcome)
