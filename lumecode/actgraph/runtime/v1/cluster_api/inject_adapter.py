"""The gateway's async inject adapter (managed cluster API boundary design §12).

`POST /v1/apps/{app_id}:inject` reaches OpNet Manager directly; Flow Server is
not on the per-call path. The route resolves the app to its job through the
`AppResolver` (`app_resolver.py`), which reads and caches the job's type,
status, cluster and producer handle under design §9's rule; `InjectAdapter`

- checks the job is asynchronous (the resolver already did, the route's job
  type), that it belongs to this gateway's cluster and that it has a producer
  handle, then builds the `OpNetInjectMessageIntoLinkRequest` exactly as Flow
  Server's `_async_injectMessage` does (`usecase="OPERATORS"`, the stored
  handle stripped) with the message's `message_id`, and calls
  `InjectMessageIntoLink` once. With an `idempotency_key` the `message_id` is
  derived here, after those checks, from the key and the resolved job's
  cluster and job ids (`idempotency.deriveMessageId`, design §12), so a retry
  on a fresh resolution to the same job resends the same id and one to a new
  job of the app sends a new one; the message's trace id is derived the same
  way (`idempotency.deriveTraceId`) and returned, so a repeat names the stored
  message's trace. OpNet Manager answers an id the substrate already stored
  OK, so a repeat is 200 like the first. The call is never
  retried here. A cluster mismatch is refused
  `FAILED_PRECONDITION`: Flow Server answers its own cluster and a job's never
  changes, so it is a `--cluster-id` misconfiguration;
- on `Result(ok=False)` refuses `FAILED_PRECONDITION` "job is not accepting
  messages": the handle no longer resolves because teardown destroyed the
  job's links, nothing was accepted, and the resolver invalidates the entry and
  resolves the app once more. OpNet's own message is never passed on, it may
  name the handle.

**The deadline is the caller's** (design §9): the route turns the body's
`timeout_ms` into an absolute `deadline_unix_ms` on arrival, and the
message's `deadline_unix_ms` and `timeout_ms` give one absolute deadline,
computed as the invoke's is (`deadlines.callerDeadlineMs`); it bounds the
OpNet call (the route also bounds the app's resolution by it). With no
`timeout_ms`, keyed or not, the message has no deadline.
A deadline already past is 504 `DEADLINE_EXCEEDED`, nothing sent: retryable,
but not for a keyed message, whose client's window for the key has closed.

**The request ceiling** (design §9) is a separate input, `holdUnixMs`: the
request's arrival plus `REQUEST_HOLD_SECONDS`. The OpNet call is bounded by
the earlier of the deadline and the ceiling. A ceiling already past is
refused before the send, nothing sent (`requestHoldReachedBeforeSendError`:
keyed 503 `UNAVAILABLE`, unkeyed 504 `DEADLINE_EXCEEDED`, both retryable). An
inject still unanswered at the ceiling, before any deadline, answers keyed 503
`UNAVAILABLE`, retryable -- a keyed inject is stored once, so a resend is
safe -- and unkeyed 504 `OUTCOME_UNKNOWN`, not retryable. One unanswered at
the caller's deadline keeps the answer below. `opnetTimeoutSeconds`, a test
seam the binary never sets, further bounds the OpNet call.

OpNet failures, consistent with `mapFlowError`'s table and the sync adapter's
outcomes: `UNAVAILABLE`, a connection that cannot be made or is lost mid-call
-> 503 `UNAVAILABLE`, retryable; the deadline or bound expiring once the call
was made, or OpNet answering `DEADLINE_EXCEEDED` -> 504 `OUTCOME_UNKNOWN`, not
retryable (design §9: the message may have been accepted, and a retry could
deliver it twice); any other status -> 500 `INTERNAL`.

Nothing here logs the payload, the producer handle, OpNet's message or a
target.

OpNet Manager is not a readiness check: list, get and submit do not need it.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import time
from typing import Any
import uuid

from grpclib.const import Status
from grpclib.exceptions import GRPCError, ProtocolError, StreamTerminatedError

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.cluster_api.app_resolver import ResolvedJob
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import callerDeadlineMs
from lumecode.actgraph.runtime.v1.cluster_api.errors import (
    ApiError,
    outcomeUnknownError,
    requestHoldReachedBeforeSendError,
)
from lumecode.actgraph.runtime.v1.cluster_api.idempotency import (
    deriveMessageId,
    deriveTraceId,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2, opnet_types_pb2

__all__ = [
    "ASYNCHRONOUS_JOB_TYPE",
    "INJECT_USECASE",
    "InjectAdapter",
    "InjectedMessage",
]

#: Flow Server's persisted type of an asynchronous job: `_JOB_TYPE_ASYNCHRONOUS`
#: in `flow_server/flow_server.py`, which `_async_injectMessage` checks against.
ASYNCHRONOUS_JOB_TYPE = "ASYNCHRONOUS"
#: The usecase `_async_injectMessage` names on its `InjectMessageIntoLink`.
INJECT_USECASE = "OPERATORS"

#: How early OpNet Manager's own `DEADLINE_EXCEEDED` may arrive and still be
#: the ceiling it was sent: the server's copy of the deadline is relative, and
#: ends before the gateway's by the time the request took to reach it.
_CEILING_SLACK_MS = 1000

_LOG = lumesof_logging.getLogger(__name__)


@dataclass(frozen=True)
class InjectedMessage:
    payload: bytes
    payload_type_url: str
    #: An `OpNetPayloadType.SerializationFormat` value name: `PROTO`, `JSON`, `CUSTOM`.
    payload_serialization_format: str
    #: Generated by the gateway for each inject; the body carries none (design
    #: §9). Sent when the message has no `idempotency_key`; with one, the
    #: trace id is derived from it per resolved job like the message id
    #: (`idempotency.deriveTraceId`, design §12) and this one is not sent.
    trace_id: str
    #: The id OpNet Manager enqueues the message under when it has no
    #: `idempotency_key`, chosen by the gateway once per HTTP request (design
    #: §12), so every resolution retry of that request resends the same id;
    #: the retry is safe because a refused attempt (Result ok=False,
    #: NOT_FOUND) stored nothing.
    message_id: str
    #: The caller's key; when set, the id is derived from it per resolved job
    #: and `message_id` is not sent.
    idempotency_key: str | None = None
    #: The call's absolute deadline in unix milliseconds, which the route
    #: takes from `timeout_ms` on arrival; 0 means none.
    deadline_unix_ms: int = 0
    #: The caller's timeout; None means none.
    timeout_ms: int | None = None


def _failedPrecondition(message: str) -> ApiError:
    return ApiError(code="FAILED_PRECONDITION", message=message, http_status=409, retryable=False)


class InjectAdapter:
    def __init__(
        self,
        *,
        opnetStub: Any,
        opnetChannel: Any,
        clusterId: uuid.UUID,
        opnetTimeoutSeconds: float | None = None,
        wallClockMs: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        if opnetTimeoutSeconds is not None and not opnetTimeoutSeconds > 0:
            raise ValueError("opnetTimeoutSeconds must be above 0")
        self._opnetStub = opnetStub
        self._opnetChannel = opnetChannel
        self._clusterId = clusterId
        self._opnetTimeoutSeconds = opnetTimeoutSeconds
        self._wallClockMs = wallClockMs

    async def async_inject(
        self, target: ResolvedJob, message: InjectedMessage, *, holdUnixMs: int
    ) -> str:
        """Hand `message` to `target`'s injector link; the trace id it was sent with.

        `holdUnixMs` is the request's ceiling in unix ms. `ApiError` on any
        refusal or failure.
        """
        keyed = message.idempotency_key is not None
        nowMs = self._wallClockMs()
        deadlineMs = callerDeadlineMs(
            nowMs=nowMs, deadlineUnixMs=message.deadline_unix_ms, timeoutMs=message.timeout_ms
        )
        if deadlineMs is not None and deadlineMs <= nowMs:
            raise _deadlinePassedBeforeSend(keyed=keyed)
        if holdUnixMs <= nowMs:
            raise requestHoldReachedBeforeSendError(keyed=keyed)
        if target.job_type != ASYNCHRONOUS_JOB_TYPE:
            raise _failedPrecondition("job is not a running asynchronous job")
        if not self._isThisCluster(target.cluster_id):
            raise _failedPrecondition("job does not belong to this cluster")
        if not target.producer_handle:
            raise _failedPrecondition("job has no injector link")
        # After the cluster check: `target.cluster_id` is a UUID, this one's.
        if message.idempotency_key is None:
            messageId = message.message_id
            traceId = message.trace_id
        else:
            messageId = deriveMessageId(
                clusterId=target.cluster_id,
                jobId=str(target.job_id),
                idempotencyKey=message.idempotency_key,
            )
            # Derived too, so a repeat's 200 names the stored message's trace.
            traceId = deriveTraceId(
                clusterId=target.cluster_id,
                jobId=str(target.job_id),
                idempotencyKey=message.idempotency_key,
            )

        request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(self._clusterId),
            usecase=INJECT_USECASE,
            producer_handle=target.producer_handle,
            message_id=messageId,
            message=opnet_types_pb2.OpNetMessage(
                message_context=opnet_types_pb2.MessageContext(trace_id=traceId),
                payload_type=opnet_types_pb2.OpNetPayloadType(
                    serialization_format=opnet_types_pb2.OpNetPayloadType.SerializationFormat.Value(
                        message.payload_serialization_format
                    ),
                    type_url=message.payload_type_url,
                ),
                payload=message.payload,
            ),
        )
        # The ceiling bounds the call when it comes before the caller's
        # deadline (or there is none), and the test seam does not end it first.
        holdBinds = deadlineMs is None or holdUnixMs < deadlineMs
        boundMs = holdUnixMs if deadlineMs is None else min(deadlineMs, holdUnixMs)
        opnetTimeout = (boundMs - nowMs) / 1000.0
        if self._opnetTimeoutSeconds is not None and self._opnetTimeoutSeconds < opnetTimeout:
            opnetTimeout = self._opnetTimeoutSeconds
            holdBinds = False
        # Deliberately not shielded, unlike the Flow adapter's mutations: an
        # inject is one non-idempotent message, so a cancelled one (its client
        # gone) is an unknown outcome the client must already handle, and
        # there is no server-side state a cancellation could strand.
        try:
            response = await self._opnetStub.InjectMessageIntoLink(request, timeout=opnetTimeout)
        except TimeoutError as exc:
            # Before `OSError`: `TimeoutError` is one. The call was made, so
            # the message may have been accepted.
            if holdBinds:
                raise _heldToTheCeiling(keyed=keyed) from exc
            raise _opnetOutcomeUnknown("timeout") from exc
        except GRPCError as exc:
            # OpNet Manager ending the call at the deadline the gateway sent
            # it (the ceiling), as the client's own timeout would have.
            if (
                holdBinds
                and exc.status == Status.DEADLINE_EXCEEDED
                and self._wallClockMs() >= holdUnixMs - _CEILING_SLACK_MS
            ):
                raise _heldToTheCeiling(keyed=keyed) from exc
            raise _mapOpnetStatus(exc.status) from exc
        except (StreamTerminatedError, ProtocolError, OSError) as exc:
            raise _opnetUnavailable(type(exc).__name__) from exc

        if not response.result.ok:
            _LOG.info(
                "opnet manager refused an inject; the job is not accepting messages",
                attrs={"job_id": str(target.job_id)},
            )
            raise _failedPrecondition("job is not accepting messages")
        return traceId

    async def async_close(self) -> None:
        self._opnetChannel.close()

    def _isThisCluster(self, clusterId: str) -> bool:
        try:
            return uuid.UUID(clusterId) == self._clusterId
        except ValueError:
            return False


def _mapOpnetStatus(status: Status) -> ApiError:
    if status == Status.UNAVAILABLE:
        return _opnetUnavailable(f"Status.{status.name}")
    if status == Status.DEADLINE_EXCEEDED:
        return _opnetOutcomeUnknown(f"Status.{status.name}")
    _logFailure(f"Status.{status.name}")
    return ApiError(code="INTERNAL", message="internal error", http_status=500, retryable=False)


def _deadlinePassedBeforeSend(*, keyed: bool) -> ApiError:
    return ApiError(
        code="DEADLINE_EXCEEDED",
        message="the deadline passed before the message was sent",
        http_status=504,
        retryable=not keyed,
    )


def _heldToTheCeiling(*, keyed: bool) -> ApiError:
    """An inject still unanswered at the request ceiling, before any deadline (design §9).

    Keyed: 503 `UNAVAILABLE`, retryable -- the message is stored once, so a
    resend with the key is safe. Unkeyed: 504 `OUTCOME_UNKNOWN`, not retryable.
    """
    if not keyed:
        return _opnetOutcomeUnknown("request ceiling")
    _logFailure("request ceiling")
    return ApiError(
        code="UNAVAILABLE",
        message=(
            "opnet manager did not answer before the request's ceiling; the message may have "
            "been accepted; resending it with the same idempotency_key stores it once"
        ),
        http_status=503,
        retryable=True,
    )


def _opnetUnavailable(cause: str) -> ApiError:
    _logFailure(cause)
    return ApiError(
        code="UNAVAILABLE", message="opnet manager unavailable", http_status=503, retryable=True
    )


def _opnetOutcomeUnknown(cause: str) -> ApiError:
    _logFailure(cause)
    return outcomeUnknownError(
        "opnet manager did not answer in time; the message may have been accepted"
    )


def _logFailure(cause: str) -> None:
    # The kind of failure only: a transport error's text names the target.
    _LOG.warning(
        f"opnet manager call InjectMessageIntoLink failed: {cause}",
        attrs={"opnet_rpc": "InjectMessageIntoLink", "opnet_failure": cause},
    )
