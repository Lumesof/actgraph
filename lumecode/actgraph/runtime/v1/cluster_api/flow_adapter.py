"""The gateway's Flow Server adapter (managed cluster API boundary design §8, §9, §10.1).

Every job route reaches Flow Server through one `FlowAdapter`, which wraps the
existing `FlowServerClient` and reimplements no lifecycle: each lifecycle
route is one Flow Server RPC (design §9). Submit, start, list, get, cancel
and delete map one to one onto `SubmitJob`, `StartJob`, `List`,
`GetJobStatus`, `CancelJob` and `DeleteJob`; the caller (the SDK, lumectl)
owns submit -> poll -> start. `async_getJobInjectionMetadata` (the inject and
sync adapters' once-per-job read) and `async_getJobIngressLinkRefByAppId` (the
sync adapter's check of which job holds an app id) are one RPC each too.

Deadlines are the caller's: every method takes `timeoutSeconds`, the bound
the route read from `X-Lumesof-Timeout-Ms` -- or, with no header, the request
ceiling of 90 s, so a lifecycle route always passes one (design §9) -- or,
for the two data-plane reads, the gateway's own bound on shared work. None,
which only the sync adapter's status sweep passes (it bounds the sweep
itself), imposes no bound here. A bound that expires is 504
`DEADLINE_EXCEEDED`, retryable.

A mutating RPC once sent (`SubmitJob`, `StartJob`, `CancelJob`, `DeleteJob`)
is never cancelled by the request that sent it. It runs as a task the adapter
owns and the request awaits it shielded, so the caller's bound -- or a client
that disconnects -- ends the request but not the RPC: its outcome is then
unknown to the caller, and the timeout's message says the call may still
complete. Cancelling a sent RPC resets its stream, which cancels Flow
Server's handler mid-admission or mid-launch: a cancelled `StartJob` keeps its
starter claim for Flow Server's whole start lease (180 s by default),
refusing every retry meanwhile. `async_close` lets those tasks finish, up to a
grace period, at shutdown.

`async_isReachable` is the readiness check: a cheap `List`, under the
gateway's own readiness bound.

`mapFlowError` is the one translation from a Flow Server failure to §9's
envelope. Flow Server's own message is passed through for refusals (4xx);
outages and internal failures get a fixed message. Neither a target, a token
nor a DAG ever reaches a message or a log record here: the client's transport
and configuration errors carry the target, so only their kind is used.
"""

from __future__ import annotations

import asyncio
from http import HTTPStatus
import uuid

from grpclib.exceptions import ProtocolError, StreamTerminatedError

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import (
    FlowServerClient,
    FlowServerClientConfigError,
    FlowServerClientRpcError,
    FlowServerClientTransportError,
)

__all__ = [
    "DEFAULT_CLOSE_GRACE_SECONDS",
    "FLOW_ERRORS",
    "FlowAdapter",
    "jobStatusName",
    "mapFlowError",
]

#: Everything `FlowServerClient` raises for a failed call.
FLOW_ERRORS = (
    FlowServerClientRpcError,
    FlowServerClientTransportError,
    FlowServerClientConfigError,
)

_LOG = lumesof_logging.getLogger(__name__)

#: A Flow Server refusal, by gRPC status: HTTP status, envelope code, retryable.
#: Its message is Flow Server's own.
_REFUSALS: dict[str, tuple[int, str, bool]] = {
    "Status.INVALID_ARGUMENT": (400, "INVALID_ARGUMENT", False),
    "Status.UNAUTHENTICATED": (401, "UNAUTHENTICATED", False),
    "Status.PERMISSION_DENIED": (403, "PERMISSION_DENIED", False),
    "Status.NOT_FOUND": (404, "NOT_FOUND", False),
    # §9: conflicts are one consistent precondition response.
    "Status.FAILED_PRECONDITION": (409, "FAILED_PRECONDITION", False),
    "Status.ALREADY_EXISTS": (409, "FAILED_PRECONDITION", False),
    "Status.ABORTED": (409, "FAILED_PRECONDITION", False),
    "Status.RESOURCE_EXHAUSTED": (429, "RESOURCE_EXHAUSTED", True),
}
_UNAVAILABLE = "Status.UNAVAILABLE"
_DEADLINE_EXCEEDED = "Status.DEADLINE_EXCEEDED"

#: Flow Server's convention for a refusal that is transient: a
#: `FAILED_PRECONDITION` whose message ends with this (for example "a job is
#: being admitted under capability token ... and is not persisted yet; retry",
#: or an app id whose previous job is still finishing). Every other
#: `FAILED_PRECONDITION` is final.
_RETRY_SUFFIX = "; retry"
_FAILED_PRECONDITION = "Status.FAILED_PRECONDITION"

#: How long `async_close` waits for mutating RPCs still in flight, unless the
#: adapter is given another `closeGraceSeconds`.
DEFAULT_CLOSE_GRACE_SECONDS = 30.0
#: How long the readiness `List` may take before the gateway reports not ready.
_READINESS_TIMEOUT_SECONDS = 2.0

_STATUS_PREFIX = "JOB_STATUS_"


def jobStatusName(status: int) -> str:
    """`JOB_STATUS_STARTED` as `STARTED`; a value this build does not know is `UNKNOWN`."""
    try:
        name = flow_server_pb2.JobStatus.Name(status)
    except ValueError:
        return "UNKNOWN"
    return name.removeprefix(_STATUS_PREFIX)


def _flowMessage(message: str, httpStatus: int) -> str:
    # `FlowServerClient` renders a status with no detail as the string "None".
    cleaned = (message or "").strip()
    if not cleaned or cleaned == "None":
        return HTTPStatus(httpStatus).phrase.lower()
    return cleaned


def mapFlowError(error: BaseException) -> ApiError:
    """The §9 envelope for a failed Flow Server call."""
    if isinstance(error, FlowServerClientRpcError):
        refusal = _REFUSALS.get(error.status)
        if refusal is not None:
            httpStatus, code, retryable = refusal
            if error.status == _FAILED_PRECONDITION and _isFlowRetryRefusal(error.message):
                retryable = True
            return ApiError(
                code=code,
                message=_flowMessage(error.message, httpStatus),
                http_status=httpStatus,
                retryable=retryable,
            )
        if error.status == _UNAVAILABLE:
            return _unavailable(error.rpcName, error.status)
        if error.status == _DEADLINE_EXCEEDED:
            _logFailure(error.rpcName, error.status)
            return ApiError(
                code="DEADLINE_EXCEEDED",
                message="flow server deadline exceeded",
                http_status=504,
                retryable=True,
            )
        _logFailure(error.rpcName, error.status)
        return _internal()
    if isinstance(error, FlowServerClientTransportError):
        return _unavailable(error.rpcName, "transport")
    # `FlowServerClientConfigError` (its target would not parse) and anything
    # else: the gateway's fault, not the caller's.
    _logFailure("", type(error).__name__)
    return _internal()


def _isFlowRetryRefusal(message: str | None) -> bool:
    return (message or "").rstrip().endswith(_RETRY_SUFFIX)


def _unavailable(rpcName: str, cause: str) -> ApiError:
    _logFailure(rpcName, cause)
    return ApiError(
        code="UNAVAILABLE",
        message="flow server unavailable",
        http_status=503,
        retryable=True,
    )


def _internal() -> ApiError:
    return ApiError(code="INTERNAL", message="internal error", http_status=500, retryable=False)


def _logFailure(rpcName: str, cause: str) -> None:
    # The RPC and the kind of failure only: a transport or configuration
    # error's text names the target, and Flow Server's message may echo the
    # request.
    _LOG.warning(
        f"flow server call {rpcName or '<none>'} failed: {cause}",
        attrs={"flow_rpc": rpcName, "flow_failure": cause},
    )


class FlowAdapter:
    def __init__(
        self,
        *,
        client: FlowServerClient,
        clusterId: uuid.UUID,
        closeGraceSeconds: float = DEFAULT_CLOSE_GRACE_SECONDS,
    ) -> None:
        self._client = client
        self._clusterId = clusterId
        self._closeGraceSeconds = closeGraceSeconds
        #: Mutating RPCs in flight, each awaited shielded by the request that
        #: sent it; a task leaves the set when it finishes.
        self._backgroundRpcs: set[asyncio.Task] = set()

    @property
    def clusterId(self) -> uuid.UUID:
        return self._clusterId

    async def async_submitJob(
        self, request: flow_server_pb2.SubmitJobRequest, *, timeoutSeconds: float | None
    ) -> flow_server_pb2.SubmitJobResponse:
        """`SubmitJob`, once; `ApiError` on any failure.

        `request.cluster_id` is overwritten with this gateway's cluster, and
        `serialized_dag` is sent exactly as given: the capability token's
        submission hash covers those bytes. An identical retry is answered by
        Flow Server with the job the token already produced.
        """
        request.cluster_id = str(self._clusterId)
        return await self._async_boundedCall(
            "SubmitJob",
            self._client.async_submitJob,
            request,
            mutating=True,
            timeoutSeconds=timeoutSeconds,
        )

    async def async_startJob(
        self,
        jobId: uuid.UUID,
        *,
        debugHoldSeconds: int | None,
        enableDebug: bool,
        timeoutSeconds: float | None,
    ) -> flow_server_pb2.StartJobResponse:
        """`StartJob`; `debug_hold_seconds` is set only when `debugHoldSeconds` is not None."""
        request = flow_server_pb2.StartJobRequest(job_id=str(jobId), enable_debug=enableDebug)
        if debugHoldSeconds is not None:
            request.debug_hold_seconds = debugHoldSeconds
        return await self._async_boundedCall(
            "StartJob",
            self._client.async_startJob,
            request,
            mutating=True,
            timeoutSeconds=timeoutSeconds,
        )

    async def async_listJobs(
        self, *, includeTerminal: bool, timeoutSeconds: float | None
    ) -> flow_server_pb2.ListResponse:
        return await self._async_boundedCall(
            "List",
            self._client.async_listJobs,
            flow_server_pb2.ListRequest(include_terminal=includeTerminal),
            timeoutSeconds=timeoutSeconds,
        )

    async def async_getJobStatus(
        self, jobId: uuid.UUID, *, timeoutSeconds: float | None
    ) -> flow_server_pb2.GetJobStatusResponse:
        return await self._async_boundedCall(
            "GetJobStatus",
            self._client.async_getJobStatus,
            flow_server_pb2.GetJobStatusRequest(job_id=str(jobId)),
            timeoutSeconds=timeoutSeconds,
        )

    async def async_cancelJob(
        self, jobId: uuid.UUID, *, reason: str, timeoutSeconds: float | None
    ) -> flow_server_pb2.CancelJobResponse:
        return await self._async_boundedCall(
            "CancelJob",
            self._client.async_cancelJob,
            flow_server_pb2.CancelJobRequest(job_id=str(jobId), reason=reason),
            mutating=True,
            timeoutSeconds=timeoutSeconds,
        )

    async def async_deleteJob(
        self, jobId: uuid.UUID, *, timeoutSeconds: float | None
    ) -> flow_server_pb2.DeleteJobResponse:
        """`DeleteJob`; Flow Server refuses a job that is not terminal (`FAILED_PRECONDITION`)."""
        return await self._async_boundedCall(
            "DeleteJob",
            self._client.async_deleteJob,
            flow_server_pb2.DeleteJobRequest(job_id=str(jobId)),
            mutating=True,
            timeoutSeconds=timeoutSeconds,
        )

    async def async_getJobInjectionMetadata(
        self, jobId: uuid.UUID, *, timeoutSeconds: float | None = None
    ) -> flow_server_pb2.GetJobInjectionMetadataResponse:
        return await self._async_boundedCall(
            "GetJobInjectionMetadata",
            self._client.async_getJobInjectionMetadata,
            flow_server_pb2.GetJobInjectionMetadataRequest(job_id=str(jobId)),
            timeoutSeconds=timeoutSeconds,
        )

    async def async_getJobIngressLinkRefByAppId(
        self, appId: str, *, timeoutSeconds: float | None = None
    ) -> flow_server_pb2.GetJobIngressLinkRefByAppIdResponse:
        """The newest non-terminal job holding `appId`, and its sync ingress handles."""
        return await self._async_boundedCall(
            "GetJobIngressLinkRefByAppId",
            self._client.async_getJobIngressLinkRefByAppId,
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id=appId),
            timeoutSeconds=timeoutSeconds,
        )

    async def async_isReachable(self) -> bool:
        """Whether Flow Server answers a `List` within the readiness bound."""
        try:
            async with asyncio.timeout(_READINESS_TIMEOUT_SECONDS):
                await self._async_call(
                    "List",
                    self._client.async_listJobs,
                    flow_server_pb2.ListRequest(include_terminal=False),
                )
        except TimeoutError:
            _logFailure("List", "readiness timeout")
            return False
        except FLOW_ERRORS as exc:
            # Mapped only for its log line, which names no target.
            mapFlowError(exc)
            return False
        return True

    async def async_close(self, graceSeconds: float | None = None) -> None:
        """Wait up to `graceSeconds` for mutating RPCs in flight, then cancel the rest.

        `graceSeconds` defaults to the adapter's `closeGraceSeconds`.
        """
        if graceSeconds is None:
            graceSeconds = self._closeGraceSeconds
        pending = set(self._backgroundRpcs)
        if not pending:
            return
        _LOG.info(
            f"waiting up to {graceSeconds:g}s for {len(pending)} flow server call(s) in flight",
            attrs={"flow_rpcs_in_flight": len(pending)},
        )
        _, pending = await asyncio.wait(pending, timeout=graceSeconds)
        if not pending:
            return
        _LOG.warning(
            f"cancelling {len(pending)} flow server call(s) still in flight after {graceSeconds:g}s",
            attrs={"flow_rpcs_cancelled": len(pending)},
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    async def _async_callShielded(self, rpcName: str, method, request):
        """`_async_call`, run as an adapter-owned task the caller cannot cancel.

        Cancelling the caller (its bound expiring, its client disconnecting)
        cancels only its wait; the RPC runs to completion.
        """
        task = asyncio.create_task(
            self._async_call(rpcName, method, request), name=f"flow-server-{rpcName}"
        )
        self._backgroundRpcs.add(task)
        task.add_done_callback(self._forgetBackgroundRpc)
        return await asyncio.shield(task)

    def _forgetBackgroundRpc(self, task: asyncio.Task) -> None:
        self._backgroundRpcs.discard(task)
        # Retrieved so a call that fails after its request has gone is not
        # reported as "exception was never retrieved"; a request still
        # waiting gets the same exception from `shield`.
        if not task.cancelled():
            task.exception()

    async def _async_boundedCall(
        self,
        rpcName: str,
        method,
        request,
        *,
        timeoutSeconds: float | None,
        mutating: bool = False,
    ):
        """One RPC, bounded by `timeoutSeconds` (None: no gateway bound)."""
        call = self._async_callShielded if mutating else self._async_call
        try:
            if timeoutSeconds is None:
                return await call(rpcName, method, request)
            async with asyncio.timeout(timeoutSeconds):
                return await call(rpcName, method, request)
        except TimeoutError as exc:
            if mutating:
                # The RPC was sent and goes on running: its outcome is unknown.
                _logFailure(rpcName, "caller deadline")
                raise ApiError(
                    code="DEADLINE_EXCEEDED",
                    message=(
                        f"flow server did not answer {rpcName} within the caller's deadline; "
                        "the call was sent and may still complete"
                    ),
                    http_status=504,
                    retryable=True,
                ) from exc
            raise mapFlowError(
                FlowServerClientRpcError(rpcName=rpcName, status=_DEADLINE_EXCEEDED, message="")
            ) from exc
        except FLOW_ERRORS as exc:
            raise mapFlowError(exc) from exc

    @staticmethod
    async def _async_call(rpcName: str, method, request):
        """`method(request)`, with a connection lost mid-call as a transport error.

        `FlowServerClient` turns an `OSError` into a transport error, but a
        Flow Server that goes away after the connection was made surfaces as
        grpclib's own stream or protocol error.
        """
        try:
            return await method(request)
        except (StreamTerminatedError, ProtocolError) as exc:
            raise FlowServerClientTransportError(
                rpcName=rpcName, target="", message=type(exc).__name__
            ) from exc

