from __future__ import annotations

import argparse
import asyncio
import dataclasses
import math
import time
import uuid
from collections.abc import Awaitable
from typing import TYPE_CHECKING, Callable

from google.protobuf import json_format

from lumecode.actgraph.lumectl.core.cluster_api_client import (
    OUTCOME_UNKNOWN_ERROR_CODE,
    _clusterApiErrorDetails,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2

if TYPE_CHECKING:
    from lumesof.actgraph import Client, JobInfo

_DEFAULT_POLL_INTERVAL_SECONDS = 2.0
_SUBMIT_WAIT_TIMEOUT_SECONDS = 60.0
_CANCEL_DELETE_WAIT_TIMEOUT_SECONDS = 60.0
#: The bound every `:start` lumectl sends carries (`X-Lumesof-Timeout-Ms`), and
#: every other request of `jobs submit` and `jobs start`, unless
#: `--request-timeout` is shorter. Under Cloudflare's 100 s origin response
#: limit, with the SDK's 15 s answer margin, so the cluster API's own bound
#: answers first, with its retryable 504 `DEADLINE_EXCEEDED`, rather than the
#: edge with a 524 it reports as an unreachable cluster.
START_REQUEST_TIMEOUT_SECONDS = 80.0
#: How long `jobs submit` and `jobs start` follow a start whose outcome is
#: unknown by the job's status, from that start's answer: 10 minutes. The first
#: job on a fresh managed cluster reached `STARTED` about 5 minutes after its
#: start (node scale-up, image pulls; staging, 2026-11-29), past the 180 s of
#: Flow Server's start lease (`cluster_api/flow_adapter.py`'s docstring) this
#: window used to allow.
START_FOLLOW_SECONDS = 600.0
_DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
_OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"
#: The hold `--enable-debug` asks for: one hour (boundary design §9.2).
_ENABLE_DEBUG_HOLD_SECONDS = 3600
#: lumectl's status names are Flow Server's enum names; the cluster API answers
#: them without this prefix (`STARTED`), and lumectl prints them with it, as it
#: always has, so scripts reading `status` keep working.
_STATUS_PREFIX = "JOB_STATUS_"
#: lumectl's job type names, as Flow Server stores them; the SDK answers
#: `sync` / `async`.
_JOB_TYPE_NAMES = {"sync": "SYNCHRONOUS", "async": "ASYNCHRONOUS"}


@dataclasses.dataclass(frozen=True)
class PollClock:
    """The time a polling loop reads (`monotonic`) and waits on (`sleep`).

    The defaults are real time, what every command runs on. A test passes a
    clock whose `sleep` moves its `monotonic`, so a loop's polls within its
    window are a fixed number, however slow each request is.
    """

    monotonic: Callable[[], float] = time.monotonic
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep


#: Real time: the clock of every polling loop a command runs.
REAL_POLL_CLOCK = PollClock()

_SUBMIT_SKIP_START_STATUSES = {
    "JOB_STATUS_STARTED",
    "JOB_STATUS_CANCEL_PENDING",
    "JOB_STATUS_FINISHED",
    "JOB_STATUS_FAILED",
    "JOB_STATUS_CANCELLED",
}

#: The statuses a job has before its start has taken effect.
_NOT_YET_STARTED_STATUSES = frozenset(
    {"JOB_STATUS_SUBMITTED", "JOB_STATUS_CREATED", "JOB_STATUS_READY"}
)
#: The statuses a followed start succeeds with: a job finishes only after it
#: started, so a short job that already finished is a start that took.
_STARTED_STATUSES = frozenset({"JOB_STATUS_STARTED", "JOB_STATUS_FINISHED"})

_TERMINAL_STATUSES = {
    "JOB_STATUS_FINISHED",
    "JOB_STATUS_FAILED",
    "JOB_STATUS_CANCELLED",
}

# The control-plane Deployments `jobs logs` tails. `collectKubectlLogSnapshot`
# runs kubectl with `check=True`, so naming a Deployment that does not exist
# fails the whole command rather than yielding an empty section.
_JOB_LOG_SOURCE_TO_RESOURCE = {
    "flow-server": "deploy/flow-server",
    "executor-control": "deploy/executor-control",
}

def _parseJobId(jobId: str) -> str:
    try:
        parsed = uuid.UUID(jobId)
    except (ValueError, AttributeError, TypeError) as exc:
        raise makeError(
            ErrorType.validation,
            message="job-id must be a valid UUID.",
            details={"jobId": jobId},
        ) from exc
    return str(parsed)


def _readDagFromFile(dagFile: str) -> dag_pb2.Dag:
    try:
        with open(dagFile, "r", encoding="utf-8") as handle:
            payload = handle.read()
    except OSError as exc:
        raise makeError(
            ErrorType.validation,
            message=f"Unable to read DAG file: {dagFile}",
            details={"dagFile": dagFile},
        ) from exc

    dag = dag_pb2.Dag()
    try:
        json_format.Parse(payload, dag)
    except json_format.ParseError as exc:
        raise makeError(
            ErrorType.validation,
            message=f"Malformed DAG JSON in file: {dagFile}",
            details={"dagFile": dagFile},
        ) from exc
    return dag


def _validateDag(dag: dag_pb2.Dag) -> None:
    if len(dag.operators) == 0:
        raise makeError(
            ErrorType.validation,
            message="DAG must contain at least one operator.",
            details={"validationError": "no operators defined"},
        )
    for op in dag.operators:
        policy = op.instance_policy
        if policy.num_max_instances > 0 and policy.num_max_instances != policy.num_min_instances:
            raise makeError(
                ErrorType.validation,
                message=f"Operator '{op.name}': numMinInstances and numMaxInstances must be equal.",
                details={
                    "validationError": (
                        f"operator '{op.name}': "
                        f"numMinInstances={policy.num_min_instances} != "
                        f"numMaxInstances={policy.num_max_instances}"
                    ),
                },
            )


def _statusName(status: str) -> str:
    """lumectl's name for a status the cluster API answered, e.g. `JOB_STATUS_STARTED`."""
    name = (status or "").strip().upper()
    if not name or name.startswith(_STATUS_PREFIX):
        return name
    return f"{_STATUS_PREFIX}{name}"


def _isTerminal(statusName: str) -> bool:
    return statusName in _TERMINAL_STATUSES


def _buildJobPayload(info: "JobInfo") -> dict[str, str]:
    """One job as `jobs list` reports it.

    The cluster API does not report a job's controller, substrate or injector
    link, so `controllerId`, `substrate` and `injectorLinkRef` are no longer
    columns.
    """
    return {
        "jobId": info.jobId,
        "status": _statusName(info.status),
        "owner": info.owner,
        "appId": info.appId,
        "jobType": _JOB_TYPE_NAMES.get(info.jobType, info.jobType),
        "createdAt": info.createdAt or "",
        "updatedAt": info.updatedAt or "",
    }


def _buildJobListMessage(
    *,
    jobs: list[dict[str, str]],
    includeTerminal: bool,
) -> str:
    activeCount = sum(1 for job in jobs if not _isTerminal(job["status"]))
    totalCount = len(jobs)
    if includeTerminal:
        lines = [f"Listed {totalCount} jobs ({activeCount} active jobs)."]
    else:
        lines = [f"Listed {totalCount} active jobs."]
    for job in jobs:
        jobId = job["jobId"]
        status = job["status"]
        owner = job["owner"]
        appId = job["appId"]
        jobType = job["jobType"]
        lines.append(f"{jobId} status={status} owner={owner} app_id={appId} type={jobType}")
    lines.append("For inspection, run lumectl jobs status --job-id <job-id>")
    return "\n".join(lines)


def _conditionMet(waitFor: str, statusName: str) -> bool:
    if waitFor == "terminal":
        return _isTerminal(statusName)
    if waitFor == "finished":
        return statusName == "JOB_STATUS_FINISHED"
    if waitFor == "failed":
        return statusName == "JOB_STATUS_FAILED"
    if waitFor == "cancelled":
        return statusName == "JOB_STATUS_CANCELLED"
    if waitFor == "created":
        return statusName in {
            "JOB_STATUS_CREATED",
            "JOB_STATUS_READY",
            "JOB_STATUS_STARTED",
            "JOB_STATUS_CANCEL_PENDING",
            "JOB_STATUS_FINISHED",
            "JOB_STATUS_FAILED",
            "JOB_STATUS_CANCELLED",
        }
    if waitFor == "started":
        return statusName in {
            "JOB_STATUS_STARTED",
            "JOB_STATUS_CANCEL_PENDING",
            "JOB_STATUS_FINISHED",
            "JOB_STATUS_FAILED",
            "JOB_STATUS_CANCELLED",
        }
    return False


def _jobLogFilterTokens(*, jobId: str, appId: str) -> list[str]:
    """The strings a log line must contain one of to be about the job.

    Pre-gateway this also took the job's controller id; the cluster API does
    not report it, so it is neither shown nor matched.
    """
    tokens = [jobId.strip(), appId.strip()]
    return [token for token in dict.fromkeys(tokens) if token]


def _buildJobLogsMessage(
    *,
    jobId: str,
    statusName: str,
    snapshots: list,
) -> str:
    lines = [f"Collected log snapshot for job {jobId} (status={statusName})."]
    for snapshot in snapshots:
        lines.append(f"== {snapshot.component} ({snapshot.resourceRef}) ==")
        lines.append(snapshot.logs.rstrip() or "(no matching log lines)")
    return "\n".join(lines)


def _defaultPollIntervalSeconds() -> float:
    return _DEFAULT_POLL_INTERVAL_SECONDS


def _submitWaitTimeoutSeconds() -> float:
    return _SUBMIT_WAIT_TIMEOUT_SECONDS


def _cancelDeleteWaitTimeoutSeconds() -> float:
    return _CANCEL_DELETE_WAIT_TIMEOUT_SECONDS


def _submitSkipStartStatuses() -> set[str]:
    return set(_SUBMIT_SKIP_START_STATUSES)


def _jobLogSourceToResource() -> dict[str, str]:
    return dict(_JOB_LOG_SOURCE_TO_RESOURCE)


def _positiveSeconds(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a number of seconds: {value!r}") from exc
    if seconds <= 0:
        raise argparse.ArgumentTypeError(f"must be > 0 seconds, got {value!r}")
    return seconds


def _nonNegativeSeconds(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a number of seconds: {value!r}") from exc
    if not math.isfinite(seconds):
        raise argparse.ArgumentTypeError(f"must be a finite number of seconds, got {value!r}")
    if seconds < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0 seconds, got {value!r}")
    return seconds


def _nonNegativeInt(value: str) -> int:
    try:
        seconds = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a whole number of seconds: {value!r}") from exc
    if seconds < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {value!r}")
    return seconds


def addRequestTimeoutArgument(
    parser: argparse.ArgumentParser, *, boundSeconds: float | None = None
) -> None:
    """`--request-timeout <seconds>`: the deadline of each cluster API lifecycle request.

    Sent as `X-Lumesof-Timeout-Ms` on every lifecycle request the command
    makes, never more than the cluster API's 90 s request ceiling (the SDK
    holds each request to it); absent, the ceiling -- unless the command
    bounds its requests at `boundSeconds` (a command that sends a start,
    `_startRequestTimeoutSeconds`), which the help then names.
    """
    if boundSeconds is None:
        default = "Default and maximum: 90, the cluster API's request ceiling."
    else:
        default = f"Default and maximum: {boundSeconds:g}."
    parser.add_argument(
        "--request-timeout",
        type=_positiveSeconds,
        default=None,
        help=(
            "Deadline in seconds for each cluster API request this command makes, sent "
            f"as X-Lumesof-Timeout-Ms. {default}"
        ),
    )


def addDebugHoldArguments(parser: argparse.ArgumentParser) -> None:
    """`--debug-hold <seconds>` or `--enable-debug` (a 3600 s hold), never both."""
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--debug-hold",
        type=_nonNegativeInt,
        default=None,
        help=(
            "Hold a failed job's resources for this many seconds after it stops; 0 holds "
            "them until lumectl jobs delete."
        ),
    )
    group.add_argument(
        "--enable-debug",
        action="store_true",
        help=f"Same as --debug-hold {_ENABLE_DEBUG_HOLD_SECONDS}.",
    )


def _debugHoldSeconds(args: argparse.Namespace) -> int | None:
    """The start's debug hold from `--debug-hold` / `--enable-debug`; None for none."""
    if getattr(args, "enable_debug", False):
        return _ENABLE_DEBUG_HOLD_SECONDS
    return getattr(args, "debug_hold", None)


def _requestTimeoutSeconds(args: argparse.Namespace) -> float | None:
    return getattr(args, "request_timeout", None)


def _startRequestTimeoutSeconds(args: argparse.Namespace) -> float:
    """The per-request bound of a command that sends a start: `--request-timeout`
    when it is shorter, else `START_REQUEST_TIMEOUT_SECONDS`."""
    requested = _requestTimeoutSeconds(args)
    if requested is None:
        return START_REQUEST_TIMEOUT_SECONDS
    return min(float(requested), START_REQUEST_TIMEOUT_SECONDS)


def _isStartOutcomeUnknown(exc: BaseException) -> bool:
    """Whether a start's failure leaves open that the job was started.

    The SDK's `SyncCallOutcomeUnknownError` (the exchange broke after the
    start was sent, a proxy's server error, or the gateway's 504
    `OUTCOME_UNKNOWN`), or the gateway's 504 `DEADLINE_EXCEEDED` (its bound
    ran out while Flow Server acted on the start). The job's status, read
    next, says whether it started. The SDK's `CLUSTER_NOT_REACHABLE` is not:
    nothing was sent, so the job was not started, and the start fails as the
    cluster being unreachable.
    """
    from lumesof.actgraph import ClusterApiError, SyncCallOutcomeUnknownError

    if isinstance(exc, SyncCallOutcomeUnknownError):
        return True
    if not isinstance(exc, ClusterApiError):
        return False
    return exc.code in (_OUTCOME_UNKNOWN, _DEADLINE_EXCEEDED)


async def async_followStart(
    client: "Client",
    *,
    jobId: str,
    pollIntervalSeconds: float,
    followSeconds: float = START_FOLLOW_SECONDS,
    onStatus: Callable[[str], None] | None = None,
    clock: PollClock = REAL_POLL_CLOCK,
) -> str:
    """Follow a start whose outcome is unknown by the job's status; the status once it is `STARTED` or `FINISHED`.

    No start is sent: one may still be in flight. The status is read now and
    every `pollIntervalSeconds` while the job is `SUBMITTED`, `CREATED` or
    `READY`, for up to `followSeconds` from the call (the start's answer).
    `onStatus` sees each status read. `clock` is the time the window is
    measured and the polls are spaced on.

    Raises:
        LumeCliError: `precondition.error` (exit 15, `details` `jobId` and
            `status`) for any status other than those, `STARTED` and
            `FINISHED` (a job finishes only after it started) -- the job
            `FAILED`, `CANCELLED`, `CANCEL_PENDING` or one lumectl does not
            know; `timeout.error` (exit 13, `details`
            `jobId` and `lastStatus`) for a job still not started at the end
            of the window; `dependency.outcome_unknown` (exit 12) for a status
            read that fails, since the start's outcome is then still unknown.
    """
    answeredAt = clock.monotonic()
    while True:
        statusName = _statusName((await _async_readFollowedStatus(client, jobId=jobId)).status)
        if onStatus is not None:
            onStatus(statusName)
        if statusName in _STARTED_STATUSES:
            return statusName
        if statusName not in _NOT_YET_STARTED_STATUSES:
            shown = statusName.removeprefix(_STATUS_PREFIX) or "UNSPECIFIED"
            raise makeError(
                ErrorType.precondition,
                message=f"Job {jobId} is {shown} after its start, not STARTED.",
                details={"jobId": jobId, "status": statusName},
            )
        if (clock.monotonic() - answeredAt) >= followSeconds:
            raise makeError(
                ErrorType.timeout,
                message=f"Timed out waiting for job {jobId} to start; the start may still complete.",
                details={"jobId": jobId, "lastStatus": statusName},
            )
        await clock.sleep(pollIntervalSeconds)


async def _async_readFollowedStatus(client: "Client", *, jobId: str):
    """One status read of a followed start; a failed read leaves the start's outcome unknown."""
    from lumesof.actgraph import ClusterApiError, JobResolutionError

    try:
        return await client.async_getJobStatus(jobId=jobId)
    except (ClusterApiError, JobResolutionError) as exc:
        cause = str(exc) or type(exc).__name__
        details = {"jobId": jobId}
        if isinstance(exc, ClusterApiError):
            details.update(_clusterApiErrorDetails(exc))
        # Whatever answered the read may call it retryable; the start's outcome is still open.
        details["retryable"] = False
        raise LumeCliError(
            code=OUTCOME_UNKNOWN_ERROR_CODE,
            message=(
                f"The start of job {jobId} was sent and its outcome is unknown: {cause}. "
                f"`lumectl jobs status` shows it; running the start again is safe."
            ),
            exitCode=ErrorType.dependency.exitCode,
            details=details,
        ) from exc
