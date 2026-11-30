"""Maps a sidecar process plus a Docker container onto the executor status contract.

The wire fields are the same ones the Kubernetes backend populates, and the
phase and reason *strings* are deliberately the same strings, because Flow
Server's retry taxonomy keys off them and a second vocabulary would give the two
backends different retry behavior for the same condition. They are restated here
rather than imported so this package depends on nothing under
`executor/kubernetes/`; `tests/local_workload_status_test.py` asserts every
shared constant equals its Kubernetes counterpart, so a rename cannot drift.

Two mappings carry the weight and neither is obvious:

1. **Sidecar exited with no destroy requested is `FAILED`, whatever the container
   is doing.** The sidecar is the operator's only transport. Reporting `RUNNING`
   because the container is up would leave the job hanging at readiness with
   nothing in any status naming the cause -- which is precisely the failure mode
   the Kubernetes design calls out for a silently unreachable OpNet target. The
   exit code and a tail of the sidecar log go into the message, because that is
   the one place a developer will look.
2. **A container that disappeared after having existed is `FAILED`, not
   recreated.** This is the direct analogue of `KubernetesTerminalWorkloadError`:
   somebody ran `docker rm` on a managed container, and resurrecting it would
   undo a deliberate human action. It requires remembering that the container
   existed once, which is why `hasObservedContainer` is a parameter rather than
   something inferred from the absence in front of us -- absence before the first
   create is an ordinary `PENDING`.

`scheduling_reason` is never populated. There is no scheduler on one machine, so
every value it could carry would be a fabrication, and a fabricated scheduling
reason routes Flow Server into `REASON_SCHEDULING_PENDING` and makes it wait for
a placement that will never happen.
"""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Any

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    DOCKER_ZERO_TIMESTAMP,
    ObservedContainer,
)

_WorkloadStatusDetail = (
    executor_control_service_pb2.GetStatusResponse.WorkloadStatusDetail
)

# --- Shared vocabulary ------------------------------------------------------
# Identical strings to `kubernetes/workload_status.py`. Pinned by test.
PHASE_PENDING = "Pending"
PHASE_RUNNING = "Running"
PHASE_SUCCEEDED = "Succeeded"
PHASE_FAILED = "Failed"

REASON_CONTAINERS_NOT_READY = "ContainersNotReady"
REASON_NO_POD_OBSERVED = "NoPodObserved"

#: Deliberately a member of `workload_status.IMAGE_PULL_FAILURE_REASONS`, so a
#: local pull failure is classified by Flow Server exactly as a cluster one: it
#: waits out the poll bound and then fails the job with IMAGE_PULL_FAILURE rather
#: than with a generic terminal error.
REASON_IMAGE_PULL_FAILURE = "ErrImagePull"

# --- Local-only reasons -----------------------------------------------------
# No Kubernetes counterpart exists for these, so they are new strings rather than
# borrowed ones. Flow Server does not branch on them; they appear in the message
# and in the detail for a human.
REASON_SIDECAR_EXITED = "SidecarExited"
REASON_CONTAINER_REMOVED = "ContainerRemoved"
REASON_OOM_KILLED = "OOMKilled"
REASON_CONTAINER_ERROR = "ContainerError"
REASON_CONTAINER_DEAD = "ContainerDead"
REASON_COMPLETED = "Completed"
REASON_CONTAINER_PAUSED = "ContainerPaused"

#: Exit codes above this encode a terminating signal as `128 + signum`. That is a
#: shell convention that Docker's own runtime happens to follow; Docker itself
#: reports no signal field, so the derived value is documented as a convention
#: rather than presented as a guarantee.
_SIGNAL_EXIT_CODE_BASE = 128


@dataclass(frozen=True)
class LocalWorkloadStatus:
    """A runtime status, a human-readable message, and the typed detail.

    Shaped like `kubernetes/workload_status.WorkloadStatus` because
    `ExecutorControlService` reads `runtimeStatus`, `message` and `detail` off
    whatever the executor returns.
    """

    runtimeStatus: int
    message: str
    detail: Any | None = None


@dataclass(frozen=True)
class SidecarObservation:
    """What the executor knows about its sidecar subprocess.

    A value rather than the `Popen` itself, so the mapper stays pure and a test
    can express "exited with 2, here is the log tail" without a process. `alive`
    is `None` when this process did not spawn the sidecar -- an Executor Control
    that restarted has an orphaned sidecar it cannot observe, and guessing would
    report a healthy job as failed.
    """

    alive: bool | None = None
    exitCode: int | None = None
    logTail: str = ""


def deriveSignalFromExitCode(exitCode: int) -> int:
    """`128 + signum` decoded back to `signum`, or 0.

    A convention, not a guarantee: Docker reports no signal on a container state,
    and a process is free to `exit(139)` of its own accord. It is populated
    anyway because a `SIGSEGV`-shaped exit is worth surfacing and the alternative
    is leaving the field at zero for every crash.
    """
    if exitCode > _SIGNAL_EXIT_CODE_BASE:
        return exitCode - _SIGNAL_EXIT_CODE_BASE
    return 0


def parseDockerTimestamp(rawValue: str) -> datetime.datetime | None:
    """Parse an RFC 3339 Docker timestamp, treating the zero value as unset.

    Docker returns `0001-01-01T00:00:00Z` for a container that has never
    finished, as a real string rather than an absent key. Passing that through
    would stamp every running workload with a termination time in the year 1.
    """
    normalized = (rawValue or "").strip()
    if not normalized or normalized == DOCKER_ZERO_TIMESTAMP:
        return None
    candidate = normalized
    if candidate.endswith("Z"):
        candidate = f"{candidate[:-1]}+00:00"
    # Docker emits nanosecond precision; `fromisoformat` accepts at most
    # microseconds, so the fractional part is truncated rather than rejected.
    if "." in candidate:
        head, _, tail = candidate.partition(".")
        digits = ""
        for character in tail:
            if character.isdigit():
                digits += character
            else:
                break
        remainder = tail[len(digits) :]
        candidate = f"{head}.{digits[:6]}{remainder}"
    try:
        return datetime.datetime.fromisoformat(candidate)
    except ValueError:
        return None


def _populateTermination(detail: Any, container: ObservedContainer) -> None:
    termination = detail.last_termination
    termination.exit_code = int(container.exitCode)
    termination.signal = deriveSignalFromExitCode(int(container.exitCode))
    if container.oomKilled:
        termination.reason = REASON_OOM_KILLED
    elif container.error.strip():
        termination.reason = REASON_CONTAINER_ERROR
    elif container.exitCode == 0:
        termination.reason = REASON_COMPLETED
    else:
        termination.reason = REASON_CONTAINER_ERROR
    finishedAt = parseDockerTimestamp(container.finishedAt)
    if finishedAt is not None:
        termination.finished_at.FromDatetime(finishedAt)


def _buildDetail(container: ObservedContainer | None) -> Any:
    detail = _WorkloadStatusDetail()
    if container is not None:
        detail.operator_restart_count = int(container.restartCount)
    # Always zero, and stated rather than left unset: this backend never restarts
    # the sidecar, so zero is a true statement about it. An unset field would be
    # indistinguishable from "not observed", which is what a reader would assume.
    detail.sidecar_restart_count = 0
    # scheduling_reason is left unset on purpose. See the module docstring.
    return detail


def mapLocalWorkloadStatus(
    *,
    container: ObservedContainer | None,
    sidecar: SidecarObservation,
    hasObservedContainer: bool,
    destroyRequested: bool = False,
    failureReason: str = "",
    failureMessage: str = "",
) -> LocalWorkloadStatus:
    """Map one observation of the pair onto a runtime status and detail.

    Ordering is the argument. An explicitly recorded launch failure wins, because
    the executor already knows the cause and no amount of container inspection
    will improve on it; a dead sidecar comes next, because nothing downstream of
    it can be healthy; only then does the container's own state decide.
    """
    detail = _buildDetail(container)

    if failureReason:
        detail.workload_phase = PHASE_PENDING
        detail.workload_reason = failureReason
        # PENDING, not FAILED, for the image-pull case specifically: Flow Server
        # classifies an image-pull reason only while the workload is
        # non-terminal, and it bounds the pull across consecutive polls before
        # failing the job. Reporting FAILED here would collapse into a generic
        # terminal-container failure and lose the cause.
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message=failureMessage or f"workload pending: {failureReason}",
            detail=detail,
        )

    if sidecar.alive is False and not destroyRequested:
        detail.workload_phase = PHASE_FAILED
        detail.workload_reason = REASON_SIDECAR_EXITED
        tail = f" sidecar_log_tail={sidecar.logTail!r}" if sidecar.logTail else ""
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
            message=(
                "the OpNet sidecar exited; the operator has no transport "
                f"exit_code={sidecar.exitCode}{tail}"
            ),
            detail=detail,
        )

    if container is None:
        if hasObservedContainer:
            detail.workload_phase = PHASE_FAILED
            detail.workload_reason = REASON_CONTAINER_REMOVED
            return LocalWorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                message=(
                    "the managed operator container was removed after it existed; "
                    "the job is failed and the container is not recreated"
                ),
                detail=detail,
            )
        detail.workload_phase = PHASE_PENDING
        detail.workload_reason = REASON_NO_POD_OBSERVED
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message="workload has no operator container yet",
            detail=detail,
        )

    status = (container.status or "").strip().lower()

    if status in ("created", "restarting"):
        detail.workload_phase = PHASE_PENDING
        detail.workload_reason = REASON_CONTAINERS_NOT_READY
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message=f"operator container is {status}",
            detail=detail,
        )

    if status == "paused":
        detail.workload_phase = PHASE_PENDING
        detail.workload_reason = REASON_CONTAINER_PAUSED
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message="operator container is paused",
            detail=detail,
        )

    if container.running or status == "running":
        detail.workload_phase = PHASE_RUNNING
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
            message="operator container is running",
            detail=detail,
        )

    if status in ("exited", "dead", "removing"):
        _populateTermination(detail, container)
        if container.oomKilled:
            detail.workload_phase = PHASE_FAILED
            detail.workload_reason = REASON_OOM_KILLED
            return LocalWorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                message=(
                    "operator container was OOM-killed "
                    f"exit_code={container.exitCode}"
                ),
                detail=detail,
            )
        if status == "dead":
            detail.workload_phase = PHASE_FAILED
            detail.workload_reason = REASON_CONTAINER_DEAD
            return LocalWorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                message=f"operator container is dead error={container.error!r}",
                detail=detail,
            )
        if container.exitCode == 0:
            detail.workload_phase = PHASE_SUCCEEDED
            detail.workload_reason = REASON_COMPLETED
            return LocalWorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_EXITED,
                message="operator container exited with status 0",
                detail=detail,
            )
        detail.workload_phase = PHASE_FAILED
        detail.workload_reason = REASON_CONTAINER_ERROR
        return LocalWorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
            message=(
                f"operator container failed exit_code={container.exitCode} "
                f"error={container.error!r}"
            ),
            detail=detail,
        )

    detail.workload_phase = ""
    detail.workload_reason = status
    return LocalWorkloadStatus(
        runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_UNKNOWN,
        message=f"operator container state is not recognized: {container.status!r}",
        detail=detail,
    )
