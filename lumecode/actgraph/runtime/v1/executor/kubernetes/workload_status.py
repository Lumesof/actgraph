"""Maps observed Deployment and Pod state onto the executor status contract.

The mapping introduces no wire fields: every value it produces lands in a field
the executor API contract already defines. It exists because Flow Server's retry
decision differs per cause -- pending on scheduling should keep waiting, pending
on an image pull should fail fast after a bound, a restart loop should be reported
rather than retried, and a terminal container failure should not be retried at
all -- and none of that is expressible in a bare runtime status.

Deployment readiness here is a Kubernetes-level signal: the containers passed
their probes. It is deliberately *not* final Flow readiness. The OpNet heartbeat
remains the authority for whether an operator instance is participating in a job,
so nothing in this module should be read as "the operator is live".

There is no phase-entry timestamp, by decision rather than omission. A bound on
image pulling is timed by the polling caller, which already knows when it first
saw a phase and reason; `last_termination.finished_at` is the one timestamp, and
it exists because a termination is a past event the caller may never have polled.

Every accessor here tolerates absence. Pod status arrives partially populated all
the time -- no `status`, no container statuses, a container status with neither
`state` nor `last_state` -- and a mapper that raised on those would turn a normal
early-lifecycle read into a failed status poll.
"""

from __future__ import annotations

import datetime
from typing import Any, Iterable, Sequence

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_metrics import (
    KubernetesExecutorMetrics,
)
from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import WorkloadStatus

_WorkloadStatusDetail = (
    executor_control_service_pb2.GetStatusResponse.WorkloadStatusDetail
)

PHASE_PENDING = "Pending"
PHASE_RUNNING = "Running"
PHASE_SUCCEEDED = "Succeeded"
PHASE_FAILED = "Failed"

CONDITION_POD_SCHEDULED = "PodScheduled"
CONDITION_TRUE = "True"

# Container waiting reasons that mean the image will not arrive without
# intervention. Flow Server bounds these across consecutive polls.
IMAGE_PULL_FAILURE_REASONS = frozenset(
    (
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
        "ImageInspectError",
        "RegistryUnavailable",
    )
)

REASON_CONTAINERS_NOT_READY = "ContainersNotReady"
REASON_NO_POD_OBSERVED = "NoPodObserved"


def _getAttr(source: Any, name: str, default: Any = None) -> Any:
    if source is None:
        return default
    value = getattr(source, name, default)
    return default if value is None else value


def _findContainerStatus(
    statuses: Iterable[Any] | None,
    *,
    name: str,
) -> Any | None:
    if not statuses:
        return None
    for status in statuses:
        if getattr(status, "name", None) == name:
            return status
    return None


def _restartCount(containerStatus: Any | None) -> int:
    rawValue = _getAttr(containerStatus, "restart_count", 0)
    try:
        return int(rawValue)
    except (TypeError, ValueError):
        return 0


def _waitingReason(containerStatus: Any | None) -> str:
    waiting = _getAttr(_getAttr(containerStatus, "state"), "waiting")
    reason = _getAttr(waiting, "reason", "")
    return reason if isinstance(reason, str) else ""


def _terminatedState(containerStatus: Any | None) -> Any | None:
    """Prefer the last completed termination, falling back to the current one.

    `last_state.terminated` is the interesting one for a container that came back:
    it describes the run that ended. `state.terminated` is what a container that
    has not restarted carries.
    """
    lastTerminated = _getAttr(_getAttr(containerStatus, "last_state"), "terminated")
    if lastTerminated is not None:
        return lastTerminated
    return _getAttr(_getAttr(containerStatus, "state"), "terminated")


def _finishedAtSeconds(terminated: Any | None) -> float:
    finishedAt = _getAttr(terminated, "finished_at")
    if isinstance(finishedAt, datetime.datetime):
        return finishedAt.timestamp()
    return 0.0


def selectWorkloadPod(pods: Sequence[Any]) -> Any | None:
    """Pick the Pod that represents the workload.

    `replicas: 1` keeps the executor-to-Pod mapping unambiguous in steady state,
    but during a Recreate or an eviction two Pods can be visible at once. A Pod
    already carrying a deletion timestamp is the outgoing one, so a live Pod is
    preferred; among equals the newest wins, and the name breaks the remaining
    tie so the choice is deterministic across polls.
    """
    if not pods:
        return None

    def _sortKey(pod: Any) -> tuple[int, float, str]:
        metadata = _getAttr(pod, "metadata")
        beingDeleted = 1 if _getAttr(metadata, "deletion_timestamp") is not None else 0
        createdAt = _getAttr(metadata, "creation_timestamp")
        createdSeconds = (
            createdAt.timestamp() if isinstance(createdAt, datetime.datetime) else 0.0
        )
        name = _getAttr(metadata, "name", "")
        return (beingDeleted, -createdSeconds, name if isinstance(name, str) else "")

    return sorted(pods, key=_sortKey)[0]


def _extractSchedulingReason(pod: Any) -> str:
    """Why the Pod is not yet placed, for the pending case.

    Pending on capacity is a normal, expected, reportable state on a fixed
    operator pool with no leasing, so the reason is surfaced rather than folded
    into a generic timeout.
    """
    conditions = _getAttr(_getAttr(pod, "status"), "conditions") or []
    for condition in conditions:
        if _getAttr(condition, "type") != CONDITION_POD_SCHEDULED:
            continue
        if _getAttr(condition, "status") == CONDITION_TRUE:
            return ""
        reason = _getAttr(condition, "reason", "")
        message = _getAttr(condition, "message", "")
        if reason and message:
            return f"{reason}: {message}"
        return reason or message or ""
    return ""


def _deploymentSchedulingReason(deployment: Any) -> str:
    """Fall back to Deployment conditions when no Pod exists yet."""
    conditions = _getAttr(_getAttr(deployment, "status"), "conditions") or []
    for condition in conditions:
        if _getAttr(condition, "status") == CONDITION_TRUE:
            continue
        reason = _getAttr(condition, "reason", "")
        message = _getAttr(condition, "message", "")
        if reason or message:
            conditionType = _getAttr(condition, "type", "")
            joined = f"{reason}: {message}" if reason and message else reason or message
            return f"{conditionType}: {joined}" if conditionType else joined
    return ""


def isDeploymentReady(deployment: Any) -> bool:
    """Whether the Deployment reports at least one ready replica."""
    readyReplicas = _getAttr(_getAttr(deployment, "status"), "ready_replicas", 0)
    try:
        return int(readyReplicas) >= 1
    except (TypeError, ValueError):
        return False


def mapWorkloadStatus(
    *,
    deployment: Any,
    pods: Sequence[Any],
    metrics: KubernetesExecutorMetrics | None = None,
) -> WorkloadStatus:
    """Map a Deployment plus its selected Pods into a runtime status and detail."""
    detail = _WorkloadStatusDetail()
    pod = selectWorkloadPod(pods)

    if pod is None:
        detail.workload_reason = REASON_NO_POD_OBSERVED
        detail.scheduling_reason = _deploymentSchedulingReason(deployment)
        return WorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message="workload has no Pod yet",
            detail=detail,
        )

    podStatus = _getAttr(pod, "status")
    containerStatuses = _getAttr(podStatus, "container_statuses") or []
    # A native sidecar is an init container, so its status lives in
    # init_container_statuses rather than alongside the app containers.
    initContainerStatuses = _getAttr(podStatus, "init_container_statuses") or []
    operatorStatus = _findContainerStatus(
        containerStatuses,
        name=kubernetes_identity.OPERATOR_CONTAINER_NAME,
    )
    sidecarStatus = _findContainerStatus(
        initContainerStatuses,
        name=kubernetes_identity.SIDECAR_CONTAINER_NAME,
    )

    detail.operator_restart_count = _restartCount(operatorStatus)
    detail.sidecar_restart_count = _restartCount(sidecarStatus)
    phase = _getAttr(podStatus, "phase", "")
    detail.workload_phase = phase if isinstance(phase, str) else ""
    podReason = _getAttr(podStatus, "reason", "")
    waitingReason = _waitingReason(operatorStatus) or _waitingReason(sidecarStatus)
    detail.workload_reason = (
        waitingReason or (podReason if isinstance(podReason, str) else "")
    )
    detail.scheduling_reason = _extractSchedulingReason(pod)

    operatorTerminated = _terminatedState(operatorStatus)
    sidecarTerminated = _terminatedState(sidecarStatus)
    terminated = _selectMostRecentTermination(operatorTerminated, sidecarTerminated)
    if terminated is not None:
        _populateTerminationDetail(detail.last_termination, terminated)

    if metrics is not None:
        metrics.recordRestartCounts(
            operatorRestarts=detail.operator_restart_count,
            sidecarRestarts=detail.sidecar_restart_count,
        )
        if detail.workload_reason in IMAGE_PULL_FAILURE_REASONS:
            metrics.recordImagePullFailure()
        if detail.scheduling_reason:
            metrics.recordSchedulingPending()

    if phase == PHASE_PENDING:
        return WorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message=_buildPendingMessage(detail),
            detail=detail,
        )
    if phase == PHASE_RUNNING:
        if _allContainersReady(containerStatuses, initContainerStatuses):
            return WorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                message="workload containers are ready",
                detail=detail,
            )
        if not detail.workload_reason:
            detail.workload_reason = REASON_CONTAINERS_NOT_READY
        return WorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            message=f"workload running but not ready: {detail.workload_reason}",
            detail=detail,
        )
    if phase == PHASE_SUCCEEDED:
        return WorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_EXITED,
            message="workload Pod completed",
            detail=detail,
        )
    if phase == PHASE_FAILED:
        return WorkloadStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
            message=_buildFailureMessage(detail),
            detail=detail,
        )
    return WorkloadStatus(
        runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_UNKNOWN,
        message=f"workload Pod phase is not recognized: {phase!r}",
        detail=detail,
    )


def _allContainersReady(
    containerStatuses: Sequence[Any],
    initContainerStatuses: Sequence[Any],
) -> bool:
    if not containerStatuses:
        return False
    for status in containerStatuses:
        if _getAttr(status, "ready", False) is not True:
            return False
    # A native sidecar reports readiness like an app container; a plain init
    # container that has finished does not, so only sidecar entries that carry a
    # readiness field are consulted.
    for status in initContainerStatuses:
        if getattr(status, "ready", None) is False:
            return False
    return True


def _selectMostRecentTermination(first: Any | None, second: Any | None) -> Any | None:
    if first is None:
        return second
    if second is None:
        return first
    return first if _finishedAtSeconds(first) >= _finishedAtSeconds(second) else second


def _populateTerminationDetail(target: Any, terminated: Any) -> None:
    exitCode = _getAttr(terminated, "exit_code", 0)
    try:
        target.exit_code = int(exitCode)
    except (TypeError, ValueError):
        target.exit_code = 0
    reason = _getAttr(terminated, "reason", "")
    if isinstance(reason, str):
        target.reason = reason
    signal = _getAttr(terminated, "signal", 0)
    try:
        target.signal = int(signal)
    except (TypeError, ValueError):
        target.signal = 0
    finishedAt = _getAttr(terminated, "finished_at")
    if isinstance(finishedAt, datetime.datetime):
        target.finished_at.FromDatetime(finishedAt)


def _buildPendingMessage(detail: Any) -> str:
    if detail.scheduling_reason:
        return f"workload pending on scheduling: {detail.scheduling_reason}"
    if detail.workload_reason:
        return f"workload pending: {detail.workload_reason}"
    return "workload pending"


def _buildFailureMessage(detail: Any) -> str:
    if detail.HasField("last_termination"):
        termination = detail.last_termination
        return (
            "workload Pod failed "
            f"reason={termination.reason or detail.workload_reason} "
            f"exit_code={termination.exit_code}"
        )
    return f"workload Pod failed reason={detail.workload_reason}"
