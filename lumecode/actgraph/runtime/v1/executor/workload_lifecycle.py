"""The workload lifecycle vocabulary, shared by every executor backend.

`ExecutorControlService` drives a backend through three calls --
`async_launchWorkload`, `async_getWorkloadStatus`, `async_destroyWorkload` --
and the types those calls exchange are what this module holds: the durable
identity a workload is addressed by, the reconciliation snapshot read back from
`ExecutorMetadata`, the writer that persists the state transitions, and the two
outcome records plus the status record the calls return.

These types used to live in `executor/kubernetes/`, from the period when
Kubernetes was the only backend that spoke this contract. That was already the
wrong home once the local development backend consumed the same
`OperatorWorkload`: it could not import them without acquiring the `kubernetes`
wheel, so it carried structural look-alikes instead, and the two definitions
could drift silently -- a field renamed on one side would surface as an
`AttributeError` on a launch path rather than as a failed build. One definition
in a backend-neutral module removes that possibility.

Nothing here knows about Kubernetes, Docker, or subprocesses. `namespace` and
`deploymentName` on `ReconcileSnapshot` and `LaunchOutcome` are deliberately
generic slots for "where the resource lives" and "what it is called": the
Kubernetes backend puts a namespace and a Deployment name in them, and the local
backend puts its namespace sentinel and the container name, so one log format
and one persisted row serve both.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2


class ReconcileStateWriter(Protocol):
    """Persists the reconciliation state transitions the design requires.

    The executor cannot write `ExecutorMetadata` itself -- the control service
    owns the database session -- but the *ordering* of these writes relative to
    the side effects is the whole recovery argument, so the ordering lives in the
    executor and only the persistence is injected.

    It matters as much locally as it does on a cluster. If Executor Control dies
    between the spawn and the observation, the sidecar orphans and the container
    keeps running: the resource outlives the controller, which is precisely the
    case the reconcile state exists for.
    """

    async def async_recordIntended(
        self,
        *,
        namespace: str,
        deploymentName: str,
        canonicalSpecHash: str,
    ) -> None:
        ...

    async def async_recordObserved(self) -> None:
        ...

    async def async_recordDestroying(self) -> None:
        ...

    async def async_readSnapshot(self) -> "ReconcileSnapshot":
        """The workload's reconciliation state *now*, not when the RPC arrived.

        A reader on the writer looks odd until you ask what a backend's lifecycle
        lock is for. `async_destroyWorkload` serializes against
        `async_launchWorkload`, so a Destroy that arrives mid-launch waits -- and
        the `ReconcileSnapshot` it was handed was read before it started waiting,
        which means it describes the workload as it was *before* the launch it
        just waited for. Acting on that snapshot is acting on state known to be
        stale.

        This existed before identity namespaces and was merely wasteful: the
        namespace was the executor's own configuration, so a stale snapshot still
        addressed the right place. Once every workload runs in its identity's
        namespace there is no configuration to fall back on, and a Destroy that
        trusts the stale snapshot deletes nothing and reports success, orphaning
        the Deployment the Launch had just created. So the backend re-reads
        after taking its lock, and this is the seam it re-reads through.

        The seam says *when* to re-read, not where from. Executor Control's
        implementation answers from the same in-process executor metadata every
        transition is persisted from, which is never behind the reconciliation
        row and is what makes an in-flight Launch's namespace visible the
        instant it was recorded.
        """
        ...


@dataclass(frozen=True)
class ReconcileSnapshot:
    """The durable intended identity, as read back from `ExecutorMetadata`."""

    reconcileState: int = executor_control_service_pb2.RECONCILE_UNKNOWN
    namespace: str = ""
    deploymentName: str = ""
    canonicalSpecHash: str = ""


@dataclass(frozen=True)
class WorkloadIdentity:
    """Durable identity sufficient to address the workload with no workload spec.

    GetStatus and Destroy must work after a restart, when the typed workload is
    long gone but the ids in `ExecutorMetadata` remain. Everything a backend
    addresses the workload by -- the Kubernetes object name and label selector,
    the local container name -- is a pure function of these ids, so all of it is
    recomputable and none of it needed to be persisted separately.

    The functions that render those backend-specific forms live with their
    backend rather than as methods here, so that this dataclass stays free of
    any one substrate's naming rules.
    """

    jobId: str
    executorId: str
    operatorName: str = ""


@dataclass(frozen=True)
class LaunchOutcome:
    """What Launch observed, plus the identity it committed to.

    `launchStatus` and `message` are the fields `ExecutorControlService` reads;
    the rest are what it persists and logs.
    """

    launchStatus: int
    namespace: str
    deploymentName: str
    canonicalSpecHash: str
    message: str = ""


@dataclass(frozen=True)
class DestroyOutcome:
    """Whether teardown finished. Metadata may only be deleted when it did.

    `orphanAtManagedName` distinguishes a refusal from a failure. Both leave the
    metadata behind, but a refusal will not resolve on retry: something the
    executor did not create sits at the managed name, and it is never deleted
    automatically. It is a structural field rather than a message substring so
    callers and tests can branch on it.
    """

    completed: bool
    message: str
    orphanAtManagedName: bool = False


@dataclass(frozen=True)
class WorkloadStatus:
    """A runtime status, a human-readable message, and the typed detail.

    `detail` is the optional `GetStatusResponse.WorkloadStatusDetail`. It is
    typed as `Any` rather than as the generated class so that a backend with
    nothing container-level to report can leave it `None` without importing the
    nested message type.
    """

    runtimeStatus: int
    message: str
    detail: Any | None = None
