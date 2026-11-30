"""Counters and latencies this executor is expected to emit.

The repository has no metrics client, so this is an in-process counter set paired
with structured log events. Keeping the counters as data rather than only as log
lines is what lets a test assert that an orphan was *counted* and not merely
mentioned, which matters for the orphan policy: the design's commitment is that
orphans are logged and counted and never deleted, and only the counter makes the
second half checkable.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class KubernetesExecutorMetrics:
    """Counters and observed latencies for one Executor Control process."""

    #: Deployment creations that returned success, and their observed latency as
    #: a running aggregate. Not a list of samples: this object lives for the
    #: lifetime of a long-running control-plane process, so per-launch samples
    #: would grow without bound. Count, total, max, and last are what a latency
    #: report needs and they are O(1) in space.
    deploymentCreates: int = 0
    deploymentCreateLatencyTotalSeconds: float = 0.0
    deploymentCreateLatencyMaxSeconds: float = 0.0
    deploymentCreateLatencyLastSeconds: float = 0.0
    #: Launches resolved by reading a matching existing object on 409.
    deploymentCreateConflictsResolved: int = 0
    #: Launches refused because an object at the deterministic name had a
    #: different identity or spec hash. The immutable-conflict path.
    canonicalSpecConflicts: int = 0
    #: Pods observed waiting on an image pull failure.
    imagePullFailures: int = 0
    #: Pods observed unschedulable, which is a normal reportable state.
    schedulingPending: int = 0
    #: Restart counts observed on the most recent status read.
    lastObservedOperatorRestarts: int = 0
    lastObservedSidecarRestarts: int = 0
    #: Destroys that timed out waiting for the Deployment and Pods to disappear.
    #: Metadata survives these, so they are retryable rather than lost.
    destroyTimeouts: int = 0
    #: Managed Deployments observed absent after having been observed present.
    #: Treated as job failure in v1, never silently recreated.
    managedDeploymentsDisappeared: int = 0
    #: Objects at a managed name with no matching metadata, or with divergent
    #: identity. Never deleted automatically.
    orphansObserved: int = 0

    def recordDeploymentCreate(self, *, latencySeconds: float) -> None:
        latency = float(latencySeconds)
        self.deploymentCreates += 1
        self.deploymentCreateLatencyTotalSeconds += latency
        self.deploymentCreateLatencyMaxSeconds = max(
            self.deploymentCreateLatencyMaxSeconds, latency
        )
        self.deploymentCreateLatencyLastSeconds = latency

    def getDeploymentCreateLatencyMeanSeconds(self) -> float:
        if not self.deploymentCreates:
            return 0.0
        return self.deploymentCreateLatencyTotalSeconds / self.deploymentCreates

    def recordConflictResolved(self) -> None:
        self.deploymentCreateConflictsResolved += 1

    def recordSpecConflict(self) -> None:
        self.canonicalSpecConflicts += 1

    def recordImagePullFailure(self) -> None:
        self.imagePullFailures += 1

    def recordSchedulingPending(self) -> None:
        self.schedulingPending += 1

    def recordRestartCounts(self, *, operatorRestarts: int, sidecarRestarts: int) -> None:
        self.lastObservedOperatorRestarts = int(operatorRestarts)
        self.lastObservedSidecarRestarts = int(sidecarRestarts)

    def recordDestroyTimeout(self) -> None:
        self.destroyTimeouts += 1

    def recordManagedDeploymentDisappeared(self) -> None:
        self.managedDeploymentsDisappeared += 1

    def recordOrphanObserved(self) -> None:
        self.orphansObserved += 1
