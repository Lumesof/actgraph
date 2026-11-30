from __future__ import annotations

from dataclasses import dataclass, field


REQUIRED_DEPLOYMENTS = ["flow-db", "opnet-server", "executor-control", "flow-server"]
REQUIRED_SERVICES = ["flow-server", "opnet-server", "executor-control", "flow-db"]
BOOTSTRAP_JOB = "flow-db-bootstrap-cluster"


@dataclass(frozen=True)
class ComponentStatus:
    name: str
    ready: bool
    reason: str = ""


@dataclass(frozen=True)
class ClusterStatusResult:
    verdict: str
    deployments: list[ComponentStatus] = field(default_factory=list)
    services: list[ComponentStatus] = field(default_factory=list)
    bootstrapJob: ComponentStatus | None = None
    podCount: int = 0
    hpaCount: int = 0


def _findByName(items: list[dict], *, name: str) -> dict | None:
    for item in items:
        metadata = item.get("metadata", {})
        if metadata.get("name") == name:
            return item
    return None


def _deploymentReady(item: dict) -> bool:
    status = item.get("status", {})
    desired = status.get("replicas", 1)
    available = status.get("availableReplicas", 0)
    return available >= desired and desired >= 1


def _jobReady(item: dict) -> bool:
    status = item.get("status", {})
    return int(status.get("succeeded", 0)) >= 1


def computeClusterStatus(
    *,
    deployments: dict,
    services: dict,
    bootstrapJob: dict,
    pods: dict,
    hpas: dict,
) -> ClusterStatusResult:
    deploymentItems = deployments.get("items", [])
    serviceItems = services.get("items", [])
    podItems = pods.get("items", [])
    hpaItems = hpas.get("items", [])

    deploymentStatuses: list[ComponentStatus] = []
    serviceStatuses: list[ComponentStatus] = []

    allDeploymentsReady = True
    allServicesReady = True

    for name in REQUIRED_DEPLOYMENTS:
        item = _findByName(deploymentItems, name=name)
        if item is None:
            deploymentStatuses.append(ComponentStatus(name=name, ready=False, reason="deployment missing"))
            allDeploymentsReady = False
            continue

        ready = _deploymentReady(item)
        reason = "ready" if ready else "deployment unavailable"
        deploymentStatuses.append(ComponentStatus(name=name, ready=ready, reason=reason))
        if not ready:
            allDeploymentsReady = False

    for name in REQUIRED_SERVICES:
        item = _findByName(serviceItems, name=name)
        ready = item is not None
        reason = "present" if ready else "service missing"
        serviceStatuses.append(ComponentStatus(name=name, ready=ready, reason=reason))
        if not ready:
            allServicesReady = False

    bootstrapItem = _findByName(bootstrapJob.get("items", []), name=BOOTSTRAP_JOB)
    if bootstrapItem is None:
        bootstrapStatus = ComponentStatus(name=BOOTSTRAP_JOB, ready=False, reason="job missing")
        bootstrapReady = False
    else:
        bootstrapReady = _jobReady(bootstrapItem)
        bootstrapStatus = ComponentStatus(
            name=BOOTSTRAP_JOB,
            ready=bootstrapReady,
            reason="succeeded" if bootstrapReady else "job incomplete",
        )

    verdict = "ready" if allDeploymentsReady and allServicesReady and bootstrapReady else "not-ready"

    return ClusterStatusResult(
        verdict=verdict,
        deployments=deploymentStatuses,
        services=serviceStatuses,
        bootstrapJob=bootstrapStatus,
        podCount=len(podItems),
        hpaCount=len(hpaItems),
    )
