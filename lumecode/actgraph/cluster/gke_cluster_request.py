"""The GKE cluster create request, built from a cluster shape.

The one builder both callers use (CLUSTER_SHAPES_DESIGN.md section 3.1):
`lumectl`'s `gke_provisioner` and Cluster Manager's GKE adapter. It holds every
decision the request carries -- the labelled control pool (section 6.1), node
auto-provisioning and its limits (section 6.2), Workload Identity (section
6.4), the control pool's kubelet configuration (section 6.5), Dataplane V2 and
the logging components -- so the two callers cannot assemble different
clusters from the same shape.

Pure: no client, no network. `gcp_lifecycle_client` sends what this returns.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from google.cloud import container_v1

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.cluster_shape import resolveShape

if TYPE_CHECKING:
    from lumecode.actgraph.cluster.cluster_shape import ClusterShape


_MILLICORES_PER_VCPU = 1000
_BYTES_PER_GIB = 1024**3


@dataclass(frozen=True)
class MachineTypeCapacity:
    """One Compute Engine machine type's vCPUs and memory, in GiB as Compute Engine reports it."""

    vcpus: int
    memoryGib: int


#: The machine types the built-in shapes' control pools use (section 5). NAP's
#: limit counts the control pool's capacity (section 6.2), so a control pool on
#: a machine type missing here is refused rather than counted as zero.
MACHINE_TYPE_CAPACITY = {
    "e2-standard-4": MachineTypeCapacity(vcpus=4, memoryGib=16),
    "n2-highmem-4": MachineTypeCapacity(vcpus=4, memoryGib=32),
    "n2-highmem-16": MachineTypeCapacity(vcpus=16, memoryGib=128),
}


@dataclass(frozen=True)
class NapLimits:
    """NAP's cluster-wide resource limits, whole vCPUs and whole GiB."""

    maxCpu: int
    maxMemoryGib: int


def _ceilDiv(numerator: int, denominator: int) -> int:
    return -(-numerator // denominator)


def machineTypeCapacity(machineType: str) -> MachineTypeCapacity:
    """The capacity of a control pool machine type, or ValueError naming it."""
    capacity = MACHINE_TYPE_CAPACITY.get(machineType)
    if capacity is None:
        raise ValueError(
            f"control pool machine type {machineType!r} has no known capacity, so NAP's "
            f"limit cannot count it; known machine types: "
            f"{', '.join(sorted(MACHINE_TYPE_CAPACITY))}."
        )
    return capacity


def napLimits(shape: ClusterShape) -> NapLimits:
    """The operator budget plus the control pool's capacity, rounded up (section 6.2).

    GKE is assumed to count every node in the cluster against the limit, not
    only NAP's, so the control pool's capacity is added to the budget; that
    assumption is verified on the first NAP cluster (section 13).
    """
    shape = resolveShape(shape)
    controlPool = shape.spec.controlPool
    capacity = machineTypeCapacity(controlPool.machineType)
    nodes = controlPool.zones * controlPool.nodesPerZone
    budget = shape.spec.operators.autoProvisioning
    return NapLimits(
        maxCpu=_ceilDiv(
            budget.maxCpuMillicores() + nodes * capacity.vcpus * _MILLICORES_PER_VCPU,
            _MILLICORES_PER_VCPU,
        ),
        maxMemoryGib=_ceilDiv(
            budget.maxMemoryBytes() + nodes * capacity.memoryGib * _BYTES_PER_GIB,
            _BYTES_PER_GIB,
        ),
    )


def controlPoolZones(*, shape: ClusterShape, zones: tuple[str, ...]) -> tuple[str, ...]:
    """The first `spec.controlPool.zones` zones, in the order given (section 6.1)."""
    shape = resolveShape(shape)
    wanted = shape.spec.controlPool.zones
    cleaned = tuple(str(zone).strip() for zone in zones if str(zone).strip())
    if len(cleaned) < wanted:
        raise ValueError(
            f"shape {shape.metadata.name!r} spans {wanted} zone(s) but the region "
            f"resolved {len(cleaned)}: {', '.join(cleaned) or '<none>'}."
        )
    return cleaned[:wanted]


def validateShapeForRegion(*, shape: ClusterShape, region: str, zones: tuple[str, ...]) -> tuple[str, ...]:
    """Every refusal `buildGkeCluster` can make for this shape, with no request built.

    Returns the control pool's zones. Refuses too few zones, a zone outside
    `region`, and a control pool machine type NAP's limit cannot count, so a
    caller can run it before any cloud write and fail with nothing created.
    """
    shape = resolveShape(shape)
    poolZones = controlPoolZones(shape=shape, zones=zones)
    foreign = tuple(zone for zone in poolZones if not zone.startswith(f"{region}-"))
    if foreign:
        raise ValueError(f"zone(s) {', '.join(foreign)} are not in region {region}.")
    napLimits(shape)
    return poolZones


def _buildControlPool(*, shape: ClusterShape, zones: tuple[str, ...]) -> container_v1.NodePool:
    controlPool = shape.spec.controlPool
    nodeConfig = container_v1.NodeConfig(
        machine_type=controlPool.machineType,
        # Labelled, not tainted (section 6.1): GKE's own non-DaemonSet system
        # pods carry no rule of ours and must land here.
        labels={
            kubernetesExecutor.CONTROL_POOL_LABEL_KEY: kubernetesExecutor.CONTROL_POOL_LABEL_VALUE,
        },
        workload_metadata_config=container_v1.WorkloadMetadataConfig(
            mode=container_v1.WorkloadMetadataConfig.Mode.GKE_METADATA
        ),
    )
    if controlPool.kubelet.cpuManagerPolicy == "static":
        # Section 6.5: Guaranteed pods with integer CPU get exclusive cores.
        nodeConfig.kubelet_config = container_v1.NodeKubeletConfig(cpu_manager_policy="static")
    return container_v1.NodePool(
        name=kubernetesExecutor.CONTROL_POOL_NAME,
        # Per zone, which is how GKE takes a regional pool's count.
        initial_node_count=controlPool.nodesPerZone,
        locations=list(zones),
        config=nodeConfig,
    )


def _buildAutoscaling(shape: ClusterShape) -> container_v1.ClusterAutoscaling:
    limits = napLimits(shape)
    # No `autoprovisioning_node_pool_defaults`: the message has no workload
    # metadata field, and NAP pools take Workload Identity (the GKE metadata
    # server, section 6.4) from the cluster's `workload_identity_config`, which
    # `buildGkeCluster` sets. The service account and scopes stay GKE's
    # defaults, as the cluster's other pools' do.
    return container_v1.ClusterAutoscaling(
        enable_node_autoprovisioning=True,
        resource_limits=[
            container_v1.ResourceLimit(resource_type="cpu", maximum=limits.maxCpu),
            container_v1.ResourceLimit(resource_type="memory", maximum=limits.maxMemoryGib),
        ],
    )


def buildGkeCluster(
    *,
    shape: ClusterShape,
    project: str,
    region: str,
    zones: tuple[str, ...],
    network: str,
    subnetwork: str,
    podRange: str,
    serviceRange: str,
    clusterName: str,
) -> container_v1.Cluster:
    """The `container_v1.Cluster` a regional GKE create sends for this shape.

    `zones` is the region's zones in `_resolveRegionalTopology`'s deterministic
    order; the control pool takes the first `spec.controlPool.zones` of them.
    `region` names the create's parent and is checked against the zones, so a
    zone from another region is refused here rather than by GKE.
    """
    shape = resolveShape(shape)
    poolZones = validateShapeForRegion(shape=shape, region=region, zones=zones)
    return container_v1.Cluster(
        name=clusterName,
        release_channel=container_v1.ReleaseChannel(
            channel=container_v1.ReleaseChannel.Channel.REGULAR
        ),
        network=network,
        subnetwork=subnetwork,
        locations=list(poolZones),
        ip_allocation_policy=container_v1.IPAllocationPolicy(
            use_ip_aliases=True,
            cluster_secondary_range_name=podRange,
            services_secondary_range_name=serviceRange,
        ),
        workload_identity_config=container_v1.WorkloadIdentityConfig(
            workload_pool=f"{project}.svc.id.goog"
        ),
        # Container stdout collected into Cloud Logging is the cluster's only
        # log path, so the components that feed it are stated rather than
        # inherited: the REST reference documents no default for
        # `loggingConfig`, so naming them makes it a contract this request
        # carries. Monitoring is a separate pipeline and keeps its default.
        logging_config=container_v1.LoggingConfig(
            component_config=container_v1.LoggingComponentConfig(
                enable_components=[
                    container_v1.LoggingComponentConfig.Component.SYSTEM_COMPONENTS,
                    container_v1.LoggingComponentConfig.Component.WORKLOADS,
                ]
            )
        ),
        # Dataplane V2: the operator NetworkPolicies need enforcement.
        network_config=container_v1.NetworkConfig(
            datapath_provider=container_v1.DatapathProvider.ADVANCED_DATAPATH,
        ),
        node_pools=[_buildControlPool(shape=shape, zones=poolZones)],
        autoscaling=_buildAutoscaling(shape),
    )
