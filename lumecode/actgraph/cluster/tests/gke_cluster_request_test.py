"""The GKE create request built from each checked-in shape (CLUSTER_SHAPES_DESIGN.md §6.1, §6.2, §6.5).

Every shape is loaded from runfiles by the real loader, and the request is the
real `container_v1.Cluster` GKE receives; nothing here stands in for either.
"""

import dataclasses
import logging
import unittest

from google.cloud import container_v1

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.cluster_shape import BUILTIN_SHAPE_NAMES, loadBuiltinShape
from lumecode.actgraph.cluster.gke_cluster_request import (
    MACHINE_TYPE_CAPACITY,
    buildGkeCluster,
    napLimits,
)

_REGION = "us-central1"
# `_resolveRegionalTopology`'s deterministic order, as the provisioner passes it.
_ZONES = ("us-central1-a", "us-central1-b", "us-central1-c")

# Section 6.2's table, exactly: operator budget plus control pool capacity.
_NAP_LIMITS = {"test": (20, 80), "small": (1036, 4192), "standard": (8240, 33152)}
# Section 5: (machine type, zones, nodes per zone, kubelet CPU Manager policy).
_CONTROL_POOLS = {
    "test": ("e2-standard-4", 1, 1, ""),
    "small": ("n2-highmem-4", 3, 1, ""),
    "standard": ("n2-highmem-16", 3, 1, "static"),
}


def _build(shape, *, zones=_ZONES) -> container_v1.Cluster:
    return buildGkeCluster(
        shape=shape,
        project="test-project",
        region=_REGION,
        zones=zones,
        network="test-network",
        subnetwork="test-subnet",
        podRange="test-cluster-pods",
        serviceRange="test-cluster-services",
        clusterName="test-cluster",
    )


class GkeClusterRequestTests(unittest.TestCase):
    def test_eachShapeBuildsOneLabelledControlPoolInItsZones(self) -> None:
        for name in BUILTIN_SHAPE_NAMES:
            with self.subTest(shape=name):
                machineType, zones, nodesPerZone, cpuManagerPolicy = _CONTROL_POOLS[name]
                cluster = _build(loadBuiltinShape(name))

                # One pool, the control pool: NAP creates every operator pool,
                # so no named operator pool is in the request.
                self.assertEqual([pool.name for pool in cluster.node_pools], ["control"])
                pool = cluster.node_pools[0]
                self.assertEqual(pool.config.machine_type, machineType)
                self.assertEqual(list(pool.locations), list(_ZONES[:zones]))
                self.assertEqual(list(cluster.locations), list(_ZONES[:zones]))
                self.assertEqual(pool.initial_node_count, nodesPerZone)
                # Labelled, not tainted (section 6.1).
                self.assertEqual(dict(pool.config.labels), {"lumesof.dev/control-pool": "true"})
                self.assertEqual(list(pool.config.taints), [])
                self.assertEqual(
                    pool.config.workload_metadata_config.mode,
                    container_v1.WorkloadMetadataConfig.Mode.GKE_METADATA,
                )
                self.assertEqual(pool.config.kubelet_config.cpu_manager_policy, cpuManagerPolicy)
                self.assertFalse(
                    any(
                        "lumeflow.io/operator-node-pool" in p.config.labels
                        or kubernetesExecutor.OPERATOR_NODE_CLASS_LABEL_KEY in p.config.labels
                        for p in cluster.node_pools
                    )
                )
                # The API refuses a Cluster carrying both `node_pools` and the
                # implicit default pool's fields.
                self.assertEqual(cluster.initial_node_count, 0)
                self.assertNotIn("node_config", cluster)

    def test_onlyStandardRunsTheStaticCpuManager(self) -> None:
        policies = {
            name: _build(loadBuiltinShape(name)).node_pools[0].config.kubelet_config.cpu_manager_policy
            for name in BUILTIN_SHAPE_NAMES
        }
        self.assertEqual(policies, {"test": "", "small": "", "standard": "static"})
        self.assertNotIn("kubelet_config", _build(loadBuiltinShape("test")).node_pools[0].config)

    def test_napLimitsEqualTheDesignTableExactly(self) -> None:
        for name in BUILTIN_SHAPE_NAMES:
            with self.subTest(shape=name):
                cluster = _build(loadBuiltinShape(name))
                autoscaling = cluster.autoscaling
                self.assertTrue(autoscaling.enable_node_autoprovisioning)
                limits = {limit.resource_type: limit.maximum for limit in autoscaling.resource_limits}
                self.assertEqual(limits, {"cpu": _NAP_LIMITS[name][0], "memory": _NAP_LIMITS[name][1]})
                self.assertEqual(
                    (napLimits(loadBuiltinShape(name)).maxCpu, napLimits(loadBuiltinShape(name)).maxMemoryGib),
                    _NAP_LIMITS[name],
                )

    def test_napLimitsRoundAFractionalBudgetUp(self) -> None:
        shape = loadBuiltinShape("test")
        operators = shape.spec.operators
        # 16.5 vCPU and 64 GiB plus one byte: both round up to the next whole unit.
        fractional = dataclasses.replace(
            shape,
            spec=dataclasses.replace(
                shape.spec,
                operators=dataclasses.replace(
                    operators,
                    autoProvisioning=dataclasses.replace(
                        operators.autoProvisioning,
                        maxCpu="16500m",
                        maxMemory=str(64 * 2**30 + 1),
                    ),
                ),
            ),
        )
        self.assertEqual((napLimits(fractional).maxCpu, napLimits(fractional).maxMemoryGib), (21, 81))

    def test_workloadIdentityReachesNapPoolsThroughTheCluster(self) -> None:
        # NAP's pool defaults carry no metadata mode; NAP pools take the GKE
        # metadata server from the cluster's Workload Identity pool (§6.4).
        cluster = _build(loadBuiltinShape("small"))
        self.assertEqual(cluster.workload_identity_config.workload_pool, "test-project.svc.id.goog")
        self.assertNotIn("autoprovisioning_node_pool_defaults", cluster.autoscaling)

    def test_theRequestKeepsDataplaneV2NetworkAndLogging(self) -> None:
        cluster = _build(loadBuiltinShape("standard"))
        self.assertEqual(cluster.name, "test-cluster")
        self.assertEqual(
            cluster.network_config.datapath_provider,
            container_v1.DatapathProvider.ADVANCED_DATAPATH,
        )
        self.assertEqual(cluster.network, "test-network")
        self.assertEqual(cluster.subnetwork, "test-subnet")
        self.assertTrue(cluster.ip_allocation_policy.use_ip_aliases)
        self.assertEqual(cluster.ip_allocation_policy.cluster_secondary_range_name, "test-cluster-pods")
        self.assertEqual(cluster.ip_allocation_policy.services_secondary_range_name, "test-cluster-services")
        self.assertEqual(cluster.release_channel.channel, container_v1.ReleaseChannel.Channel.REGULAR)
        self.assertEqual(
            list(cluster.logging_config.component_config.enable_components),
            [
                container_v1.LoggingComponentConfig.Component.SYSTEM_COMPONENTS,
                container_v1.LoggingComponentConfig.Component.WORKLOADS,
            ],
        )

    def test_anUnknownControlMachineTypeIsRefusedByName(self) -> None:
        shape = loadBuiltinShape("test")
        unknown = dataclasses.replace(
            shape,
            spec=dataclasses.replace(
                shape.spec,
                controlPool=dataclasses.replace(shape.spec.controlPool, machineType="c3-standard-8"),
            ),
        )
        self.assertNotIn("c3-standard-8", MACHINE_TYPE_CAPACITY)
        with self.assertRaisesRegex(ValueError, "'c3-standard-8'"):
            _build(unknown)

    def test_tooFewResolvedZonesAreRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "spans 3 zone"):
            _build(loadBuiltinShape("small"), zones=_ZONES[:2])

    def test_aZoneOutsideTheRegionIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "not in region us-central1"):
            _build(loadBuiltinShape("test"), zones=("europe-west1-b",))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
