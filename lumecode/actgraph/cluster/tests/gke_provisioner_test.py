"""`GkeProvisioner` against the GCP API boundary.

The provisioner, `GkeLifecycleClient`, the shape loader and the create request
builder are all real. What is faked is what lies outside this process: Google's
Container API (`_FakeContainerApi`, which keeps the cluster it was asked to
create and answers reads from it), the Compute client, and kubectl.
"""

import json
import logging
import os
import stat
import tempfile
import unittest
from pathlib import Path

import yaml
from google.api_core import exceptions as googleExceptions
from google.cloud import container_v1

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.cluster_command_library import buildDeployRequest
from lumecode.actgraph.cluster.cluster_shape import canonicalDocument, loadBuiltinShape, loadShapeDocument
from lumecode.actgraph.cluster.deploy_orchestration import DeployOrchestrator
from lumecode.actgraph.cluster.gcp_lifecycle_client import GkeLifecycleClient
from lumecode.actgraph.cluster.gke_cluster_request import buildGkeCluster
from lumecode.actgraph.cluster.gke_provisioner import GkeProvisioner
from lumecode.actgraph.cluster.models import ClusterRuntimeContext
from lumecode.actgraph.cluster.models import ProvisionRequest

_ZONES = ("us-central1-a", "us-central1-b", "us-central1-c")
_CONTROL_PLANE_VERSION = "1.30.4-gke.1200"


def _copyCluster(cluster: container_v1.Cluster) -> container_v1.Cluster:
    """An independent copy, as a response off the wire is."""
    return container_v1.Cluster.deserialize(container_v1.Cluster.serialize(cluster))


class _DoneOperation:
    def __init__(self, name: str) -> None:
        self.name = name
        self.status = container_v1.Operation.Status.DONE
        self.error = None

    def result(self, *, timeout: int) -> None:
        pass


class _FakeContainerApi:
    """Google's Container API for one project, as `GkeLifecycleClient` calls it.

    A cluster exists once `create_cluster` was called for it (or it was seeded),
    and `get_cluster` then answers it as GKE does after creation: the request's
    fields plus the ones GKE fills in -- the endpoint, the CA, the control plane
    version and the resolved ranges. A cluster that does not exist is NotFound.
    """

    def __init__(self, *, clusters: tuple[container_v1.Cluster, ...] = ()) -> None:
        self.clusters = {cluster.name: cluster for cluster in clusters}
        self.created: list[tuple[str, container_v1.Cluster]] = []

    def create_cluster(self, *, parent: str, cluster: container_v1.Cluster):
        self.created.append((parent, _copyCluster(cluster)))
        self.clusters[cluster.name] = _asGkeReportsIt(cluster)
        return _DoneOperation("operation-create")

    def get_cluster(self, *, name: str):
        cluster = self.clusters.get(name.rsplit("/", 1)[-1])
        if cluster is None:
            raise googleExceptions.NotFound(f"cluster {name} not found")
        return _copyCluster(cluster)

    def get_operation(self, *, name: str):
        return _DoneOperation(name)


class _FakeServiceUsage:
    def __init__(self) -> None:
        self.enabled: list[str] = []

    def enable_service(self, *, request):
        self.enabled.append(request.name)
        return _DoneOperation("operation-enable")


class _ApiFactory:
    def __init__(self, *, container_api: _FakeContainerApi) -> None:
        self.container_api = container_api
        self.service_usage = _FakeServiceUsage()

    def createClusterManagerClient(self):
        return self.container_api

    def createServiceUsageClient(self):
        return self.service_usage


def _asGkeReportsIt(cluster: container_v1.Cluster) -> container_v1.Cluster:
    reported = _copyCluster(cluster)
    reported.endpoint = "10.20.30.40"
    reported.master_auth = container_v1.MasterAuth(cluster_ca_certificate="Y2EtY2VydA==")
    reported.current_master_version = _CONTROL_PLANE_VERSION
    reported.status = container_v1.Cluster.Status.RUNNING
    # RFC1918, which is what the operator egress policy's private-range
    # exclusion assumes about in-cluster addresses.
    reported.cluster_ipv4_cidr = "172.16.0.0/14"
    reported.services_ipv4_cidr = "192.168.0.0/20"
    return reported


def _shapeCluster(shapeName: str = "test", *, clusterName: str = "test-cluster") -> container_v1.Cluster:
    """A cluster created from a built-in shape, as GKE reports it afterwards."""
    return _asGkeReportsIt(
        buildGkeCluster(
            shape=loadBuiltinShape(shapeName),
            project="test-project",
            region="us-central1",
            zones=_ZONES,
            network="default",
            subnetwork="test-subnet",
            podRange="test-cluster-pods",
            serviceRange="test-cluster-services",
            clusterName=clusterName,
        )
    )


class _SecondaryRange:
    def __init__(self, *, range_name: str, ip_cidr_range: str) -> None:
        self.range_name = range_name
        self.ip_cidr_range = ip_cidr_range


class _Subnetwork:
    """A subnetwork shaped like `compute_v1.Subnetwork` reads."""

    def __init__(
        self,
        *,
        name: str,
        network: str = "default",
        region: str = "us-central1",
        ip_cidr_range: str = "10.128.0.0/20",
        secondary_ip_ranges: tuple[_SecondaryRange, ...] = (),
    ) -> None:
        self.name = name
        self.network = f"projects/test-project/global/networks/{network}"
        self.region = f"projects/test-project/regions/{region}"
        self.ip_cidr_range = ip_cidr_range
        self.secondary_ip_ranges = list(secondary_ip_ranges)


class _ReadOnlyComputeClient:
    """A Compute boundary that records reads and fails every mutation.

    Mutating methods raise rather than record so that a preflight regression
    fails the test instead of being reported as an extra recorded call.
    """

    def __init__(self, *, subnetworks: tuple[_Subnetwork, ...] = ()) -> None:
        self.subnetworks = {subnetwork.name: subnetwork for subnetwork in subnetworks}
        self.reads: list[str] = []

    def listSubnetworks(self, *, project_id: str):
        self.reads.append("listSubnetworks")
        return tuple(self.subnetworks.values())

    def getSubnetwork(self, *, project_id: str, region: str, subnetwork_name: str):
        self.reads.append(f"getSubnetwork:{subnetwork_name}")
        return self.subnetworks.get(subnetwork_name)

    def listZones(self, *, project_id: str, region: str):
        self.reads.append("listZones")
        return (f"{region}-a", f"{region}-b", f"{region}-c")

    def _forbidden(self, name: str):
        raise AssertionError(f"the Kubernetes executor preflight must not call {name}.")

    def createSubnetwork(self, **kwargs):
        self._forbidden("createSubnetwork")

    def deleteSubnetwork(self, **kwargs):
        self._forbidden("deleteSubnetwork")

    def createOrUpdateFirewall(self, **kwargs):
        self._forbidden("createOrUpdateFirewall")

    def deleteFirewall(self, **kwargs):
        self._forbidden("deleteFirewall")

    def createRouter(self, **kwargs):
        self._forbidden("createRouter")

    def upsertNat(self, **kwargs):
        self._forbidden("upsertNat")

    def deleteNat(self, **kwargs):
        self._forbidden("deleteNat")

    def deleteRouter(self, **kwargs):
        self._forbidden("deleteRouter")

    def deleteAddress(self, **kwargs):
        self._forbidden("deleteAddress")


class _ProvisioningComputeClient(_ReadOnlyComputeClient):
    """The Compute boundary a whole `provision()` runs against: subnetworks,
    the Cloud NAT router and firewall rules recorded, each firewall rule as the
    fields it was built from."""

    def __init__(self, *, subnetworks: tuple[_Subnetwork, ...] = ()) -> None:
        super().__init__(subnetworks=subnetworks)
        self.created_subnetworks: list[dict] = []
        self.firewalls: list[dict] = []

    def createSubnetwork(self, **kwargs):
        self.created_subnetworks.append(kwargs)
        self.subnetworks[kwargs["subnetwork_name"]] = _Subnetwork(
            name=kwargs["subnetwork_name"],
            network=kwargs["network_name"],
            ip_cidr_range=kwargs["cidr_range"],
            secondary_ip_ranges=tuple(
                _SecondaryRange(range_name=name, ip_cidr_range=cidr)
                for name, cidr in kwargs.get("secondary_ranges", ())
            ),
        )

    def buildFirewall(self, **kwargs) -> dict:
        return dict(kwargs)

    def createOrUpdateFirewall(self, *, project_id: str, firewall_name: str, firewall: dict) -> None:
        self.firewalls.append(firewall)

    def getRouter(self, **kwargs):
        return None

    def createRouter(self, **kwargs) -> None:
        self.reads.append("createRouter")

    def upsertNat(self, **kwargs) -> None:
        self.reads.append("upsertNat")


class _ManualClock:
    """A monotonic clock that moves only when the provisioner sleeps."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _TestProvisioner(GkeProvisioner):
    """The real provisioner, its kubectl runs recorded and answered.

    kubectl is the external process; every other step is the provisioner's own.
    `captures` answers `_captureCommand` in order, then repeats its last answer.
    """

    def __init__(
        self,
        *,
        container_api: _FakeContainerApi | None = None,
        compute: _ReadOnlyComputeClient | None = None,
        captures: tuple[str, ...] = ("34.10.20.30",),
        clock: _ManualClock | None = None,
    ) -> None:
        self.api_factory = _ApiFactory(container_api=container_api or _FakeContainerApi())
        self.manual_clock = clock or _ManualClock()
        super().__init__(
            lifecycle_client_factory=lambda _token: GkeLifecycleClient(
                client_factory=self.api_factory,
                clock=self.manual_clock.clock,
                sleep=self.manual_clock.sleep,
            ),
            clock=self.manual_clock.clock,
            sleep=self.manual_clock.sleep,
        )
        self.compute = compute or _ReadOnlyComputeClient()
        self._computeClient = lambda *, request: self.compute
        self.commands: list[tuple[str, ...]] = []
        self.captured: list[list[str]] = []
        self._captures = list(captures)

    @property
    def container_api(self) -> _FakeContainerApi:
        return self.api_factory.container_api

    def _runCommand(self, *, command, check=True, stdout=None, stderr=None):
        self.commands.append(tuple(command))

    def _captureCommand(self, *, command, check=True) -> str:
        self.captured.append(list(command))
        if len(self._captures) > 1:
            return self._captures.pop(0)
        return self._captures[0]


def _compliantSubnetwork() -> _Subnetwork:
    return _Subnetwork(
        name="test-subnet",
        secondary_ip_ranges=(
            _SecondaryRange(range_name="test-cluster-pods", ip_cidr_range="172.16.0.0/14"),
            _SecondaryRange(range_name="test-cluster-services", ip_cidr_range="192.168.0.0/20"),
        ),
    )


def _kubernetesRequest(**overrides) -> ProvisionRequest:
    config = {
        "project_id": "test-project",
        "region": "us-central1",
        "subnetwork_name": "test-subnet",
        "network_name": "default",
    }
    config.update(overrides.pop("config", {}))
    kwargs = {
        "provider_id": "gke",
        "cluster_name": "test-cluster",
        "gcloud_access_token": "token-123",
        "executor_type": kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES,
        "topology_resolved_zones": _ZONES,
        "config": config,
    }
    kwargs.update(overrides)
    return ProvisionRequest(**kwargs)


def _kubectlOnPath(directory: str) -> None:
    path = os.path.join(directory, "kubectl")
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("#!/bin/sh\nexit 0\n")
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)


class _PathOverride:
    """Points PATH at one directory for the duration of a `with` block."""

    def __init__(self, directory: str) -> None:
        self._directory = directory
        self._saved = None

    def __enter__(self):
        self._saved = os.environ.get("PATH")
        os.environ["PATH"] = self._directory
        return self

    def __exit__(self, *exc) -> None:
        if self._saved is None:
            os.environ.pop("PATH", None)
        else:
            os.environ["PATH"] = self._saved


class GkeProvisionerTests(unittest.TestCase):
    def test_provisionRequiresExplicitAccessToken(self) -> None:
        provisioner = _TestProvisioner()

        with self.assertRaisesRegex(ValueError, "gcloud-access-token is required"):
            provisioner.provision(request=ProvisionRequest(provider_id="gke"))

    def test_kubectlCommandUsesDeterministicContextAndExplicitToken(self) -> None:
        provisioner = _TestProvisioner()
        request = ProvisionRequest(
            provider_id="gke",
            cluster_name="test-cluster",
            gcloud_access_token="token-123",
            config={"project_id": "test-project", "region": "us-central1"},
        )

        command = provisioner._kubectlCommand(request=request, command=["get", "nodes"])

        self.assertEqual(
            command,
            [
                "kubectl",
                "--context=gke_test-project_us-central1_test-cluster",
                "--token=token-123",
                "get",
                "nodes",
            ],
        )

    def test_configureKubeconfigWritesNoTokenOrExecPlugin(self) -> None:
        provisioner = _TestProvisioner(container_api=_FakeContainerApi(clusters=(_shapeCluster(),)))
        request = ProvisionRequest(
            provider_id="gke",
            cluster_name="test-cluster",
            gcloud_access_token="secret-token",
            config={"project_id": "test-project", "region": "us-central1"},
        )

        provisioner._configureKubeconfig(request=request, region="us-central1")

        flattened = " ".join(argument for command in provisioner.commands for argument in command)
        self.assertNotIn("secret-token", flattened)
        self.assertNotIn("exec", flattened)
        self.assertIn("--server=https://10.20.30.40", flattened)
        self.assertIn("--certificate-authority=", flattened)
        self.assertIn("--embed-certs=true", flattened)

    def test_prerequisitesRequireOnlyKubectl(self) -> None:
        provisioner = GkeProvisioner()
        with tempfile.TemporaryDirectory() as empty, tempfile.TemporaryDirectory() as withKubectl:
            _kubectlOnPath(withKubectl)

            with _PathOverride(withKubectl):
                provisioner._requirePrerequisites()
            with _PathOverride(empty):
                with self.assertRaisesRegex(RuntimeError, "required command not found: kubectl"):
                    provisioner._requirePrerequisites()

    def test_waitForNodesReadyRetriesRegistrationWithTokenAndContext(self) -> None:
        provisioner = _TestProvisioner(captures=("", "node/test-node"))
        request = ProvisionRequest(
            provider_id="gke",
            cluster_name="test-cluster",
            gcloud_access_token="token-123",
            config={"project_id": "test-project", "region": "us-central1"},
        )

        provisioner._waitForNodesReady(request=request, region="us-central1", timeout_seconds=30)

        self.assertEqual(len(provisioner.captured), 2)
        self.assertEqual(provisioner.manual_clock.sleeps, [5])
        for command in (*provisioner.captured, list(provisioner.commands[-1])):
            self.assertIn("--context=gke_test-project_us-central1_test-cluster", command)
            self.assertIn("--token=token-123", command)

    def test_waitForNodesReadyTimesOutOnTheInjectedClock(self) -> None:
        provisioner = _TestProvisioner(captures=("",))

        with self.assertRaisesRegex(TimeoutError, "did not register within 30s"):
            provisioner._waitForNodesReady(
                request=_kubernetesRequest(), region="us-central1", timeout_seconds=30
            )

        self.assertEqual(provisioner.manual_clock.sleeps, [5] * 6)


class GkeCreateFromShapeTests(unittest.TestCase):
    """A whole `provision()` through the real `GkeLifecycleClient`: the request
    the Container API receives is the shape's, and it passes the preflight the
    next deploy runs against it."""

    def _provision(self, request: ProvisionRequest) -> _TestProvisioner:
        provisioner = _TestProvisioner(
            compute=_ProvisioningComputeClient(subnetworks=(_compliantSubnetwork(),))
        )
        provisioner._requirePrerequisites = lambda: None
        provisioner.provision(request=request)
        return provisioner

    def test_provisionWithNoShapeCreatesTheTestShapeCluster(self) -> None:
        # An absent shape is `test` (CLUSTER_SHAPES_DESIGN.md section 4.4).
        provisioner = self._provision(_kubernetesRequest())

        self.assertEqual(len(provisioner.container_api.created), 1)
        parent, cluster = provisioner.container_api.created[0]
        self.assertEqual(parent, "projects/test-project/locations/us-central1")
        expected = buildGkeCluster(
            shape=loadBuiltinShape("test"),
            project="test-project",
            region="us-central1",
            zones=_ZONES,
            network="default",
            subnetwork="test-subnet",
            podRange="test-cluster-pods",
            serviceRange="test-cluster-services",
            clusterName="test-cluster",
        )
        self.assertEqual(cluster, expected)
        # The parts that matter, read off what GKE received.
        self.assertEqual([pool.name for pool in cluster.node_pools], ["control"])
        self.assertEqual(list(cluster.node_pools[0].locations), list(_ZONES[:1]))
        self.assertEqual(cluster.node_pools[0].initial_node_count, 1)
        self.assertEqual(cluster.node_pools[0].config.machine_type, "e2-standard-4")
        self.assertTrue(cluster.autoscaling.enable_node_autoprovisioning)
        self.assertEqual(
            {limit.resource_type: limit.maximum for limit in cluster.autoscaling.resource_limits},
            {"cpu": 20, "memory": 80},
        )
        # No named operator pool and no operator Pod range on the subnetwork.
        self.assertFalse(
            any(pool.name == "lumeflow-operators" for pool in cluster.node_pools)
        )

    def test_provisionBuildsTheShapeTheRequestCarries(self) -> None:
        provisioner = self._provision(_kubernetesRequest(shape=loadBuiltinShape("standard")))

        _, cluster = provisioner.container_api.created[0]
        pool = cluster.node_pools[0]
        self.assertEqual(pool.config.machine_type, "n2-highmem-16")
        self.assertEqual(list(pool.locations), list(_ZONES))
        self.assertEqual(pool.config.kubelet_config.cpu_manager_policy, "static")
        self.assertEqual(
            {limit.resource_type: limit.maximum for limit in cluster.autoscaling.resource_limits},
            {"cpu": 8240, "memory": 33152},
        )

    def test_theCreatedClusterPassesTheDeployPreflight(self) -> None:
        provisioner = self._provision(_kubernetesRequest())

        # The deploy that follows reads the cluster GKE now reports.
        provisioner.preflightKubernetesExecutorOptIn(
            request=_kubernetesRequest(), resolved_region="us-central1"
        )

    def test_anExistingClusterIsNotCreatedAgain(self) -> None:
        provisioner = _TestProvisioner(
            container_api=_FakeContainerApi(clusters=(_shapeCluster(),)),
            compute=_ProvisioningComputeClient(subnetworks=(_compliantSubnetwork(),)),
        )
        provisioner._requirePrerequisites = lambda: None

        provisioner.provision(request=_kubernetesRequest())

        self.assertEqual(provisioner.container_api.created, [])

    def test_theManagedSubnetworkCarriesOnlyThePodAndServiceRanges(self) -> None:
        compute = _ProvisioningComputeClient()
        provisioner = _TestProvisioner(compute=compute)
        provisioner._requirePrerequisites = lambda: None

        provisioner.provision(request=_kubernetesRequest())

        node_subnet = next(
            created for created in compute.created_subnetworks
            if created["subnetwork_name"] == "test-subnet"
        )
        self.assertEqual(
            [name for name, _cidr in node_subnet["secondary_ranges"]],
            ["test-cluster-pods", "test-cluster-services"],
        )

    def test_provisionCreatesNoNodePortFirewallAndNoIlbSubnet(self) -> None:
        # Boundary design section 13: no firewall rule opens a NodePort to the
        # internet and no internal load-balancer subnet is created.
        provisioner = self._provision(_kubernetesRequest())
        compute = provisioner.compute

        self.assertTrue(compute.firewalls, "the VM subnet's own rules are still created")
        for firewall in compute.firewalls:
            with self.subTest(firewall=firewall["firewall_name"]):
                self.assertNotIn("0.0.0.0/0", tuple(firewall.get("source_ranges", ())))
                self.assertFalse(firewall["firewall_name"].endswith("-demo-nodeports"))
        created = [subnetwork["subnetwork_name"] for subnetwork in compute.created_subnetworks]
        self.assertTrue(created)
        self.assertFalse(any(name.endswith("ilb-subnet") for name in created), created)


class GkeRefusedShapeTests(unittest.TestCase):
    """A shape the region cannot hold is refused by `provision()` before any
    cloud write: no API enabled, no subnetwork, firewall or NAT, no cluster."""

    def _refuse(self, request: ProvisionRequest, pattern: str) -> None:
        compute = _ProvisioningComputeClient(subnetworks=(_compliantSubnetwork(),))
        provisioner = _TestProvisioner(compute=compute)
        provisioner._requirePrerequisites = lambda: None

        with self.assertRaisesRegex(ValueError, pattern):
            provisioner.provision(request=request)

        self.assertEqual(provisioner.api_factory.service_usage.enabled, [])
        self.assertEqual(compute.created_subnetworks, [])
        self.assertEqual(compute.firewalls, [])
        self.assertNotIn("createRouter", compute.reads)
        self.assertNotIn("upsertNat", compute.reads)
        self.assertEqual(provisioner.container_api.created, [])

    def test_tooFewZonesForTheShapeWritesNothing(self) -> None:
        self._refuse(
            _kubernetesRequest(
                shape=loadBuiltinShape("small"),
                topology_resolved_zones=("us-central1-a", "us-central1-b"),
            ),
            "shape 'small' spans 3 zone\\(s\\) but the region resolved 2",
        )

    def test_aQuorumWiderThanTheShapesZonesWritesNothing(self) -> None:
        # The substrate spreads strictly over the shape's zones, one replica per
        # zone; a `2/3` quorum in a one-zone control pool would leave two
        # replicas Pending, so it is refused before any write.
        document = canonicalDocument(loadBuiltinShape("test")).replace('"quorum":"1/1"', '"quorum":"2/3"')
        shape = loadShapeDocument(document, source="test-with-a-2-of-3-quorum")
        self._refuse(
            _kubernetesRequest(shape=shape),
            "strict zone spread cannot be satisfied: replica_count=3, resolved_zone_count=1",
        )

    def test_aZoneOutsideTheRegionWritesNothing(self) -> None:
        self._refuse(
            _kubernetesRequest(
                shape=loadBuiltinShape("test"),
                topology_resolved_zones=("europe-west1-b",),
            ),
            "europe-west1-b are not in region us-central1",
        )

    def test_anUnknownControlMachineTypeWritesNothing(self) -> None:
        document = canonicalDocument(loadBuiltinShape("test")).replace("e2-standard-4", "e2-custom-6-24576")
        shape = loadShapeDocument(document, source="custom-test-shape")
        self.assertEqual(shape.spec.controlPool.machineType, "e2-custom-6-24576")
        self._refuse(
            _kubernetesRequest(shape=shape),
            "control pool machine type 'e2-custom-6-24576' has no known capacity",
        )


class GkeExistingClusterPreflightTests(unittest.TestCase):
    def _provisioner(self, *, cluster: container_v1.Cluster | None) -> _TestProvisioner:
        clusters = () if cluster is None else (cluster,)
        return _TestProvisioner(container_api=_FakeContainerApi(clusters=clusters))

    def _refusal(self, cluster: container_v1.Cluster) -> str:
        provisioner = self._provisioner(cluster=cluster)
        with self.assertRaises(RuntimeError) as caught:
            provisioner.preflightKubernetesExecutorOptIn(
                request=_kubernetesRequest(), resolved_region="us-central1"
            )
        # Read-only, like every finding on this path.
        self.assertEqual(provisioner.container_api.created, [])
        self.assertEqual(provisioner.compute.reads, [])
        return str(caught.exception)

    def test_preflightPassesForEveryShapesNapClusterWithoutMutating(self) -> None:
        for name in ("test", "small", "standard"):
            with self.subTest(shape=name):
                provisioner = self._provisioner(cluster=_shapeCluster(name))

                provisioner.preflightKubernetesExecutorOptIn(
                    request=_kubernetesRequest(), resolved_region="us-central1"
                )

                self.assertEqual(provisioner.container_api.created, [])
                # Only `getCluster`: no subnetwork read, no Compute call at all.
                self.assertEqual(provisioner.compute.reads, [])

    def test_preflightRefusesAClusterWithoutNodeAutoProvisioning(self) -> None:
        cluster = _shapeCluster()
        cluster.autoscaling = container_v1.ClusterAutoscaling()

        message = self._refusal(cluster)

        self.assertIn("does not have node auto-provisioning enabled", message)
        self.assertNotIn("control pool", message)

    def test_preflightRefusesAControlPoolWithoutTheControlLabel(self) -> None:
        cluster = _shapeCluster()
        # The control pool as the shape builds it, less its label.
        cluster.node_pools = [
            container_v1.NodePool(
                name="control",
                initial_node_count=1,
                config=container_v1.NodeConfig(machine_type="e2-standard-4"),
            )
        ]

        message = self._refusal(cluster)

        self.assertIn(
            "control pool 'control' is missing node label lumesof.dev/control-pool=true", message
        )

    def test_preflightRefusesAClusterWithOnlyTheRetiredOperatorPool(self) -> None:
        # A cluster created before shapes: a default pool and the named operator
        # pool, no NAP. It is refused rather than deployed to, naming both.
        cluster = _shapeCluster()
        cluster.autoscaling = container_v1.ClusterAutoscaling()
        cluster.node_pools = [
            container_v1.NodePool(name="default-pool"),
            container_v1.NodePool(
                name="lumeflow-operators",
                config=container_v1.NodeConfig(
                    labels={"lumeflow.io/operator-node-pool": "lumeflow-operators"}
                ),
            ),
        ]

        message = self._refusal(cluster)

        self.assertIn("node auto-provisioning", message)
        self.assertIn("control pool 'control' is absent", message)
        self.assertIn("read-only and changed nothing", message)

    def test_preflightRejectsAClusterMissingEveryPrerequisite(self) -> None:
        cluster = container_v1.Cluster(
            name="test-cluster",
            endpoint="10.20.30.40",
            current_master_version="1.27.3-gke.100",
            cluster_ipv4_cidr="172.16.0.0/14",
            services_ipv4_cidr="192.168.0.0/20",
        )

        message = self._refusal(cluster)

        self.assertIn("neither Dataplane V2 nor the Calico NetworkPolicy addon", message)
        self.assertIn("'1.27.3-gke.100' but native sidecars require 1.29 or later", message)
        self.assertIn("node auto-provisioning", message)
        self.assertIn("control pool 'control' is absent", message)

    def test_preflightAcceptsCalicoInsteadOfDataplaneV2(self) -> None:
        cluster = _shapeCluster()
        cluster.network_config = container_v1.NetworkConfig()
        cluster.network_policy = container_v1.NetworkPolicy(enabled=True)
        provisioner = self._provisioner(cluster=cluster)

        provisioner.preflightKubernetesExecutorOptIn(
            request=_kubernetesRequest(), resolved_region="us-central1"
        )

    def test_preflightAcceptsGkesManagedServiceRange(self) -> None:
        # A GKE Standard 1.29+ cluster created with the defaults gets its Service
        # range from GKE's managed range. It is public address space, but the
        # operator egress policy excludes it, so the cluster is acceptable.
        for services in ("34.118.224.0/20", "34.118.228.0/22"):
            with self.subTest(services=services):
                cluster = _shapeCluster()
                cluster.services_ipv4_cidr = services
                provisioner = self._provisioner(cluster=cluster)

                provisioner.preflightKubernetesExecutorOptIn(
                    request=_kubernetesRequest(), resolved_region="us-central1"
                )

    def test_preflightRejectsAPublicServiceRange(self) -> None:
        # Public space outside GKE's managed range is inside the operator egress
        # policy's public allowance, so on such a cluster the API server's
        # ClusterIP and every in-cluster Service the design denies stay
        # reachable from operator Pods.
        for services in ("35.200.0.0/20", "34.118.0.0/16"):
            with self.subTest(services=services):
                cluster = _shapeCluster()
                cluster.services_ipv4_cidr = services

                message = self._refusal(cluster)

                self.assertIn(
                    "Service range outside private address space or GKE's managed "
                    "Service range (34.118.224.0/20)",
                    message,
                )
                self.assertIn(f"observed: {services}", message)
                self.assertIn("Kubernetes API server", message)

    def test_preflightRejectsAPublicPodRange(self) -> None:
        # GKE's managed Service range is accepted for Services only.
        for pods in ("34.64.0.0/14", "34.118.224.0/20"):
            with self.subTest(pods=pods):
                cluster = _shapeCluster()
                cluster.cluster_ipv4_cidr = pods

                message = self._refusal(cluster)

                self.assertIn("Pod range outside private address space", message)
                self.assertIn(f"observed: {pods}", message)

    def test_preflightRejectsAnUnreadableRange(self) -> None:
        # An unreadable range is not evidence of a private one, and the check
        # exists to confirm the policy's assumption rather than to assume it.
        cluster = _shapeCluster()
        cluster.services_ipv4_cidr = ""

        self.assertIn("does not report a readable IPv4 Service range", self._refusal(cluster))

    def test_preflightReadsRangesFromTheAllocationPolicyWhenTopLevelIsUnset(self) -> None:
        # GKE reports the ranges in two places, and a cluster read can carry
        # either. Treating the allocation policy's value as absent would reject a
        # compliant cluster.
        cluster = _shapeCluster()
        cluster.cluster_ipv4_cidr = ""
        cluster.services_ipv4_cidr = ""
        cluster.ip_allocation_policy = container_v1.IPAllocationPolicy(
            use_ip_aliases=True,
            cluster_secondary_range_name="test-cluster-pods",
            services_secondary_range_name="test-cluster-services",
            cluster_ipv4_cidr_block="172.16.0.0/14",
            services_ipv4_cidr_block="192.168.0.0/20",
        )
        provisioner = self._provisioner(cluster=cluster)

        provisioner.preflightKubernetesExecutorOptIn(
            request=_kubernetesRequest(), resolved_region="us-central1"
        )

    def test_preflightSkipsWhenClusterDoesNotExistYet(self) -> None:
        provisioner = self._provisioner(cluster=None)

        provisioner.preflightKubernetesExecutorOptIn(
            request=_kubernetesRequest(), resolved_region="us-central1"
        )

    def test_preflightSkipsForANonKubernetesExecutor(self) -> None:
        # `""` is the bug-shaped value that still reaches this guard's false
        # branch (the tracked `isKubernetesExecutorType` /
        # `defaultedExecutorType` divergence), not a mode anything relies on.
        provisioner = self._provisioner(cluster=container_v1.Cluster(name="test-cluster"))

        provisioner.preflightKubernetesExecutorOptIn(
            request=_kubernetesRequest(executor_type=""), resolved_region="us-central1"
        )

    def test_preflightTreatsADisabledContainerApiAsNoClusterExisting(self) -> None:
        # The preflight deliberately runs before enableApis, so a brand-new
        # cluster in a fresh project must not abort on the 403 that a never
        # enabled Container API answers with.
        api = _FakeContainerApi()
        reads: list[str] = []

        def _serviceDisabled(*, name: str):
            reads.append(name)
            raise googleExceptions.PermissionDenied(
                "Kubernetes Engine API has not been used in project test-project "
                "before or it is disabled. reason: SERVICE_DISABLED"
            )

        api.get_cluster = _serviceDisabled
        provisioner = _TestProvisioner(container_api=api)

        provisioner.preflightKubernetesExecutorOptIn(
            request=_kubernetesRequest(), resolved_region="us-central1"
        )

        self.assertEqual(
            reads, ["projects/test-project/locations/us-central1/clusters/test-cluster"]
        )

    def test_preflightResolvesItsOwnRegionWhenNotGivenOne(self) -> None:
        # The deploy path has no resolved topology to hand in.
        cluster = _shapeCluster()
        cluster.autoscaling = container_v1.ClusterAutoscaling()
        provisioner = self._provisioner(cluster=cluster)

        with self.assertRaisesRegex(RuntimeError, "cannot opt in"):
            provisioner.preflightKubernetesExecutorOptIn(request=_kubernetesRequest())

    def test_provisionRunsPreflightBeforeEnablingAnyApi(self) -> None:
        cluster = _shapeCluster()
        cluster.autoscaling = container_v1.ClusterAutoscaling()
        provisioner = self._provisioner(cluster=cluster)
        provisioner._requirePrerequisites = lambda: None

        with self.assertRaises(RuntimeError) as raised:
            provisioner.provision(request=_kubernetesRequest())

        self.assertIn("cannot opt in to the Kubernetes operator executor", str(raised.exception))
        self.assertEqual(provisioner.api_factory.service_usage.enabled, [])
        self.assertEqual(provisioner.container_api.created, [])


class GkeKubernetesExecutorRuntimeContextTests(unittest.TestCase):
    def test_runtimeContextNamesNoOperatorPoolAndNoPodRange(self) -> None:
        provisioner = _TestProvisioner()

        context = provisioner.resolveRuntimeContext(
            request=_kubernetesRequest(), resolved_region="us-central1"
        )

        self.assertEqual(context.executor_type, "kubernetes")
        # Operators are placed by the operator class; no provider names a pool.
        self.assertFalse(hasattr(context, "executor_operator_node_pool"))
        self.assertEqual(context.executor_operator_pod_range_name, "")

    def test_runtimeContextHasNoOperatorFieldsForANonKubernetesExecutor(self) -> None:
        provisioner = _TestProvisioner()

        context = provisioner.resolveRuntimeContext(
            request=_kubernetesRequest(executor_type=""), resolved_region="us-central1"
        )

        self.assertEqual(context.executor_operator_pod_range_name, "")

    def test_launchCommandNamesNapAndNoOperatorPoolOrRange(self) -> None:
        provisioner = _TestProvisioner()
        request = _kubernetesRequest()
        context = provisioner.resolveRuntimeContext(request=request, resolved_region="us-central1")

        rendered = provisioner.renderLaunchCommand(
            request=request, context=context, resolved_region="us-central1"
        )

        self.assertIn("Executor type: kubernetes", rendered)
        self.assertIn("Executor operator nodes: node auto-provisioning", rendered)
        self.assertNotIn("--executor-type", rendered)
        self.assertNotIn("--executor-operator-node-pool", rendered)
        self.assertNotIn("--executor-operator-pod-range-name", rendered)
        # The shape sets the zones, the zone spread and the operator resources,
        # so the printed create names only the shape (`test`, the default).
        self.assertIn("--shape=test", rendered)
        for retired in ("--topology-resolved-zones", "--opnet-zone-spread-policy", "--executor-operator-cpu-request"):
            self.assertNotIn(retired, rendered)

    def test_theRuntimeContextsZonesAreTheShapesControlPoolZones(self) -> None:
        # The zones the substrate spreads over (section 6.1): the first
        # `spec.controlPool.zones` of the region's, in the provisioner's order.
        provisioner = _TestProvisioner()
        for name, expected in (("test", _ZONES[:1]), ("small", _ZONES), ("standard", _ZONES)):
            with self.subTest(shape=name):
                context = provisioner.resolveRuntimeContext(
                    request=_kubernetesRequest(shape=loadBuiltinShape(name)),
                    resolved_region="us-central1",
                    resolved_zones=_ZONES,
                )
                self.assertEqual(context.topology_resolved_zones, expected)


class GkeLaunchSummaryTests(unittest.TestCase):
    """The summary `clusters create` prints names the cluster API, not Flow Server's targets."""

    def test_theSummaryPrintsTheClusterApiPortForwardAndNoDirectTarget(self) -> None:
        request = ProvisionRequest(
            provider_id="gke",
            cluster_name="test-user",
            namespace="lumeflow-demo",
            topology_region="us-central1",
            config={"project_id": "test-project"},
        )
        context = ClusterRuntimeContext(
            provider_id="gke",
            kube_context="gke_test-project_us-central1_test-user",
            namespace="lumeflow-demo",
            public_host="34.10.20.30",
        )

        summary = _TestProvisioner().renderLaunchCommand(request=request, context=context)

        self.assertIn(
            "kubectl --context=gke_test-project_us-central1_test-user -n lumeflow-demo "
            "port-forward svc/cluster-api 8080:80",
            summary,
        )
        self.assertIn("--cluster-api-url=http://127.0.0.1:8080", summary)
        for direct in ("Flow server public target", "Config service public target"):
            self.assertNotIn(direct, summary)
        # No internal load-balancer subnet to name (boundary design section 13).
        self.assertNotIn("--ilb-subnet-name", summary)
        # The smoke launcher is told the cluster API, not the node's address.
        smoke = summary[summary.index("Run smoke separately"):]
        self.assertNotIn("--public-host", smoke)



class _KubectlAnsweringOrchestrator(DeployOrchestrator):
    """The real orchestrator, kubectl answered: the cluster's API server is at
    one address, the one read a render of a new cluster makes."""

    def _captureKubectl(self, *, request, args, namespace) -> str:
        if args[:2] == ["get", "endpoints"]:
            return json.dumps(
                {"subsets": [{"addresses": [{"ip": "10.20.30.40"}], "ports": [{"port": 443, "protocol": "TCP"}]}]}
            )
        raise AssertionError(f"unexpected kubectl call: {args}")


class GkeFlowServerIdentityTests(unittest.TestCase):
    """Flow Server binds to no Google service account, from create to render.

    The path `lumectl clusters create --provider=gke` runs: a whole
    `provision()` (the real provisioner and `GkeLifecycleClient`), the deploy
    request built from the runtime context it returns
    (`buildDeployRequest(runtime_context=...)`), and the real orchestrator's
    materialization of that request. Google's APIs and kubectl are the only
    things stood in for.
    """

    def test_aCreatedGkeClusterRendersFlowServerBoundToNoGoogleAccount(self) -> None:
        provisioner = _TestProvisioner(
            compute=_ProvisioningComputeClient(subnetworks=(_compliantSubnetwork(),))
        )
        provisioner._requirePrerequisites = lambda: None
        request = _kubernetesRequest()

        result = provisioner.provision(request=request)

        # The provisioner has no IAM step: it creates no account, binds no
        # Workload Identity and grants no registry role, and its summary names
        # no Google service account.
        self.assertNotIn("GCP service account", result.message)
        self.assertTrue(result.runtime_context.public_host)

        deployRequest = buildDeployRequest(
            provider_id="gke",
            kube_context="",
            namespace="",
            public_host="",
            shape=request.shape,
            image_tag="test-tag",
            cluster_id="44444444-4444-4444-4444-444444444444",
            cluster_name=request.cluster_name,
            gcloud_access_token="token-123",
            runtime_context=result.runtime_context,
        )
        with tempfile.TemporaryDirectory() as outputDir:
            _KubectlAnsweringOrchestrator().prepareDeploymentPlan(request=deployRequest, output_dir=outputDir)
            serviceAccounts = [
                doc
                for path in sorted(Path(outputDir).rglob("*.yaml"))
                for doc in yaml.safe_load_all(path.read_text(encoding="utf-8"))
                if isinstance(doc, dict) and doc.get("kind") == "ServiceAccount"
            ]

        flowServerAccounts = [
            account
            for account in serviceAccounts
            if account["metadata"]["name"] == namespacePosture.FLOW_SERVER_SERVICE_ACCOUNT_NAME
        ]
        # The Security Controller admits Flow Server by this ServiceAccount, so
        # it is still rendered: only its Google binding is gone.
        self.assertTrue(flowServerAccounts, "the render has no Flow Server ServiceAccount")
        for account in serviceAccounts:
            with self.subTest(serviceAccount=account["metadata"]["name"]):
                annotations = dict(account["metadata"].get("annotations") or {})
                self.assertEqual(
                    [key for key in annotations if key.startswith("iam.gke.io/")],
                    [],
                    "a ServiceAccount is bound to a Google service account",
                )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
