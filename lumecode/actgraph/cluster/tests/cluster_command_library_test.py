import base64
import contextlib
import dataclasses
import io
import json
import os
import shutil
import tempfile
import unittest

from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.actgraph.cluster.cluster_command_library import (
    KUBECONFIG_DEVELOPER_REGISTRY_WARNING,
    KUBERNETES_RENDER_CONFIG_KEYS,
    ClusterCommandExecutor,
    DEFAULT_DEPLOY_IMAGE_TAG,
    DEFAULT_DEPLOY_IMAGE_TAG_NO_BUILD,
    RecordedDeployInputsError,
    buildDeployRequest,
    buildProvisionRequest,
    buildRedeployRequest,
    defaultProvisionerFactory,
)
from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape, shapeHash
from lumecode.actgraph.cluster.shape_adjustments import adjustShapeForProvider
from lumecode.actgraph.cluster.kubeconfig_provisioner import KubeconfigProvisioner
from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    ProvisionRequest,
    ProvisionResult,
)
from lumecode.actgraph.cluster.deploy_orchestration import (
    DeployOrchestrator,
    deployInputsFromRequest,
)


def _deployRequestWithPool(**kwargs):
    """`buildDeployRequest`, then the provisioner-resolved Pod range a recorded
    request carries (no flag sets it any more)."""
    podRange = kwargs.pop("executor_operator_pod_range_name", "")
    return dataclasses.replace(
        buildDeployRequest(**kwargs),
        executor_operator_pod_range_name=podRange,
    )


class _FakeDeployOrchestrator:
    def __init__(self) -> None:
        self.requests = []

    def deploy(self, *, request) -> None:
        self.requests.append(request)


class _FakeProvisioner:
    def __init__(self, *, provider_id: str) -> None:
        self.provider_id = provider_id
        self.provision_requests = []
        self.teardown_requests = []
        self.prepare_launch_requests = []
        self.reconcile_requests = []

    def provision(self, *, request) -> ProvisionResult:
        self.provision_requests.append(request)
        return ProvisionResult(
            runtime_context=ClusterRuntimeContext(
                provider_id=self.provider_id,
                require_tls=request.require_tls,
                kube_context=f"{self.provider_id}-context",
                namespace=request.namespace or "lumeflow-demo",
                public_host="192.168.49.2" if self.provider_id == "local" else "34.10.20.30",
                # Carried from the request. buildDeployRequest prefers the
                # runtime context over the CLI value, so a context that dropped
                # the executor type would silently replace the one the caller
                # asked for. This is the contract every provisioner is expected
                # to meet, not a description of what they all do today.
                executor_type=request.executor_type,
                oci_registry_type=request.oci_registry_type,
            ),
            created=True,
            message=f"{self.provider_id}-launch-summary\n",
        )

    def teardown(self, *, request) -> None:
        self.teardown_requests.append(request)

    def resolveRuntimeContext(self, *, request) -> ClusterRuntimeContext:
        return ClusterRuntimeContext(
            provider_id=self.provider_id,
            require_tls=request.require_tls,
            kube_context=request.kube_context,
            namespace=request.namespace,
            public_host=request.public_host,
            executor_type=request.executor_type,
            oci_registry_type=request.oci_registry_type,
        )

    def renderLaunchCommand(self, *, request, context) -> str:
        return f"{self.provider_id}-launch-summary\n"

    def prepareLaunchCommand(self, *, request) -> str:
        self.prepare_launch_requests.append(request)
        return f"{self.provider_id}-launch-summary\n"

    def reconcileHostRouting(self, *, request) -> None:
        self.reconcile_requests.append(request)


class ClusterCommandLibraryTests(unittest.TestCase):
    def test_buildDeployRequestUsesRuntimeContextOverrides(self) -> None:
        request = buildDeployRequest(
            provider_id="local",
            kube_context="ignored-context",
            namespace="ignored-namespace",
            public_host="127.0.0.1",
            executor_type="kubernetes",
            image_tag="",
            build=True,
            clean=True,
            max_parallelism="7",
            runtime_context=ClusterRuntimeContext(
                provider_id="gke",
                require_tls=True,
                kube_context="gke-context",
                namespace="lumeflow-gke",
                public_host="34.10.20.30",
                external_hosts=("34.10.20.30",),
                internal_hosts=("10.128.0.12",),
                executor_type="kubernetes",
                oci_registry_type="gcr",
                topology_region="us-central1",
                topology_requested_zones=("us-central1-c", "us-central1-a"),
                topology_resolved_zones=("us-central1-c", "us-central1-a"),
            ),
        )

        self.assertEqual(request.provider_id, "gke")
        self.assertEqual(request.kube_context, "gke-context")
        self.assertEqual(request.namespace, "lumeflow-gke")
        self.assertEqual(request.public_host, "34.10.20.30")
        self.assertEqual(request.external_hosts, ("34.10.20.30",))
        self.assertEqual(request.internal_hosts, ("10.128.0.12",))
        self.assertEqual(request.executor_type, "kubernetes")
        self.assertTrue(request.require_tls)
        self.assertEqual(request.image_tag, DEFAULT_DEPLOY_IMAGE_TAG)
        self.assertTrue(request.build)
        self.assertTrue(request.clean)
        self.assertEqual(request.max_parallelism, 7)
        self.assertEqual(request.topology_region, "us-central1")
        self.assertEqual(request.topology_requested_zones, ("us-central1-a", "us-central1-c"))
        self.assertEqual(request.topology_resolved_zones, ("us-central1-a", "us-central1-c"))

    def test_buildDeployRequestThreadsTlsAndTokenOptions(self) -> None:
        request = buildDeployRequest(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-gke",
            public_host="34.10.20.30",
            executor_type="kubernetes",
            require_tls=True,
            gcloud_access_token="token-123",
            config={"project_id": "test-project", "region": "us-central1"},
        )

        self.assertTrue(request.require_tls)
        self.assertEqual(request.gcloud_access_token, "token-123")
        self.assertEqual(
            request.config,
            {"project_id": "test-project", "region": "us-central1"},
        )

    def test_buildDeployRequestRefusesOutOfRangeMaxDeliveryAttempts(self) -> None:
        # The executor type is also invalid, so the message shows the range
        # check runs before any other step.
        for value in (-1, 2147483648):
            with self.assertRaises(ValueError) as caught:
                buildDeployRequest(
                    provider_id="gke",
                    kube_context="gke-context",
                    namespace="lumeflow-gke",
                    public_host="34.10.20.30",
                    executor_type="not-an-executor",
                    substrate_max_delivery_attempts=value,
                )
            self.assertEqual(
                str(caught.exception),
                "--substrate-max-delivery-attempts must be between 0 and 2147483647.",
                msg=f"value={value}",
            )

    def test_tlsDefaultsByProvider(self) -> None:
        self.assertFalse(buildProvisionRequest(provider_id="local").require_tls)
        self.assertTrue(buildProvisionRequest(provider_id="gke").require_tls)
        for provider_id, expected in (("local", False), ("gke", True)):
            with self.subTest(provider_id=provider_id):
                request = buildDeployRequest(
                    provider_id=provider_id,
                    kube_context="ctx",
                    namespace="lumeflow",
                    public_host="127.0.0.1",
                    executor_type="kubernetes",
                )
                self.assertEqual(request.require_tls, expected)

    def test_bothBuildersCarryTheShapeAndAnAbsentOneIsTest(self) -> None:
        # An absent `--shape` is `test` (CLUSTER_SHAPES_DESIGN.md section 4.4).
        test = loadBuiltinShape("test")
        standard = loadBuiltinShape("standard")
        self.assertEqual(buildProvisionRequest(provider_id="gke").shape, test)
        self.assertEqual(buildProvisionRequest(provider_id="gke", shape=standard).shape, standard)
        deploy = buildDeployRequest(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-gke",
            public_host="34.10.20.30",
            shape=standard,
        )
        self.assertEqual(shapeHash(deploy.shape), shapeHash(standard))

    def test_localAndKubeconfigTakeEveryShapeAsGiven(self) -> None:
        # The builders adjust nothing: the caller adjusted the shape before
        # storing it (CLUSTER_SHAPES_DESIGN.md section 8.1), and a redeploy
        # renders that stored document.
        for provider_id, extra in (("local", {}), ("kubeconfig", {"kube_context": "byo"})):
            for name in ("test", "small", "standard"):
                with self.subTest(provider_id=provider_id, shape=name):
                    shape = loadBuiltinShape(name)
                    provision = buildProvisionRequest(provider_id=provider_id, shape=shape, **extra)
                    deploy = buildDeployRequest(
                        provider_id=provider_id,
                        kube_context="byo",
                        namespace="lumeflow",
                        public_host="10.0.0.5",
                        shape=shape,
                    )
                    self.assertIs(provision.shape, shape)
                    self.assertIs(deploy.shape, shape)

    def test_buildDeployRequestDefaultsToLatestInTagModeWithoutBuild(self) -> None:
        # gke is always tag mode, so no --build and no --image-tag still
        # renders `latest` there.
        request = buildDeployRequest(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-demo",
            public_host="34.10.20.30",
            executor_type="kubernetes",
            image_tag="",
            build=False,
        )

        self.assertEqual(request.image_source, "tag")
        self.assertEqual(request.release_tag, "")
        self.assertEqual(request.image_tag, DEFAULT_DEPLOY_IMAGE_TAG_NO_BUILD)
        self.assertEqual(request.oci_registry_type, "gcr")

    def test_theLoreHostIsStrippedDefaultsEmptyAndMustBeABareHost(self) -> None:
        """The value becomes the Security Controller's `--lore-registry-host`.

        That flag's value is a pull Secret `auths` key the kubelet matches
        against image references, so it is `host[:port]` and nothing more: a
        DNS name and a port in 1..65535, the binary's own rule.
        """

        def _request(**overrides):
            return buildDeployRequest(
                provider_id="gke",
                kube_context="gke-context",
                namespace="lumeflow-demo",
                public_host="34.10.20.30",
                executor_type="kubernetes",
                **overrides,
            )

        self.assertEqual(_request().oci_registry_lore_host, "")
        self.assertEqual(
            _request(oci_registry_lore_host="  lore.example.test\n").oci_registry_lore_host,
            "lore.example.test",
        )
        self.assertEqual(
            _request(oci_registry_lore_host="LORE.example.test:5000").oci_registry_lore_host,
            "LORE.example.test:5000",
        )
        for refused in (
            "https://x",
            "a/b",
            "a b",
            "user@lore",
            "lore:abc",
            "lore:",
            "a:b:c",
            "lore?x",
            "#x",
            "lore:0",
            "lore:65536",
        ):
            with self.subTest(value=refused):
                with self.assertRaisesRegex(ValueError, "--oci-registry-lore-host"):
                    _request(oci_registry_lore_host=refused)

    def test_buildDeployRequestOnLocalWithoutBuildOrTagIsReleaseModeAtStable(self) -> None:
        request = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            executor_type="kubernetes",
            image_tag="",
            build=False,
        )

        self.assertEqual(request.image_source, "release")
        self.assertEqual(request.release_tag, "stable")
        self.assertEqual(request.image_tag, "stable")
        self.assertTrue(request.pin_images)
        self.assertEqual(request.image_overrides, ())
        # Release mode pulls the public SDK registry, so no pull secret.
        self.assertEqual(request.oci_registry_type, "none")

    def test_buildDeployRequestCarriesTheReleaseFlags(self) -> None:
        override = "registry.example/flow@sha256:" + "0" * 64
        request = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            release="1.1.0",
            image=[f"flow_server={override}"],
            no_pin=True,
        )

        self.assertEqual(request.image_source, "release")
        self.assertEqual(request.release_tag, "1.1.0")
        self.assertEqual(request.image_tag, "1.1.0")
        self.assertFalse(request.pin_images)
        self.assertEqual(request.image_overrides, (("flow_server", override),))

    def test_aNamedRegistryTypeStillWinsInReleaseMode(self) -> None:
        request = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            oci_registry_type="gcr",
        )

        self.assertEqual(request.image_source, "release")
        self.assertEqual(request.oci_registry_type, "gcr")

    def test_buildDeployRequestRefusesReleaseWithBuild(self) -> None:
        with self.assertRaisesRegex(ValueError, "^--release and --no-pin need release mode"):
            buildDeployRequest(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="127.0.0.1",
                build=True,
                release="1.1.0",
            )

    def test_buildProvisionRequestPicksTheImageSourceFromTheCallersFlags(self) -> None:
        # `up` builds the provision request from the raw flags, so its default
        # tag cannot force tag mode.
        release_request = buildProvisionRequest(provider_id="local")
        self.assertEqual(release_request.image_source, "release")
        self.assertEqual(release_request.release_tag, "stable")
        self.assertEqual(release_request.image_tag, "stable")
        self.assertEqual(release_request.oci_registry_type, "none")

        tag_request = buildProvisionRequest(provider_id="local", image_tag="v9")
        self.assertEqual(tag_request.image_source, "tag")
        self.assertEqual(tag_request.image_tag, "v9")

        build_request = buildProvisionRequest(provider_id="local", build=True)
        self.assertEqual(build_request.image_source, "tag")
        self.assertEqual(build_request.image_tag, DEFAULT_DEPLOY_IMAGE_TAG)

        with self.assertRaisesRegex(ValueError, "^--release and --no-pin need release mode"):
            buildProvisionRequest(provider_id="gke", no_pin=True)

    def test_theUpDeployRequestIsReleaseModeFromTheRuntimeContext(self) -> None:
        request = buildDeployRequest(
            provider_id="local",
            kube_context="",
            namespace="",
            public_host="",
            release="1.1.0",
            runtime_context=ClusterRuntimeContext(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="192.168.49.2",
                oci_registry_type="none",
            ),
        )

        self.assertEqual(request.image_source, "release")
        self.assertEqual(request.image_tag, "1.1.0")

    def test_buildProvisionRequestAppliesCloudDefaultClusterNames(self) -> None:
        gke_request = buildProvisionRequest(
            provider_id="gke",
            project_id="test-project",
        )
        self.assertEqual(gke_request.provider_id, "gke")
        self.assertTrue(bool(gke_request.cluster_name))

    def test_buildProvisionRequestCapturesManagedNetworkConfig(self) -> None:
        request = buildProvisionRequest(
            provider_id="gke",
            cluster_name="test-gke",
            project_id="test-project",
            gcloud_access_token="token-123",
            subnetwork_name="test-gke-nodes",
            pod_secondary_range_name="test-gke-pods",
            pod_secondary_range_cidr="172.16.0.0/14",
            service_secondary_range_name="test-gke-services",
            service_secondary_range_cidr="192.168.0.0/20",
            vm_subnet_name="test-gke-vm-subnet",
            vm_subnet_cidr="10.200.0.0/24",
            ilb_subnet_name="test-gke-ilb-subnet",
            ilb_subnet_cidr="10.201.0.0/24",
            cloud_router_name="test-gke-vm-nat-router",
            cloud_nat_name="test-gke-vm-nat",
            vm_firewall_rule_name="test-gke-vm-egress",
            vm_network_tag="test-gke-vm",
        )

        self.assertEqual(request.config["pod_secondary_range_name"], "test-gke-pods")
        self.assertEqual(request.config["pod_secondary_range_cidr"], "172.16.0.0/14")
        self.assertEqual(request.config["service_secondary_range_name"], "test-gke-services")
        self.assertEqual(request.config["service_secondary_range_cidr"], "192.168.0.0/20")
        self.assertEqual(request.config["vm_subnet_name"], "test-gke-vm-subnet")
        self.assertEqual(request.config["vm_subnet_cidr"], "10.200.0.0/24")
        self.assertEqual(request.config["ilb_subnet_name"], "test-gke-ilb-subnet")
        self.assertEqual(request.config["ilb_subnet_cidr"], "10.201.0.0/24")
        self.assertEqual(request.config["cloud_router_name"], "test-gke-vm-nat-router")
        self.assertEqual(request.config["cloud_nat_name"], "test-gke-vm-nat")
        self.assertEqual(request.config["vm_firewall_rule_name"], "test-gke-vm-egress")
        self.assertEqual(request.config["vm_network_tag"], "test-gke-vm")

    def test_runCommandRoutesPrintLaunchCommandAndRefusesTheRemovedCommands(self) -> None:
        provisioners = {
            "local": _FakeProvisioner(provider_id="local"),
            "gke": _FakeProvisioner(provider_id="gke"),
        }
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=_FakeDeployOrchestrator,
            provisioner_factory=lambda provider_id: provisioners[provider_id],
        )
        request = buildProvisionRequest(
            provider_id="gke",
            cluster_name="test-gke",
            project_id="test-project",
            gcloud_access_token="token-123",
        )

        launch_output = executor.runCommand(command="print-launch-command", provision_request=request)

        self.assertEqual(launch_output, "gke-launch-summary\n")
        self.assertEqual(len(provisioners["gke"].prepare_launch_requests), 1)
        for removed in ("up", "deploy"):
            with self.subTest(command=removed):
                with self.assertRaisesRegex(ValueError, f"Unsupported command: {removed}"):
                    executor.runCommand(command=removed, provision_request=request)
        # `create` provisions and deploys: it needs the deploy request factory.
        with self.assertRaisesRegex(ValueError, "runtime_context_deploy_request_factory"):
            executor.runCommand(command="create", provision_request=request)
        self.assertEqual(provisioners["gke"].provision_requests, [])

    def test_gkeCommandsRequireExplicitAccessToken(self) -> None:
        provisioner = _FakeProvisioner(provider_id="gke")
        executor = ClusterCommandExecutor(provisioner_factory=lambda _: provisioner)

        with self.assertRaisesRegex(ValueError, "gcloud-access-token is required"):
            executor.create(
                provision_request=buildProvisionRequest(provider_id="gke"),
                runtime_context_deploy_request_factory=lambda context: self.fail("deployed"),
            )

    def test_runCommandRoutesCreateThroughRuntimeContextFactory(self) -> None:
        provisioners = {
            "local": _FakeProvisioner(provider_id="local"),
            "gke": _FakeProvisioner(provider_id="gke"),
        }
        fake_orchestrator = _FakeDeployOrchestrator()
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=lambda: fake_orchestrator,
            provisioner_factory=lambda provider_id: provisioners[provider_id],
        )
        provision_request = buildProvisionRequest(
            provider_id="local",
            cluster_name="minikube-1",
            executor_type="kubernetes",
            build=True,
            clean=True,
        )

        executor.runCommand(
            command="create",
            provision_request=provision_request,
            runtime_context_deploy_request_factory=lambda runtime_context: buildDeployRequest(
                provider_id="ignored",
                kube_context="ignored",
                namespace="ignored",
                public_host="ignored",
                executor_type="kubernetes",
                build=provision_request.build,
                clean=provision_request.clean,
                runtime_context=runtime_context,
            ),
        )

        self.assertEqual(len(provisioners["local"].provision_requests), 1)
        self.assertEqual(len(fake_orchestrator.requests), 1)
        self.assertEqual(fake_orchestrator.requests[0].provider_id, "local")
        # The executor type the caller asked for survives the trip through the
        # runtime context, which buildDeployRequest prefers over the CLI value.
        self.assertEqual(fake_orchestrator.requests[0].executor_type, "kubernetes")
        self.assertEqual(fake_orchestrator.requests[0].public_host, "192.168.49.2")
        self.assertTrue(fake_orchestrator.requests[0].build)
        self.assertTrue(fake_orchestrator.requests[0].clean)

    def test_deployRequestBuilderRejectsTheRemovedLocalExecutorType(self) -> None:
        """`executor_type="local"` must be refused, and the refusal must say what is allowed.

        There is no CLI flag for the executor type any more, but
        `buildDeployRequest` takes the value as a library parameter -- `up`
        calls it from a runtime context, and the wrapper scripts build requests
        directly -- so the vocabulary has to be enforced here.
        """
        with self.assertRaises(ValueError) as caught:
            buildDeployRequest(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="192.168.49.2",
                executor_type="local",
            )

        self.assertIn("Unsupported executor type: local", str(caught.exception))
        self.assertIn("Supported executor types: kubernetes", str(caught.exception))

    def test_provisionRequestBuilderRejectsTheRemovedLocalExecutorType(self) -> None:
        with self.assertRaises(ValueError) as caught:
            buildProvisionRequest(provider_id="local", executor_type="local")

        self.assertIn("Unsupported executor type: local", str(caught.exception))
        self.assertIn("Supported executor types: kubernetes", str(caught.exception))

    def test_reconcileHostRoutingRejectsNonLocalProvider(self) -> None:
        provisioners = {
            "local": _FakeProvisioner(provider_id="local"),
            "gke": _FakeProvisioner(provider_id="gke"),
        }
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=_FakeDeployOrchestrator,
            provisioner_factory=lambda provider_id: provisioners[provider_id],
        )
        request = buildProvisionRequest(provider_id="gke")

        with self.assertRaisesRegex(ValueError, "reconcile-host-routing"):
            executor.runCommand(command="reconcile-host-routing", provision_request=request)

class KubernetesExecutorOptInTests(unittest.TestCase):
    def test_theRetiredOperatorAndSizingParametersAreGone(self) -> None:
        # Every size comes from the shape (CLUSTER_SHAPES_DESIGN.md section 9):
        # neither builder takes the retired flags' values any more.
        for retired in (
            "executor_operator_node_pool",
            "executor_operator_pod_range_name",
            "executor_operator_pod_range_cidr",
            "executor_operator_machine_type",
            "machine_type",
            "node_count",
            "flow_db_ha_profile",
            "topology_requested_zones",
            "topology_resolved_zones",
            "topology_zone_spread_policy",
            # Kubeconfig `--node-names` (CLUSTER_SHAPES_DESIGN.md section 9).
            "node_names",
        ):
            with self.subTest(retired=retired):
                with self.assertRaises(TypeError):
                    buildProvisionRequest(provider_id="gke", **{retired: "x"})
        for retired in (
            "substrate_quorum",
            "flow_db_ha_profile",
            "topology_zone_spread_policy",
            "executor_operator_node_pool",
            "node_names",
        ):
            with self.subTest(retired=retired):
                with self.assertRaises(TypeError):
                    buildDeployRequest(
                        provider_id="gke",
                        kube_context="ctx",
                        namespace="ns",
                        public_host="1.2.3.4",
                        **{retired: "x"},
                    )

    def test_provisionRequestAcceptsKubernetesExecutorOnLocalProvider(self) -> None:
        request = buildProvisionRequest(provider_id="local", executor_type="kubernetes")

        self.assertEqual(request.executor_type, "kubernetes")

    def test_deployRequestPrefersRuntimeContextOperatorOptions(self) -> None:
        runtimeContext = ClusterRuntimeContext(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-demo",
            public_host="34.10.20.30",
            executor_type="kubernetes",
            executor_operator_pod_range_name="resolved-pods",
            oci_registry_type="gcr",
        )

        request = buildDeployRequest(
            provider_id="gke",
            kube_context="ignored",
            namespace="ignored",
            public_host="ignored",
            executor_type="kubernetes",
            runtime_context=runtimeContext,
        )

        self.assertEqual(request.executor_type, "kubernetes")
        self.assertEqual(request.executor_operator_pod_range_name, "resolved-pods")
        self.assertFalse(hasattr(request, "executor_operator_node_pool"))

    def test_unsupportedExecutorTypeIsStillRejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unsupported executor type: k8s"):
            buildProvisionRequest(provider_id="gke", executor_type="k8s")

    def test_mixedCaseExecutorTypeReachesTheRequestNormalized(self) -> None:
        # Normalization happens once, at the top of each builder. A value that
        # validates has to be stored lowercased: a request carrying "Kubernetes"
        # is compared against the lowercase names everywhere downstream.
        provision = buildProvisionRequest(
            provider_id="gke",
            executor_type="Kubernetes",
        )
        deploy = buildDeployRequest(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-gke",
            public_host="34.10.20.30",
            executor_type="KUBERNETES",
        )

        self.assertEqual(provision.executor_type, "kubernetes")
        self.assertEqual(deploy.executor_type, "kubernetes")

    def test_defaultExecutorTypeIsKubernetesWithNoOperatorOptions(self) -> None:
        localProvision = buildProvisionRequest(provider_id="local")
        gkeProvision = buildProvisionRequest(provider_id="gke")
        localDeploy = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="192.168.49.2",
        )

        for request in (localProvision, gkeProvision, localDeploy):
            self.assertEqual(request.executor_type, "kubernetes")
        for request in (localProvision, gkeProvision):
            for retired in (
                "executor_operator_node_pool",
                "executor_operator_pod_range_name",
                "executor_operator_pod_range_cidr",
                "executor_operator_machine_type",
            ):
                self.assertNotIn(retired, request.config)
        self.assertEqual(localDeploy.executor_operator_pod_range_name, "")


class _PreflightRecordingProvisioner(_FakeProvisioner):
    """A provisioner whose preflight records its request and can refuse."""

    def __init__(self, *, provider_id: str = "gke", rejection: str = "") -> None:
        super().__init__(provider_id=provider_id)
        self._rejection = rejection
        self.preflight_requests = []

    def preflightKubernetesExecutorOptIn(self, *, request, resolved_region: str = "") -> None:
        self.preflight_requests.append((request, resolved_region))
        if self._rejection:
            raise RuntimeError(self._rejection)


class KubernetesExecutorDeployPreflightTests(unittest.TestCase):
    def _deployRequest(self, **overrides):
        kwargs = {
            "provider_id": "gke",
            "kube_context": "gke-context",
            "namespace": "lumeflow-demo",
            "public_host": "34.10.20.30",
            "executor_type": "kubernetes",
            "executor_operator_pod_range_name": "ops-pods",
            "cluster_name": "test-cluster",
            "gcloud_access_token": "token-123",
            # No subnetwork_name: `deploy` has no --subnetwork-name flag, so the
            # real caller never puts one in config. Supplying one here hid that
            # the preflight required it.
            "config": {"project_id": "test-project", "region": "us-central1"},
        }
        kwargs.update(overrides)
        return _deployRequestWithPool(**kwargs)

    def _executor(self, provisioner):
        orchestrator = _FakeDeployOrchestrator()
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=lambda: orchestrator,
            provisioner_factory=lambda provider_id: provisioner,
        )
        return executor, orchestrator

    def test_deployRunsThePreflightAndForwardsTheOperatorOptions(self) -> None:
        provisioner = _PreflightRecordingProvisioner()
        executor, orchestrator = self._executor(provisioner)

        executor.deploy(request=self._deployRequest())

        self.assertEqual(len(provisioner.preflight_requests), 1)
        provisionRequest, _ = provisioner.preflight_requests[0]
        self.assertEqual(provisionRequest.executor_type, "kubernetes")
        self.assertEqual(provisionRequest.cluster_name, "test-cluster")
        self.assertNotIn("executor_operator_node_pool", provisionRequest.config)
        self.assertEqual(provisionRequest.config["executor_operator_pod_range_name"], "ops-pods")
        # `deploy` has no --subnetwork-name flag, so the forwarded config carries
        # none. The preflight must resolve the subnetwork from the cluster it is
        # inspecting rather than requiring one here.
        self.assertNotIn("subnetwork_name", provisionRequest.config)
        self.assertEqual(len(orchestrator.requests), 1)

    def test_aKubeconfigDeployHandsTheImageSourceToThePreflightAndTheDeploy(self) -> None:
        # The kubeconfig preflight picks the egress probe image from these.
        provisioner = _PreflightRecordingProvisioner(provider_id="kubeconfig")
        executor, orchestrator = self._executor(provisioner)
        override = "registry.example/busybox@sha256:" + "0" * 64

        executor.deploy(
            request=self._deployRequest(
                provider_id="kubeconfig",
                kube_context="byo",
                executor_operator_pod_range_name="",
                release="1.1.0",
                image=[f"egress_probe={override}"],
                no_pin=True,
            )
        )

        provisionRequest, _ = provisioner.preflight_requests[0]
        self.assertEqual(provisionRequest.image_source, "release")
        self.assertEqual(provisionRequest.release_tag, "1.1.0")
        self.assertFalse(provisionRequest.pin_images)
        self.assertEqual(provisionRequest.image_overrides, (("egress_probe", override),))
        deployed = orchestrator.requests[0]
        self.assertEqual(deployed.image_source, "release")
        self.assertEqual(deployed.release_tag, "1.1.0")
        self.assertFalse(deployed.pin_images)
        self.assertEqual(deployed.image_overrides, (("egress_probe", override),))

    def test_deployRefusesBeforeAnyManifestIsDeployed(self) -> None:
        # The whole point of the preflight: a cluster is never left with operator
        # manifests it cannot schedule.
        provisioner = _PreflightRecordingProvisioner(
            rejection="existing GKE cluster 'test-cluster' cannot opt in"
        )
        executor, orchestrator = self._executor(provisioner)

        with self.assertRaisesRegex(RuntimeError, "cannot opt in"):
            executor.deploy(request=self._deployRequest())

        self.assertEqual(orchestrator.requests, [])

    def test_everyProviderRunsItsOwnPreflightOnDeploy(self) -> None:
        """One preflight per provider, and it is the deploy's own provisioner.

        A kubeconfig cluster is checked by the kubeconfig preflight and a GKE
        cluster by the GKE one; local's is the base no-op, because the
        provisioner created the cluster to spec. Asserted through the factory
        the executor was handed, so a deploy that reached another provider's
        preflight -- the shape of the check this replaced -- fails here.
        """
        for provider_id, kube_context, token in (
            ("local", "minikube", ""),
            ("gke", "gke-context", "token-123"),
            ("kubeconfig", "my-cluster", ""),
        ):
            with self.subTest(provider=provider_id):
                provisioner = _PreflightRecordingProvisioner(provider_id=provider_id)
                requestedProviders = []
                orchestratorFake = _FakeDeployOrchestrator()

                def _factory(requested_provider_id, provisioner=provisioner):
                    requestedProviders.append(requested_provider_id)
                    return provisioner

                executor = ClusterCommandExecutor(
                    deploy_orchestrator_factory=lambda: orchestratorFake,
                    provisioner_factory=_factory,
                )

                executor.deploy(
                    request=self._deployRequest(
                        provider_id=provider_id,
                        kube_context=kube_context,
                        public_host="10.0.0.5",
                        executor_type="kubernetes",
                        executor_operator_pod_range_name=(
                            "ops-pods" if provider_id == "gke" else ""
                        ),
                        gcloud_access_token=token,
                    )
                )

                self.assertEqual(len(provisioner.preflight_requests), 1)
                preflightRequest, _ = provisioner.preflight_requests[0]
                self.assertEqual(preflightRequest.provider_id, provider_id)
                self.assertEqual(set(requestedProviders), {provider_id})
                self.assertEqual(len(orchestratorFake.requests), 1)

    def test_aKubeconfigPreflightRefusalStopsTheDeploy(self) -> None:
        provisioner = _PreflightRecordingProvisioner(
            provider_id="kubeconfig",
            rejection="storage class check: no default StorageClass",
        )
        executor, orchestrator = self._executor(provisioner)

        with self.assertRaisesRegex(RuntimeError, "no default StorageClass"):
            executor.deploy(
                request=self._deployRequest(
                    provider_id="kubeconfig",
                    kube_context="my-cluster",
                    public_host="10.0.0.5",
                    executor_operator_pod_range_name="",
                    gcloud_access_token="",
                )
            )

        self.assertEqual(orchestrator.requests, [])


class _KubeconfigFakeProvisioner(_FakeProvisioner):
    """A kubeconfig provisioner that answers with a preflight's own outcome.

    The two fields under test are what the real preflight resolves -- the
    StorageClass stateful claims bind to, and whether the substrate's raft
    volume is a claim or an emptyDir -- so a fake that left them at their
    defaults would prove the deploy carried nothing.
    """

    def __init__(
        self, *, stateful_storage_class: str, ephemeral_substrate: bool
    ) -> None:
        super().__init__(provider_id="kubeconfig")
        self._statefulStorageClass = stateful_storage_class
        self._ephemeralSubstrate = ephemeral_substrate
        self.resolve_requests = []

    def resolveRuntimeContext(self, *, request) -> ClusterRuntimeContext:
        self.resolve_requests.append(request)
        return ClusterRuntimeContext(
            provider_id="kubeconfig",
            require_tls=False,
            kube_context=request.kube_context,
            namespace=request.namespace or "lumeflow",
            public_host=request.public_host,
            executor_type=request.executor_type,
            oci_registry_type="none",
            stateful_storage_class=self._statefulStorageClass,
            ephemeral_substrate=self._ephemeralSubstrate,
        )

    def preflightKubernetesExecutorOptIn(self, *, request, resolved_region: str = "") -> None:
        return None


class KubeconfigDeployNormalizationTests(unittest.TestCase):
    """A bare `deploy --provider=kubeconfig` picks the preflight's answers up.

    `deploy` is reachable without a `provision` in the same invocation, and the
    renderer cannot query a cluster, so the two settings only a preflight can
    resolve have to come off the provisioner here.
    """

    def _deploy(self, *, provisioner, **overrides):
        kwargs = {
            "provider_id": "kubeconfig",
            "kube_context": "my-cluster",
            "namespace": "lumeflow",
            "public_host": "10.0.0.5",
            "executor_type": "kubernetes",
        }
        kwargs.update(overrides)
        orchestrator = _FakeDeployOrchestrator()
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=lambda: orchestrator,
            provisioner_factory=lambda provider_id: provisioner,
        )
        executor.deploy(request=buildDeployRequest(**kwargs))
        return orchestrator.requests[0]

    def test_theResolvedStorageClassAndSubstrateDecisionReachTheDeploy(self) -> None:
        provisioner = _KubeconfigFakeProvisioner(
            stateful_storage_class="fast-ssd", ephemeral_substrate=True
        )

        request = self._deploy(provisioner=provisioner)

        self.assertEqual(request.stateful_storage_class, "fast-ssd")
        self.assertTrue(request.ephemeral_substrate)
        self.assertEqual(request.oci_registry_type, "none")

    def test_theProvisionersFalseOverridesTheFlag(self) -> None:
        """False is an answer, not the absence of one.

        A caller who passed `--ephemeral-substrate` against a cluster whose
        StorageClass can bind claims must get claims: the preflight is what
        read the cluster, and keeping the flag here would render the emptyDir
        the preflight said was not needed.
        """
        provisioner = _KubeconfigFakeProvisioner(
            stateful_storage_class="fast-ssd", ephemeral_substrate=False
        )

        request = self._deploy(provisioner=provisioner, ephemeral_substrate=True)

        self.assertFalse(request.ephemeral_substrate)

    def test_theFlagsTravelToTheProvisionerAsConfig(self) -> None:
        """The provisioner reads the flags off `config`, under its own keys."""
        provisioner = _KubeconfigFakeProvisioner(
            stateful_storage_class="fast-ssd", ephemeral_substrate=False
        )

        self._deploy(
            provisioner=provisioner,
            storage_class="fast-ssd",
            pod_cidr="10.244.0.0/16",
            service_cidr="10.96.0.0/12",
            allow_no_egress=True,
        )

        self.assertEqual(len(provisioner.resolve_requests), 1)
        config = provisioner.resolve_requests[0].config
        self.assertEqual(config["kubeconfig.storage_class"], "fast-ssd")
        self.assertEqual(config["kubeconfig.pod_cidr"], "10.244.0.0/16")
        self.assertEqual(config["kubeconfig.service_cidr"], "10.96.0.0/12")
        self.assertEqual(config["kubeconfig.allow_no_egress"], "true")
        self.assertEqual(config["kubeconfig.ephemeral_substrate"], "false")


class _StatefulKubeconfigProvisioner(_FakeProvisioner):
    """A provisioner that only knows the StorageClass once it has preflighted.

    This is `KubeconfigProvisioner`'s real shape: the preflight reads the
    cluster and keeps the outcome, and `resolveRuntimeContext` answers from it
    when there is one and from the flags when there is not. A fake that
    answered the same way whether or not it had preflighted could not tell the
    two apart, which is what this class detects.
    """

    def __init__(self) -> None:
        super().__init__(provider_id="kubeconfig")
        self._outcome: tuple[str, bool] | None = None

    def preflightKubernetesExecutorOptIn(self, *, request, resolved_region: str = "") -> None:
        self._outcome = ("cluster-default-class", True)

    def resolveRuntimeContext(self, *, request) -> ClusterRuntimeContext:
        storage_class, ephemeral_substrate = self._outcome or ("", False)
        return ClusterRuntimeContext(
            provider_id="kubeconfig",
            require_tls=False,
            kube_context=request.kube_context,
            namespace=request.namespace,
            public_host=request.public_host,
            executor_type=request.executor_type,
            oci_registry_type="none",
            stateful_storage_class=storage_class,
            ephemeral_substrate=ephemeral_substrate,
        )


class KubeconfigPreflightOutcomeReachesTheRenderTest(unittest.TestCase):
    """One provisioner per deploy, and the preflight before the runtime context.

    The bug this exists for: `deploy` built a provisioner per step, so the
    preflight's answers were thrown away and the runtime context fell back to
    the flags. A deploy that named no `--storage-class` then rendered without
    the `stateful-storage` capability and `flow-db` refused -- on a cluster
    whose preflight had just resolved a usable default class.
    """

    def test_theRenderPolicyComesFromThePreflightThatJustRan(self) -> None:
        orchestrator = _FakeDeployOrchestrator()
        # A fresh provisioner per call, exactly like `defaultProvisionerFactory`.
        # If `deploy` asked the factory twice, the second object would have no
        # outcome and would answer from the flags.
        builtProvisioners = []

        def _factory(provider_id):
            provisioner = _StatefulKubeconfigProvisioner()
            builtProvisioners.append(provisioner)
            return provisioner

        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=lambda: orchestrator,
            provisioner_factory=_factory,
        )

        executor.deploy(
            request=buildDeployRequest(
                provider_id="kubeconfig",
                kube_context="my-cluster",
                namespace="lumeflow",
                public_host="10.0.0.5",
                executor_type="kubernetes",
            )
        )

        self.assertEqual(len(builtProvisioners), 1)
        deployed = orchestrator.requests[0]
        self.assertEqual(deployed.stateful_storage_class, "cluster-default-class")
        self.assertTrue(deployed.ephemeral_substrate)


class _PreflightFreeKubeconfigProvisioner(KubeconfigProvisioner):
    """The real provisioner with only the cluster read taken out.

    `resolveRuntimeContext` is the code under test, so it runs unchanged. Its
    preflight is the one part that needs a cluster, and it is replaced with a
    recorder: everything else -- the config keys, the defaults, the namespace
    and the NodePort targets -- is the real thing.
    """

    def __init__(self) -> None:
        super().__init__()
        self.preflight_requests = []

    def preflightKubernetesExecutorOptIn(self, *, request, resolved_region: str = "") -> None:
        self.preflight_requests.append(request)


class KubeconfigDeployCarriesTheCallersOptionsTest(unittest.TestCase):
    """A bare `deploy` hands the preflight and the runtime context one config."""

    def _deploy(self, **overrides):
        kwargs = {
            "provider_id": "kubeconfig",
            "kube_context": "my-cluster",
            "namespace": "lumeflow",
            "public_host": "10.0.0.5",
            "executor_type": "kubernetes",
        }
        kwargs.update(overrides)
        provisioner = _PreflightFreeKubeconfigProvisioner()
        orchestrator = _FakeDeployOrchestrator()
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=lambda: orchestrator,
            provisioner_factory=lambda provider_id: provisioner,
        )
        executor.deploy(request=_deployRequestWithPool(**kwargs))
        return provisioner, orchestrator.requests[0]

    def test_theShapesFlowDbProfileReachesThePreflight(self) -> None:
        provisioner, _ = self._deploy()

        self.assertEqual(
            provisioner.preflight_requests[0].config["flow_db_ha_profile"], "single"
        )

    def test_theRuntimeContextIsResolvedFromTheSameConfig(self) -> None:
        """One dictionary for both calls, so the two cannot disagree."""
        provisioner, deployed = self._deploy()

        self.assertEqual(deployed.namespace, "lumeflow")
        self.assertEqual(deployed.public_host, "10.0.0.5")
        self.assertFalse(deployed.require_tls)
        self.assertEqual(deployed.oci_registry_type, "none")


class KubeconfigRequestBuilderTests(unittest.TestCase):
    """What the two request builders accept and refuse for the new provider."""

    def _provision(self, **overrides):
        kwargs = {"provider_id": "kubeconfig", "kube_context": "my-cluster"}
        kwargs.update(overrides)
        return buildProvisionRequest(**kwargs)

    def _deploy(self, **overrides):
        kwargs = {
            "provider_id": "kubeconfig",
            "kube_context": "my-cluster",
            "namespace": "lumeflow",
            "public_host": "10.0.0.5",
        }
        kwargs.update(overrides)
        return buildDeployRequest(**kwargs)

    def test_theProvisionRequestCarriesEveryKubeconfigFlag(self) -> None:
        request = self._provision(
            public_host="10.0.0.5",
            storage_class="fast-ssd",
            pod_cidr="10.244.0.0/16",
            service_cidr="10.96.0.0/12",
            ephemeral_substrate=True,
            allow_no_egress=True,
        )

        self.assertEqual(request.public_host, "10.0.0.5")
        self.assertEqual(request.config["kubeconfig.storage_class"], "fast-ssd")
        self.assertEqual(request.config["kubeconfig.pod_cidr"], "10.244.0.0/16")
        self.assertEqual(request.config["kubeconfig.service_cidr"], "10.96.0.0/12")
        self.assertEqual(request.config["kubeconfig.ephemeral_substrate"], "true")
        self.assertEqual(request.config["kubeconfig.allow_no_egress"], "true")
        self.assertNotIn("kubeconfig.node_names", request.config)
        self.assertNotIn("executor_operator_node_pool", request.config)
        # The `test` shape's Flow DB profile, which the kubeconfig preflight reads.
        self.assertEqual(request.config["flow_db_ha_profile"], "single")

    def test_anUnnamedKubeContextIsRefused(self) -> None:
        for builder in (self._provision, self._deploy):
            with self.subTest(builder=builder.__name__):
                with self.assertRaisesRegex(
                    ValueError, "--context is required with --provider=kubeconfig"
                ):
                    builder(kube_context="")

    def test_theRegistryDefaultsToNone(self) -> None:
        self.assertEqual(self._provision().oci_registry_type, "none")
        self.assertEqual(self._deploy().oci_registry_type, "none")

    def test_gcrIsAcceptedAndWarns(self) -> None:
        """The developer flow is allowed, and says which flow it is.

        Pointing a kubeconfig deploy at the Lumesof dev registry is how an
        engineer reuses the images a local run already has. It is not how a
        self-hosted install gets them, and the warning tells them apart.
        """
        for builder in (self._provision, self._deploy):
            with self.subTest(builder=builder.__name__):
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed):
                    request = builder(oci_registry_type="gcr")

                self.assertEqual(request.oci_registry_type, "gcr")
                self.assertIn(
                    KUBECONFIG_DEVELOPER_REGISTRY_WARNING, printed.getvalue()
                )

    def test_theDefaultDoesNotWarn(self) -> None:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            self._deploy()

        self.assertNotIn(KUBECONFIG_DEVELOPER_REGISTRY_WARNING, printed.getvalue())

    def test_theRegistryDefaultIsUnchangedOnTheOtherProviders(self) -> None:
        self.assertEqual(
            buildProvisionRequest(provider_id="local").oci_registry_type, "none"
        )
        # Tag mode keeps the `gcr` default on local.
        self.assertEqual(
            buildDeployRequest(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="192.168.49.2",
                image_tag="v1",
            ).oci_registry_type,
            "gcr",
        )
        # Release mode pulls the public SDK registry and defaults to `none`
        # (RELEASE_DESIGN.md §6).
        self.assertEqual(
            buildDeployRequest(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="192.168.49.2",
            ).oci_registry_type,
            "none",
        )

    def test_requireTlsIsRefused(self) -> None:
        for builder in (self._provision, self._deploy):
            with self.subTest(builder=builder.__name__):
                with self.assertRaisesRegex(
                    ValueError, "TLS is not available with --provider=kubeconfig"
                ):
                    builder(require_tls=True)

    def test_tlsIsOffByDefault(self) -> None:
        self.assertFalse(self._provision().require_tls)
        self.assertFalse(self._deploy().require_tls)

    def test_theAdjustedStandardShapesSingleFlowDbReachesThePreflight(self) -> None:
        # The caller stores the adjusted document (CLUSTER_SHAPES_DESIGN.md
        # section 8.1): `standard` with a `single` Flow DB, which the preflight
        # reads from config.
        adjusted = adjustShapeForProvider(
            providerId="kubeconfig", shape=loadBuiltinShape("standard")
        ).adjusted
        self.assertEqual(self._provision(shape=adjusted).config["flow_db_ha_profile"], "single")
        self.assertEqual(self._deploy(shape=adjusted).shape.spec.flowDb.profile, "single")

    def test_everyKubeconfigFlagIsRefusedOnAnotherProvider(self) -> None:
        for flag, kwargs in (
            ("--storage-class", {"storage_class": "fast-ssd"}),
            ("--pod-cidr", {"pod_cidr": "10.244.0.0/16"}),
            ("--service-cidr", {"service_cidr": "10.96.0.0/12"}),
            ("--ephemeral-substrate", {"ephemeral_substrate": True}),
            ("--allow-no-egress", {"allow_no_egress": True}),
        ):
            with self.subTest(flag=flag):
                with self.assertRaisesRegex(
                    ValueError, f"{flag} require --provider=kubeconfig"
                ):
                    buildProvisionRequest(provider_id="local", **kwargs)

    def test_theDeployBuilderRefusesTheKubeconfigFlagsToo(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "--storage-class require --provider=kubeconfig"
        ):
            buildDeployRequest(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="192.168.49.2",
                storage_class="fast-ssd",
            )

    def test_aCreateWithNoPublicHostIsRefusedBeforeAnyCommand(self) -> None:
        """The provisioner refuses it, and it refuses before it reads anything.

        Asserted through the real provisioner rather than a fake: the message
        and the ordering are the provisioner's, and a fake would repeat the
        test's own assumption.
        """
        executor = ClusterCommandExecutor(
            deploy_orchestrator_factory=_FakeDeployOrchestrator,
            provisioner_factory=lambda provider_id: KubeconfigProvisioner(),
        )

        with self.assertRaisesRegex(
            ValueError, "--public-host is required with --provider=kubeconfig"
        ):
            executor.create(
                provision_request=self._provision(),
                runtime_context_deploy_request_factory=lambda context: self.fail("deployed"),
            )

    def test_theDefaultProvisionerFactoryKnowsTheProvider(self) -> None:
        self.assertIsInstance(
            defaultProvisionerFactory("kubeconfig"), KubeconfigProvisioner
        )

    def test_severalMisplacedFlagsAreNamedTogether(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"--pod-cidr, --storage-class require --provider=kubeconfig",
        ):
            buildProvisionRequest(
                provider_id="gke",
                storage_class="fast-ssd",
                pod_cidr="10.244.0.0/16",
            )


class KubernetesRenderOptionValidationTests(unittest.TestCase):
    """The rendering options belong to the Kubernetes executor and only to it."""

    def test_renderOptionsUnderTheRemovedLocalExecutorAreRefused(self) -> None:
        # Kubernetes is the only executor type, so the render-option guard's
        # refusal branch is no longer reachable: the executor type is rejected
        # first. What still has to hold is that the combination is refused at
        # all, so a caller cannot smuggle operator settings in under a mode that
        # does not exist.
        with self.assertRaises(ValueError) as caught:
            buildDeployRequest(
                provider_id="local",
                kube_context="minikube",
                namespace="lumeflow-local",
                public_host="127.0.0.1",
                executor_type="local",
                config={"executor_sidecar_cpu_request": "250m"},
            )
        self.assertIn("Unsupported executor type: local", str(caught.exception))
        self.assertIn("Supported executor types: kubernetes", str(caught.exception))

    def test_renderOptionsAreAcceptedForTheKubernetesExecutor(self) -> None:
        request = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            executor_type="kubernetes",
            config={
                "executor_sidecar_cpu_request": "250m",
                "executor_sidecar_image": "registry.example/sidecar@sha256:abc",
            },
        )
        self.assertEqual(request.executor_type, "kubernetes")
        self.assertEqual(request.config["executor_sidecar_cpu_request"], "250m")

    def test_provisioningAlsoRefusesRenderOptionsForOtherExecutorTypes(self) -> None:
        # `up` provisions and deploys from one set of arguments. Validating only
        # in the deploy builder would let it provision first and reject the same
        # value afterwards, and would let a bare `create` drop the flag silently.
        with self.assertRaises(ValueError) as caught:
            buildProvisionRequest(
                provider_id="gke",
                cluster_name="test-cluster",
                executor_type="local",
                kubernetes_render_options={"executor_sidecar_image": "registry/x@sha256:a"},
            )
        self.assertIn("Unsupported executor type: local", str(caught.exception))
        self.assertIn("Supported executor types: kubernetes", str(caught.exception))

    def test_provisioningCarriesRenderOptionsForTheKubernetesExecutor(self) -> None:
        request = buildProvisionRequest(
            provider_id="gke",
            cluster_name="test-cluster",
            executor_type="kubernetes",
            kubernetes_render_options={
                "executor_sidecar_image": "registry/x@sha256:a",
                "executor_sidecar_cpu_request": "250m",
            },
        )
        self.assertEqual(request.config["executor_sidecar_image"], "registry/x@sha256:a")
        self.assertEqual(request.config["executor_sidecar_cpu_request"], "250m")

    def test_emptyRenderOptionsDoNotTripTheGuard(self) -> None:
        request = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            executor_type="kubernetes",
            config={configKey: "" for configKey in KUBERNETES_RENDER_CONFIG_KEYS},
        )
        self.assertEqual(request.executor_type, "kubernetes")


class BuildDeployRequestSecurityControllerBootstrapTest(unittest.TestCase):
    """`buildDeployRequest` reads both bootstrap secrets from files, never argv."""

    def _writeSecretFile(self, *, name: str, contents: str) -> str:
        directory = tempfile.mkdtemp()
        path = os.path.join(directory, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(contents)
        self.addCleanup(shutil.rmtree, directory, True)
        return path

    def _buildRequest(self, **overrides):
        arguments = dict(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            executor_type="kubernetes",
        )
        arguments.update(overrides)
        return buildDeployRequest(**arguments)

    def test_bootstrapFilesAreReadIntoTheDeployRequest(self) -> None:
        token = base64.urlsafe_b64encode(os.urandom(32)).decode("ascii").rstrip("=")
        clusterSecret = base64.b64encode(os.urandom(32)).decode("ascii")
        # Trailing newlines are what `openssl rand ... > file` and every editor
        # produce, and must not become part of the secret.
        tokenPath = self._writeSecretFile(name="token", contents=f"{token}\n")
        clusterSecretPath = self._writeSecretFile(
            name="cluster-secret", contents=f"{clusterSecret}\n"
        )

        request = self._buildRequest(
            security_controller_bootstrap_token_file=tokenPath,
            security_controller_cluster_secret_file=clusterSecretPath,
        )

        self.assertEqual(request.security_controller_bootstrap_token, token)
        self.assertEqual(request.security_controller_cluster_secret, clusterSecret)

    def test_bootstrapFieldsDefaultToEmptyWithoutTheFlags(self) -> None:
        request = self._buildRequest()

        self.assertEqual(request.security_controller_bootstrap_token, "")
        self.assertEqual(request.security_controller_cluster_secret, "")

    def test_simApiBaseUrlTravelsAsATypedFieldAndIsTrimmed(self) -> None:
        # A typed field, not a `config` entry: materialization reads it to
        # decide whether the Security Controller component is rendered at all.
        self.assertEqual(self._buildRequest().sim_api_base_url, "")
        request = self._buildRequest(sim_api_base_url="  https://sim.example.dev \n")
        self.assertEqual(request.sim_api_base_url, "https://sim.example.dev")

    def test_theTokenEnvironmentTravelsAsATypedField(self) -> None:
        # None unless supplied: `fake` mode renders the fake set, and a
        # `lumesof`-mode caller passes the environment it read (unified design
        # §4.5). Never a `config` entry: nothing derives it there.
        self.assertIsNone(self._buildRequest().token_env)
        request = self._buildRequest(token_env=_TOKEN_ENV)
        self.assertIs(request.token_env, _TOKEN_ENV)

    def test_missingBootstrapFilePropagatesFileNotFound(self) -> None:
        with self.assertRaises(FileNotFoundError):
            self._buildRequest(
                security_controller_bootstrap_token_file="/nonexistent/bootstrap-token"
            )

    def test_exactlyOneBootstrapFileIsAcceptedHereAndRefusedAtDeploy(self) -> None:
        tokenPath = self._writeSecretFile(name="token", contents="a-bootstrap-token")

        request = self._buildRequest(
            security_controller_bootstrap_token_file=tokenPath,
        )

        # Request construction does not enforce the pairing; the orchestrator is
        # the single enforcement point, because Cluster Manager builds a
        # `DeployRequest` directly and never passes through here.
        self.assertEqual(request.security_controller_bootstrap_token, "a-bootstrap-token")
        self.assertEqual(request.security_controller_cluster_secret, "")
        with self.assertRaisesRegex(ValueError, "must be set together"):
            DeployOrchestrator()._applySecurityControllerBootstrapSecret(
                request=request
            )


_TEST_SHAPE = loadBuiltinShape("test")
#: A managed environment's token environment (unified design §4.5).
_TOKEN_ENV = testTokenEnv(simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True)


class BuildRedeployRequestTest(unittest.TestCase):
    """`clusters redeploy`'s request, rebuilt from the deploy inputs a deploy recorded.

    The inputs are what `deployInputsFromRequest` writes for a request
    `buildDeployRequest` built, round-tripped through JSON as the store holds
    them.
    """

    _CLUSTER_UUID = "5a0c1000-0000-4000-8000-0000000000aa"
    _DIGEST_REF = "registry.example/flow@sha256:" + "0" * 64

    def _recorded(self, **overrides) -> dict:
        fields = dict(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="192.168.49.2",
            cluster_id=self._CLUSTER_UUID,
            image_tag="t1",
            log_level="DEBUG",
            gcloud_access_token="never-recorded",
            clean=True,
            build=True,
            config={"executor_sidecar_cpu_request": "250m"},
        )
        fields.update(overrides)
        return json.loads(json.dumps(deployInputsFromRequest(buildDeployRequest(**fields))))

    def test_theRecordedTokenEnvironmentIsReplayed(self) -> None:
        """A `lumesof`-mode record replays the token environment it deployed
        with, through JSON; a record of none replays none."""
        recorded = self._recorded(service_identity_authority="lumesof", token_env=_TOKEN_ENV)
        self.assertIsInstance(recorded["token_env"], dict)
        request = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID)
        self.assertEqual(request.token_env, _TOKEN_ENV)
        bare = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=self._recorded(), cluster_id=self._CLUSTER_UUID)
        self.assertIsNone(bare.token_env)
        with self.assertRaises(RecordedDeployInputsError):
            buildRedeployRequest(
                shape=_TEST_SHAPE,
                recorded_inputs=dict(recorded, token_env={"audience": "lumesof.dev"}),
                cluster_id=self._CLUSTER_UUID,
            )

    def test_theRedeployRendersTheShapeItIsGivenAndTheRecordNeverHoldsOne(self) -> None:
        # The record's inputs carry no shape: the record keeps its hash and the
        # shapes table the document (CLUSTER_SHAPES_DESIGN.md section 4.5).
        recorded = self._recorded()
        self.assertNotIn("shape", recorded)
        stored = loadBuiltinShape("standard")

        request = buildRedeployRequest(shape=stored, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID)

        self.assertIs(request.shape, stored)
        # A shape smuggled into the inputs is never what renders.
        smuggled = dict(recorded, shape={"metadata": {"name": "test"}})
        self.assertIs(
            buildRedeployRequest(shape=stored, recorded_inputs=smuggled, cluster_id=self._CLUSTER_UUID).shape,
            stored,
        )

    def test_withNoOverrideTheRecordedRequestComesBackWithThisCallsCredential(self) -> None:
        recorded = self._recorded()
        original = buildDeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="192.168.49.2",
            cluster_id=self._CLUSTER_UUID,
            image_tag="t1",
            log_level="DEBUG",
            config={"executor_sidecar_cpu_request": "250m"},
        )

        request = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID, gcloud_access_token="fresh"
        )

        self.assertEqual(request, dataclasses.replace(original, gcloud_access_token="fresh"))
        # `build` and `clean` are per call: the record's are not replayed.
        self.assertFalse(request.build)
        self.assertFalse(request.clean)

    def test_aRecordedCasTokenIsNeverReplayedAndLumectlIssuesAsItsGcloudIdentity(self) -> None:
        recorded = self._recorded()
        # `lumectl`'s own request opts into the gcloud identity, and the record
        # holds neither the choice nor a CA Service token.
        self.assertTrue(buildDeployRequest(
            provider_id="local", kube_context="minikube", namespace="lumeflow-local", public_host="192.168.49.2",
        ).cas_token_from_gcloud)
        self.assertNotIn("cas_access_token", recorded)
        self.assertNotIn("cas_token_from_gcloud", recorded)
        # A record carrying them anyway (an older recorder, a hand edit) is not
        # replayed: the redeploy takes the token and the choice per call.
        tampered = dict(recorded, cas_access_token="cas-tok", cas_token_from_gcloud=False)

        request = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=tampered, cluster_id=self._CLUSTER_UUID)

        self.assertEqual(request.cas_access_token, "")
        self.assertTrue(request.cas_token_from_gcloud)
        self.assertNotIn("cas-tok", repr(dataclasses.asdict(request)))

    def test_anImageTagOverrideReplacesTheRecordedTag(self) -> None:
        request = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=self._recorded(), cluster_id=self._CLUSTER_UUID, image_tag="t2"
        )

        self.assertEqual((request.image_source, request.image_tag), ("tag", "t2"))
        self.assertEqual(request.log_level, "DEBUG")

    def test_aReleaseReplacesARecordedTagAndAnImageTagReplacesARecordedRelease(self) -> None:
        toRelease = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=self._recorded(), cluster_id=self._CLUSTER_UUID, release="1.2.0"
        )
        self.assertEqual(
            (toRelease.image_source, toRelease.release_tag, toRelease.image_tag),
            ("release", "1.2.0", "1.2.0"),
        )

        recordedRelease = self._recorded(image_tag="", build=False, release="1.1.0", no_pin=True)
        kept = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=recordedRelease, cluster_id=self._CLUSTER_UUID)
        self.assertEqual((kept.image_source, kept.release_tag, kept.pin_images), ("release", "1.1.0", False))
        toTag = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recordedRelease, cluster_id=self._CLUSTER_UUID, image_tag="t3"
        )
        self.assertEqual((toTag.image_source, toTag.image_tag, toTag.pin_images), ("tag", "t3", True))

    def test_imageOverridesAreKeptUnlessReplaced(self) -> None:
        recorded = self._recorded(image=[f"flow_server={self._DIGEST_REF}"])

        kept = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID)
        replaced = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recorded,
            cluster_id=self._CLUSTER_UUID,
            image=[f"flow_db={self._DIGEST_REF}"],
        )

        self.assertEqual(kept.image_overrides, (("flow_server", self._DIGEST_REF),))
        self.assertEqual(replaced.image_overrides, (("flow_db", self._DIGEST_REF),))

    def test_anImageSidecarOverrideWinsOverTheRecordedExecutorSidecarImage(self) -> None:
        sidecarA = "registry.example/sidecar@sha256:" + "a" * 64
        sidecarB = "registry.example/sidecar@sha256:" + "b" * 64
        recorded = self._recorded(
            config={"executor_sidecar_cpu_request": "250m", "executor_sidecar_image": sidecarA}
        )

        kept = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID)
        replaced = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recorded,
            cluster_id=self._CLUSTER_UUID,
            image=[f"braft_opnet_sidecar={sidecarB}"],
        )

        self.assertEqual(kept.image_overrides, (("braft_opnet_sidecar", sidecarA),))
        self.assertEqual(kept.config["executor_sidecar_image"], sidecarA)
        self.assertEqual(replaced.image_overrides, (("braft_opnet_sidecar", sidecarB),))
        # The new ref is in the config the deploy renders from and records on success.
        self.assertEqual(replaced.config["executor_sidecar_image"], sidecarB)
        self.assertEqual(
            deployInputsFromRequest(replaced)["config"]["executor_sidecar_image"], sidecarB
        )
        self.assertEqual(replaced.config["executor_sidecar_cpu_request"], "250m")

    def test_theRecordedRegistryBaseIsReplayedUnlessThisCallBuildsOrChangesTheSource(self) -> None:
        recorded = {**self._recorded(), "registry_base": "registry.example/dev"}

        bare = buildRedeployRequest(shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID)
        retagged = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID, image_tag="t2"
        )
        rebuilt = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID, build=True
        )
        toRelease = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=recorded, cluster_id=self._CLUSTER_UUID, release="1.2.0"
        )

        self.assertEqual(bare.registry_base, "registry.example/dev")
        self.assertEqual(retagged.registry_base, "registry.example/dev")
        self.assertEqual(rebuilt.registry_base, "")
        self.assertEqual(toRelease.registry_base, "")

    def test_theTokenFilesAreReadOnThisCall(self) -> None:
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        tokenPath = os.path.join(directory, "token")
        secretPath = os.path.join(directory, "secret")
        with open(tokenPath, "w", encoding="utf-8") as handle:
            handle.write("bootstrap-token\n")
        with open(secretPath, "w", encoding="utf-8") as handle:
            handle.write("cluster-secret\n")

        request = buildRedeployRequest(
            shape=_TEST_SHAPE, recorded_inputs=self._recorded(),
            cluster_id=self._CLUSTER_UUID,
            security_controller_bootstrap_token_file=tokenPath,
            security_controller_cluster_secret_file=secretPath,
        )

        self.assertEqual(request.security_controller_bootstrap_token, "bootstrap-token")
        self.assertEqual(request.security_controller_cluster_secret, "cluster-secret")

    def test_anInputThisCodeDoesNotKnowIsRefused(self) -> None:
        with self.assertRaisesRegex(RecordedDeployInputsError, "not_a_field"):
            buildRedeployRequest(
                shape=_TEST_SHAPE, recorded_inputs={**self._recorded(), "not_a_field": 1},
                cluster_id=self._CLUSTER_UUID,
            )

    def test_aBadOverrideIsRefusedAsCreateRefusesIt(self) -> None:
        with self.assertRaisesRegex(ValueError, "^--release and --no-pin need release mode"):
            buildRedeployRequest(
                shape=_TEST_SHAPE, recorded_inputs=self._recorded(),
                cluster_id=self._CLUSTER_UUID,
                release="1.2.0",
                build=True,
            )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
