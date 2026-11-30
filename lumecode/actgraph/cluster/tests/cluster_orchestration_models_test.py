import unittest

from lumecode.test_apps.smoke_test import cluster_api_access
from lumecode.actgraph.cluster import components
from lumecode.actgraph.cluster.models import clusterApiConnectionGuidance
from lumecode.actgraph.cluster.models import CLUSTER_API_SERVICE_NAME
from lumecode.actgraph.cluster.models import CLUSTER_API_LOCAL_PORT
from lumecode.actgraph.cluster.models import CLUSTER_API_SERVICE_PORT

from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    DeployRequest,
    ProvisionRequest,
    ProvisionResult,
)
from lumecode.actgraph.cluster.provisioner import ClusterProvisioner


class _FakeProvisioner(ClusterProvisioner):
    def providerId(self) -> str:
        return "local"

    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        return ProvisionResult(
            runtime_context=self.resolveRuntimeContext(request=request),
            created=True,
            message=f"created {request.cluster_name}",
        )

    def teardown(self, *, request: ProvisionRequest) -> None:
        _ = request

    def resolveRuntimeContext(self, *, request: ProvisionRequest) -> ClusterRuntimeContext:
        return ClusterRuntimeContext(
            provider_id=request.provider_id,
            kube_context=request.kube_context,
            namespace=request.namespace,
            public_host=request.public_host,
            executor_type=request.executor_type,
            oci_registry_type=request.oci_registry_type,
            cluster_name=request.cluster_name,
        )

    def renderLaunchCommand(
        self,
        *,
        request: ProvisionRequest,
        context: ClusterRuntimeContext,
    ) -> str:
        _ = request
        return (
            f"provider={context.provider_id} "
            f"context={context.kube_context} "
            f"namespace={context.namespace}"
        )

    def prepareLaunchCommand(self, *, request: ProvisionRequest) -> str:
        return self.renderLaunchCommand(
            request=request,
            context=self.resolveRuntimeContext(request=request),
        )


class ClusterOrchestrationModelsTests(unittest.TestCase):
    def test_deployRequestDefaultsMatchCurrentDeployShape(self) -> None:
        request = DeployRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="127.0.0.1",
            image_tag="test-tag",
        )

        self.assertEqual(request.provider_id, "local")
        self.assertEqual(request.max_parallelism, 4)
        self.assertFalse(request.build)
        self.assertFalse(request.clean)
        # No default shape: `DeployOrchestrator.deploy` refuses a request
        # without one (CLUSTER_SHAPES_DESIGN.md section 4.4).
        self.assertIsNone(request.shape)
        for retired in ("substrate_quorum", "flow_db_ha_profile", "topology_zone_spread_policy"):
            self.assertFalse(hasattr(request, retired), retired)

    def test_provisionerInterfaceCarriesResolvedRuntimeContext(self) -> None:
        provisioner = _FakeProvisioner()
        request = ProvisionRequest(
            provider_id="local",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
            kube_context="minikube",
            public_host="192.168.49.2",
            oci_registry_type="none",
        )

        result = provisioner.provision(request=request)
        launch_command = provisioner.renderLaunchCommand(
            request=request,
            context=result.runtime_context,
        )

        self.assertTrue(result.created)
        self.assertEqual(result.message, "created lumeflow-local-cluster")
        self.assertEqual(result.runtime_context.provider_id, "local")
        self.assertEqual(result.runtime_context.kube_context, "minikube")
        self.assertEqual(result.runtime_context.namespace, "lumeflow-local")
        self.assertEqual(result.runtime_context.executor_type, "kubernetes")
        self.assertIn("provider=local", launch_command)
        self.assertIn("context=minikube", launch_command)


class ClusterApiConnectionGuidanceTests(unittest.TestCase):
    """What lumectl prints for reaching a deployed cluster: the gateway, port-forwarded."""

    def test_theGuidanceForwardsTheGatewaysServiceAndNamesTheUrl(self) -> None:
        guidance = clusterApiConnectionGuidance(kube_context="minikube", namespace="lumeflow-local")

        self.assertIn(
            "kubectl --context=minikube -n lumeflow-local port-forward svc/cluster-api 8080:80",
            guidance,
        )
        self.assertIn("http://127.0.0.1:8080", guidance)
        self.assertIn("lumectl jobs and requests commands reach it with --cluster <name>", guidance)
        for internal in ("30070", "30074", "flow-server", "config-query"):
            self.assertNotIn(internal, guidance)

    def test_theRestatedServiceIsTheOneTheGatewayRenders(self) -> None:
        self.assertEqual(CLUSTER_API_SERVICE_NAME, components.CLUSTER_API_SERVICE_NAME)
        self.assertEqual(CLUSTER_API_SERVICE_PORT, components.CLUSTER_API_SERVICE_PORT)

    def test_theSmokeAppsGuidanceNamesTheServiceTheGatewayRenders(self) -> None:
        # `cluster_api_access` restates them rather than depend on this
        # package; this is what keeps the restatement true.
        self.assertEqual(
            (
                cluster_api_access.GATEWAY_SERVICE_NAME,
                cluster_api_access.GATEWAY_SERVICE_PORT,
                cluster_api_access.LOCAL_FORWARDED_PORT,
            ),
            (components.CLUSTER_API_SERVICE_NAME, components.CLUSTER_API_SERVICE_PORT, CLUSTER_API_LOCAL_PORT),
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
