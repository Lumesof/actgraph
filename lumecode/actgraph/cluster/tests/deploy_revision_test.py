"""Every `DeployOrchestrator.deploy` run stamps its own revision.

This is the default-sweep guard for the per-deploy revision. The fuller
two-deploy cases live in `deploy_orchestration_test`, which is tagged manual,
so a regression that stopped `deploy()` generating a fresh revision -- every
deploy rendering the `render-only` sentinel, nothing rolling, and the stale
Security Controller and stale fake authority back -- would pass every test the
default `bazel test //lumecode/actgraph/cluster/...` runs. This one fails.

`deploy()` runs for real, twice, against a recording command runner and the
real materializer. Only plan application, the step that talks to a cluster, is
captured instead of executed.
"""

import base64
import logging
import os
import unittest

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.actgraph.cluster.components import (
    DEPLOY_REVISION_ANNOTATION,
    DEPLOY_REVISION_UNSET,
    SECURITY_CONTROLLER_COMPONENT_ID,
)
from lumecode.actgraph.cluster.deploy_orchestration import (
    CommandRunner,
    DeployOrchestrator,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    materializeClusterManifests,
)
from lumecode.actgraph.cluster.models import (
    ApplyDeploymentPlanRequest,
    DeployRequest,
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
    SecurityControllerTrust,
)
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")


logging.basicConfig(level=logging.INFO)

# A workload principal, the form the deploy's default-identity check requires.
_DEFAULT_IDENTITY = (
    "service:lumeflow-default@"
    "11111111-1111-1111-1111-111111111111-workloads.lumesof.dev"
)
_ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"
# A managed environment's token environment (unified design §4.5).
_TOKEN_ENV = testTokenEnv(simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True)


# What `kubectl get endpoints kubernetes -n default -o json` prints on a
# minikube cluster: the API server on the node's address and port. The deploy
# reads it before every render (the gateway's API-server egress, boundary
# design section 13), so the recording runner answers it as a cluster does.
_KUBE_API_ENDPOINTS_JSON = (
    '{"kind": "Endpoints", "apiVersion": "v1", "metadata": {"name": "kubernetes", '
    '"namespace": "default"}, "subsets": [{"addresses": [{"ip": "192.168.49.2"}], '
    '"ports": [{"name": "https", "port": 8443, "protocol": "TCP"}]}]}'
)


def _isKubeApiEndpointsRead(command: list[str]) -> bool:
    return "get" in command and "endpoints" in command and "kubernetes" in command


class _RecordingCommandRunner(CommandRunner):
    """Records every command and answers every read with nothing.

    A `lumesof`-mode deploy reads nothing back from the cluster that changes
    what it renders, so the empty answer `--ignore-not-found` gives is enough.
    """

    def __init__(self) -> None:
        self.commands: list[list[str]] = []

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        _ = cwd
        self.commands.append(list(command))

    def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
        _ = (cwd, input_text)
        self.commands.append(list(command))

    def captureCommand(self, *, command: list[str], cwd=None) -> str:
        _ = cwd
        self.commands.append(list(command))
        if _isKubeApiEndpointsRead(command):
            return _KUBE_API_ENDPOINTS_JSON
        return ""


def _simAnchorsPem() -> str:
    """A real Ed25519 public key in PEM, which the deploy's trust check loads."""
    return (
        ed25519.Ed25519PrivateKey.generate()
        .public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )


def _deployRequest() -> DeployRequest:
    """A `lumesof`-mode cluster whose caller supplies all Security Controller material.

    The material is fixed for the whole test, so between two deploys nothing
    the caller hands in changes: only the deploy's own revision can.
    """
    return DeployRequest(
        shape=_TEST_SHAPE,
        service_identity_authority="lumesof",
        organization_id=_ORGANIZATION_ID,
        provider_id="local",
        kube_context="minikube",
        namespace="lumeflow-demo",
        public_host="127.0.0.1",
        executor_type="kubernetes",
        oci_registry_type="none",
        image_tag="test-tag",
        require_tls=False,
        gcloud_access_token="token-123",
        security_controller_bootstrap_token=(
            base64.urlsafe_b64encode(os.urandom(32)).decode("ascii").rstrip("=")
        ),
        security_controller_cluster_secret=base64.b64encode(os.urandom(32)).decode("ascii"),
        sim_api_base_url="https://sim.example.dev",
        token_env=_TOKEN_ENV,
        cts_base_url="https://cts.example.dev",
        cluster_default_workload_identity=_DEFAULT_IDENTITY,
        security_controller_trust=SecurityControllerTrust(
            sim_anchors_pem=_simAnchorsPem(),
        ),
    )


class DeployRevisionPerRunTest(unittest.TestCase):
    def test_eachDeployRunRendersItsOwnRevision(self) -> None:
        request = _deployRequest()

        first = self._deployAndCollectRevisions(request=request)
        second = self._deployAndCollectRevisions(request=request)

        # Within one run every stamped workload carries the same value: one
        # revision per run, not one per render or per component.
        self.assertEqual(len(set(first.values())), 1, first)
        self.assertEqual(len(set(second.values())), 1, second)
        firstRevision = next(iter(first.values()))
        secondRevision = next(iter(second.values()))
        # A real per-run value, not the pure-render sentinel ...
        self.assertNotEqual(firstRevision, DEPLOY_REVISION_UNSET)
        self.assertNotEqual(secondRevision, DEPLOY_REVISION_UNSET)
        # ... and a new one each run, which is what makes `kubectl apply` roll.
        self.assertNotEqual(firstRevision, secondRevision)
        # The workloads the two P1 findings were about are among them.
        self.assertIn(SECURITY_CONTROLLER_COMPONENT_ID, first)
        self.assertIn("flow-server", first)

    def _deployAndCollectRevisions(self, *, request: DeployRequest) -> dict[str, str]:
        """Run one real deploy; map each stamped Deployment to its revision."""
        rendered: list[MaterializedCluster] = []
        applied: list[ApplyDeploymentPlanRequest] = []

        def _materialize(*, request: MaterializeClusterManifestsRequest) -> MaterializedCluster:
            result = materializeClusterManifests(request=request)
            rendered.append(result)
            return result

        DeployOrchestrator(
            command_runner=_RecordingCommandRunner(),
            sleep_fn=lambda seconds: None,
            materialize_cluster_fn=_materialize,
            apply_deployment_plan_fn=lambda *, request: applied.append(request),
        ).deploy(request=request)

        self.assertEqual(len(rendered), 1)
        self.assertEqual(len(applied), 1)
        revisions: dict[str, str] = {}
        for resource in rendered[0].resources:
            if resource.get("kind") != "Deployment":
                continue
            annotations = (
                resource["spec"]["template"].get("metadata", {}).get("annotations", {})
                or {}
            )
            if DEPLOY_REVISION_ANNOTATION in annotations:
                revisions[str(resource["metadata"]["name"])] = str(
                    annotations[DEPLOY_REVISION_ANNOTATION]
                )
        self.assertTrue(revisions, "no Deployment carried the deploy revision")
        return revisions


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
