"""What the direct-cluster command tests replace, and nothing else.

`clusters create` and `clusters redeploy` run the real `ClusterCommandExecutor`
and the real `DeployOrchestrator` with the real `LocalStateDeployRecorder` and
store, and the real manifest materializer. Two seams are replaced:

- the provider (minikube, GKE, the kubeconfig preflight), at the
  `provisioner_factory` seam, by `FakeProvisioner`, which answers `provision`
  with a runtime context and creates nothing;
- the host commands the deploy runs (`kubectl`, `minikube`, `gcloud`), at the
  orchestrator's `CommandRunner` seam, by `RecordingHostCommands`, which
  records each argv and answers every read the way `--ignore-not-found`
  answers for an absent object. Plan application, the step that applies the
  rendered manifests, is captured instead of run, the registry pull check is
  skipped, and a release-tag digest lookup (outbound HTTP to the SDK
  registry) fails the test: the fixture flags keep every create in tag mode.

Nothing here reaches a real cluster, provider or registry.
"""

from __future__ import annotations

from pathlib import Path
import re

import yaml

from lumecode.actgraph.cluster.cluster_command_library import ClusterCommandExecutor
from lumecode.actgraph.cluster.deploy_orchestration import CommandRunner, DeployOrchestrator
from lumecode.actgraph.cluster.local_state_recorder import LocalStateDeployRecorder
from lumecode.actgraph.cluster.models import (
    ApplyDeploymentPlanRequest,
    ClusterRuntimeContext,
    ProvisionRequest,
    ProvisionResult,
)

#: A workload principal, the form the deploy's default-identity check requires,
#: and its organization, as the smoke scripts state them, so a test can see
#: them come back from the record.
ORGANIZATION_ID = "22222222-2222-2222-2222-222222222222"
DEFAULT_WORKLOAD_IDENTITY = f"service:default-wp@{ORGANIZATION_ID}-workloads.lumesof.dev"
#: The flags every test `create` passes ahead of its own (argparse keeps the
#: last value, so a test's own flag wins): the identity and an image tag, which
#: keeps the deploy in tag mode, where no registry is asked for a digest. The
#: operator resources come from the shape (`--shape`, default `test`).
IDENTITY_AND_OPERATOR_FLAGS = (
    "--image-tag=fixture-tag",
    f"--organization-id={ORGANIZATION_ID}",
    f"--cluster-default-workload-identity={DEFAULT_WORKLOAD_IDENTITY}",
    "--oci-registry-type=none",
)


# What `kubectl get endpoints kubernetes -n default -o json` prints on a
# minikube cluster: the API server on the node's address and port. The deploy
# reads it before every render (the gateway's API-server egress, boundary
# design section 13), so the recording runner answers it as a cluster does.
KUBE_API_ENDPOINTS_JSON = (
    '{"kind": "Endpoints", "apiVersion": "v1", "metadata": {"name": "kubernetes", '
    '"namespace": "default"}, "subsets": [{"addresses": [{"ip": "192.168.49.2"}], '
    '"ports": [{"name": "https", "port": 8443, "protocol": "TCP"}]}]}'
)


def isKubeApiEndpointsRead(command: list[str]) -> bool:
    return "get" in command and "endpoints" in command and "kubernetes" in command


class RecordingHostCommands(CommandRunner):
    """Records every host command the deploy runs and answers every read with nothing."""

    def __init__(self) -> None:
        self.commands: list[list[str]] = []
        self.inputs: list[str] = []

    def runCommand(self, *, command: list[str], cwd=None) -> None:
        _ = cwd
        self.commands.append(list(command))

    def runCommandWithInput(self, *, command: list[str], input_text: str, cwd=None) -> None:
        _ = cwd
        self.commands.append(list(command))
        self.inputs.append(input_text)

    def captureCommand(self, *, command: list[str], cwd=None) -> str:
        _ = cwd
        self.commands.append(list(command))
        if isKubeApiEndpointsRead(command):
            return KUBE_API_ENDPOINTS_JSON
        return ""


_IMAGE_LINE = re.compile(r'"?image"?\s*:\s*("?[^\s",]+"?)')


def _noRegistry(ref: str, **_kwargs) -> str:
    raise AssertionError(f"a test deploy asked the registry for {ref}")


class FakeProvisioner:
    """Stands in for a provider: `provision` answers with `runtimeContext` and creates nothing."""

    def __init__(self, runtimeContext: ClusterRuntimeContext) -> None:
        self.runtimeContext = runtimeContext
        self.provisioned: list[ProvisionRequest] = []
        self.tornDown: list[ProvisionRequest] = []

    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        self.provisioned.append(request)
        return ProvisionResult(runtime_context=self.runtimeContext, created=True, message="provisioned\n")

    def teardown(self, *, request: ProvisionRequest) -> None:
        self.tornDown.append(request)

    # A redeploy runs the provider's preflight and asks it for the runtime
    # context, as a deploy onto an existing cluster does.
    def preflightKubernetesExecutorOptIn(self, *, request: ProvisionRequest, **_kwargs) -> None:
        _ = request

    def resolveRuntimeContext(self, *, request: ProvisionRequest, **_kwargs) -> ClusterRuntimeContext:
        _ = request
        return self.runtimeContext


def localRuntimeContext(**overrides) -> ClusterRuntimeContext:
    """What the local provider resolves for a minikube profile."""
    fields = dict(
        provider_id="local",
        require_tls=False,
        kube_context="minikube",
        namespace="lumeflow-local",
        public_host="192.168.49.2",
        executor_type="kubernetes",
        oci_registry_type="none",
    )
    fields.update(overrides)
    return ClusterRuntimeContext(**fields)


class DeployHarness:
    """The real executor and orchestrator over `configDir`, with the two seams above."""

    def __init__(self, configDir: Path, provisioner: FakeProvisioner) -> None:
        self.configDir = Path(configDir)
        self.provisioner = provisioner
        self.hostCommands: list[RecordingHostCommands] = []
        self.appliedPlans: list[ApplyDeploymentPlanRequest] = []
        # The `image:` refs of each applied plan's rendered manifests, read at
        # apply time (the manifest directory does not outlive the deploy).
        self.renderedImages: list[frozenset[str]] = []
        # Every rendered resource of each applied plan, parsed from its merged
        # manifest at apply time.
        self.renderedResources: list[list[dict]] = []
        self.failApply = False

    def _applyPlan(self, *, request: ApplyDeploymentPlanRequest) -> None:
        if self.failApply:
            raise RuntimeError("the plan apply failed")
        self.appliedPlans.append(request)
        images: set[str] = set()
        for path in Path(request.manifest_root_dir).rglob("*"):
            if path.suffix in (".yaml", ".yml", ".json") and path.is_file():
                images.update(
                    match.strip().strip("\"'")
                    for match in _IMAGE_LINE.findall(path.read_text(encoding="utf-8"))
                )
        self.renderedImages.append(frozenset(images))
        merged = Path(request.manifest_root_dir) / "manifests" / "all-resources.yaml"
        self.renderedResources.append(
            [
                document
                for document in yaml.safe_load_all(merged.read_text(encoding="utf-8"))
                if isinstance(document, dict)
            ]
        )

    def orchestrator(self) -> DeployOrchestrator:
        runner = RecordingHostCommands()
        self.hostCommands.append(runner)
        return DeployOrchestrator(
            command_runner=runner,
            sleep_fn=lambda seconds: None,
            apply_deployment_plan_fn=self._applyPlan,
            image_digest_resolver=_noRegistry,
            recorder=LocalStateDeployRecorder(self.configDir),
        )

    def executorFactory(self):
        return lambda: ClusterCommandExecutor(
            deploy_orchestrator_factory=self.orchestrator,
            provisioner_factory=lambda _providerId: self.provisioner,
        )
