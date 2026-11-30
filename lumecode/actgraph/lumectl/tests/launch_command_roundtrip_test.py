"""The create command a provisioner prints must be one lumectl can actually run.

`clusters print-launch-command` prints a `clusters create` invocation, and that
text is the documented way to make the cluster it describes. Nothing
used to replay it, so a flag the printed command omitted -- or named wrongly --
surfaced only when a human pasted it into a shell. These tests parse the printed
block back into argv and push it through the real CLI parser and the real
request builder, which is the boundary a pasted command has to clear.
"""

from __future__ import annotations

import unittest

from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape
from lumecode.actgraph.cluster.gke_provisioner import GkeProvisioner
from lumecode.actgraph.cluster.kubeconfig_provisioner import KubeconfigProvisioner
from lumecode.actgraph.cluster.local_provisioner import LocalProvisioner
from lumecode.actgraph.cluster.models import ClusterRuntimeContext, ProvisionRequest
from lumecode.actgraph.lumectl.clusters.commands import deployRequestFromArgs
from lumecode.actgraph.lumectl.core.cli_root import buildParser
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


def _extractCreateArgv(*, rendered: str) -> list[str]:
    """Return the printed `clusters create` invocation as argv."""
    body = rendered.split("Create with:\n", 1)[1]
    tokens: list[str] = []
    for line in body.splitlines():
        stripped = line.strip()
        if not stripped:
            break
        continues = stripped.endswith("\\")
        if continues:
            stripped = stripped[:-1].strip()
        tokens.extend(stripped.split())
        if not continues:
            break
    # Drop the prefix: the developer form `bazel run //...:lumectl -- clusters`
    # or the installed form `lumectl clusters`. What follows is what lumectl
    # itself receives.
    if "--" in tokens:
        return tokens[tokens.index("--") + 1 :]
    return tokens[tokens.index("lumectl") + 1 :]


def _extractDeleteArgv(*, rendered: str) -> list[str]:
    """Return the printed teardown `clusters delete` invocation as argv."""
    lines = rendered.splitlines()
    index = next(i for i, line in enumerate(lines) if "clusters delete" in line)
    tokens: list[str] = []
    for line in lines[index:]:
        stripped = line.strip()
        continues = stripped.endswith("\\")
        tokens.extend((stripped[:-1] if continues else stripped).split())
        if not continues:
            break
    return tokens[tokens.index("clusters") :]


def _localContext(*, executor_type: str, **overrides) -> ClusterRuntimeContext:
    kwargs = {
        "provider_id": "local",
        "kube_context": "minikube",
        "namespace": "lumeflow-local",
        "public_host": "192.168.49.2",
        "executor_type": executor_type,
        "oci_registry_type": "gcr",
    }
    kwargs.update(overrides)
    return ClusterRuntimeContext(**kwargs)


def _gkeContext(*, executor_type: str, **overrides) -> ClusterRuntimeContext:
    kwargs = {
        "provider_id": "gke",
        "kube_context": "gke_test-project_us-central1_test-cluster",
        "namespace": "lumeflow-demo",
        "public_host": "34.10.20.30",
        "executor_type": executor_type,
        "oci_registry_type": "gcr",
        "topology_region": "us-central1",
        "topology_resolved_zones": ("us-central1-a", "us-central1-b", "us-central1-c"),
    }
    kwargs.update(overrides)
    return ClusterRuntimeContext(**kwargs)


def _gkeRequest(**overrides) -> ProvisionRequest:
    kwargs = {
        "provider_id": "gke",
        "cluster_name": "test-cluster",
        "gcloud_access_token": "token-123",
        "config": {"project_id": "test-project", "region": "us-central1"},
    }
    kwargs.update(overrides)
    return ProvisionRequest(**kwargs)


class LaunchCommandRoundTripTests(unittest.TestCase):
    def _assertCreateCommandReplays(
        self,
        *,
        rendered: str,
        expected_provider: str,
        expected_executor_type: str,
        expected_shape: str = "test",
    ) -> None:
        argv = _extractCreateArgv(rendered=rendered)
        self.assertEqual(argv[:2], ["clusters", "create"])

        # There is no executor selection flag any more: kubernetes is the only
        # executor a cluster runs, so a printed command that named one would be
        # a command the parser refuses as an unknown argument.
        self.assertFalse(
            any(token.startswith("--executor-type") for token in argv),
            f"the printed command must not select an executor: {argv}",
        )

        parsed = buildParser().parse_args(argv)
        request = deployRequestFromArgs(args=parsed)

        self.assertEqual(request.provider_id, expected_provider)
        self.assertEqual(request.executor_type, expected_executor_type)
        # The printed create names the shape, and replaying it creates from it.
        self.assertIn(f"--shape={expected_shape}", argv)
        self.assertEqual(request.shape, loadBuiltinShape(expected_shape))

    def test_localProviderCreateCommandReplaysForEveryExecutorType(self) -> None:
        # "Every" is one: kubernetes is the only cluster executor left. The
        # loop stays so a second one added later has to be listed here rather
        # than shipping unreplayed.
        provisioner = LocalProvisioner()
        cases = (
            ("kubernetes", _localContext(executor_type="kubernetes"), ProvisionRequest(provider_id="local")),
        )

        for executor_type, context, request in cases:
            with self.subTest(executor_type=executor_type):
                self._assertCreateCommandReplays(
                    rendered=provisioner.renderLaunchCommand(request=request, context=context),
                    expected_provider="local",
                    expected_executor_type=executor_type,
                )

    def test_gkeProviderCreateCommandReplaysForEveryExecutorType(self) -> None:
        provisioner = GkeProvisioner()
        cases = (
            (
                "kubernetes",
                _gkeContext(
                    executor_type="kubernetes",
                    executor_operator_pod_range_name="test-cluster-operator-pods",
                ),
            ),
        )

        for executor_type, context in cases:
            with self.subTest(executor_type=executor_type):
                self._assertCreateCommandReplays(
                    rendered=provisioner.renderLaunchCommand(
                        request=_gkeRequest(),
                        context=context,
                        resolved_region="us-central1",
                    ),
                    expected_provider="gke",
                    expected_executor_type=executor_type,
                )

    def test_kubeconfigProviderCreateCommandReplays(self) -> None:
        context = ClusterRuntimeContext(
            provider_id="kubeconfig",
            kube_context="my-cluster",
            namespace="lumeflow",
            public_host="10.0.0.5",
            executor_type="kubernetes",
            oci_registry_type="none",
            stateful_storage_class="fast-ssd",
            ephemeral_substrate=True,
        )

        self._assertCreateCommandReplays(
            rendered=KubeconfigProvisioner().renderLaunchCommand(
                request=ProvisionRequest(provider_id="kubeconfig", kube_context="my-cluster"),
                context=context,
            ),
            expected_provider="kubeconfig",
            expected_executor_type="kubernetes",
        )

    def test_neitherProvisionerPrintsTheRemovedLocalMode(self) -> None:
        """What a provisioner prints, the parser must accept.

        This is the pin that let the local executor outlive the mode: the
        parser had to keep accepting it because the summaries still printed it.
        The replay tests above push the printed block through the real parser;
        this one covers the rest of the summary, which they do not parse, and
        asserts the parser itself now refuses the executor selection flag
        outright.
        """
        renders = (
            LocalProvisioner().renderLaunchCommand(
                request=ProvisionRequest(provider_id="local"),
                context=_localContext(executor_type="kubernetes"),
            ),
            GkeProvisioner().renderLaunchCommand(
                request=_gkeRequest(),
                context=_gkeContext(
                    executor_type="kubernetes",
                    executor_operator_pod_range_name="test-cluster-operator-pods",
                ),
                resolved_region="us-central1",
            ),
        )
        for rendered in renders:
            with self.subTest(rendered=rendered.splitlines()[0]):
                self.assertNotIn("--executor-type", rendered)
                self.assertNotIn("Executor type: local", rendered)

        with self.assertRaises(SystemExit):
            buildParser().parse_args(
                [
                    "clusters",
                    "create",
                    "--provider=local",
                    "--context=minikube",
                    "--public-host=192.168.49.2",
                    "--executor-type=kubernetes",
                ]
            )

    def test_aGkeCreateReplaysToTheShapeItWasPrintedFor(self) -> None:
        self._assertCreateCommandReplays(
            rendered=GkeProvisioner().renderLaunchCommand(
                request=_gkeRequest(shape=loadBuiltinShape("standard")),
                context=_gkeContext(executor_type="kubernetes"),
                resolved_region="us-central1",
            ),
            expected_provider="gke",
            expected_executor_type="kubernetes",
            expected_shape="standard",
        )

    def test_thePrintedCommandsNameTheClusterAsTheirArgument(self) -> None:
        """The printed `create` gives the name as its argument and the printed
        teardown `delete` its cluster, never `--cluster-name` or `--cluster`,
        which the parser refuses. Only those two commands are checked: the
        rendered guidance may still tell the user the jobs and requests
        commands take `--cluster <name>`, which they do."""
        renders = {
            "local": (
                LocalProvisioner().renderLaunchCommand(
                    request=ProvisionRequest(provider_id="local"),
                    context=_localContext(executor_type="kubernetes"),
                ),
                "",
                "minikube",
            ),
            "gke": (
                GkeProvisioner().renderLaunchCommand(
                    request=_gkeRequest(),
                    context=_gkeContext(executor_type="kubernetes"),
                    resolved_region="us-central1",
                ),
                "test-cluster",
                "test-cluster",
            ),
            "kubeconfig": (
                KubeconfigProvisioner().renderLaunchCommand(
                    request=ProvisionRequest(provider_id="kubeconfig", kube_context="my-cluster"),
                    context=ClusterRuntimeContext(
                        provider_id="kubeconfig",
                        kube_context="my-cluster",
                        namespace="lumeflow",
                        public_host="10.0.0.5",
                        oci_registry_type="none",
                    ),
                ),
                "",
                "my-cluster",
            ),
        }
        for provider, (rendered, createdName, deletedName) in renders.items():
            with self.subTest(provider=provider):
                createArgv = _extractCreateArgv(rendered=rendered)
                deleteArgv = _extractDeleteArgv(rendered=rendered)
                for argv in (createArgv, deleteArgv):
                    for argument in argv:
                        self.assertNotRegex(argument, r"^--cluster(-name)?(=|$)", argv)

                created = buildParser().parse_args(createArgv)
                deleted = buildParser().parse_args(deleteArgv)

                self.assertEqual(created.cluster_name, createdName)
                self.assertEqual(deleteArgv[:3], ["clusters", "delete", deletedName])
                self.assertEqual((deleted.cluster, deleted.provider), (deletedName, provider))

    def test_noPrintedCreateNamesARetiredSizingOrZoneFlag(self) -> None:
        # The shape sets every size and the zones (CLUSTER_SHAPES_DESIGN.md
        # section 9), so a printed command naming one of these would be one the
        # parser refuses; and there is no operator resource note any more,
        # because the shape carries those resources.
        renders = {
            "local": LocalProvisioner().renderLaunchCommand(
                request=ProvisionRequest(provider_id="local"),
                context=_localContext(executor_type="kubernetes"),
            ),
            "gke": GkeProvisioner().renderLaunchCommand(
                request=_gkeRequest(),
                context=_gkeContext(executor_type="kubernetes"),
                resolved_region="us-central1",
            ),
            "kubeconfig": KubeconfigProvisioner().renderLaunchCommand(
                request=ProvisionRequest(provider_id="kubeconfig", kube_context="my-cluster"),
                context=ClusterRuntimeContext(
                    provider_id="kubeconfig",
                    kube_context="my-cluster",
                    namespace="lumeflow",
                    public_host="10.0.0.5",
                            oci_registry_type="none",
                ),
            ),
        }
        for provider, rendered in renders.items():
            with self.subTest(provider=provider):
                argv = _extractCreateArgv(rendered=rendered)
                for prefix in (
                    "--executor-operator-",
                    "--opnet-zone-spread-policy",
                    "--topology-requested-zones",
                    "--topology-resolved-zones",
                    "--opnet-quorum",
                    "--flow-db-ha-profile",
                    "--machine-type",
                    "--node-count",
                ):
                    self.assertFalse(any(token.startswith(prefix) for token in argv), (prefix, argv))
                self.assertNotIn("Operator CPU and memory requests and limits are required", rendered)


if __name__ == "__main__":  # pragma: no cover
    runTests()
