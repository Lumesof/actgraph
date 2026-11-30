from __future__ import annotations

import argparse
import io
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

from lumecode.actgraph.cluster.cluster_shape import canonicalDocument, loadBuiltinShape, shapeHash
from lumecode.actgraph.cluster.models import ClusterRuntimeContext, ProvisionRequest
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.clusters.commands import (
    runClustersCreate,
    runClustersPrintLaunchCommand,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class _FakeCommandExecutor:
    def __init__(self, *, result: str | None = None) -> None:
        self.result = result
        self.calls = []

    def runCommand(self, **kwargs):
        self.calls.append(kwargs)
        return self.result


class _TempConfigDirMixin:
    """Points `LUMESOF_CONFIG_DIR` at a throwaway directory for each test: the
    commands open the real local state database there."""

    def _useTempConfigDir(self) -> Path:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = tempDir.name
        if previous is None:
            self.addCleanup(os.environ.pop, local_state.CONFIG_DIR_ENV_VAR, None)
        else:
            self.addCleanup(os.environ.__setitem__, local_state.CONFIG_DIR_ENV_VAR, previous)
        return Path(tempDir.name)


class ClustersCreateLocalStateErrorTest(_TempConfigDirMixin, unittest.TestCase):
    """How `clusters create` reports a local state database it cannot use: the
    real store in a throwaway directory, read for the name rule before
    anything is provisioned."""

    def setUp(self) -> None:
        self._directory = self._useTempConfigDir()

    def test_aNewerDatabaseIsAConfigErrorNamingThePathAndNothingRuns(self) -> None:
        with local_state.LocalStateStore.open(self._directory) as store:
            path = store.path
        connection = sqlite3.connect(path)
        connection.execute(f"PRAGMA user_version={local_state.SCHEMA_VERSION + 1}")
        connection.close()
        fakeExecutor = _FakeCommandExecutor()

        with self.assertRaises(LumeCliError) as raised:
            runClustersCreate(
                argparse.Namespace(provider="local", cluster_name="dev", context=""),
                command_executor_factory=lambda: fakeExecutor,
            )

        self.assertEqual(raised.exception.exitCode, ExitCode.configError)
        self.assertIn(str(path), raised.exception.message)
        self.assertEqual(fakeExecutor.calls, [])


class ClustersCommandAdapterTest(_TempConfigDirMixin, unittest.TestCase):
    def setUp(self) -> None:
        self._directory = self._useTempConfigDir()

    def test_runClustersCreateBuildsLocalProvisionRequest(self) -> None:
        fakeExecutor = _FakeCommandExecutor(result="local-summary\n")
        args = argparse.Namespace(
            provider="local",
            cluster_name="",
            namespace="lumeflow-local",
            context="minikube",
            executor_type="kubernetes",
            oci_registry_type="gcr",
            image_tag="",
            build=False,
            clean=False,
            minikube_docker_network="minikube",
            project_id="",
            zone="",
            region="",
            firewall_rule_name="",
            network_name="",
            subnetwork_name="",
        )

        response = runClustersCreate(args, command_executor_factory=lambda: fakeExecutor)

        self.assertEqual(response.command, "clusters create")
        self.assertEqual(
            response.message, f"Cluster create completed.\nCluster UUID: {response.data['cluster_uuid']}"
        )
        self.assertEqual(fakeExecutor.calls[0]["command"], "create")
        self.assertEqual(fakeExecutor.calls[0]["provision_request"].provider_id, "local")
        self.assertEqual(
            fakeExecutor.calls[0]["provision_request"].config["minikube_docker_network"],
            "minikube",
        )

    def test_runClustersCreateBuildsGkeRequestsAndRuntimeContextFactory(self) -> None:
        fakeExecutor = _FakeCommandExecutor()
        args = argparse.Namespace(
            provider="gke",
            cluster_name="aks-1",
            namespace="lumeflow-demo",
            context="aks-context",
            executor_type="kubernetes",
            oci_registry_type="gcr",
            image_tag="up-tag",
            build=True,
            clean=True,
            minikube_docker_network="",
            project_id="",
            zone="",
            region="",
            firewall_rule_name="",
            network_name="test-network",
            subnetwork_name="",
            max_parallelism="4",
            gcloud_access_token="token-123",
        )

        response = runClustersCreate(args, command_executor_factory=lambda: fakeExecutor)
        runtimeContext = ClusterRuntimeContext(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-demo",
            public_host="52.10.20.30",
            executor_type="kubernetes",
            oci_registry_type="gcr",
        )
        deployRequest = fakeExecutor.calls[0]["runtime_context_deploy_request_factory"](runtimeContext)

        self.assertEqual(response.command, "clusters create")
        self.assertEqual(fakeExecutor.calls[0]["command"], "create")
        self.assertEqual(fakeExecutor.calls[0]["provision_request"].provider_id, "gke")
        self.assertEqual(
            fakeExecutor.calls[0]["provision_request"].config["network_name"],
            "test-network",
        )
        self.assertEqual(deployRequest.provider_id, "gke")
        self.assertEqual(deployRequest.public_host, "52.10.20.30")
        self.assertTrue(deployRequest.clean)
        # The deploy runs under the UUID create generated and returned.
        self.assertEqual(deployRequest.cluster_id, response.data["cluster_uuid"])

    def test_runClustersPrintLaunchCommandReturnsExecutorMessage(self) -> None:
        fakeExecutor = _FakeCommandExecutor(result="launch commands\nnext step\n")
        args = argparse.Namespace(
            provider="local",
            cluster_name="",
            namespace="lumeflow-local",
            context="minikube",
            executor_type="kubernetes",
            oci_registry_type="gcr",
            image_tag="",
            build=False,
            clean=False,
            minikube_docker_network="minikube",
            project_id="",
            zone="",
            region="",
            firewall_rule_name="",
            network_name="",
            subnetwork_name="",
        )

        response = runClustersPrintLaunchCommand(args, command_executor_factory=lambda: fakeExecutor)

        self.assertEqual(response.command, "clusters print-launch-command")
        self.assertEqual(response.message, "launch commands\nnext step")


    def _gkeCreateArgs(self, **overrides) -> argparse.Namespace:
        values = dict(
            provider="gke",
            cluster_name="test-gke",
            namespace="lumeflow-demo",
            context="",
            executor_type="kubernetes",
            oci_registry_type="gcr",
            image_tag="",
            build=False,
            clean=False,
            minikube_docker_network="",
            project_id="test-project",
            zone="",
            region="us-central1",
            firewall_rule_name="",
            network_name="",
            subnetwork_name="test-subnet",
            gcloud_access_token="token-123",
        )
        values.update(overrides)
        return argparse.Namespace(**values)

    def test_aCreateWithNoShapeIsTheTestShape(self) -> None:
        fakeExecutor = _FakeCommandExecutor(result="gke-summary\n")

        runClustersCreate(self._gkeCreateArgs(), command_executor_factory=lambda: fakeExecutor)
        provisionRequest = fakeExecutor.calls[0]["provision_request"]

        self.assertEqual(provisionRequest.executor_type, "kubernetes")
        self.assertEqual(provisionRequest.shape, loadBuiltinShape("test"))
        self.assertNotIn("executor_operator_node_pool", provisionRequest.config)

    def test_aGkeCreateProvisionsAndDeploysTheShapeItNames(self) -> None:
        fakeExecutor = _FakeCommandExecutor(result="gke-summary\n")

        response = runClustersCreate(
            self._gkeCreateArgs(shape="small"), command_executor_factory=lambda: fakeExecutor
        )
        provisionRequest = fakeExecutor.calls[0]["provision_request"]
        deployRequest = fakeExecutor.calls[0]["runtime_context_deploy_request_factory"](
            ClusterRuntimeContext(
                provider_id="gke",
                kube_context="gke-context",
                namespace="lumeflow-demo",
                public_host="34.10.20.30",
                oci_registry_type="gcr",
            )
        )

        small = loadBuiltinShape("small")
        self.assertEqual(provisionRequest.shape, small)
        self.assertEqual(deployRequest.shape, small)
        # And the record holds that shape, stored when the row was written.
        with local_state.LocalStateStore.open(self._directory) as store:
            row = store.getClusterByUuid(response.data["cluster_uuid"])
            stored = store.getShape(row.shapeHash)
        self.assertEqual((row.shapeName, row.shapeHash), ("small", shapeHash(small)))
        self.assertEqual(stored.canonicalDocument, canonicalDocument(small))

    def test_anUnknownShapeExitsTenBeforeAnything(self) -> None:
        fakeExecutor = _FakeCommandExecutor()

        with self.assertRaises(LumeCliError) as raised:
            runClustersCreate(
                self._gkeCreateArgs(shape="huge"), command_executor_factory=lambda: fakeExecutor
            )

        self.assertEqual(raised.exception.code, ErrorType.validation.code)
        self.assertEqual(int(raised.exception.exitCode), 10)
        self.assertIn("unknown shape", raised.exception.message)
        self.assertEqual(fakeExecutor.calls, [])

    def test_aLocalCreateOfAnAdjustedShapeWithNoTerminalExitsFifteenBeforeAnything(self) -> None:
        # The no-TTY refusal (CLUSTER_SHAPES_DESIGN.md section 8.1): nothing is
        # provisioned or recorded, and the refusal names the flag.
        for name in ("small", "standard"):
            with self.subTest(shape=name):
                fakeExecutor = _FakeCommandExecutor()
                with self.assertRaises(LumeCliError) as raised:
                    runClustersCreate(
                        self._gkeCreateArgs(provider="local", gcloud_access_token="", shape=name),
                        command_executor_factory=lambda: fakeExecutor,
                        stdin=io.StringIO(""),
                        stderr=io.StringIO(),
                    )
                self.assertEqual(int(raised.exception.exitCode), 15)
                self.assertIn("--suppress-compatibility-warnings", raised.exception.message)
                self.assertEqual(fakeExecutor.calls, [])
        with local_state.LocalStateStore.open(self._directory) as store:
            self.assertEqual(store.listClusters(), [])

    def test_runClustersCreateDeployRequestInheritsOperatorOptionsFromRuntimeContext(self) -> None:
        fakeExecutor = _FakeCommandExecutor()
        args = argparse.Namespace(
            provider="gke",
            cluster_name="test-gke",
            namespace="lumeflow-demo",
            context="",
            public_host="34.10.20.30",
            executor_type="kubernetes",
            oci_registry_type="gcr",
            image_tag="up-tag",
            build=False,
            clean=False,
            minikube_docker_network="",
            project_id="test-project",
            zone="",
            region="us-central1",
            firewall_rule_name="",
            network_name="",
            subnetwork_name="test-subnet",
            max_parallelism="4",
            gcloud_access_token="token-123",
        )

        runClustersCreate(args, command_executor_factory=lambda: fakeExecutor)
        runtimeContext = ClusterRuntimeContext(
            provider_id="gke",
            kube_context="gke-context",
            namespace="lumeflow-demo",
            public_host="34.10.20.30",
            executor_type="kubernetes",
            executor_operator_pod_range_name="",
            oci_registry_type="gcr",
        )
        deployRequest = fakeExecutor.calls[0]["runtime_context_deploy_request_factory"](
            runtimeContext
        )

        self.assertEqual(deployRequest.executor_type, "kubernetes")
        self.assertEqual(deployRequest.executor_operator_pod_range_name, "")


if __name__ == "__main__":
    runTests()
