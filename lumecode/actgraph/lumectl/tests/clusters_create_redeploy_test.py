"""`clusters create` and `clusters redeploy` end to end against the real local state database.

The real CLI parser, the real adapters, the real `ClusterCommandExecutor`, the
real `DeployOrchestrator` with the real `LocalStateDeployRecorder`, and the real
manifest materializer. Only the provider (at the provisioner seam) and the host
commands the deploy runs (at the orchestrator's command-runner seam) are
replaced; see `direct_cluster_fixtures`.
"""

from __future__ import annotations

import argparse
import base64
import dataclasses
import io
import logging
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
import uuid

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import yaml

from lumecode.actgraph.cluster.cluster_shape import (
    ClusterShape,
    ResourceList,
    ResourceRequirements,
    canonicalDocument,
    loadBuiltinShape,
    loadShapeDocument,
    shapeHash,
)
from lumecode.actgraph.cluster.deploy_orchestration import DEPLOY_INPUT_EXCLUDED_FIELDS
from lumecode.actgraph.cluster.models import ClusterRuntimeContext
from lumecode.actgraph.cluster.shape_adjustments import adjustShapeForProvider
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity as kubernetesIdentity
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.clusters.commands import (
    runClustersCreate,
    runClustersRedeploy,
)
from lumecode.actgraph.lumectl.core.cli_root import buildParser
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.tests.direct_cluster_fixtures import (
    DEFAULT_WORKLOAD_IDENTITY,
    IDENTITY_AND_OPERATOR_FLAGS,
    DeployHarness,
    FakeProvisioner,
    localRuntimeContext,
)
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

logger = logging.getLogger(__name__)

_GCLOUD_TOKEN = "gcloud-token-never-stored"

#: Each shape component's workloads, as (kind, name, container) -- the
#: Deployments, StatefulSets and CloudNativePG `Cluster` its resources land on.
_SHAPE_WORKLOADS = {
    "flowServer": (("Deployment", "flow-server", "flow-server"),),
    "opnetManager": (("Deployment", "opnet-server", "opnet-server"),),
    "executorControl": (("Deployment", "executor-control", "executor-control"),),
    "configQuery": (("Deployment", "config-query-server", "config-query-server"),),
    "securityController": (("Deployment", "security-controller", "security-controller"),),
    "clusterApiGateway": (("StatefulSet", "cluster-api", "cluster-api"),),
}


def _resourcesOf(shapeResources: ResourceRequirements) -> dict:
    return {
        "requests": {"cpu": shapeResources.requests.cpu, "memory": shapeResources.requests.memory},
        "limits": {"cpu": shapeResources.limits.cpu, "memory": shapeResources.limits.memory},
    }


def _containerResources(resources: list[dict], *, kind: str, name: str, container: str) -> dict:
    matches = [r for r in resources if r.get("kind") == kind and r["metadata"]["name"] == name]
    if len(matches) != 1:
        raise AssertionError(f"expected one {kind}/{name}, found {len(matches)}")
    containers = matches[0]["spec"]["template"]["spec"]["containers"]
    return next(c for c in containers if c["name"] == container)["resources"]


def _substrateReplicas(resources: list[dict]) -> list[dict]:
    return sorted(
        (r for r in resources if r.get("kind") == "Deployment" and r["metadata"]["name"].startswith("opnet-substrate-replica")),
        key=lambda r: r["metadata"]["name"],
    )


def _exportValues(resources: list[dict]) -> dict:
    """Every exported cluster setting, by key, from the rendered export registry."""
    registries = [
        resource
        for resource in resources
        if resource.get("kind") == "ConfigMap"
        and resource["metadata"]["name"] == "cluster-config-export-registry"
    ]
    if len(registries) != 1:
        raise AssertionError(f"expected one export registry, found {len(registries)}")
    document = yaml.safe_load(registries[0]["data"]["registry.yaml"])
    return {entry["key"]: entry["value"] for entry in document["exports"]}


class _ConfigDirTest(unittest.TestCase):
    def setUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory(prefix="clusters_create_redeploy_test_")
        self.addCleanup(tempDir.cleanup)
        self._configDir = Path(tempDir.name)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = tempDir.name
        if previous is None:
            self.addCleanup(os.environ.pop, local_state.CONFIG_DIR_ENV_VAR, None)
        else:
            self.addCleanup(os.environ.__setitem__, local_state.CONFIG_DIR_ENV_VAR, previous)

    def _environ(self) -> dict[str, str]:
        """The `environ` a command is handed: this test's config directory,
        never the default one, wherever the command reads local state."""
        return {local_state.CONFIG_DIR_ENV_VAR: str(self._configDir)}

    def _harness(self, **contextOverrides) -> DeployHarness:
        return DeployHarness(self._configDir, FakeProvisioner(localRuntimeContext(**contextOverrides)))

    @staticmethod
    def _parse(*argv: str) -> argparse.Namespace:
        return buildParser().parse_args(list(argv))

    def _create(self, harness: DeployHarness, *flags: str, stdin=None, stderr=None, environ=None):
        args = self._parse("clusters", "create", *IDENTITY_AND_OPERATOR_FLAGS, *flags)
        return runClustersCreate(
            args,
            command_executor_factory=harness.executorFactory(),
            # No terminal unless a test gives one: what a test run has.
            stdin=io.StringIO("") if stdin is None else stdin,
            stderr=io.StringIO() if stderr is None else stderr,
            environ={**self._environ(), **(environ or {})},
        )

    def _redeploy(self, harness: DeployHarness, *flags: str, stderr=None, environ=None):
        args = self._parse("clusters", "redeploy", *flags)
        return runClustersRedeploy(
            args,
            command_executor_factory=harness.executorFactory(),
            stderr=io.StringIO() if stderr is None else stderr,
            environ={**self._environ(), **(environ or {})},
        )

    def _store(self) -> local_state.LocalStateStore:
        store = local_state.LocalStateStore.open(self._configDir)
        self.addCleanup(store.close)
        return store


class ClustersCreateTest(_ConfigDirTest):
    def test_createProvisionsDeploysAndRecordsTheClusterOnceUnderAGeneratedUuid(self) -> None:
        harness = self._harness()

        response = self._create(harness, "--provider", "local", "dev", "--image-tag", "t1")

        clusterUuid = response.data["cluster_uuid"]
        self.assertEqual(str(uuid.UUID(clusterUuid)), clusterUuid)
        self.assertEqual(uuid.UUID(clusterUuid).version, 4)
        self.assertIn(f"Cluster UUID: {clusterUuid}", response.message)
        # One provision and one deploy, the deploy applying its plan.
        self.assertEqual(len(harness.provisioner.provisioned), 1)
        self.assertEqual(len(harness.hostCommands), 1)
        self.assertEqual(len(harness.appliedPlans), 1)
        store = self._store()
        rows = store.listClusters()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(
            (row.clusterUuid, row.clusterName, row.provider, row.kubeContext, row.namespace),
            (clusterUuid, "dev", "local", "minikube", "lumeflow-local"),
        )
        self.assertIsNotNone(row.deployedAt)
        self.assertEqual(row.serviceIdentityAuthority, "fake")
        self.assertEqual(row.provisionInputs["provider_id"], "local")
        self.assertEqual(row.deployInputs["cluster_id"], clusterUuid)
        self.assertEqual(row.deployInputs["image_tag"], "t1")
        self.assertEqual(row.deployInputs["cluster_default_workload_identity"], DEFAULT_WORKLOAD_IDENTITY)
        for credential in DEPLOY_INPUT_EXCLUDED_FIELDS:
            self.assertNotIn(credential, row.deployInputs)
        # The fake authority's fixed token, written by the deploy on the row.
        self.assertTrue(store.readFixedCapabilityToken(clusterUuid))

    def test_eachCreateGeneratesItsOwnUuid(self) -> None:
        harness = self._harness()

        first = self._create(harness, "--provider", "local", "alpha")
        second = self._create(harness, "--provider", "local", "beta")

        self.assertNotEqual(first.data["cluster_uuid"], second.data["cluster_uuid"])
        names = {row.clusterName: row.clusterUuid for row in self._store().listClusters()}
        self.assertEqual(names, {"alpha": first.data["cluster_uuid"], "beta": second.data["cluster_uuid"]})

    def test_theNameArgumentBeforeTheFlagsNamesTheRecordRedeployFindsByItsArgument(self) -> None:
        harness = self._harness()
        args = self._parse("clusters", "create", "dev", "--provider", "local", *IDENTITY_AND_OPERATOR_FLAGS)

        created = runClustersCreate(
            args,
            command_executor_factory=harness.executorFactory(),
            stdin=io.StringIO(""),
            stderr=io.StringIO(),
            environ=self._environ(),
        )
        # The argument after the flags this time.
        redeployed = self._redeploy(harness, "--provider", "local", "--image-tag", "t2", "dev")

        (row,) = self._store().listClusters()
        self.assertEqual((row.clusterName, row.clusterUuid), ("dev", created.data["cluster_uuid"]))
        self.assertEqual(redeployed.data["cluster_uuid"], created.data["cluster_uuid"])
        self.assertEqual(row.deployInputs["image_tag"], "t2")

    def test_aCreateWithNoNameIsNamedByItsContext(self) -> None:
        # The provider resolves another context, so the name is `--context`'s, not the provider's.
        harness = self._harness(
            provider_id="kubeconfig", kube_context="resolved-ctx", stateful_storage_class="standard"
        )

        self._create(harness, "--provider", "kubeconfig", "--context", "byo-ctx", "--public-host", "10.0.0.5")

        self.assertEqual(
            [(row.clusterName, row.provider) for row in self._store().listClusters()],
            [("byo-ctx", "kubeconfig")],
        )

    def test_aCreateWithNoNameRecordsTheResolvedKubeContext(self) -> None:
        harness = self._harness(kube_context="minikube-ctx")

        self._create(harness, "--provider", "local")

        self.assertEqual([row.clusterName for row in self._store().listClusters()], ["minikube-ctx"])

    def test_aRepeatedCreateOfARecordedNameExits15BeforeProvisioning(self) -> None:
        harness = self._harness()
        first = self._create(harness, "--provider", "local", "dev")
        before = self._store().getClusterByUuid(first.data["cluster_uuid"])

        with self.assertRaises(LumeCliError) as raised:
            self._create(harness, "--provider", "local", "dev")

        self.assertEqual(raised.exception.exitCode, ExitCode.preconditionError)
        # The commands it prints name the cluster as their argument.
        self.assertIn("`lumectl clusters redeploy dev --provider local`", raised.exception.message)
        self.assertIn("`lumectl clusters delete dev --provider local`", raised.exception.message)
        self.assertNotIn("--cluster", raised.exception.message)
        self.assertEqual(raised.exception.details["recordedClusterUuid"], first.data["cluster_uuid"])
        # Nothing was provisioned or deployed a second time, and the record is unchanged.
        self.assertEqual(len(harness.provisioner.provisioned), 1)
        self.assertEqual(len(harness.hostCommands), 1)
        self.assertEqual(self._store().listClusters(), [before])

    def test_aRepeatedCreateWhoseNameOnlyTheProviderKnowsExits15BeforeTheDeploy(self) -> None:
        harness = self._harness(kube_context="minikube")
        self._create(harness, "--provider", "local")

        with self.assertRaises(LumeCliError) as raised:
            self._create(harness, "--provider", "local")

        self.assertEqual(raised.exception.exitCode, ExitCode.preconditionError)
        self.assertIn("lumectl clusters redeploy", raised.exception.message)
        # Provisioned (the name was the provider's to resolve), never deployed.
        self.assertEqual(len(harness.provisioner.provisioned), 2)
        self.assertEqual(len(harness.hostCommands), 1)
        self.assertEqual(len(self._store().listClusters()), 1)

    def test_theSameNameOnAnotherProviderIsAnotherCluster(self) -> None:
        self._create(self._harness(), "--provider", "local", "dev")
        kubeconfig = self._harness(
            provider_id="kubeconfig", kube_context="ctx", stateful_storage_class="standard"
        )

        self._create(
            kubeconfig,
            "--provider", "kubeconfig",
            "dev",
            "--context", "ctx",
            "--public-host", "10.0.0.5",
        )

        self.assertEqual(
            sorted((row.clusterName, row.provider) for row in self._store().listClusters()),
            [("dev", "kubeconfig"), ("dev", "local")],
        )

    def test_aUuidShapedNameExits10AndNothingIsProvisioned(self) -> None:
        harness = self._harness()

        with self.assertRaises(LumeCliError) as raised:
            self._create(harness, "--provider", "local", str(uuid.uuid4()))

        self.assertEqual(raised.exception.exitCode, ExitCode.validationError)
        self.assertEqual(harness.provisioner.provisioned, [])

    def test_aMalformedImageExits10BeforeAnythingIsProvisionedOrRecorded(self) -> None:
        # The deploy would refuse it too, but only after provisioning: the
        # create checks its image flags against the adjusted shape first.
        harness = self._harness()

        with self.assertRaises(LumeCliError) as raised:
            self._create(harness, "--provider", "local", "dev", "--image", "flow_server=bad ref")

        logger.info("create with a malformed --image: %s", raised.exception.message)
        self.assertEqual(raised.exception.exitCode, ExitCode.validationError)
        self.assertIn("--image flow_server=bad ref", raised.exception.message)
        self.assertEqual(harness.provisioner.provisioned, [])
        self.assertEqual([], [command for runner in harness.hostCommands for command in runner.commands])
        self.assertEqual(harness.appliedPlans, [])
        self.assertEqual(self._store().listClusters(), [])

    def test_aGivenClusterIdExits10AndNothingIsProvisioned(self) -> None:
        harness = self._harness()
        args = self._parse(
            "--cluster-id", str(uuid.uuid4()), "clusters", "create",
            *IDENTITY_AND_OPERATOR_FLAGS, "--provider", "local",
        )

        with self.assertRaises(LumeCliError) as raised:
            runClustersCreate(args, command_executor_factory=harness.executorFactory())

        self.assertEqual(raised.exception.exitCode, ExitCode.validationError)
        self.assertIn("--cluster-id", raised.exception.message)
        self.assertEqual(harness.provisioner.provisioned, [])

    def test_providerLumesofIsRefusedBeforeAnything(self) -> None:
        harness = self._harness()

        with self.assertRaises(LumeCliError) as raised:
            self._create(harness, "--provider", "lumesof", "dev")

        self.assertEqual(raised.exception.exitCode, ExitCode.validationError)
        self.assertIn("lumesof", raised.exception.message)
        self.assertEqual(harness.provisioner.provisioned, [])
        self.assertFalse((self._configDir / local_state.DATABASE_FILE_NAME).exists())

    def test_aCreateStoresItsShapeAndRendersEveryComponentFromIt(self) -> None:
        harness = self._harness()

        response = self._create(harness, "--provider", "local", "dev")

        test = loadBuiltinShape("test")
        store = self._store()
        row = store.getClusterByUuid(response.data["cluster_uuid"])
        # The shape is frozen on the record: its hash and the requested name,
        # and its canonical document in the shapes table (section 4.5).
        self.assertEqual((row.shapeName, row.shapeHash), ("test", shapeHash(test)))
        self.assertEqual(store.getShape(row.shapeHash).canonicalDocument, canonicalDocument(test))
        self.assertNotIn("shape", row.deployInputs)
        # What was applied is the shape's: every component's resources, the
        # quorum's one replica, and the operator resources Flow Server reads.
        rendered = harness.renderedResources[0]
        for component, workloads in _SHAPE_WORKLOADS.items():
            for kind, name, container in workloads:
                with self.subTest(component=component, workload=name):
                    self.assertEqual(
                        _containerResources(rendered, kind=kind, name=name, container=container),
                        _resourcesOf(getattr(test.spec.components, component)),
                    )
        self.assertEqual(
            _containerResources(rendered, kind="StatefulSet", name="flow-db-rw", container="flow-db-rw"),
            _resourcesOf(test.spec.components.flowDb),
        )
        replicas = _substrateReplicas(rendered)
        self.assertEqual(len(replicas), 1)
        self.assertEqual(
            replicas[0]["spec"]["template"]["spec"]["containers"][0]["resources"],
            _resourcesOf(test.spec.components.opnetSubstrate),
        )

    def test_aGkeStandardCreateRendersTheStandardShapeWithAStrictSpread(self) -> None:
        zones = ("us-central1-a", "us-central1-b", "us-central1-c")
        harness = DeployHarness(
            self._configDir,
            FakeProvisioner(
                ClusterRuntimeContext(
                    provider_id="gke",
                    require_tls=False,
                    kube_context="gke_p_us-central1_std",
                    namespace="lumeflow-demo",
                    public_host="34.10.20.30",
                    executor_type="kubernetes",
                    oci_registry_type="none",
                    cluster_name="std",
                    topology_region="us-central1",
                    topology_resolved_zones=zones,
                )
            ),
        )

        stderr = io.StringIO()
        # No terminal and no --suppress-compatibility-warnings: GKE adjusts
        # nothing, so nothing is listed or asked (section 8.1).
        response = self._create(
            harness,
            "--provider", "gke",
            "std",
            "--shape", "standard",
            "--no-require-tls",
            "--gcloud-access-token", _GCLOUD_TOKEN,
            stderr=stderr,
        )

        self.assertEqual(stderr.getvalue(), "")
        standard = loadBuiltinShape("standard")
        row = self._store().getClusterByUuid(response.data["cluster_uuid"])
        self.assertEqual((row.shapeName, row.shapeHash), ("standard", shapeHash(standard)))
        self.assertEqual(harness.provisioner.provisioned[0].shape, standard)
        rendered = harness.renderedResources[0]
        for component, workloads in _SHAPE_WORKLOADS.items():
            for kind, name, container in workloads:
                with self.subTest(component=component, workload=name):
                    self.assertEqual(
                        _containerResources(rendered, kind=kind, name=name, container=container),
                        _resourcesOf(getattr(standard.spec.components, component)),
                    )
        # `ha`: the Flow DB is CloudNativePG's, each instance sized by the shape.
        flowDb = [r for r in rendered if r.get("kind") == "Cluster" and r["metadata"]["name"] == "flow-db"]
        self.assertEqual(len(flowDb), 1)
        self.assertEqual(flowDb[0]["spec"]["resources"], _resourcesOf(standard.spec.components.flowDb))
        # The `2/3` quorum: three replicas, spread strictly over the shape's
        # three zones, each Guaranteed with whole CPUs (section 6.5).
        replicas = _substrateReplicas(rendered)
        self.assertEqual(len(replicas), 3)
        for replica in replicas:
            podSpec = replica["spec"]["template"]["spec"]
            resources = podSpec["containers"][0]["resources"]
            self.assertEqual(resources, _resourcesOf(standard.spec.components.opnetSubstrate))
            self.assertEqual(resources["requests"], resources["limits"])
            self.assertEqual(int(resources["requests"]["cpu"][:-1]) % 1000, 0)
            zoneSpread = [
                constraint
                for constraint in podSpec["topologySpreadConstraints"]
                if constraint["topologyKey"] == "topology.kubernetes.io/zone"
            ]
            self.assertEqual([c["whenUnsatisfiable"] for c in zoneSpread], ["DoNotSchedule"])
            # Over the runtime context's zones: the render reads them from the
            # context `buildDeployRequest` threads through, not from a default.
            zoneTerms = [
                expression
                for term in podSpec["affinity"]["nodeAffinity"][
                    "requiredDuringSchedulingIgnoredDuringExecution"
                ]["nodeSelectorTerms"]
                for expression in term["matchExpressions"]
                if expression["key"] == "topology.kubernetes.io/zone"
            ]
            self.assertEqual(
                [(term["operator"], term["values"]) for term in zoneTerms],
                [("In", sorted(zones))],
            )
        # The default operator resources reach the keys Flow Server reads.
        exported = _exportValues(rendered)
        operator = standard.spec.operators.defaultResources
        self.assertEqual(
            {
                key: exported.get(key)
                for key in (
                    kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY,
                    kubernetesIdentity.OPERATOR_MEMORY_REQUEST_CONFIG_KEY,
                    kubernetesIdentity.OPERATOR_CPU_LIMIT_CONFIG_KEY,
                    kubernetesIdentity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY,
                )
            },
            {
                kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY: operator.requests.cpu,
                kubernetesIdentity.OPERATOR_MEMORY_REQUEST_CONFIG_KEY: operator.requests.memory,
                kubernetesIdentity.OPERATOR_CPU_LIMIT_CONFIG_KEY: operator.limits.cpu,
                kubernetesIdentity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY: operator.limits.memory,
            },
        )

    def test_anUnknownShapeExits10AndNothingIsCreated(self) -> None:
        harness = self._harness()

        with self.assertRaises(LumeCliError) as raised:
            self._create(harness, "--provider", "local", "--shape", "huge")

        self.assertEqual(raised.exception.exitCode, ExitCode.validationError)
        self.assertEqual(harness.provisioner.provisioned, [])
        self.assertEqual(self._store().listClusters(), [])

    def test_aCreateWhoseDeployFailsStaysRecordedWithNoDeployedAt(self) -> None:
        harness = self._harness()
        harness.failApply = True

        with self.assertRaises(LumeCliError):
            self._create(harness, "--provider", "local", "dev")

        [row] = self._store().listClusters()
        self.assertEqual(row.clusterName, "dev")
        self.assertIsNone(row.deployedAt)


class ClustersRedeployTest(_ConfigDirTest):
    def _createDev(self, harness: DeployHarness) -> str:
        response = self._create(
            harness, "--provider", "local", "dev", "--image-tag", "t1", "--log-level", "DEBUG"
        )
        return response.data["cluster_uuid"]

    def test_redeployRebuildsTheRequestFromTheRecordAndRecordsTheOverride(self) -> None:
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        before = self._store().getClusterByUuid(clusterUuid)

        response = self._redeploy(harness, "dev", "--image-tag", "t2")

        self.assertEqual(response.data["cluster_uuid"], clusterUuid)
        # A deploy only: nothing provisioned a second time.
        self.assertEqual(len(harness.provisioner.provisioned), 1)
        self.assertEqual(len(harness.appliedPlans), 2)
        after = self._store().getClusterByUuid(clusterUuid)
        self.assertEqual((after.clusterName, after.provider, after.createdAt), ("dev", "local", before.createdAt))
        self.assertEqual(after.provisionInputs, before.provisionInputs)
        # The override is recorded; what was not overridden is the record's.
        self.assertEqual(after.deployInputs["image_tag"], "t2")
        self.assertEqual(after.deployInputs["log_level"], "DEBUG")
        self.assertEqual(after.deployInputs["cluster_id"], clusterUuid)
        self.assertEqual(after.deployInputs["cluster_default_workload_identity"], DEFAULT_WORKLOAD_IDENTITY)
        self.assertEqual(after.deployInputs["public_host"], before.deployInputs["public_host"])
        self.assertIsNotNone(after.deployedAt)

    def test_redeployWithNoOverrideDeploysTheRecordedInputs(self) -> None:
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        before = self._store().getClusterByUuid(clusterUuid)

        self._redeploy(harness, clusterUuid)

        after = self._store().getClusterByUuid(clusterUuid)
        self.assertEqual(after.deployInputs["image_tag"], "t1")
        self.assertEqual(after.deployInputs["log_level"], "DEBUG")
        self.assertEqual(
            {key: value for key, value in after.deployInputs.items() if key != "deploy_revision"},
            {key: value for key, value in before.deployInputs.items() if key != "deploy_revision"},
        )

    def test_aRecordHoldingTheRetiredFlowServerAccountRedeploysWithoutIt(self) -> None:
        """A record a lumectl from before the Flow Server's Google service
        account was removed wrote: both its inputs name that account. A
        redeploy reads the record without it, deploys, and records the inputs
        this lumectl has."""
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        store = self._store()
        before = store.getClusterByUuid(clusterUuid)
        retired = "flow_server_gcp_service_account_email"
        self.assertNotIn(retired, before.deployInputs)
        self.assertNotIn(retired, before.provisionInputs)
        store.upsertClusterForDeploy(
            clusterUuid=clusterUuid,
            clusterName=before.clusterName,
            provider=before.provider,
            kubeContext=before.kubeContext,
            namespace=before.namespace,
            clusterApiUrl=before.clusterApiUrl,
            serviceIdentityAuthority=before.serviceIdentityAuthority,
            provisionInputs={**before.provisionInputs, retired: ""},
            deployInputs={**before.deployInputs, retired: "flow-server@test-project.iam.gserviceaccount.com"},
            now=before.createdAt,
        )

        response = self._redeploy(harness, "dev")

        self.assertEqual(response.data["cluster_uuid"], clusterUuid)
        self.assertEqual(len(harness.provisioner.provisioned), 1)
        self.assertEqual(len(harness.appliedPlans), 2)
        after = store.getClusterByUuid(clusterUuid)
        self.assertIsNotNone(after.deployedAt)
        self.assertEqual(
            {key: value for key, value in after.deployInputs.items() if key != "deploy_revision"},
            {key: value for key, value in before.deployInputs.items() if key != "deploy_revision"},
        )

    def test_aBareRedeployOfABuildCreateRendersTheSameImageRefs(self) -> None:
        harness = self._harness()
        response = self._create(
            harness, "--provider", "local", "dev", "--image-tag", "t1", "--build"
        )
        clusterUuid = response.data["cluster_uuid"]
        built = self._store().getClusterByUuid(clusterUuid).deployInputs["registry_base"]

        self._redeploy(harness, "dev")

        createdImages, redeployedImages = harness.renderedImages
        self.assertTrue(any(f"{built}/" in ref and ref.endswith(":t1") for ref in createdImages))
        # The same registry and the same tag: the bare redeploy pulls what the build pushed.
        self.assertEqual(redeployedImages, createdImages)
        self.assertEqual(self._store().getClusterByUuid(clusterUuid).deployInputs["registry_base"], built)

    def test_aRedeployWithBuildResolvesTheRegistryAgainAndRecordsIt(self) -> None:
        harness = self._harness()
        response = self._create(
            harness, "--provider", "local", "dev", "--image-tag", "t1"
        )
        clusterUuid = response.data["cluster_uuid"]
        published = self._store().getClusterByUuid(clusterUuid).deployInputs["registry_base"]

        self._redeploy(harness, "dev", "--build")

        rebuilt = self._store().getClusterByUuid(clusterUuid).deployInputs["registry_base"]
        self.assertNotEqual(rebuilt, published)
        self.assertTrue(any(ref.startswith(f"{rebuilt}/") for ref in harness.renderedImages[1]))

    def test_redeployPassesTheCredentialAndNeverRecordsIt(self) -> None:
        harness = self._harness()
        clusterUuid = self._createDev(harness)

        self._redeploy(
            harness,
            "dev",
            "--gcloud-access-token", _GCLOUD_TOKEN,
        )

        storedText = (self._configDir / local_state.DATABASE_FILE_NAME).read_bytes()
        self.assertNotIn(_GCLOUD_TOKEN.encode(), storedText)
        self.assertIsNotNone(self._store().getClusterByUuid(clusterUuid).deployedAt)

    def test_aFailedRedeployKeepsTheRecordedInputs(self) -> None:
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        harness.failApply = True

        with self.assertRaises(LumeCliError):
            self._redeploy(harness, "dev", "--image-tag", "t2")

        self.assertEqual(self._store().getClusterByUuid(clusterUuid).deployInputs["image_tag"], "t1")

    def test_anUntrackedClusterCannotBeRedeployedAndNothingIsDeployed(self) -> None:
        harness = self._harness()
        self._createDev(harness)

        with self.assertRaises(LumeCliError) as raised:
            self._redeploy(harness, "elsewhere")

        self.assertEqual(raised.exception.exitCode, ExitCode.configError)
        self.assertIn("lumectl clusters list", raised.exception.message)
        self.assertEqual(len(harness.hostCommands), 1)

    def test_redeployRendersTheStoredShapeNotTheBuiltInFile(self) -> None:
        # A release that edits `test.yaml` changes no existing cluster
        # (section 4.4): simulated by a stored document that differs from the
        # built-in file, which the redeploy must render.
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        builtIn = loadBuiltinShape("test")
        edited = _withSubstrateResources(builtIn, cpu="750m", memory="5368709120")
        store = self._store()
        store.insertShapeIfAbsent(
            local_state.ShapeRow(
                shapeHash=shapeHash(edited), name="test", canonicalDocument=canonicalDocument(edited), createdAt=1
            )
        )
        store.setClusterShape(clusterUuid, "test", shapeHash(edited))

        self._redeploy(harness, "dev")

        created, redeployed = harness.renderedResources
        self.assertEqual(
            _substrateReplicas(created)[0]["spec"]["template"]["spec"]["containers"][0]["resources"],
            _resourcesOf(builtIn.spec.components.opnetSubstrate),
        )
        self.assertEqual(
            _substrateReplicas(redeployed)[0]["spec"]["template"]["spec"]["containers"][0]["resources"],
            _resourcesOf(edited.spec.components.opnetSubstrate),
        )
        # The record still names the stored shape; nothing re-froze it.
        self.assertEqual(self._store().getClusterByUuid(clusterUuid).shapeHash, shapeHash(edited))

    def test_redeployOfAStoredShapeWithALiteralImageRendersThatLiteral(self) -> None:
        # Generic v1 lets an unmanaged shape name an image itself
        # (CLUSTER_SHAPE_SCHEMA_DESIGN.md sections 7.2 and 9.4); the stored
        # document's literal is what the redeploy renders, not a provider value.
        literal = "registry.example/team/flow-server:pinned-1"
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        builtIn = loadBuiltinShape("test")
        edited = dataclasses.replace(
            builtIn,
            spec=dataclasses.replace(
                builtIn.spec, images=dataclasses.replace(builtIn.spec.images, flowServer=literal)
            ),
        )
        # Through the loader, as a stored document is read back.
        edited = loadShapeDocument(canonicalDocument(edited), source="test with a literal flowServer")
        store = self._store()
        store.insertShapeIfAbsent(
            local_state.ShapeRow(
                shapeHash=shapeHash(edited), name="test", canonicalDocument=canonicalDocument(edited), createdAt=1
            )
        )
        store.setClusterShape(clusterUuid, "test", shapeHash(edited))

        self._redeploy(harness, "dev")

        created, redeployed = harness.renderedResources

        def _flowServerImage(resources: list[dict]) -> str:
            (deployment,) = [
                r for r in resources if r.get("kind") == "Deployment" and r["metadata"]["name"] == "flow-server"
            ]
            containers = deployment["spec"]["template"]["spec"]["containers"]
            return next(c for c in containers if c["name"] == "flow-server")["image"]

        logger.info("created %s, redeployed %s", _flowServerImage(created), _flowServerImage(redeployed))
        self.assertTrue(_flowServerImage(created).endswith(":t1"), _flowServerImage(created))
        self.assertEqual(_flowServerImage(redeployed), literal)

    def test_aMalformedImageOnACleanRedeployRunsNothingAndRecordsNothing(self) -> None:
        # Refused before `--clean` deletes the namespaces, before the deploy is
        # recorded and before anything is built: through the real orchestrator,
        # whose every host command `RecordingHostCommands` records.
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        before = self._store().getClusterByUuid(clusterUuid)
        orchestratorsBefore = len(harness.hostCommands)

        with self.assertRaises((LumeCliError, ValueError)) as raised:
            self._redeploy(harness, "dev", "--clean", "--image", "flow_server=bad ref")

        logger.info("malformed --image on a --clean redeploy: %s", raised.exception)
        self.assertIn("--image flow_server=bad ref", getattr(raised.exception, "message", str(raised.exception)))
        self.assertTrue(len(harness.hostCommands) > orchestratorsBefore, "the redeploy reached the orchestrator")
        self.assertEqual([], [command for runner in harness.hostCommands[orchestratorsBefore:] for command in runner.commands])
        self.assertEqual(1, len(harness.appliedPlans))
        after = self._store().getClusterByUuid(clusterUuid)
        self.assertEqual(after.deployInputs, before.deployInputs)
        self.assertEqual(after.deployedAt, before.deployedAt)

    def test_aRecordWithNoShapeIsUntrackedAndNothingIsDeployed(self) -> None:
        harness = self._harness()
        clusterUuid = self._createDev(harness)
        with sqlite3.connect(self._configDir / local_state.DATABASE_FILE_NAME) as connection:
            connection.execute(
                "UPDATE tab_clusters SET shape_hash = NULL, shape_name = NULL WHERE cluster_uuid = ?",
                (clusterUuid,),
            )

        with self.assertRaises(LumeCliError) as raised:
            self._redeploy(harness, "dev")

        self.assertEqual(raised.exception.exitCode, ExitCode.configError)
        self.assertIn("no shape hash", raised.exception.message)
        self.assertIn("lumectl clusters list", raised.exception.message)
        self.assertEqual(len(harness.hostCommands), 1)

    def test_redeployNarrowedToAnotherProviderFindsNothing(self) -> None:
        harness = self._harness()
        self._createDev(harness)

        with self.assertRaises(LumeCliError) as raised:
            self._redeploy(harness, "dev", "--provider", "gke")

        self.assertEqual(raised.exception.exitCode, ExitCode.configError)
        self.assertEqual(len(harness.hostCommands), 1)


class _Terminal(io.StringIO):
    """A stream that says it is a terminal, holding what the user types."""

    def isatty(self) -> bool:
        return True


_KUBECONFIG_FLAGS = ("--provider", "kubeconfig", "--context", "byo", "--public-host", "10.0.0.5")
_YELLOW = "\033[33m"
_WARNING_TEXT = (
    "This Kubernetes cluster must be dedicated exclusively to one single-owner ActGraph "
    "deployment. Conflicting workloads or administration can cause nondeterministic "
    "behavior, including data loss."
)


class ClustersCreateAdjustmentsTest(_ConfigDirTest):
    """`create --shape standard` on kubeconfig and local (CLUSTER_SHAPES_DESIGN.md section 8.1).

    The real parser, adapter, store, executor, orchestrator and materializer:
    what is listed, what is asked, what is stored and what is rendered.
    """

    def _kubeconfigHarness(self) -> DeployHarness:
        return self._harness(
            provider_id="kubeconfig",
            kube_context="byo",
            namespace="lumeflow",
            public_host="10.0.0.5",
            stateful_storage_class="fast-ssd",
        )

    def _assertNothingCreated(self, harness: DeployHarness) -> None:
        self.assertEqual(harness.provisioner.provisioned, [])
        self.assertEqual(harness.hostCommands, [])
        self.assertEqual(self._store().listClusters(), [])

    def test_kubeconfigStandardListsTheAdjustmentsAndAConfirmedCreateStoresTheAdjustedShape(self) -> None:
        harness = self._kubeconfigHarness()
        stderr = io.StringIO()

        response = self._create(
            harness, *_KUBECONFIG_FLAGS, "--shape", "standard", stdin=_Terminal("y\n"), stderr=stderr
        )

        printed = stderr.getvalue()
        logger.info(f"stderr: {printed}")
        self.assertIn("--shape=standard cannot run as written with --provider=kubeconfig", printed)
        self.assertIn("Flow DB profile: ha becomes single", printed)
        self.assertIn("OpNet substrate zone spread: stripped", printed)
        self.assertIn("Create the cluster with these adjustments? [y/N]: ", printed)
        standard = loadBuiltinShape("standard")
        adjusted = adjustShapeForProvider(providerId="kubeconfig", shape=standard).adjusted
        store = self._store()
        row = store.getClusterByUuid(response.data["cluster_uuid"])
        # The adjusted document, by its own hash, under the requested name.
        self.assertEqual(row.shapeName, "standard")
        self.assertEqual(row.shapeHash, shapeHash(adjusted))
        self.assertNotEqual(row.shapeHash, shapeHash(standard))
        stored = store.getShape(row.shapeHash)
        self.assertEqual(stored.canonicalDocument, canonicalDocument(adjusted))
        self.assertIn('"flowDb":{"profile":"single","storage":{"size":"100Gi"}}', stored.canonicalDocument)
        self.assertEqual(harness.provisioner.provisioned[0].shape, adjusted)
        # Rendered single: a Flow DB StatefulSet and no CloudNativePG; the
        # rest of `standard` kept, its three substrate replicas among them.
        rendered = harness.renderedResources[0]
        self.assertEqual([r for r in rendered if r.get("kind") == "Cluster"], [])
        self.assertEqual(
            _containerResources(rendered, kind="StatefulSet", name="flow-db-rw", container="flow-db-rw"),
            _resourcesOf(standard.spec.components.flowDb),
        )
        self.assertEqual(len(_substrateReplicas(rendered)), 3)
        self.assertEqual(
            _containerResources(rendered, kind="Deployment", name="flow-server", container="flow-server"),
            _resourcesOf(standard.spec.components.flowServer),
        )

    def test_localStandardStoresAndRendersTestsResources(self) -> None:
        harness = self._harness()
        stderr = io.StringIO()

        response = self._create(
            harness, "--provider", "local", "--shape", "standard", stdin=_Terminal("yes\n"), stderr=stderr
        )

        printed = stderr.getvalue()
        self.assertIn("Component and default operator resources: test's", printed)
        self.assertIn("Identity anti-affinity: not rendered", printed)
        self.assertIn("OpNet substrate zone spread: none", printed)
        test = loadBuiltinShape("test")
        standard = loadBuiltinShape("standard")
        adjusted = adjustShapeForProvider(providerId="local", shape=standard).adjusted
        store = self._store()
        row = store.getClusterByUuid(response.data["cluster_uuid"])
        self.assertEqual((row.shapeName, row.shapeHash), ("standard", shapeHash(adjusted)))
        self.assertNotIn(row.shapeHash, (shapeHash(standard), shapeHash(test)))
        self.assertEqual(store.getShape(row.shapeHash).canonicalDocument, canonicalDocument(adjusted))
        rendered = harness.renderedResources[0]
        for component, workloads in _SHAPE_WORKLOADS.items():
            for kind, name, container in workloads:
                with self.subTest(component=component, workload=name):
                    self.assertEqual(
                        _containerResources(rendered, kind=kind, name=name, container=container),
                        _resourcesOf(getattr(test.spec.components, component)),
                    )
        # Quorum and Flow DB profile applied: three replicas at `test`'s size.
        replicas = _substrateReplicas(rendered)
        self.assertEqual(len(replicas), 3)
        for replica in replicas:
            self.assertEqual(
                replica["spec"]["template"]["spec"]["containers"][0]["resources"],
                _resourcesOf(test.spec.components.opnetSubstrate),
            )
        exported = _exportValues(rendered)
        self.assertEqual(
            exported[kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY],
            test.spec.operators.defaultResources.requests.cpu,
        )

    def test_smallsDurableFlowDbIsAdjustedToSingleOnKubeconfigAndLocal(self) -> None:
        # CLUSTER_SHAPE_SCHEMA_DESIGN.md section 9.4: `durable` needs
        # provider-replicated storage, which neither provides; the adjustment
        # is listed, confirmed, and the stored document holds `single`.
        small = loadBuiltinShape("small")
        self.assertEqual(small.spec.flowDb.profile, "durable")
        for provider, flags, harness in (
            ("kubeconfig", _KUBECONFIG_FLAGS, self._kubeconfigHarness()),
            ("local", ("--provider", "local"), self._harness()),
        ):
            with self.subTest(provider=provider):
                stderr = io.StringIO()
                response = self._create(harness, *flags, "--shape", "small", stdin=_Terminal("y\n"), stderr=stderr)

                printed = stderr.getvalue()
                logger.info(f"{provider} stderr: {printed}")
                self.assertIn(f"--shape=small cannot run as written with --provider={provider}", printed)
                self.assertIn("Flow DB profile: durable becomes single", printed)
                self.assertIn("Create the cluster with these adjustments? [y/N]: ", printed)
                adjusted = adjustShapeForProvider(providerId=provider, shape=small).adjusted
                self.assertEqual(adjusted.spec.flowDb.profile, "single")
                store = self._store()
                row = store.getClusterByUuid(response.data["cluster_uuid"])
                self.assertEqual((row.shapeName, row.shapeHash), ("small", shapeHash(adjusted)))
                self.assertNotEqual(row.shapeHash, shapeHash(small))
                stored = loadShapeDocument(store.getShape(row.shapeHash).canonicalDocument, source="stored small")
                self.assertEqual(stored, adjusted)
                self.assertEqual((stored.spec.flowDb.profile, stored.spec.flowDb.storage.size), ("single", "25Gi"))
                # Rendered single: one StatefulSet replica on the provider's
                # class at `small`'s storage, no regional class.
                rendered = harness.renderedResources[-1]
                self.assertEqual([r for r in rendered if r.get("kind") == "StorageClass"], [])
                (flowDb,) = [
                    r for r in rendered if r.get("kind") == "StatefulSet" and r["metadata"]["name"] == "flow-db-rw"
                ]
                self.assertEqual(flowDb["spec"]["replicas"], 1)
                self.assertEqual(
                    flowDb["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"], "25Gi"
                )

    def test_decliningExitsFifteenAndCreatesNothing(self) -> None:
        for flags, harness in (
            (_KUBECONFIG_FLAGS, self._kubeconfigHarness()),
            (("--provider", "local"), self._harness()),
        ):
            for answer in ("n\n", "\n", "maybe\n"):
                with self.subTest(provider=flags[1], answer=answer):
                    stderr = io.StringIO()
                    with self.assertRaises(LumeCliError) as raised:
                        self._create(
                            harness, *flags, "--shape", "standard", stdin=_Terminal(answer), stderr=stderr
                        )
                    self.assertEqual(raised.exception.exitCode, ExitCode.preconditionError)
                    self.assertEqual(int(raised.exception.exitCode), 15)
                    self.assertIn("Aborted", raised.exception.message)
                    self.assertIn("[y/N]", stderr.getvalue())
                    self._assertNothingCreated(harness)

    def test_noTerminalAndNoFlagIsRefusedNamingTheFlag(self) -> None:
        for flags, harness in (
            (_KUBECONFIG_FLAGS, self._kubeconfigHarness()),
            (("--provider", "local"), self._harness()),
        ):
            with self.subTest(provider=flags[1]):
                stderr = io.StringIO()
                with self.assertRaises(LumeCliError) as raised:
                    self._create(harness, *flags, "--shape", "standard", stderr=stderr)
                self.assertEqual(int(raised.exception.exitCode), 15)
                self.assertIn("--suppress-compatibility-warnings", raised.exception.message)
                self.assertIn("Nothing was created", raised.exception.message)
                # Listed, never asked.
                self.assertIn("cannot run as written", stderr.getvalue())
                self.assertNotIn("[y/N]", stderr.getvalue())
                self._assertNothingCreated(harness)

    def test_suppressSkipsOnlyTheConfirmation(self) -> None:
        for flags, harness in (
            (_KUBECONFIG_FLAGS, self._kubeconfigHarness()),
            (("--provider", "local"), self._harness()),
        ):
            with self.subTest(provider=flags[1]):
                stderr = io.StringIO()
                response = self._create(
                    harness, *flags, "--shape", "standard", "--suppress-compatibility-warnings", stderr=stderr
                )
                self.assertIn("cannot run as written", stderr.getvalue())
                self.assertNotIn("[y/N]", stderr.getvalue())
                row = self._store().getClusterByUuid(response.data["cluster_uuid"])
                self.assertEqual(
                    row.shapeHash,
                    shapeHash(adjustShapeForProvider(providerId=flags[1], shape=loadBuiltinShape("standard")).adjusted),
                )

    def test_theTestShapeIsListedNowhereAndAsksNothing(self) -> None:
        for flags, harness in (
            (_KUBECONFIG_FLAGS, self._kubeconfigHarness()),
            (("--provider", "local"), self._harness()),
        ):
            with self.subTest(provider=flags[1]):
                stderr = io.StringIO()
                response = self._create(harness, *flags, stderr=stderr)
                self.assertNotIn("cannot run as written", stderr.getvalue())
                self.assertNotIn("[y/N]", stderr.getvalue())
                row = self._store().getClusterByUuid(response.data["cluster_uuid"])
                self.assertEqual(row.shapeHash, shapeHash(loadBuiltinShape("test")))


class KubeconfigWarningTest(_ConfigDirTest):
    """The dedicated-cluster warning on every kubeconfig mutation (lumectl design, Clusters)."""

    def _kubeconfigHarness(self) -> DeployHarness:
        return self._harness(
            provider_id="kubeconfig",
            kube_context="byo",
            namespace="lumeflow",
            public_host="10.0.0.5",
            stateful_storage_class="fast-ssd",
        )

    def test_aKubeconfigCreateWarnsUncolouredOffATerminal(self) -> None:
        stderr = io.StringIO()

        self._create(self._kubeconfigHarness(), *_KUBECONFIG_FLAGS, stderr=stderr)

        self.assertIn(f"WARNING: {_WARNING_TEXT}\n", stderr.getvalue())
        self.assertNotIn("\033[", stderr.getvalue())

    def test_onATerminalTheWarningIsYellowUnlessNoColorIsSet(self) -> None:
        for environ, coloured in (({}, True), ({"NO_COLOR": "1"}, False), ({"NO_COLOR": ""}, True)):
            with self.subTest(environ=environ):
                stderr = _Terminal()
                self._create(
                    self._kubeconfigHarness(),
                    *_KUBECONFIG_FLAGS,
                    f"byo-{len(self._store().listClusters())}",
                    stderr=stderr,
                    environ=environ,
                )
                self.assertIn(_WARNING_TEXT, stderr.getvalue())
                self.assertEqual(_YELLOW in stderr.getvalue(), coloured)

    def test_aKubeconfigRedeployWarnsAndALocalOneDoesNot(self) -> None:
        kubeconfig = self._kubeconfigHarness()
        self._create(kubeconfig, *_KUBECONFIG_FLAGS, "byo")
        local = self._harness()
        self._create(local, "--provider", "local", "dev")

        kubeconfigStderr = io.StringIO()
        self._redeploy(kubeconfig, "byo", stderr=kubeconfigStderr)
        localStderr = io.StringIO()
        self._redeploy(local, "dev", stderr=localStderr)

        self.assertIn(_WARNING_TEXT, kubeconfigStderr.getvalue())
        self.assertNotIn(_WARNING_TEXT, localStderr.getvalue())

    def test_aLocalOrGkeCreateDoesNotWarn(self) -> None:
        stderr = io.StringIO()

        self._create(self._harness(), "--provider", "local", stderr=stderr)

        self.assertNotIn(_WARNING_TEXT, stderr.getvalue())


#: A managed environment's token environment, staging's, as an operator's
#: shell holds it for a `lumesof`-authority create (unified design §4.5).
_STAGING_TOKEN_ENVIRONMENT = {
    "LUMESOF_SIM_ISSUER": "https://sim.api.lumesof-staging.dev",
    "LUMESOF_CTS_ISSUER": "https://cts.api.lumesof-staging.dev",
    "LUMESOF_ORDINARY_AUDIENCE": "lumesof-staging.dev",
    "LUMESOF_IDENTITY_AUDIENCE": "identity.lumesof-staging.dev",
    "LUMESOF_SERVICES_AUDIENCE": "services.lumesof-staging.dev",
}


class ClustersCreateLumesofAuthorityTest(_ConfigDirTest):
    """`clusters create --service-identity-authority lumesof` reads the
    Security Controller's token environment from its own process environment
    before anything is provisioned, and renders it as the Security
    Controller's container environment (Security Controller design §8.6,
    "Token configuration")."""

    def _authorityFlags(self, *, clusterName: str = "managed") -> tuple[str, ...]:
        directory = self._configDir / "credentials"
        directory.mkdir(exist_ok=True)
        tokenPath = directory / "bootstrap-token"
        tokenPath.write_text(
            base64.urlsafe_b64encode(os.urandom(32)).decode("ascii").rstrip("=") + "\n",
            encoding="utf-8",
        )
        secretPath = directory / "cluster-secret"
        secretPath.write_text(base64.b64encode(os.urandom(32)).decode("ascii") + "\n", encoding="utf-8")
        anchorsPath = directory / "sim-anchors.pem"
        anchorsPath.write_bytes(
            Ed25519PrivateKey.generate()
            .public_key()
            .public_bytes(encoding=serialization.Encoding.PEM, format=serialization.PublicFormat.SubjectPublicKeyInfo)
        )
        return (
            "--provider", "local",
            clusterName,
            "--service-identity-authority", "lumesof",
            "--sim-api-base-url", "https://sim.api.lumesof-staging.dev",
            "--sim-anchors-file", str(anchorsPath),
            "--cts-base-url", "https://cts.api.lumesof-staging.dev",
            "--security-controller-bootstrap-token-file", str(tokenPath),
            "--security-controller-cluster-secret-file", str(secretPath),
        )

    def test_theFiveVariablesBecomeTheSecurityControllersContainerEnvironment(self) -> None:
        harness = self._harness()

        response = self._create(harness, *self._authorityFlags(), environ=dict(_STAGING_TOKEN_ENVIRONMENT))

        self.assertEqual(len(harness.provisioner.provisioned), 1)
        self.assertEqual(len(harness.appliedPlans), 1)
        securityController = next(
            resource
            for resource in harness.renderedResources[0]
            if resource.get("kind") == "Deployment"
            and resource.get("metadata", {}).get("name") == "security-controller"
        )
        container = securityController["spec"]["template"]["spec"]["containers"][0]
        environment = {
            entry["name"]: entry["value"]
            for entry in container.get("env", [])
            if entry["name"] != "LUMESOF_LOG_LEVEL"
        }
        logger.info(f"security-controller environment: {environment}")
        self.assertEqual(environment, _STAGING_TOKEN_ENVIRONMENT)
        self.assertFalse([arg for arg in container["args"] if "audience" in arg])
        row = self._store().getClusterByUuid(response.data["cluster_uuid"])
        self.assertEqual(row.serviceIdentityAuthority, "lumesof")

    def test_aMissingVariableIsRefusedByNameBeforeAnythingIsProvisioned(self) -> None:
        for name in _STAGING_TOKEN_ENVIRONMENT:
            with self.subTest(missing=name):
                harness = self._harness()
                environ = {key: value for key, value in _STAGING_TOKEN_ENVIRONMENT.items() if key != name}

                # A name of its own, so no subtest is refused for a name an
                # earlier one recorded.
                with self.assertRaises(LumeCliError) as raised:
                    self._create(harness, *self._authorityFlags(clusterName=f"managed-{name.lower()}"), environ=environ)

                logger.info(f"refusal with {name} unset: {raised.exception.message}")
                self.assertIn(f"{name} is required", raised.exception.message)
                # Nothing reached the provider or the cluster, and nothing was
                # recorded.
                self.assertEqual(harness.provisioner.provisioned, [])
                self.assertEqual(harness.hostCommands, [])
                self.assertEqual(harness.appliedPlans, [])
                self.assertEqual(self._store().listClusters(), [])


def _withSubstrateResources(shape: ClusterShape, *, cpu: str, memory: str) -> ClusterShape:
    """`shape` with every substrate request and limit replaced (canonical quantities)."""
    resources = ResourceList(cpu=cpu, memory=memory)
    components = dataclasses.replace(
        shape.spec.components,
        opnetSubstrate=ResourceRequirements(requests=resources, limits=resources),
    )
    return dataclasses.replace(shape, spec=dataclasses.replace(shape.spec, components=components))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
