import json
from pathlib import Path
import tempfile
import unittest

import yaml

from lumecode.actgraph.cluster.builder import ClusterBuilder
from lumecode.actgraph.cluster.errors import (
    ComponentDependencyCycleError,
    DuplicateConfigExportKeyError,
    DuplicateComponentIdError,
    InvalidComponentDeployPolicyError,
    MissingRequiredConfigExportKeyError,
    MissingComponentDependencyError,
    UnsupportedProviderCapabilityError,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    materializeClusterManifests,
)
from lumecode.actgraph.cluster.models import (
    BuildContext,
    ComponentDeployPolicy,
    ComponentWaitRule,
    ExportEntry,
    MaterializeClusterManifestsRequest,
)
from lumecode.actgraph.cluster.provider import Provider
from lumecode.actgraph.cluster.resource_model import K8sResource, ServiceExposure
from lumecode.actgraph.cluster.topology import (
    sortZonesDeterministically,
    validateStrictPlacementCapacity,
)
from lumecode.actgraph.runtime.v1.config_query_server.snapshot_builder import (
    buildSnapshotFromManifestBundle,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")


class _FakeProvider(Provider):
    def providerId(self) -> str:
        return "fake"

    def capabilities(self) -> set[str]:
        return {"basic"}

    def defaultServiceExposure(self, service_role: str) -> ServiceExposure:
        _ = service_role
        return ServiceExposure(service_type="ClusterIP")

    def defaultStorageClass(self, workload_class: str) -> str | None:
        _ = workload_class
        return None

    def storageClassForDiskType(self, disk_type: str) -> str | None:
        _ = disk_type
        return None

    def defaultRequireTls(self) -> bool:
        return False

    def applyResourcePolicy(
        self,
        *,
        component_id: str,
        resources: list[K8sResource],
        ctx: BuildContext,
    ) -> list[K8sResource]:
        _ = (component_id, ctx)
        return list(resources)


class _FakeComponent:
    def __init__(
        self,
        component_id: str,
        *,
        dependency_ids: tuple[str, ...] = (),
        required_capabilities: tuple[str, ...] = (),
        resources: tuple[K8sResource, ...] = (),
        exports: tuple[ExportEntry, ...] = (),
        deploy_policy: ComponentDeployPolicy | None = None,
    ) -> None:
        self._component_id = component_id
        self._dependency_ids = dependency_ids
        self._required_capabilities = required_capabilities
        self._resources = resources
        self._exports = exports
        self._deploy_policy = deploy_policy

    def componentId(self) -> str:
        return self._component_id

    def dependencies(self) -> tuple[str, ...]:
        return self._dependency_ids

    def requiredCapabilities(self) -> tuple[str, ...]:
        return self._required_capabilities

    def deployPolicy(self) -> ComponentDeployPolicy:
        if self._deploy_policy is None:
            return ComponentDeployPolicy()
        return self._deploy_policy

    def buildResources(self, ctx: BuildContext) -> list[K8sResource]:
        _ = ctx
        if self._resources:
            return [dict(resource) for resource in self._resources]
        return [{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": f"{self._component_id}-config"}}]

    def buildConfigExports(self, ctx: BuildContext) -> list[ExportEntry]:
        _ = ctx
        return list(self._exports)


class ClusterBuilderTests(unittest.TestCase):
    def test_builderInitializationStoresProvider(self) -> None:
        provider = _FakeProvider()
        builder = ClusterBuilder(provider=provider)
        self.assertEqual(builder.provider.providerId(), "fake")
        self.assertEqual(builder.components, ())
        self.assertEqual(builder.config, {})

    def test_addComponentRejectsDuplicateComponentId(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(_FakeComponent("alpha"))
        with self.assertRaises(DuplicateComponentIdError):
            builder.addComponent(_FakeComponent("alpha"))

    def test_interfaceContractSmokeAndMaterialize(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.setClusterMetadata(
            cluster_id="cluster-1",
            cluster_name="cluster-name",
            namespace="cluster-ns",
        )
        builder.setConfig("foo", "bar")
        builder.addComponent(_FakeComponent("alpha"))

        self.assertEqual(len(builder.components), 1)
        self.assertEqual(builder.components[0].componentId(), "alpha")
        self.assertEqual(builder.config, {"foo": "bar"})
        with tempfile.TemporaryDirectory() as output_dir:
            materialized = builder.materialize(output_dir=output_dir)
            self.assertEqual(materialized.provider_id, "fake")
            self.assertEqual(len(materialized.resources), 1)
            output_files = {file.path for file in materialized.files}
            self.assertIn("manifests/all-resources.yaml", output_files)
            self.assertIn("manifests/components/alpha.yaml", output_files)
            self.assertIn("deployment_plan.json", output_files)
            self.assertIn("materialization_manifest.json", output_files)

    def test_resolveComponentOrderTopological(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(_FakeComponent("flow-server", dependency_ids=("config-query", "opnet")))
        builder.addComponent(_FakeComponent("opnet"))
        builder.addComponent(_FakeComponent("config-query"))

        ordered_component_ids = [component.componentId() for component in builder.resolveComponentOrder()]
        self.assertEqual(ordered_component_ids, ["config-query", "opnet", "flow-server"])

    def test_resolveComponentOrderRejectsMissingDependency(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(_FakeComponent("flow-server", dependency_ids=("config-query",)))

        with self.assertRaises(MissingComponentDependencyError):
            builder.resolveComponentOrder()

    def test_resolveComponentOrderRejectsDependencyCycle(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(_FakeComponent("a", dependency_ids=("b",)))
        builder.addComponent(_FakeComponent("b", dependency_ids=("a",)))

        with self.assertRaises(ComponentDependencyCycleError):
            builder.resolveComponentOrder()

    def test_validateComponentCapabilitiesRejectsUnsupportedCapability(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(_FakeComponent("chroma", required_capabilities=("stateful-storage",)))

        ordered = builder.resolveComponentOrder()
        with self.assertRaises(UnsupportedProviderCapabilityError):
            builder.validateComponentCapabilities(ordered)

    def test_validateComponentDeployPoliciesRejectsUnknownWaitType(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "flow-server",
                deploy_policy=ComponentDeployPolicy(
                    wait_rules=(
                        ComponentWaitRule(
                            wait_type="banana",
                            resource_kind="Deployment",
                            resource_name="flow-server",
                        ),
                    ),
                ),
            )
        )

        ordered = builder.resolveComponentOrder()
        with self.assertRaises(InvalidComponentDeployPolicyError):
            builder.validateComponentDeployPolicies(ordered)

    def test_validateComponentDeployPoliciesRejectsNonPositiveTimeout(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "flow-db",
                deploy_policy=ComponentDeployPolicy(
                    wait_rules=(
                        ComponentWaitRule(
                            wait_type="deployment_rollout",
                            resource_kind="Deployment",
                            resource_name="flow-db",
                            timeout_seconds=0,
                        ),
                    ),
                ),
            )
        )

        ordered = builder.resolveComponentOrder()
        with self.assertRaises(InvalidComponentDeployPolicyError):
            builder.validateComponentDeployPolicies(ordered)

    def test_validateComponentDeployPoliciesRejectsNegativeStabilization(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "flow-db",
                deploy_policy=ComponentDeployPolicy(stabilization_seconds=-1),
            )
        )

        ordered = builder.resolveComponentOrder()
        with self.assertRaises(InvalidComponentDeployPolicyError):
            builder.validateComponentDeployPolicies(ordered)

    def test_sortZonesDeterministicallyRemovesDuplicates(self) -> None:
        self.assertEqual(
            sortZonesDeterministically(("us-central1-c", "us-central1-a", "us-central1-c")),
            ("us-central1-a", "us-central1-c"),
        )

    def test_validateStrictPlacementCapacityRejectsTooFewZones(self) -> None:
        with self.assertRaisesRegex(ValueError, "strict zone spread cannot be satisfied"):
            validateStrictPlacementCapacity(
                replicaCount=3,
                resolvedZones=("us-central1-a", "us-central1-b"),
                zoneSpreadPolicy="strict",
            )

    def test_validateStrictPlacementCapacityAllowsRelaxedPolicy(self) -> None:
        validateStrictPlacementCapacity(
            replicaCount=3,
            resolvedZones=("us-central1-a", "us-central1-b"),
            zoneSpreadPolicy="relaxed",
        )

    def test_validateComponentDeployPoliciesRejectsInvalidReturnType(self) -> None:
        class _InvalidPolicyComponent(_FakeComponent):
            def deployPolicy(self):  # type: ignore[override]
                return "invalid"

        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(_InvalidPolicyComponent("flow-server"))

        ordered = builder.resolveComponentOrder()
        with self.assertRaises(InvalidComponentDeployPolicyError):
            builder.validateComponentDeployPolicies(ordered)

    def test_materializeOrdersResourcesDeterministically(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "service-owner",
                resources=(
                    {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "svc-b", "namespace": "demo"}},
                    {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "svc-a", "namespace": "demo"}},
                ),
            )
        )
        builder.addComponent(
            _FakeComponent(
                "config-owner",
                resources=(
                    {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cfg-a", "namespace": "demo"}},
                ),
            )
        )
        builder.addComponent(
            _FakeComponent(
                "deployment-owner",
                resources=(
                    {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "worker", "namespace": "demo"}},
                ),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            merged_path = Path(output_dir) / "manifests" / "all-resources.yaml"
            docs = self._readYamlDocs(merged_path)
            ordered_names = [(doc["kind"], doc["metadata"]["name"]) for doc in docs]
            self.assertEqual(
                ordered_names,
                [
                    ("ConfigMap", "cfg-a"),
                    ("Service", "svc-a"),
                    ("Service", "svc-b"),
                    ("Deployment", "worker"),
                ],
            )

    def test_materializeEmitsDeploymentPlanAndComponentManifests(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "alpha",
                deploy_policy=ComponentDeployPolicy(
                    wait_rules=(
                        ComponentWaitRule(
                            wait_type="deployment_rollout",
                            resource_kind="Deployment",
                            resource_name="alpha",
                            timeout_seconds=120,
                        ),
                    ),
                    stabilization_seconds=5,
                ),
            )
        )
        builder.addComponent(
            _FakeComponent(
                "beta",
                dependency_ids=("alpha",),
                deploy_policy=ComponentDeployPolicy(namespace="other-namespace"),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)

            alpha_manifest = Path(output_dir) / "manifests" / "components" / "alpha.yaml"
            beta_manifest = Path(output_dir) / "manifests" / "components" / "beta.yaml"
            self.assertTrue(alpha_manifest.exists())
            self.assertTrue(beta_manifest.exists())

            deployment_plan = json.loads((Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8"))
            self.assertEqual(deployment_plan["provider_id"], "fake")
            self.assertEqual([step["component_id"] for step in deployment_plan["steps"]], ["alpha", "beta"])
            alpha_step = deployment_plan["steps"][0]
            beta_step = deployment_plan["steps"][1]
            self.assertEqual(alpha_step["manifest_path"], "manifests/components/alpha.yaml")
            self.assertEqual(alpha_step["stabilization_seconds"], 5)
            self.assertEqual(alpha_step["wait_rules"][0]["wait_type"], "deployment_rollout")
            self.assertEqual(alpha_step["wait_rules"][0]["timeout_seconds"], 120)
            self.assertEqual(beta_step["dependencies"], ["alpha"])
            # A component that lands in another namespace says so on its step,
            # because kubectl refuses an object whose metadata.namespace
            # disagrees with an explicit --namespace.
            self.assertEqual(alpha_step["namespace"], "")
            self.assertEqual(beta_step["namespace"], "other-namespace")

    def test_materializeIsByteStableAcrossRepeatedRuns(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "alpha",
                resources=(
                    {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "svc-a", "namespace": "demo"}},
                    {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cfg-a", "namespace": "demo"}},
                ),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir_one, tempfile.TemporaryDirectory() as output_dir_two:
            builder.materialize(output_dir=output_dir_one)
            builder.materialize(output_dir=output_dir_two)

            stable_paths = [
                "manifests/all-resources.yaml",
                "manifests/configmap.yaml",
                "manifests/service.yaml",
                "manifests/components/alpha.yaml",
                "deployment_plan.json",
                "materialization_manifest.json",
            ]
            for relative_path in stable_paths:
                bytes_one = (Path(output_dir_one) / relative_path).read_bytes()
                bytes_two = (Path(output_dir_two) / relative_path).read_bytes()
                self.assertEqual(bytes_one, bytes_two, relative_path)

    def test_materializationManifestContainsChecksumsAndComponentMetadata(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "alpha",
                resources=(
                    {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cfg-a", "namespace": "demo"}},
                ),
                exports=self._requiredExports(owner_component="alpha"),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            manifest_payload = json.loads((Path(output_dir) / "materialization_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest_payload["provider_id"], "fake")
            self.assertEqual(manifest_payload["resource_count"], 2)
            self.assertEqual(manifest_payload["export_count"], 2)
            self.assertEqual(manifest_payload["component_metadata"], [{"component_id": "alpha", "resource_count": 1, "export_count": 2}])
            self.assertGreaterEqual(len(manifest_payload["files"]), 2)
            self.assertEqual(manifest_payload["deployment_plan"]["path"], "deployment_plan.json")
            self.assertEqual(manifest_payload["deployment_plan"]["step_count"], 1)
            for file_entry in manifest_payload["files"]:
                self.assertTrue(file_entry["path"])
                self.assertRegex(file_entry["sha256"], r"^[0-9a-f]{64}$")
                self.assertGreaterEqual(file_entry["bytes_written"], 0)

    def test_materializeCanDisableMergedBundle(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.setConfig("materialize.emit_merged_bundle", False)
        builder.addComponent(_FakeComponent("alpha"))

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            self.assertFalse((Path(output_dir) / "manifests" / "all-resources.yaml").exists())
            manifest_payload = json.loads((Path(output_dir) / "materialization_manifest.json").read_text(encoding="utf-8"))
            manifest_paths = {file_entry["path"] for file_entry in manifest_payload["files"]}
            self.assertNotIn("manifests/all-resources.yaml", manifest_paths)

    def test_materializeRejectsDuplicateExportKeys(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "alpha",
                exports=(self._requiredExports(owner_component="alpha")[0],),
            )
        )
        builder.addComponent(
            _FakeComponent(
                "beta",
                exports=(self._requiredExports(owner_component="beta")[0],),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(DuplicateConfigExportKeyError):
                builder.materialize(output_dir=output_dir)

    def test_materializeRejectsMissingRequiredExportKeys(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "alpha",
                exports=(
                    ExportEntry(
                        key="cluster.id",
                        description="Cluster id",
                        owner_component="alpha",
                        value_type="string",
                        visibility="internal",
                        value="11111111-1111-1111-1111-111111111111",
                    ),
                ),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(MissingRequiredConfigExportKeyError):
                builder.materialize(output_dir=output_dir)

    def test_materializeRegistryPassesSnapshotContractValidation(self) -> None:
        builder = ClusterBuilder(provider=_FakeProvider())
        builder.addComponent(
            _FakeComponent(
                "alpha",
                exports=self._requiredExports(owner_component="alpha"),
            )
        )

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            snapshot = buildSnapshotFromManifestBundle(Path(output_dir) / "manifests" / "all-resources.yaml")
            self.assertEqual(snapshot.getRecord("cluster.id").value, "11111111-1111-1111-1111-111111111111")
            self.assertEqual(snapshot.getRecord("cluster.config_service.url").value, "tcp://config-query-server:30074")

    def _readYamlDocs(self, path: Path) -> list[dict[str, object]]:
        with path.open("r", encoding="utf-8") as stream:
            docs = list(yaml.safe_load_all(stream))
        return [doc for doc in docs if doc is not None]

    def _requiredExports(self, owner_component: str) -> tuple[ExportEntry, ...]:
        return (
            ExportEntry(
                key="cluster.id",
                description="Cluster id",
                owner_component=owner_component,
                value_type="string",
                visibility="internal",
                value="11111111-1111-1111-1111-111111111111",
            ),
            ExportEntry(
                key="cluster.config_service.url",
                description="Config query endpoint",
                owner_component=owner_component,
                value_type="string",
                visibility="internal",
                value="tcp://config-query-server:30074",
            ),
        )


class KubernetesExecutorConfigSnapshotTests(unittest.TestCase):
    """The exported cluster settings are readable by the launch path's client.

    Flow Server reads these keys through the config query service, so it is not
    enough that the renderer emits them: they have to survive export-registry
    validation and come back with the values the renderer set. A key that failed
    validation would leave the service without it, and the launch path reports an
    absent key as FAILED_PRECONDITION on every Kubernetes job.
    """

    def test_kubernetesExportsSurviveSnapshotContractValidation(self) -> None:
        # kubeconfig is here because it is the third profile that renders a
        # Kubernetes executor, and the one whose cluster ActGraph never
        # built: it must export the same required settings as the other
        # two, and it must export no RuntimeClass, since a gVisor class
        # exists only on GKE and naming an absent one leaves every
        # operator Pod unschedulable.
        for profile, expectedRuntimeClass, statefulStorageClass in (
            ("gke", "gvisor", ""),
            ("local", "", ""),
            # kubeconfig derives `stateful-storage` from the class the preflight
            # resolved, and `flow-db` requires that capability, so a render
            # without one is refused before it reaches here.
            ("kubeconfig", "", "fast-ssd"),
        ):
            with self.subTest(profile=profile):
                with tempfile.TemporaryDirectory() as output_dir:
                    materializeClusterManifests(
                        request=MaterializeClusterManifestsRequest(
                            shape=_TEST_SHAPE,
                            profile=profile,
                            output_dir=output_dir,
                            stateful_storage_class=statefulStorageClass,
                            namespace="lumeflow-local",
                            public_host="192.168.49.2",
                            executor_type="kubernetes",
                        )
                    )
                    snapshot = buildSnapshotFromManifestBundle(
                        Path(output_dir) / "manifests" / "all-resources.yaml"
                    )

                self.assertEqual(
                    snapshot.getRecord(
                        kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY
                    ).value,
                    expectedRuntimeClass,
                )
                self.assertEqual(
                    snapshot.getRecord(
                        kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY
                    ).value,
                    # The shape's default operator resources, as Config Query reads them back.
                    _TEST_SHAPE.spec.operators.defaultResources.requests.cpu,
                )
                self.assertEqual(
                    snapshot.getRecord(
                        kubernetesIdentity.OPERATOR_MEMORY_REQUEST_CONFIG_KEY
                    ).value,
                    # The shape's default operator resources, as Config Query reads them back.
                    _TEST_SHAPE.spec.operators.defaultResources.requests.memory,
                )
                self.assertEqual(
                    snapshot.getRecord(
                        kubernetesIdentity.OPERATOR_CPU_LIMIT_CONFIG_KEY
                    ).value,
                    # The shape's default operator resources, as Config Query reads them back.
                    _TEST_SHAPE.spec.operators.defaultResources.limits.cpu,
                )
                self.assertEqual(
                    snapshot.getRecord(
                        kubernetesIdentity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY
                    ).value,
                    # The shape's default operator resources, as Config Query reads them back.
                    _TEST_SHAPE.spec.operators.defaultResources.limits.memory,
                )
                self.assertTrue(
                    str(
                        snapshot.getRecord(
                            kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY
                        ).value
                    ).strip()
                )

if __name__ == "__main__":  # pragma: no cover
    unittest.main()
