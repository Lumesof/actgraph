"""The `cnpg-operator` plan step (CLUSTER_SHAPES_DESIGN.md §3.4), end to end.

Every case renders a whole cluster through `materializeClusterManifests`, the
path `lumectl` and Cluster Manager both take, then reads what it wrote back the
way a deploy does: the plan through `loadDeploymentPlan`, the manifest from
disk, and the kubectl argv through a real `DeploymentPlanExecutor` whose only
stand-in is the kubectl process itself.
"""

from __future__ import annotations

import copy
import dataclasses
import json
import logging
import tempfile
import unittest
from pathlib import Path

import yaml
from python.runfiles import Runfiles

from lumecode.actgraph.cluster.components import (
    CNPG_OPERATOR_COMPONENT_ID,
    CNPG_OPERATOR_DEPLOYMENT_NAME,
    CNPG_OPERATOR_IMAGE_DIGEST_REF,
    CNPG_OPERATOR_IMAGE_TAG_REF,
    CNPG_OPERATOR_MANIFEST_RUNFILES_PATH,
    FlowDbComponent,
)
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape
from lumecode.actgraph.cluster.deployment_plan_executor import (
    DeploymentPlan,
    DeploymentPlanExecutor,
    PlanWaitRule,
    loadDeploymentPlan,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    buildCluster,
    materializeClusterManifests,
)
from lumecode.actgraph.cluster.models import MaterializeClusterManifestsRequest

logging.basicConfig(level=logging.INFO)

_PROVIDER_LABEL = "lumeflow.provider"
_SHAPE_BY_FLOW_DB_PROFILE = {"ha": "standard", "single": "test"}


@dataclasses.dataclass(frozen=True)
class _Rendered:
    plan: DeploymentPlan
    raw_plan: dict
    operator_manifest_text: str
    manifest_root: Path


def _render(*, profile: str, flow_db_ha_profile: str, output_dir: str) -> _Rendered:
    request = MaterializeClusterManifestsRequest(
        profile=profile,
        output_dir=output_dir,
        # kubeconfig derives `stateful-storage` from the class its preflight
        # resolved; the Flow DB claim requires it.
        stateful_storage_class="fast-ssd" if profile == "kubeconfig" else "",
        namespace="lumeflow-local",
        # The Flow DB profile is the shape's: `standard`'s is `ha`, `test`'s
        # `single` (CLUSTER_SHAPES_DESIGN.md section 5).
        shape=loadBuiltinShape(_SHAPE_BY_FLOW_DB_PROFILE[flow_db_ha_profile]),
    )
    materializeClusterManifests(request=request)
    plan_path = Path(output_dir) / "deployment_plan.json"
    operator_manifest = Path(output_dir) / "manifests" / "components" / f"{CNPG_OPERATOR_COMPONENT_ID}.yaml"
    return _Rendered(
        plan=loadDeploymentPlan(plan_path=plan_path),
        raw_plan=json.loads(plan_path.read_text(encoding="utf-8")),
        operator_manifest_text=operator_manifest.read_text(encoding="utf-8") if operator_manifest.exists() else "",
        manifest_root=Path(output_dir),
    )


def _waves(*, plan: DeploymentPlan) -> list[tuple[str, ...]]:
    """The plan's waves, in order, as the executor computes them."""
    executor = DeploymentPlanExecutor(namespace="lumeflow-local", command_runner=lambda _argv: None)
    done: frozenset[str] = frozenset()
    waves: list[tuple[str, ...]] = []
    while True:
        wave = executor.readyWave(plan=plan, done=done)
        if not wave:
            return waves
        waves.append(tuple(step.component_id for step in wave))
        done = done | frozenset(step.component_id for step in wave)


def _waveIndex(waves: list[tuple[str, ...]], component_id: str) -> int:
    (index,) = [index for index, wave in enumerate(waves) if component_id in wave]
    return index


def _vendoredObjects() -> list[dict]:
    """The checked-in upstream manifest, parsed independently of the component."""
    path = Runfiles.Create().Rlocation(CNPG_OPERATOR_MANIFEST_RUNFILES_PATH)
    with open(path, encoding="utf-8") as handle:
        return [document for document in yaml.safe_load_all(handle) if document]


def _objectKey(resource: dict) -> tuple[str, str]:
    return (resource["kind"], resource["metadata"]["name"])


class CnpgOperatorPlanTests(unittest.TestCase):
    def test_localAndGkeHaPlansInstallTheOperatorInAWaveBeforeFlowDb(self) -> None:
        for profile in ("local", "gke"):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as output_dir:
                rendered = _render(profile=profile, flow_db_ha_profile="ha", output_dir=output_dir)
                waves = _waves(plan=rendered.plan)
                logging.info("%s ha waves: %s", profile, waves)
                (flow_db,) = [step for step in rendered.plan.steps if step.component_id == "flow-db"]
                self.assertIn(CNPG_OPERATOR_COMPONENT_ID, flow_db.dependencies)
                self.assertLess(
                    _waveIndex(waves, CNPG_OPERATOR_COMPONENT_ID),
                    _waveIndex(waves, "flow-db"),
                )

    def test_singleLocalAndGkePlansCarryNoOperatorAndNoWaitOnIt(self) -> None:
        # Every `test` cluster is `single`: no operator step, no 300 s rollout
        # wait, and no operator manifest on disk.
        for profile in ("local", "gke"):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as output_dir:
                rendered = _render(profile=profile, flow_db_ha_profile="single", output_dir=output_dir)
                self.assertNotIn(CNPG_OPERATOR_COMPONENT_ID, [step.component_id for step in rendered.plan.steps])
                for step in rendered.plan.steps:
                    self.assertNotIn(CNPG_OPERATOR_COMPONENT_ID, step.dependencies)
                    for rule in step.wait_rules:
                        self.assertNotEqual(rule.resource_name, CNPG_OPERATOR_DEPLOYMENT_NAME)
                self.assertEqual(rendered.operator_manifest_text, "")

    def test_kubeconfigPlansNeverCarryTheOperator(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            rendered = _render(profile="kubeconfig", flow_db_ha_profile="single", output_dir=output_dir)
        self.assertNotIn(CNPG_OPERATOR_COMPONENT_ID, [step.component_id for step in rendered.plan.steps])
        for step in rendered.plan.steps:
            self.assertNotIn(CNPG_OPERATOR_COMPONENT_ID, step.dependencies)
        self.assertEqual(rendered.operator_manifest_text, "")

    def test_theStepsNamespaceWaitRuleAndServerSideApplySurviveThePlanJson(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            rendered = _render(profile="gke", flow_db_ha_profile="ha", output_dir=output_dir)
        (step,) = [step for step in rendered.plan.steps if step.component_id == CNPG_OPERATOR_COMPONENT_ID]
        self.assertEqual(step.namespace, "cnpg-system")
        self.assertTrue(step.server_side_apply)
        self.assertEqual(step.dependencies, ())
        self.assertEqual(
            step.wait_rules,
            (
                PlanWaitRule(
                    wait_type="deployment_rollout",
                    resource_kind="Deployment",
                    resource_name=CNPG_OPERATOR_DEPLOYMENT_NAME,
                    timeout_seconds=300,
                    resource_namespace="cnpg-system",
                ),
            ),
        )
        (raw_step,) = [
            raw for raw in rendered.raw_plan["steps"] if raw["component_id"] == CNPG_OPERATOR_COMPONENT_ID
        ]
        self.assertIs(raw_step["server_side_apply"], True)
        # No settle after the rollout: an apply of `flow-db`'s `Cluster` that the
        # `failurePolicy: Fail` webhooks cannot admit yet is retried by the executor.
        self.assertEqual(step.stabilization_seconds, 0)
        self.assertEqual(raw_step["stabilization_seconds"], 0)
        # Every other step keeps client-side apply.
        self.assertEqual(
            [s.component_id for s in rendered.plan.steps if s.server_side_apply],
            [CNPG_OPERATOR_COMPONENT_ID],
        )

    def test_theRenderedPlanAppliesOnlyTheOperatorServerSide(self) -> None:
        commands: list[list[str]] = []
        with tempfile.TemporaryDirectory() as output_dir:
            rendered = _render(profile="local", flow_db_ha_profile="ha", output_dir=output_dir)
            executor = DeploymentPlanExecutor(
                namespace="lumeflow-local",
                command_runner=commands.append,
                output_runner=lambda argv: commands.append(list(argv)) or "",
            )
            # Every wave applied in order, as a deploy would between observations.
            done: frozenset[str] = frozenset()
            while wave := executor.readyWave(plan=rendered.plan, done=done):
                executor.applyWave(plan=rendered.plan, wave=wave, manifest_root_dir=rendered.manifest_root)
                done = done | frozenset(step.component_id for step in wave)
        applies = [command for command in commands if "apply" in command]
        self.assertGreater(len(applies), 10)
        operator_manifest = str(rendered.manifest_root / "manifests" / "components" / "cnpg-operator.yaml")
        (operator_apply,) = [command for command in applies if operator_manifest in command]
        self.assertEqual(
            operator_apply,
            [
                "kubectl",
                "-n",
                "cnpg-system",
                "apply",
                "--server-side",
                "--force-conflicts",
                "--field-manager=lumesof-deploy",
                "-f",
                operator_manifest,
            ],
        )
        for command in applies:
            if command is operator_apply:
                continue
            self.assertNotIn("--server-side", command)


class CnpgOperatorRenderTests(unittest.TestCase):
    def test_theManifestRendersAsTheVendoredFileWithOnlyTheDocumentedEdits(self) -> None:
        vendored = _vendoredObjects()
        self.assertEqual(len(vendored), 26)
        for profile in ("local", "gke"):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as output_dir:
                rendered = _render(profile=profile, flow_db_ha_profile="ha", output_dir=output_dir)
                objects = [document for document in yaml.safe_load_all(rendered.operator_manifest_text) if document]
                by_key = {_objectKey(resource): resource for resource in objects}
                self.assertEqual(len(by_key), len(objects))
                expected = {_objectKey(resource): copy.deepcopy(resource) for resource in vendored}
                self.assertEqual(sorted(by_key), sorted(expected))

                # The provider overlay: its label on every object ...
                for resource in by_key.values():
                    labels = resource["metadata"]["labels"]
                    self.assertEqual(labels.pop(_PROVIDER_LABEL), profile)
                    if not labels:
                        del resource["metadata"]["labels"]
                # ... and a Service with no type gets the default exposure.
                service = by_key[("Service", "cnpg-webhook-service")]
                self.assertNotIn("type", expected[("Service", "cnpg-webhook-service")]["spec"])
                self.assertEqual(service["spec"].pop("type"), "ClusterIP")

                # The component's edits: the digest, in the container and the
                # image the operator bootstraps instances with, pulled if absent.
                deployment = by_key[("Deployment", CNPG_OPERATOR_DEPLOYMENT_NAME)]
                pod_spec = deployment["spec"]["template"]["spec"]
                (container,) = pod_spec["containers"]
                self.assertEqual(container["image"], CNPG_OPERATOR_IMAGE_DIGEST_REF)
                self.assertEqual(container["imagePullPolicy"], "IfNotPresent")
                (image_env,) = [env for env in container["env"] if env["name"] == "OPERATOR_IMAGE_NAME"]
                self.assertEqual(image_env["value"], CNPG_OPERATOR_IMAGE_DIGEST_REF)
                container["image"] = CNPG_OPERATOR_IMAGE_TAG_REF
                container["imagePullPolicy"] = "Always"
                image_env["value"] = CNPG_OPERATOR_IMAGE_TAG_REF

                # The control-pool node selector: the operator is a
                # control-plane workload (CLUSTER_SHAPES_DESIGN.md section 6.1).
                vendored_pod_spec = expected[("Deployment", CNPG_OPERATOR_DEPLOYMENT_NAME)]["spec"][
                    "template"
                ]["spec"]
                self.assertNotIn("nodeSelector", vendored_pod_spec)
                self.assertEqual(pod_spec.pop("nodeSelector"), {"lumesof.dev/control-pool": "true"})
                self.assertNotIn("affinity", pod_spec)

                for key, resource in expected.items():
                    self.assertEqual(by_key[key], resource, msg=f"{key} differs from the vendored manifest")

    def test_crdsAndRbacPrecedeTheOperatorDeploymentAndTheWebhooksFollowIt(self) -> None:
        # The apply order upstream's file has: CRDs and cluster RBAC exist
        # before the operator starts, and the webhook configurations are
        # registered only once the Deployment and its Service are applied.
        with tempfile.TemporaryDirectory() as output_dir:
            rendered = _render(profile="local", flow_db_ha_profile="ha", output_dir=output_dir)
        kinds = [
            document["kind"]
            for document in yaml.safe_load_all(rendered.operator_manifest_text)
            if document
        ]
        logging.info("operator manifest order: %s", kinds)
        deployment_index = kinds.index("Deployment")
        for kind in ("Namespace", "CustomResourceDefinition", "ServiceAccount", "ClusterRole", "ClusterRoleBinding"):
            indices = [index for index, each in enumerate(kinds) if each == kind]
            self.assertTrue(indices, msg=f"no {kind} rendered")
            self.assertLess(max(indices), deployment_index, msg=f"a {kind} is applied after the Deployment")
        self.assertLess(kinds.index("Service"), deployment_index)
        for kind in ("MutatingWebhookConfiguration", "ValidatingWebhookConfiguration"):
            self.assertGreater(kinds.index(kind), deployment_index, msg=f"{kind} precedes the Deployment")
        self.assertEqual(kinds.count("CustomResourceDefinition"), 11)

    def test_everyNamespacedObjectLandsInCnpgSystem(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            rendered = _render(profile="gke", flow_db_ha_profile="ha", output_dir=output_dir)
        objects = [document for document in yaml.safe_load_all(rendered.operator_manifest_text) if document]
        namespaces = {resource["metadata"].get("namespace") for resource in objects}
        self.assertEqual(namespaces, {None, "cnpg-system"})


class FlowDbOperatorDependencyTests(unittest.TestCase):
    def test_flowDbDependsOnTheOperatorOnlyWhenHaAndPlanned(self) -> None:
        cases = {
            ("ha", True): True,
            ("ha", False): False,
            ("single", True): False,
            ("single", False): False,
        }
        for (profile, planned), depends in cases.items():
            with self.subTest(profile=profile, planned=planned):
                dependencies = FlowDbComponent(ha_profile=profile, cnpg_operator_planned=planned).dependencies()
                self.assertEqual(CNPG_OPERATOR_COMPONENT_ID in dependencies, depends)


_CONTROL_SELECTOR = {"lumesof.dev/control-pool": "true"}
_ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"


def _renderedWorkloads(*, profile: str, shapeName: str, output_dir: str) -> dict[str, dict]:
    """Every pod-bearing object a whole-cluster render writes, keyed `Kind/name`.

    `fake` authority mode, so the fake identity authority renders too. Read
    from every component manifest on disk, the CloudNativePG operator's among
    them.
    """
    materializeClusterManifests(
        request=MaterializeClusterManifestsRequest(
            profile=profile,
            output_dir=output_dir,
            stateful_storage_class="fast-ssd" if profile == "kubeconfig" else "",
            namespace="lumeflow-local",
            service_identity_authority="fake",
            organization_id=_ORGANIZATION_ID,
            shape=loadBuiltinShape(shapeName),
        )
    )
    workloads: dict[str, dict] = {}
    for path in sorted((Path(output_dir) / "manifests" / "components").glob("*.yaml")):
        for document in yaml.safe_load_all(path.read_text(encoding="utf-8")):
            if not document:
                continue
            kind = document.get("kind")
            if kind in ("Deployment", "StatefulSet", "Job") or (
                kind == "Cluster" and document["apiVersion"].startswith("postgresql.cnpg.io/")
            ):
                workloads[f"{kind}/{document['metadata']['name']}"] = document
    return workloads


def _nodeSelector(workload: dict) -> dict:
    if workload["kind"] == "Cluster":
        return workload["spec"].get("affinity", {}).get("nodeSelector", {})
    return workload["spec"]["template"]["spec"].get("nodeSelector", {})


class ControlPoolSelectorTests(unittest.TestCase):
    """Every control-plane workload requires the control label (CLUSTER_SHAPES_DESIGN.md §6.1).

    Rendered whole, per provider, with the workloads of section 6.1's table
    named so a workload that stopped rendering cannot pass by absence: the
    long-running ones, the one-shot Jobs, and the CloudNativePG operator.
    """

    _EXPECTED_EVERYWHERE = (
        "Deployment/opnet-server",
        "Deployment/flow-server",
        "Deployment/config-query-server",
        "Deployment/executor-control",
        "Deployment/security-controller",
        "Deployment/fake-identity-authority",
        "StatefulSet/cluster-api",
        "Job/flow-db-migrate",
        "Job/flow-db-bootstrap-cluster",
        "Job/security-db-create",
        "Job/security-db-migrate",
    )

    def test_everyControlPlaneWorkloadRequiresTheControlLabelOnEveryProvider(self) -> None:
        for profile, shapeName, extra in (
            # `standard` on GKE: three substrate replicas, the `ha` Flow DB as a
            # CloudNativePG `Cluster`, and the operator that runs it.
            (
                "gke",
                "standard",
                (
                    "Deployment/opnet-substrate-replica0",
                    "Deployment/opnet-substrate-replica2",
                    "Cluster/flow-db",
                    f"Deployment/{CNPG_OPERATOR_DEPLOYMENT_NAME}",
                ),
            ),
            (
                "local",
                "test",
                ("Deployment/opnet-substrate-replica0", "StatefulSet/flow-db-rw"),
            ),
            (
                "kubeconfig",
                "test",
                ("Deployment/opnet-substrate-replica0", "StatefulSet/flow-db-rw"),
            ),
        ):
            with self.subTest(profile=profile, shape=shapeName), tempfile.TemporaryDirectory() as output_dir:
                workloads = _renderedWorkloads(profile=profile, shapeName=shapeName, output_dir=output_dir)
                logging.info("%s %s workloads: %s", profile, shapeName, sorted(workloads))
                for name in (*self._EXPECTED_EVERYWHERE, *extra):
                    self.assertIn(name, workloads)
                for name, workload in workloads.items():
                    with self.subTest(workload=name):
                        self.assertEqual(
                            {
                                key: value
                                for key, value in _nodeSelector(workload).items()
                                if key in _CONTROL_SELECTOR
                            },
                            _CONTROL_SELECTOR,
                        )


class FlowDbHaClientAuthenticationTests(unittest.TestCase):
    """The `ha` Flow DB admits the clients the cluster actually runs.

    Every Flow DB client connects as `postgres` with no password. The single
    profile serves them with `POSTGRES_HOST_AUTH_METHOD=trust`; the
    CloudNativePG `Cluster` needs the same as a `pg_hba` rule, or its default
    password rule refuses every client and a `standard` cluster never deploys
    (smoke7, 2026-11-21: `flow-db-migrate` failed with "password
    authentication failed for user postgres").
    """

    def test_theHaClusterTrustsThePasswordlessClientsItIsDeployedWith(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            workloads = _renderedWorkloads(profile="gke", shapeName="standard", output_dir=output_dir)
            runtime_config = [
                document
                for document in yaml.safe_load_all(
                    (Path(output_dir) / "manifests" / "components" / "runtime-config.yaml").read_text(encoding="utf-8")
                )
                if document and document.get("kind") == "ConfigMap"
            ]
        cluster = workloads["Cluster/flow-db"]
        logging.info("flow-db postgresql: %s", cluster["spec"]["postgresql"])
        self.assertEqual(cluster["spec"]["postgresql"].get("pg_hba"), ["host all all all trust"])
        # The rule exists for this caller contract: the clients read their
        # database URL from the runtime ConfigMap (the migrate Job through
        # `envFrom`), and it names `postgres` with no password.
        self.assertIn("lumeflow-runtime-config", json.dumps(workloads["Job/flow-db-migrate"]))
        self.assertIn("postgres://postgres@flow-db-rw:", json.dumps(runtime_config))


_OVERRIDE_OPERATOR_IMAGE = f"registry.example/cnpg/cloudnative-pg@sha256:{'ab' * 32}"


def _renderedOperatorContainer(*, profile: str, operator_image: str | None, output_dir: str) -> dict:
    """The operator container of a whole `ha` render, read back from disk.

    `operator_image` is set as the `images.cnpg_operator` cluster setting on the
    builder the materializer returns, the way every other `images.*` key
    reaches a component; None leaves it unset.
    """
    request = MaterializeClusterManifestsRequest(
        profile=profile,
        output_dir=output_dir,
        namespace="lumeflow-local",
        shape=loadBuiltinShape(_SHAPE_BY_FLOW_DB_PROFILE["ha"]),
    )
    builder = buildCluster(request=request)
    if operator_image is not None:
        builder.setConfig("images.cnpg_operator", operator_image)
    builder.materialize(output_dir=output_dir)
    manifest = Path(output_dir) / "manifests" / "components" / f"{CNPG_OPERATOR_COMPONENT_ID}.yaml"
    (deployment,) = [
        document
        for document in yaml.safe_load_all(manifest.read_text(encoding="utf-8"))
        if document
        and document["kind"] == "Deployment"
        and document["metadata"]["name"] == CNPG_OPERATOR_DEPLOYMENT_NAME
    ]
    (container,) = deployment["spec"]["template"]["spec"]["containers"]
    return container


def _operatorImageEnv(container: dict) -> str:
    (image_env,) = [env for env in container["env"] if env["name"] == "OPERATOR_IMAGE_NAME"]
    return image_env["value"]


class CnpgOperatorImageConfigTests(unittest.TestCase):
    """The `cloudNativePgOperator` role's config key (CLUSTER_SHAPE_SCHEMA_DESIGN.md §7.1)."""

    def test_theConfiguredImageRunsTheOperatorAndBootstrapsItsInstances(self) -> None:
        for profile in ("local", "gke"):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as output_dir:
                container = _renderedOperatorContainer(
                    profile=profile, operator_image=_OVERRIDE_OPERATOR_IMAGE, output_dir=output_dir
                )
                self.assertEqual(container["image"], _OVERRIDE_OPERATOR_IMAGE)
                self.assertEqual(_operatorImageEnv(container), _OVERRIDE_OPERATOR_IMAGE)
                self.assertEqual(container["imagePullPolicy"], "IfNotPresent")

    def test_withoutTheSettingTheOperatorRunsTheRecordedDigest(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            container = _renderedOperatorContainer(profile="local", operator_image=None, output_dir=output_dir)
        self.assertEqual(container["image"], CNPG_OPERATOR_IMAGE_DIGEST_REF)
        self.assertEqual(_operatorImageEnv(container), CNPG_OPERATOR_IMAGE_DIGEST_REF)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
