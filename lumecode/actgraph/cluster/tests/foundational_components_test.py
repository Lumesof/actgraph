import copy
import dataclasses
import hashlib
import logging
import re
import json
from pathlib import Path
import tempfile
import unittest

import yaml

from lumecode.actgraph.cluster.builder import ClusterBuilder
from lumecode.actgraph.cluster.components import (
    CNPG_OPERATOR_COMPONENT_ID,
    ConfigQueryExportBundleComponent,
    ConfigQueryServerComponent,
    FlowDbBootstrapComponent,
    FlowDbComponent,
    FlowDbMigrationComponent,
    NamespaceComponent,
    RuntimeConfigComponent,
    EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,
    IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
    SECURITY_CONTROLLER_API_PORT,
    SECURITY_CONTROLLER_API_PORT_NAME,
    ExecutorControlComponent,
    OPERATOR_IMAGE_PULL_SECRET_NAME,
    SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH,
    SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME,
    SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
    SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
    SECURITY_CONTROLLER_HEALTH_PORT,
    SECURITY_CONTROLLER_INGRESS_NETWORK_POLICY_NAME,
    SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
    SECURITY_CONTROLLER_SERVICE_NAME,
    SECURITY_CONTROLLER_SIM_ANCHORS_KEY,
    SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION,
    SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME,
    SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION,
    SECURITY_CONTROLLER_TRUST_MOUNT_PATH,
    SECURITY_CONTROLLER_TRUST_VOLUME_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH,
    SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME,
    SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY,
    SecurityControllerComponent,
    SecurityDbCreateComponent,
    SecurityDbMigrationComponent,
    FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
    FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH,
    FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
    FAKE_IDENTITY_AUTHORITY_PORT,
    FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE,
    FAKE_IDENTITY_AUTHORITY_SERVICE_NAME,
    SECURITY_CONTROLLER_COMPONENT_ID,
)
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    IDENTITY_AUDIENCE_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    USER_ISSUER_ENV,
    readTokenEnv,
)
from lumecode.actgraph.cluster.components import TOKEN_ENV_CONFIG_KEY
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    buildCluster,
    materializeClusterManifests,
    validateImageOverrides,
)
from lumecode.actgraph.cluster.models import MaterializeClusterManifestsRequest
from lumecode.actgraph.cluster.release_images import STANDARD_IMAGE_ROLES, releaseImageByKey
from lumecode.actgraph.cluster.shape_types import ShapeError
from lumecode.actgraph.cluster.providers import GkeProvider, KubeconfigProvider, LocalProvider
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)
from lumecode.actgraph.cluster.models import BuildContext
from lumecode.actgraph.runtime.v1.config_query_server.snapshot_builder import (
    buildSnapshotFromManifestBundle,
)
from lumecode.actgraph.cluster.cluster_shape import canonicalDocument, loadBuiltinShape, loadShapeDocument
from lumecode.actgraph.cluster.components import requireCnpgImageName, shapeResourcesConfigKey
from lumecode.actgraph.cluster.materialize_cluster_manifests import shapeResourcesConfig

logging.basicConfig(level=logging.INFO)

# A deploying Cluster Manager's token environment, staging's, as it reads it
# (unified design §4.5): the Security Controller's five variables and the user
# issuer, which the renderer leaves out.
_STAGING_ENVIRONMENT = {
    USER_ISSUER_ENV: "https://auth.api.lumesof-staging.dev",
    SIM_ISSUER_ENV: "https://sim.api.lumesof-staging.dev",
    CTS_ISSUER_ENV: "https://cts.api.lumesof-staging.dev",
    ORDINARY_AUDIENCE_ENV: "lumesof-staging.dev",
    IDENTITY_AUDIENCE_ENV: "identity.lumesof-staging.dev",
    SERVICES_AUDIENCE_ENV: "services.lumesof-staging.dev",
}
_STAGING_TOKEN_ENV = readTokenEnv(
    _STAGING_ENVIRONMENT,
    userIssuer=True,
    simIssuer=True,
    ctsIssuer=True,
    ordinary=True,
    identity=True,
    services=True,
)
_SECURITY_CONTROLLER_STAGING_ENVIRONMENT = {
    name: value for name, value in _STAGING_ENVIRONMENT.items() if name != USER_ISSUER_ENV
}

# The `test` shape's per-component resources, which a component reads from the
# cluster config (CLUSTER_SHAPES_DESIGN.md section 5).
_SHAPE_CONFIG = shapeResourcesConfig(loadBuiltinShape("test"))

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")


class FoundationalComponentsTests(unittest.TestCase):
    def test_namespaceComponentMatchesCurrentManifestIntent(self) -> None:
        component = NamespaceComponent()
        resources = component.buildResources(self._buildContext())
        self.assertEqual(len(resources), 1)
        self.assertEqual(resources[0]["kind"], "Namespace")
        self.assertEqual(resources[0]["metadata"]["name"], "lumeflow-local")

    def test_runtimeConfigComponentMatchesCurrentManifestIntent(self) -> None:
        component = RuntimeConfigComponent()
        resources = component.buildResources(self._buildContext())
        self.assertEqual(len(resources), 1)
        config_map = resources[0]
        self.assertEqual(config_map["metadata"]["name"], "lumeflow-runtime-config")
        self.assertEqual(config_map["data"]["CLUSTER_ID"], "11111111-1111-1111-1111-111111111111")
        self.assertEqual(config_map["data"]["CLUSTER_NAME"], "lumeflow-local-cluster")
        self.assertEqual(
            config_map["data"]["DATABASE_URL"],
            "postgresql+asyncpg://postgres@flow-db-rw:5432/flow",
        )

    def test_flowDbComponentMatchesCurrentManifestIntent(self) -> None:
        component = FlowDbComponent()
        resources = component.buildResources(self._buildContext())
        statefulSet = self._resourceByKindAndName(
            resources, kind="StatefulSet", name="flow-db-rw"
        )
        service = self._resourceByKindAndName(resources, kind="Service", name="flow-db-rw")
        pdb = self._resourceByKindAndName(
            resources, kind="PodDisruptionBudget", name="flow-db-rw-pdb"
        )

        container = statefulSet["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["name"], "flow-db-rw")
        self.assertEqual(container["ports"][0]["containerPort"], 5432)
        self.assertEqual(service["spec"]["ports"][0]["port"], 5432)

        # A StatefulSet, not a Deployment: a ReadWriteOnce claim plus a rolling
        # Deployment would deadlock two pods on one volume.
        self.assertEqual(statefulSet["spec"]["serviceName"], "flow-db-rw")
        claim = statefulSet["spec"]["volumeClaimTemplates"][0]
        self.assertEqual(claim["spec"]["accessModes"], ["ReadWriteOnce"])

        # The provider resolves this label into its per-cloud storage class.
        self.assertEqual(
            statefulSet["metadata"]["labels"]["workload-class"], "database"
        )
        self.assertEqual(pdb["spec"]["minAvailable"], 1)

    def test_flowDbStatefulSetGetsThePerProviderStorageClass(self) -> None:
        # The workload-class label is the whole mechanism: providers.py resolves
        # it into premium-rwo on GKE and managed-csi-premium on Azure, so the
        # component must never hardcode a storage class itself.
        provider = GkeProvider()
        resources = provider.applyResourcePolicy(
            component_id="flow-db",
            resources=FlowDbComponent().buildResources(self._buildContext()),
            ctx=BuildContext(provider=provider, config=dict(_SHAPE_CONFIG)),
        )
        statefulSet = self._resourceByKindAndName(
            resources, kind="StatefulSet", name="flow-db-rw"
        )
        self.assertEqual(
            statefulSet["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"],
            "premium-rwo",
        )

    def test_flowDbHaProfileEmitsACloudNativePgCluster(self) -> None:
        component = FlowDbComponent(ha_profile="ha")
        resources = component.buildResources(self._buildContext())
        self.assertEqual(len(resources), 1)
        cluster = resources[0]

        self.assertEqual(cluster["apiVersion"], "postgresql.cnpg.io/v1")
        self.assertEqual(cluster["kind"], "Cluster")
        spec = cluster["spec"]
        # Three, not two: with two, synchronous replication stalls writes
        # whenever the single standby lags.
        self.assertEqual(spec["instances"], 3)
        self.assertEqual(
            spec["postgresql"]["synchronous"], {"method": "any", "number": 1}
        )
        self.assertTrue(spec["affinity"]["enablePodAntiAffinity"])
        self.assertEqual(
            spec["affinity"]["topologyKey"], "topology.kubernetes.io/zone"
        )

    def test_flowDbHaProfileRequiresTheOperatorCapability(self) -> None:
        self.assertEqual(
            FlowDbComponent(ha_profile="ha").requiredCapabilities(),
            ("stateful-storage", "cnpg-operator"),
        )
        self.assertEqual(
            FlowDbComponent().requiredCapabilities(), ("stateful-storage",)
        )

    def test_flowDbBackupsExistOnlyInTheHaProfile(self) -> None:
        # The single profile is deliberately disposable; PITR is what the
        # high-availability tier adds.
        single = FlowDbComponent(wal_archive_uri="s3://bucket/wal")
        for resource in single.buildResources(self._buildContext()):
            self.assertNotIn("backup", resource.get("spec", {}))

        without = FlowDbComponent(ha_profile="ha")
        self.assertNotIn(
            "backup", without.buildResources(self._buildContext())[0]["spec"]
        )

        withArchive = FlowDbComponent(
            ha_profile="ha", wal_archive_uri="s3://bucket/wal"
        )
        backup = withArchive.buildResources(self._buildContext())[0]["spec"]["backup"]
        self.assertEqual(
            backup["barmanObjectStore"]["destinationPath"], "s3://bucket/wal"
        )

    def test_flowDbHaProfileWaitsOnTheReadWriteService(self) -> None:
        # CloudNativePG owns the StatefulSet, so a statefulset_rollout wait
        # would be watching a resource this component never declares.
        rule = FlowDbComponent(ha_profile="ha").deployPolicy().wait_rules[0]
        self.assertEqual(rule.wait_type, "service_available")
        self.assertEqual(rule.resource_name, "flow-db-rw")

    def test_flowDbEvictsFasterThanTheKubernetesDefault(self) -> None:
        # 300s is tuned for stateless pods. A database on an unreachable node
        # is already down; waiting five minutes to start recovering helps
        # nobody.
        statefulSet = self._resourceByKindAndName(
            FlowDbComponent().buildResources(self._buildContext()),
            kind="StatefulSet",
            name="flow-db-rw",
        )
        tolerations = statefulSet["spec"]["template"]["spec"]["tolerations"]
        byKey = {t["key"]: t for t in tolerations}
        self.assertEqual(
            set(byKey),
            {"node.kubernetes.io/unreachable", "node.kubernetes.io/not-ready"},
        )
        for toleration in tolerations:
            self.assertEqual(toleration["tolerationSeconds"], 120)
            self.assertEqual(toleration["effect"], "NoExecute")

    def test_flowDbHaProfileSetsResourceBounds(self) -> None:
        # Without these the operator's defaults apply across three pods, which
        # leaves scheduling and the customer's bill unpredictable. Per
        # instance, the shape's Flow DB resources, as the single profile's pod.
        spec = FlowDbComponent(ha_profile="ha").buildResources(
            self._buildContext()
        )[0]["spec"]
        self.assertEqual(spec["resources"], _SHAPE_CONFIG[shapeResourcesConfigKey("flowDb")])

    def test_flowDbHaProfileRejectsFewerThanThreeInstances(self) -> None:
        # Two instances plus an ANY 1 quorum makes every write depend on one
        # standby being healthy -- worse than a single pod, while calling
        # itself highly available.
        with self.assertRaises(ValueError) as caught:
            FlowDbComponent(ha_profile="ha", ha_instances=2).buildResources(
                self._buildContext()
            )
        self.assertIn("at least 3", str(caught.exception))

        # The single profile is unaffected by the instance count.
        FlowDbComponent(ha_instances=2).buildResources(self._buildContext())

    def test_flowDbMigrationComponentRunsAfterTheDatabase(self) -> None:
        component = FlowDbMigrationComponent()
        self.assertIn("flow-db", component.dependencies())
        job = self._resourceByKindAndName(
            component.buildResources(self._buildContext()),
            kind="Job",
            name="flow-db-migrate",
        )
        container = job["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(
            job["spec"]["template"]["spec"]["restartPolicy"], "OnFailure"
        )
        # Reads DATABASE_URL_BOOTSTRAP from the runtime config.
        self.assertEqual(
            container["envFrom"][0]["configMapRef"]["name"], "lumeflow-runtime-config"
        )

    def test_flowDbBootstrapComponentMatchesCurrentManifestIntent(self) -> None:
        component = FlowDbBootstrapComponent()
        resources = component.buildResources(self._buildContext())
        job = self._resourceByKindAndName(resources, kind="Job", name="flow-db-bootstrap-cluster")
        container = job["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["image"], "postgres:16")
        self.assertEqual(container["envFrom"][0]["configMapRef"]["name"], "lumeflow-runtime-config")

    def test_configQueryServerComponentMatchesCurrentManifestIntent(self) -> None:
        component = ConfigQueryServerComponent()
        resources = component.buildResources(self._buildContext())
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="config-query-server")
        service = self._resourceByKindAndName(resources, kind="Service", name="config-query-server")

        volume = deployment["spec"]["template"]["spec"]["volumes"][0]
        self.assertEqual(volume["configMap"]["name"], "config-query-server-manifest-bundle")
        # In-cluster only (boundary design section 13).
        self.assertEqual(service["spec"]["type"], "ClusterIP")
        self.assertNotIn("nodePort", service["spec"]["ports"][0])

    def test_runtimeConfigPublishesTheLogLevelWithAnInfoDefault(self) -> None:
        component = RuntimeConfigComponent()
        config_map = component.buildResources(self._buildContext())[0]
        self.assertEqual(config_map["data"]["LUMESOF_LOG_LEVEL"], "INFO")

    def test_runtimeConfigLogLevelIsOverridableFromClusterConfig(self) -> None:
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "LUMESOF_LOG_LEVEL": "DEBUG"},
        )
        config_map = RuntimeConfigComponent().buildResources(ctx)[0]
        self.assertEqual(config_map["data"]["LUMESOF_LOG_LEVEL"], "DEBUG")

    def test_configQueryServerReadsOnlyTheLogLevelKey(self) -> None:
        # This container is args-driven and deliberately has no envFrom: the
        # runtime ConfigMap carries database URLs and gRPC targets it never
        # reads. A single configMapKeyRef keeps the log level uniform across
        # services without importing that surface.
        component = ConfigQueryServerComponent()
        resources = component.buildResources(self._buildContext())
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="config-query-server")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertNotIn("envFrom", container)
        self.assertEqual(len(container["env"]), 1)
        env = container["env"][0]
        self.assertEqual(env["name"], "LUMESOF_LOG_LEVEL")
        ref = env["valueFrom"]["configMapKeyRef"]
        self.assertEqual(ref["name"], "lumeflow-runtime-config")
        self.assertEqual(ref["key"], "LUMESOF_LOG_LEVEL")
        # Without optional, a ConfigMap missing the key wedges the pod in
        # CreateContainerConfigError instead of falling back to the built-in
        # INFO default.
        self.assertTrue(ref["optional"])

    def test_configQueryExportBundleIntegrationBuildsBundleAndValidRegistry(self) -> None:
        builder = ClusterBuilder(provider=LocalProvider())
        for configKey, value in _SHAPE_CONFIG.items():
            builder.setConfig(configKey, value)
        builder.setClusterMetadata(
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
        )
        builder.addComponent(NamespaceComponent())
        builder.addComponent(RuntimeConfigComponent())
        builder.addComponent(FlowDbComponent())
        builder.addComponent(FlowDbMigrationComponent())
        builder.addComponent(FlowDbBootstrapComponent())
        builder.addComponent(ConfigQueryExportBundleComponent())
        builder.addComponent(ConfigQueryServerComponent())

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            all_resources_path = Path(output_dir) / "manifests" / "all-resources.yaml"
            docs = self._loadYamlDocs(all_resources_path)

            registry_config_map = self._resourceByKindAndName(
                docs,
                kind="ConfigMap",
                name="cluster-config-export-registry",
            )
            bundle_config_map = self._resourceByKindAndName(
                docs,
                kind="ConfigMap",
                name="config-query-server-manifest-bundle",
            )
            self.assertIn("registry.yaml", registry_config_map["data"])
            manifest_bundle_payload = bundle_config_map["data"]["manifest-bundle.yaml"]
            bundle_docs = list(yaml.safe_load_all(manifest_bundle_payload))
            bundle_registry = self._resourceByKindAndName(
                [doc for doc in bundle_docs if doc is not None],
                kind="ConfigMap",
                name="cluster-config-export-registry",
            )
            self.assertIn("registry.yaml", bundle_registry["data"])

            snapshot = buildSnapshotFromManifestBundle(all_resources_path)
            self.assertEqual(
                snapshot.getRecord("cluster.id").value,
                "11111111-1111-1111-1111-111111111111",
            )
            self.assertEqual(
                snapshot.getRecord("cluster.config_service.url").value,
                "tcp://config-query-server.lumeflow-local:50074",
            )
            # The control namespace, exported so Flow Server can
            # namespace-qualify the OpNet Service names it hands operator
            # sidecars. Sidecars run in `<control>-operators`, where a bare
            # Service name is NXDOMAIN, and Flow Server cannot read the control
            # namespace off its own Pod, so it has to come through config.
            self.assertEqual(
                snapshot.getRecord(
                    kubernetesIdentity.CONTROL_NAMESPACE_CONFIG_KEY
                ).value,
                "lumeflow-local",
            )

            deployment_plan = json.loads((Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8"))
            plan_step_by_component = {
                step["component_id"]: step for step in deployment_plan["steps"]
            }
            self.assertEqual(plan_step_by_component["flow-db"]["wait_rules"][0]["wait_type"], "statefulset_rollout")
            self.assertEqual(plan_step_by_component["flow-db"]["stabilization_seconds"], 10)
            self.assertEqual(
                plan_step_by_component["flow-db-bootstrap"]["wait_rules"][0]["wait_type"],
                "job_complete",
            )

    def test_foundationalMaterializationSnapshotContainsExpectedResources(self) -> None:
        builder = ClusterBuilder(provider=LocalProvider())
        for configKey, value in _SHAPE_CONFIG.items():
            builder.setConfig(configKey, value)
        builder.setClusterMetadata(
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
        )
        builder.addComponent(NamespaceComponent())
        builder.addComponent(RuntimeConfigComponent())
        builder.addComponent(FlowDbComponent())
        builder.addComponent(FlowDbMigrationComponent())
        builder.addComponent(FlowDbBootstrapComponent())
        builder.addComponent(ConfigQueryExportBundleComponent())
        builder.addComponent(ConfigQueryServerComponent())

        with tempfile.TemporaryDirectory() as output_dir:
            materialized = builder.materialize(output_dir=output_dir)
            resource_identifiers = [
                f"{resource.get('kind')}/{resource.get('metadata', {}).get('name')}"
                for resource in materialized.resources
            ]
            self.assertEqual(
                resource_identifiers,
                [
                    "Namespace/lumeflow-local",
                    "ConfigMap/lumeflow-runtime-config",
                    "ConfigMap/cluster-config-export-registry",
                    "ConfigMap/config-query-server-manifest-bundle",
                    "Service/config-query-server",
                    "Service/flow-db-rw",
                    "Deployment/config-query-server",
                    "StatefulSet/flow-db-rw",
                    "Job/flow-db-bootstrap-cluster",
                    "Job/flow-db-migrate",
                    "PodDisruptionBudget/flow-db-rw-pdb",
                ],
            )

    def test_runtimeConfigPublishesTheSecurityDatabaseUrls(self) -> None:
        # A second database on the same instance: same host, port, user and
        # sslmode as flow, different database name.
        config_map = RuntimeConfigComponent().buildResources(self._buildContext())[0]
        self.assertEqual(
            config_map["data"]["SECURITY_DATABASE_URL"],
            "postgresql+asyncpg://postgres@flow-db-rw:5432/security_controller",
        )
        self.assertEqual(
            config_map["data"]["SECURITY_DATABASE_URL_BOOTSTRAP"],
            "postgres://postgres@flow-db-rw:5432/security_controller?sslmode=disable",
        )

    def test_runtimeConfigSecurityDatabaseUrlsAreOverridableFromClusterConfig(self) -> None:
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG,
                "SECURITY_DATABASE_URL": "postgresql+asyncpg://u@h:5432/other",
                "SECURITY_DATABASE_URL_BOOTSTRAP": "postgres://u@h:5432/other",
            },
        )
        config_map = RuntimeConfigComponent().buildResources(ctx)[0]
        self.assertEqual(
            config_map["data"]["SECURITY_DATABASE_URL"],
            "postgresql+asyncpg://u@h:5432/other",
        )
        self.assertEqual(
            config_map["data"]["SECURITY_DATABASE_URL_BOOTSTRAP"],
            "postgres://u@h:5432/other",
        )

    def test_securityDbCreateComponentCreatesTheDatabaseIfAbsent(self) -> None:
        component = SecurityDbCreateComponent()
        self.assertEqual(component.dependencies(), ("flow-db", "runtime-config"))
        self.assertEqual(component.requiredCapabilities(), ())
        resources = component.buildResources(self._buildContext())
        self.assertEqual(len(resources), 1)
        job = self._resourceByKindAndName(resources, kind="Job", name="security-db-create")
        pod_spec = job["spec"]["template"]["spec"]
        self.assertEqual(job["spec"]["backoffLimit"], 10)
        self.assertEqual(pod_spec["restartPolicy"], "OnFailure")
        container = pod_spec["containers"][0]
        self.assertEqual(container["image"], "postgres:16")
        self.assertEqual(
            container["envFrom"][0]["configMapRef"]["name"], "lumeflow-runtime-config"
        )
        command = container["command"][2]
        # CREATE DATABASE has no IF NOT EXISTS and cannot run in a
        # transaction, so the existence check is what makes the Job safe to
        # re-run on every deploy.
        self.assertIn("pg_database", command)
        self.assertIn("CREATE DATABASE security_controller", command)
        # The readiness probe deliberately uses flow's URL: the database being
        # created does not exist yet to connect to.
        self.assertIn("${DATABASE_URL_BOOTSTRAP}", command)

    def test_everyEnvironmentVariableTheCreateScriptReadsIsInTheConfigMap(
        self,
    ) -> None:
        """The script is `sh -c` text, so a typo is not a build error.

        `envFrom` a ConfigMap means an undefined name expands to the empty
        string under `set -u`... no: `set -u` makes it a failure, which is the
        good case. The bad case is a name that *is* defined and misspelled in
        one of the two places, or a variable this component starts reading that
        the ConfigMap never publishes -- and the only symptom is a Job that
        fails 10 times during a deploy with `psql: could not connect`. Comparing
        the two sets here makes it a test failure instead.

        Shell locals are excluded by finding the assignments in the script
        itself, so a future `for x in ...` does not have to be remembered here.
        """
        context = self._buildContext()
        command = SecurityDbCreateComponent().buildResources(context)[0]["spec"][
            "template"
        ]["spec"]["containers"][0]["command"][2]
        configMap = self._resourceByKindAndName(
            RuntimeConfigComponent().buildResources(context),
            kind="ConfigMap",
            name="lumeflow-runtime-config",
        )

        referenced = set(re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", command))
        assigned = set(re.findall(r"(?m)^\s*([A-Za-z_][A-Za-z0-9_]*)=", command))
        assigned |= set(
            re.findall(r"(?m)^\s*for\s+([A-Za-z_][A-Za-z0-9_]*)\s+in\b", command)
        )
        fromConfigMap = referenced - assigned

        # It reads at least one, or the regex silently proves nothing.
        self.assertTrue(fromConfigMap)
        self.assertIn("DATABASE_URL_BOOTSTRAP", fromConfigMap)
        self.assertEqual(fromConfigMap - set(configMap["data"]), set())

    def test_securityDbCreateComponentWaitsForItsJob(self) -> None:
        policy = SecurityDbCreateComponent().deployPolicy()
        self.assertEqual(len(policy.wait_rules), 1)
        rule = policy.wait_rules[0]
        self.assertEqual(rule.wait_type, "job_complete")
        self.assertEqual(rule.resource_kind, "Job")
        self.assertEqual(rule.resource_name, "security-db-create")
        self.assertEqual(rule.timeout_seconds, 300)

    def test_securityDbMigrationComponentRunsAfterTheCreateJob(self) -> None:
        component = SecurityDbMigrationComponent()
        self.assertEqual(component.dependencies(), ("security-db-create", "runtime-config"))
        resources = component.buildResources(self._buildContext())
        self.assertEqual(len(resources), 1)
        job = self._resourceByKindAndName(resources, kind="Job", name="security-db-migrate")
        pod_spec = job["spec"]["template"]["spec"]
        self.assertEqual(pod_spec["restartPolicy"], "OnFailure")
        container = pod_spec["containers"][0]
        # Reads SECURITY_DATABASE_URL_BOOTSTRAP -- the url_env the runner image
        # was built with -- from the runtime config.
        self.assertEqual(
            container["envFrom"][0]["configMapRef"]["name"], "lumeflow-runtime-config"
        )
        self.assertIn(
            "lumecode-crdb-schemas-security_controller-"
            "security_controller_migration_runner_oci_image",
            container["image"],
        )

    def test_securityDbMigrationImageComesFromClusterConfig(self) -> None:
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "images.security_db_migration_runner": "example.dev/security-runner:tag"},
        )
        job = self._resourceByKindAndName(
            SecurityDbMigrationComponent().buildResources(ctx),
            kind="Job",
            name="security-db-migrate",
        )
        self.assertEqual(
            job["spec"]["template"]["spec"]["containers"][0]["image"],
            "example.dev/security-runner:tag",
        )

    def test_securityDbJobsDoNotVaryWithTheFlowDbProfile(self) -> None:
        # Both profiles expose flow-db-rw:5432 with the postgres superuser, so
        # the two Jobs must render identically.
        rendered_by_profile = {}
        for profile in ("single", "ha"):
            builder = ClusterBuilder(provider=LocalProvider())
            for configKey, value in _SHAPE_CONFIG.items():
                builder.setConfig(configKey, value)
            builder.setClusterMetadata(
                cluster_id="11111111-1111-1111-1111-111111111111",
                cluster_name="lumeflow-local-cluster",
                namespace="lumeflow-local",
            )
            builder.addComponent(NamespaceComponent())
            builder.addComponent(RuntimeConfigComponent())
            builder.addComponent(ConfigQueryExportBundleComponent())
            builder.addComponent(ConfigQueryServerComponent())
            builder.addComponent(FlowDbComponent(ha_profile=profile))
            builder.addComponent(FlowDbMigrationComponent())
            builder.addComponent(FlowDbBootstrapComponent())
            builder.addComponent(SecurityDbCreateComponent())
            builder.addComponent(SecurityDbMigrationComponent())
            with tempfile.TemporaryDirectory() as output_dir:
                docs = self._loadYamlDocs(
                    Path(builder.materialize(output_dir=output_dir).output_dir)
                    / "manifests"
                    / "all-resources.yaml"
                )
            rendered_by_profile[profile] = [
                self._resourceByKindAndName(docs, kind="Job", name="security-db-create"),
                self._resourceByKindAndName(docs, kind="Job", name="security-db-migrate"),
            ]
        self.assertEqual(rendered_by_profile["single"], rendered_by_profile["ha"])

    def test_securityDbComponentsOrderAfterFlowDbInTheDeploymentPlan(self) -> None:
        builder = ClusterBuilder(provider=LocalProvider())
        for configKey, value in _SHAPE_CONFIG.items():
            builder.setConfig(configKey, value)
        builder.setClusterMetadata(
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
        )
        builder.addComponent(NamespaceComponent())
        builder.addComponent(RuntimeConfigComponent())
        builder.addComponent(ConfigQueryExportBundleComponent())
        builder.addComponent(ConfigQueryServerComponent())
        builder.addComponent(FlowDbComponent())
        builder.addComponent(FlowDbMigrationComponent())
        builder.addComponent(FlowDbBootstrapComponent())
        # Registered out of order on purpose: the plan order must come from
        # dependencies(), not from the order components were added.
        builder.addComponent(SecurityDbMigrationComponent())
        builder.addComponent(SecurityDbCreateComponent())
        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            deployment_plan = json.loads(
                (Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8")
            )
        step_index_by_component = {
            step["component_id"]: step["step_index"] for step in deployment_plan["steps"]
        }
        self.assertLess(
            step_index_by_component["runtime-config"],
            step_index_by_component["security-db-create"],
        )
        self.assertLess(
            step_index_by_component["flow-db"], step_index_by_component["security-db-create"]
        )
        self.assertLess(
            step_index_by_component["security-db-create"],
            step_index_by_component["security-db-migrate"],
        )

    def test_securityControllerRendersOneDeploymentWithTheBootstrapSecretMounted(self) -> None:
        component = SecurityControllerComponent()
        self.assertEqual(component.componentId(), "security-controller")
        self.assertEqual(
            component.dependencies(), ("security-db-migrate", "runtime-config")
        )
        self.assertEqual(component.requiredCapabilities(), ())
        ctx = BuildContext(
            provider=LocalProvider(),
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "sim_api.base_url": "https://sim.example.dev"},
        )
        resources = component.buildResources(ctx)
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )
        self.assertEqual(deployment["spec"]["replicas"], 1)
        pod_spec = deployment["spec"]["template"]["spec"]
        container = pod_spec["containers"][0]
        mount = container["volumeMounts"][0]
        # The path the binary defaults to. A mount somewhere else is a pod that
        # runs and never enrolls.
        self.assertEqual(mount["mountPath"], SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH)
        self.assertTrue(mount["readOnly"])
        volume = pod_spec["volumes"][0]
        self.assertEqual(volume["name"], mount["name"])
        self.assertEqual(
            volume["secret"]["secretName"], SECURITY_CONTROLLER_BOOTSTRAP_SECRET_NAME
        )
        self.assertEqual(
            container["envFrom"][0]["configMapRef"]["name"], "lumeflow-runtime-config"
        )
        self.assertEqual(container["env"][0]["name"], "LUMESOF_LOG_LEVEL")
        # The shape's Security Controller resources (CLUSTER_SHAPES_DESIGN.md section 5).
        self.assertEqual(
            container["resources"],
            _SHAPE_CONFIG[shapeResourcesConfigKey("securityController")],
        )
        # The trust ConfigMap is rendered before the Deployment that mounts it,
        # because a kubectl apply of one file applies its documents in order and
        # a Deployment whose ConfigMap volume names an absent object leaves the
        # pod in ContainerCreating.
        self.assertEqual(
            [resource["kind"] for resource in resources],
            [
                "ConfigMap",
                "Deployment",
                "ServiceAccount",
                "ClusterRole",
                "ClusterRoleBinding",
                # The control-namespace pull Secret and ConfigMap reader,
                # rendered on every cluster (design §8.2).
                "Role",
                "RoleBinding",
                "Service",
                "NetworkPolicy",
            ],
        )

    def _securityControllerRenderWithSource(self, source: str | None) -> list[dict]:
        config = {**_SHAPE_CONFIG, "sim_api.base_url": "https://sim.example.dev"}
        if source is not None:
            config[SECURITY_CONTROLLER_WRAPPING_KEY_SOURCE_CONFIG_KEY] = source
        ctx = BuildContext(
            provider=LocalProvider(),
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
            config=config,
        )
        return SecurityControllerComponent().buildResources(ctx)

    def test_securityControllerBootstrapSourceRendersNoWrappingKeyFlag(self) -> None:
        """`bootstrap`, the default and every cluster before the flag, renders
        exactly what it did before it: no `--wrapping-key-*` flag (an older
        image would exit in argparse on one) and nothing new mounted."""
        unset = self._securityControllerRenderWithSource(None)
        bootstrap = self._securityControllerRenderWithSource("bootstrap")
        self.assertEqual(json.dumps(unset, sort_keys=True), json.dumps(bootstrap, sort_keys=True))

        podSpec = self._resourceByKindAndName(bootstrap, kind="Deployment", name="security-controller")["spec"]["template"]["spec"]
        container = podSpec["containers"][0]
        self.assertEqual(
            [arg for arg in container["args"] if arg.startswith("--wrapping-key")],
            [],
        )
        self.assertEqual(
            [volume["name"] for volume in podSpec["volumes"]],
            ["security-controller-bootstrap", SECURITY_CONTROLLER_TRUST_VOLUME_NAME],
        )
        self.assertEqual(
            [mount["mountPath"] for mount in container["volumeMounts"]],
            [SECURITY_CONTROLLER_BOOTSTRAP_MOUNT_PATH, SECURITY_CONTROLLER_TRUST_MOUNT_PATH],
        )
        self.assertNotIn(SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME, json.dumps(bootstrap))

    def test_securityControllerDedicatedSourceMountsTheWrappingKeySecretAndNothingElseChanges(self) -> None:
        """`dedicated` differs from `bootstrap` by exactly the source flag,
        the directory flag, the Secret volume and its read-only mount."""
        bootstrap = self._securityControllerRenderWithSource("bootstrap")
        dedicated = self._securityControllerRenderWithSource("dedicated")

        expected = json.loads(json.dumps(bootstrap))
        deployment = self._resourceByKindAndName(expected, kind="Deployment", name="security-controller")
        podSpec = deployment["spec"]["template"]["spec"]
        container = podSpec["containers"][0]
        index = next(
            position for position, arg in enumerate(container["args"]) if arg.startswith("--cts-base-url=")
        )
        container["args"][index:index] = [
            "--wrapping-key-source=dedicated",
            f"--wrapping-key-secret-dir={SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH}",
        ]
        container["volumeMounts"].append(
            {
                "name": "security-controller-wrapping-key",
                "mountPath": SECURITY_CONTROLLER_WRAPPING_KEY_MOUNT_PATH,
                "readOnly": True,
            }
        )
        podSpec["volumes"].append(
            {
                "name": "security-controller-wrapping-key",
                # No `defaultMode`, as the bootstrap Secret's volume has none.
                "secret": {"secretName": SECURITY_CONTROLLER_WRAPPING_KEY_SECRET_NAME},
            }
        )
        self.assertEqual(json.dumps(dedicated, sort_keys=True), json.dumps(expected, sort_keys=True))
        # One container, and it is the Security Controller.
        self.assertEqual(len(podSpec["containers"]), 1)
        self.assertNotIn("initContainers", podSpec)

    def test_securityControllerRefusesAnUnknownWrappingKeySource(self) -> None:
        for source in ("", "Dedicated", "secret"):
            with self.subTest(source=source):
                with self.assertRaisesRegex(ValueError, "wrapping_key_source"):
                    self._securityControllerRenderWithSource(source)

    def test_securityControllerRunsWithRecreateNotRollingUpdate(self) -> None:
        """One process at a time, across a rollout as well as at steady state.

        Enrollment and certificate renewal are single-writer state machines over
        the Security database. `replicas: 1` alone does not give that: the
        default RollingUpdate strategy starts the replacement pod before the old
        one exits, so for that window two processes drive the same rows.
        """
        deployment = self._resourceByKindAndName(
            self._securityControllerResources(),
            kind="Deployment",
            name="security-controller",
        )
        self.assertEqual(deployment["spec"]["replicas"], 1)
        self.assertEqual(deployment["spec"]["strategy"], {"type": "Recreate"})

    def test_securityControllerTrustConfigMapCarriesExactlyTheAnchorsFile(
        self,
    ) -> None:
        """Design §8.6: one key, the binary's one file name, a verbatim value.

        A ConfigMap volume projects each key as a file of that name, so a key
        the binary does not read is trust material the process never sees. The
        value is compared byte for byte because a PEM block is parsed as bytes
        at the other end. The capability verification keys are discovered from
        the Capability Token Service, so no key carries them.
        """
        anchorsPem = "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"
        resources = SecurityControllerComponent().buildResources(
            self._buildContext(
                extraConfig={
                    "security_controller.trust.sim_anchors_pem": anchorsPem,
                }
            )
        )
        configMap = self._resourceByKindAndName(
            resources,
            kind="ConfigMap",
            name=SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME,
        )
        self.assertEqual(
            configMap["data"],
            {SECURITY_CONTROLLER_SIM_ANCHORS_KEY: anchorsPem},
        )
        # And the Deployment mounts that ConfigMap, read-only, at the directory
        # it passes as --trust-dir.
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )
        podSpec = deployment["spec"]["template"]["spec"]
        container = podSpec["containers"][0]
        volume = next(
            item
            for item in podSpec["volumes"]
            if item["name"] == SECURITY_CONTROLLER_TRUST_VOLUME_NAME
        )
        self.assertEqual(
            volume["configMap"]["name"], SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME
        )
        mount = next(
            item
            for item in container["volumeMounts"]
            if item["name"] == SECURITY_CONTROLLER_TRUST_VOLUME_NAME
        )
        self.assertEqual(mount["mountPath"], SECURITY_CONTROLLER_TRUST_MOUNT_PATH)
        self.assertTrue(mount["readOnly"])
        self.assertIn(
            f"--trust-dir={SECURITY_CONTROLLER_TRUST_MOUNT_PATH}", container["args"]
        )

    def test_securityControllerPassesTheClusterIdSimUrlTokenEnvHealthBindAndNamespace(
        self,
    ) -> None:
        ctx = BuildContext(
            provider=LocalProvider(),
            cluster_id="22222222-2222-2222-2222-222222222222",
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG,
                "sim_api.base_url": "https://sim.example.dev",
                TOKEN_ENV_CONFIG_KEY: _STAGING_TOKEN_ENV,
                "cts_api.base_url": "https://cts.example.dev",
            },
        )
        container = self._securityControllerContainer(
            SecurityControllerComponent().buildResources(ctx)
        )
        self.assertEqual(
            container["args"],
            [
                "--cluster-id=22222222-2222-2222-2222-222222222222",
                "--sim-api-base-url=https://sim.example.dev",
                f"--health-bind=tcp://0.0.0.0:{SECURITY_CONTROLLER_HEALTH_PORT}",
                f"--trust-dir={SECURITY_CONTROLLER_TRUST_MOUNT_PATH}",
                # The namespace the deploy applies these objects into. The
                # binary otherwise falls back to `POD_NAMESPACE` or the literal
                # "lumeflow", neither of which any profile renders, and it
                # reads the deploy's pull Secret and names every identity
                # namespace from this value.
                "--control-namespace=lumeflow-local",
                # On every cluster, whatever its registry (design §8.2).
                f"--image-pull-secret-name={OPERATOR_IMAGE_PULL_SECRET_NAME}",
                # No `--wrapping-key-source`: `bootstrap`, the binary's
                # default, renders no flag, so an image older than the flag
                # still starts (design §5.1).
                # `lumesof` mode's capability key source (design §8.6): the
                # CTS frontend the binary discovers the verification keys from.
                "--cts-base-url=https://cts.example.dev",
            ],
        )
        # The token environment is container environment, by the names the
        # binary reads through `readTokenEnv` (unified design §4.5), every
        # value of the config's token environment and nothing else of it.
        self.assertEqual(
            {
                entry["name"]: entry["value"]
                for entry in container["env"]
                if entry["name"] != "LUMESOF_LOG_LEVEL"
            },
            _STAGING_ENVIRONMENT,
        )

    def test_securityControllerProbesAreGrpcOnTheHealthPort(self) -> None:
        # A gRPC probe cannot address a UNIX socket, which is why this container
        # binds health on TCP even though the binary defaults to a socket.
        container = self._securityControllerContainer(
            SecurityControllerComponent().buildResources(self._buildContext())
        )
        self.assertEqual(
            container["ports"],
            [
                {"name": "health", "containerPort": SECURITY_CONTROLLER_HEALTH_PORT},
                {
                    "name": SECURITY_CONTROLLER_API_PORT_NAME,
                    "containerPort": SECURITY_CONTROLLER_API_PORT,
                },
            ],
        )
        self.assertEqual(
            container["readinessProbe"]["grpc"],
            {"port": SECURITY_CONTROLLER_HEALTH_PORT, "service": "readiness"},
        )
        self.assertEqual(
            container["livenessProbe"]["grpc"],
            {"port": SECURITY_CONTROLLER_HEALTH_PORT, "service": "liveness"},
        )

    def test_securityControllerServiceExposesTheApiPortAndNotHealth(self) -> None:
        # The health port of design §8.4 exists for the kubelet's probe; a
        # Service in front of it would be one more way to reach the process.
        service = self._resourceByKindAndName(
            self._securityControllerResources(),
            kind="Service",
            name=SECURITY_CONTROLLER_SERVICE_NAME,
        )
        self.assertEqual(service["spec"]["type"], "ClusterIP")
        self.assertEqual(
            service["spec"]["selector"], {"app": "security-controller"}
        )
        self.assertEqual(
            service["spec"]["ports"],
            [
                {
                    "name": SECURITY_CONTROLLER_API_PORT_NAME,
                    "port": SECURITY_CONTROLLER_API_PORT,
                    "targetPort": SECURITY_CONTROLLER_API_PORT,
                    "protocol": "TCP",
                }
            ],
        )
        # The port the operator egress allowance of §9.3 row 4 is rendered for,
        # read from the one module both sides use.
        self.assertEqual(
            SECURITY_CONTROLLER_API_PORT, namespacePosture.SECURITY_CONTROLLER_API_PORT
        )
        self.assertNotIn(
            SECURITY_CONTROLLER_HEALTH_PORT,
            [port["port"] for port in service["spec"]["ports"]],
        )

    def test_securityControllerClusterRoleIsExactlyTheDesignsRuleSet(self) -> None:
        """Security Controller design §8.2, rule for rule.

        Compared as a set of whole rules rather than by spot-checking verbs: a
        widened grant -- `delete` on pods, `bind` on every ClusterRole -- is
        exactly what an assertion that only looks for the expected rules would
        miss, and this component's ServiceAccount is the one in the cluster with
        namespace-creating authority.
        """
        cluster_role = self._resourceByKindAndName(
            self._securityControllerResources(),
            kind="ClusterRole",
            name=SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
        )
        self.assertEqual(
            {self._ruleKey(rule) for rule in cluster_role["rules"]},
            {
                (("",), ("namespaces",), ("get", "list", "create", "delete"), ()),
                (
                    ("",),
                    ("serviceaccounts",),
                    ("get", "list", "create", "patch", "delete"),
                    (),
                ),
                (
                    ("rbac.authorization.k8s.io",),
                    ("rolebindings",),
                    ("get", "list", "create", "delete"),
                    (),
                ),
                (
                    ("networking.k8s.io",),
                    ("networkpolicies",),
                    ("get", "list", "create", "delete"),
                    (),
                ),
                (("",), ("pods",), ("list",), ()),
                (("apps",), ("deployments",), ("list",), ()),
                (("authentication.k8s.io",), ("tokenreviews",), ("create",), ()),
                (
                    ("rbac.authorization.k8s.io",),
                    ("clusterroles",),
                    ("bind",),
                    (EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,),
                ),
                # On every cluster, this one naming no registry included:
                # Cluster Manager attaches registries at run time (§8.2).
                (
                    ("",),
                    ("secrets",),
                    ("update",),
                    (OPERATOR_IMAGE_PULL_SECRET_NAME,),
                ),
                (("",), ("secrets",), ("create",), ()),
            },
        )

    def test_securityControllerClusterRoleGainsTheSecretsRulesOnAPrivateRegistry(
        self,
    ) -> None:
        """The two cluster-scoped `secrets` rules, and what is *not* among them.

        Two rules rather than one because Kubernetes matches `resourceNames`
        against the name in the request URL and a create carries none: a
        name-scoped `create` rule matches nothing, and the copy the Security
        Controller makes into each identity namespace would be refused with a
        403 that only shows up as operator Pods in ImagePullBackOff.

        No `get`, and that is the security property. Cluster-wide
        `get secrets/<name>` next to the unrestricted `create secrets` is an
        escalation: the controller could create a
        `kubernetes.io/service-account-token` Secret at that name in any
        namespace, annotated for any ServiceAccount there, and read back the
        token the token controller populates it with. The source read is a
        namespaced Role instead -- see the test below.

        No `patch` either: nothing calls it. `createOrReplaceSecret` replaces
        the whole object, which is `update`, and a patch would merge keys so a
        source that dropped one would leave the stale key in every copy.
        """
        clusterRole = self._resourceByKindAndName(
            SecurityControllerComponent().buildResources(
                self._buildContext(extraConfig={"oci_registry.type": "gcr"})
            ),
            kind="ClusterRole",
            name=SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
        )
        secretRules = {
            self._ruleKey(rule)
            for rule in clusterRole["rules"]
            if rule["resources"] == ["secrets"]
        }
        self.assertEqual(
            secretRules,
            {
                (
                    ("",),
                    ("secrets",),
                    ("update",),
                    (OPERATOR_IMAGE_PULL_SECRET_NAME,),
                ),
                (("",), ("secrets",), ("create",), ()),
            },
        )
        # Asserted separately as well as through the set above, because this is
        # the assertion whose failure is a security regression rather than a
        # rendering change.
        for rule in clusterRole["rules"]:
            if rule["resources"] == ["secrets"]:
                self.assertNotIn("get", rule["verbs"])
                self.assertNotIn("list", rule["verbs"])
                self.assertNotIn("patch", rule["verbs"])
        # And a public-registry cluster holds the same grant: Cluster Manager
        # attaches registries at run time to any cluster, so the controller
        # must be able to write the pull Secret it composes wherever it runs
        # (design §8.2).
        publicRole = self._resourceByKindAndName(
            SecurityControllerComponent().buildResources(
                self._buildContext(extraConfig={"oci_registry.type": "none"})
            ),
            kind="ClusterRole",
            name=SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
        )
        self.assertEqual(
            {
                self._ruleKey(rule)
                for rule in publicRole["rules"]
                if rule["resources"] == ["secrets"]
            },
            secretRules,
        )

    def test_theSourcePullSecretIsReadThroughANamespacedRoleNotTheClusterRole(
        self,
    ) -> None:
        """`get secrets/<name>` lives in the control namespace and nowhere else.

        The same Role grants `get` on the one `image-pull-connections`
        ConfigMap, name-scoped, with no `list` or `watch`: the two reads the
        binary makes by name in the control namespace.

        A Role plus a RoleBinding to the controller's own ServiceAccount, both
        in the control namespace, so the read reaches only the namespace whose
        Secrets the controller's own bootstrap token already sits among. The
        binding is checked as well as the Role: a Role nothing binds grants
        nothing, and the source read would 403 on a cluster that looked
        correctly configured.
        """
        resources = SecurityControllerComponent().buildResources(
            self._buildContext(extraConfig={"oci_registry.type": "gcr"})
        )
        role = self._resourceByKindAndName(
            resources,
            kind="Role",
            name=SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
        )
        self.assertEqual(
            {self._ruleKey(rule) for rule in role["rules"]},
            {
                (
                    ("",),
                    ("secrets",),
                    ("get",),
                    (OPERATOR_IMAGE_PULL_SECRET_NAME,),
                ),
                (
                    ("",),
                    ("configmaps",),
                    ("get",),
                    (IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,),
                ),
            },
        )
        binding = self._resourceByKindAndName(
            resources,
            kind="RoleBinding",
            name=SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
        )
        self.assertEqual(binding["roleRef"]["kind"], "Role")
        self.assertEqual(
            binding["roleRef"]["name"], SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME
        )
        self.assertEqual(
            binding["subjects"],
            [
                {
                    "kind": "ServiceAccount",
                    "name": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                    "namespace": role["metadata"]["namespace"],
                }
            ],
        )
        self.assertEqual(
            binding["metadata"]["namespace"], role["metadata"]["namespace"]
        )

        # A public-registry cluster renders the same Role and RoleBinding:
        # Cluster Manager may attach a registry to it at run time (§8.2).
        publicResources = SecurityControllerComponent().buildResources(
            self._buildContext(extraConfig={"oci_registry.type": "none"})
        )

        def _readerObjects(rendered: list[dict]) -> list[dict]:
            return [
                resource
                for resource in rendered
                if resource["kind"] in ("Role", "RoleBinding")
                and resource["metadata"]["name"]
                == SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME
            ]

        self.assertEqual(len(_readerObjects(resources)), 2)
        self.assertEqual(_readerObjects(publicResources), _readerObjects(resources))

    def test_securityControllerIsPassedThePullSecretNameOnEveryCluster(
        self,
    ) -> None:
        """The flag renders on every cluster; Executor Control's secrets do not.

        Cluster Manager attaches registries at run time to any cluster, so the
        Security Controller is told the pull Secret's name whatever the cluster
        was deployed from (design §8.2). Executor Control's own account keeps
        the `gcr` condition, because the deploy writes `gar-pull` only then,
        so naming it on any other cluster names nothing.
        """
        for registryType, authority, extraConfig, expectExecutorSecret in (
            ("gcr", "lumesof", {}, True),
            ("none", "lumesof", {}, False),
            ("none", "fake", {"oci_registry.lore_host": "lore.example.test"}, False),
        ):
            with self.subTest(registryType=registryType, authority=authority):
                ctx = self._buildContext(
                    extraConfig={"oci_registry.type": registryType, **extraConfig}
                )
                executorAccount = [
                    resource
                    for resource in ExecutorControlComponent().buildResources(ctx)
                    if resource["kind"] == "ServiceAccount"
                ]
                self.assertEqual(len(executorAccount), 1)
                deployRendersTheSecret = "imagePullSecrets" in executorAccount[0]
                self.assertEqual(deployRendersTheSecret, expectExecutorSecret)

                container = self._securityControllerContainer(
                    SecurityControllerComponent(
                        service_identity_authority=authority
                    ).buildResources(ctx)
                )
                flags = [
                    argument
                    for argument in container["args"]
                    if argument.startswith("--image-pull-secret-name=")
                ]
                self.assertEqual(
                    flags,
                    [f"--image-pull-secret-name={OPERATOR_IMAGE_PULL_SECRET_NAME}"],
                )
                if deployRendersTheSecret:
                    self.assertEqual(
                        executorAccount[0]["imagePullSecrets"],
                        [{"name": OPERATOR_IMAGE_PULL_SECRET_NAME}],
                    )

    def test_securityControllerServiceAccountHoldsAnApiTokenAndTheClusterRole(
        self,
    ) -> None:
        resources = self._securityControllerResources()
        account = self._resourceByKindAndName(
            resources, kind="ServiceAccount", name=SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME
        )
        # The opposite of an operator account: this component calls the API
        # server, and without the token every namespace create is a 401.
        self.assertIs(account["automountServiceAccountToken"], True)
        binding = self._resourceByKindAndName(
            resources,
            kind="ClusterRoleBinding",
            name=SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
        )
        self.assertEqual(
            binding["roleRef"],
            {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
            },
        )
        self.assertEqual(
            binding["subjects"],
            [
                {
                    "kind": "ServiceAccount",
                    "name": SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                    "namespace": "lumeflow-local",
                }
            ],
        )
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )
        self.assertEqual(
            deployment["spec"]["template"]["spec"]["serviceAccountName"],
            SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
        )

    def _securityControllerResourcesForRegistry(self, registryType: str) -> list[dict]:
        return SecurityControllerComponent().buildResources(
            self._buildContext(
                extraConfig={
                    "sim_api.base_url": "https://sim.example.dev",
                    "oci_registry.type": registryType,
                }
            )
        )

    def test_theSecurityControllerCarriesThePullSecretOnAPrivateRegistry(self) -> None:
        """Its Pod pulls from the same private registry the operators do.

        The deploy patches the control namespace's `default` ServiceAccount with
        the pull Secret, but this component runs under an account of its own, so
        that patch does not reach it. Without the Secret the container sits in
        ImagePullBackOff on a cluster that otherwise deployed clean. Both the
        ServiceAccount and the Pod carry it, as Executor Control's do.
        """
        resources = self._securityControllerResourcesForRegistry("gcr")

        account = self._resourceByKindAndName(
            resources,
            kind="ServiceAccount",
            name=SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
        )
        podSpec = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )["spec"]["template"]["spec"]

        self.assertEqual(
            account["imagePullSecrets"],
            [{"name": OPERATOR_IMAGE_PULL_SECRET_NAME}],
        )
        self.assertEqual(
            podSpec["imagePullSecrets"],
            [{"name": OPERATOR_IMAGE_PULL_SECRET_NAME}],
        )

    def test_theSecurityControllerCarriesNoPullSecretOnAPublicRegistry(self) -> None:
        """No Secret is rendered, so naming one would be a Pod that cannot start.

        A `none` registry deploy creates no `gar-pull` Secret. A ServiceAccount
        that names a Secret the namespace does not hold makes the kubelet fail
        the pull it would otherwise have made anonymously.
        """
        resources = self._securityControllerResourcesForRegistry("none")

        account = self._resourceByKindAndName(
            resources,
            kind="ServiceAccount",
            name=SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
        )
        podSpec = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )["spec"]["template"]["spec"]

        self.assertNotIn("imagePullSecrets", account)
        self.assertNotIn("imagePullSecrets", podSpec)

    def test_securityControllerIngressAdmitsExactlyTwoPeersOnTheApiPort(self) -> None:
        policy = self._resourceByKindAndName(
            self._securityControllerResources(),
            kind="NetworkPolicy",
            name=SECURITY_CONTROLLER_INGRESS_NETWORK_POLICY_NAME,
        )
        self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
        self.assertEqual(
            policy["spec"]["podSelector"],
            {"matchLabels": {"app": "security-controller"}},
        )
        self.assertEqual(len(policy["spec"]["ingress"]), 1)
        rule = policy["spec"]["ingress"][0]
        self.assertEqual(
            rule["ports"], [{"protocol": "TCP", "port": SECURITY_CONTROLLER_API_PORT}]
        )
        # Exactly the two peers of design §8.2, compared whole: an extra peer is
        # a namespace that reaches the exchange without an identity, and this is
        # the only assertion that would report it.
        self.assertEqual(
            rule["from"],
            [
                {
                    "namespaceSelector": {
                        "matchLabels": {
                            namespacePosture.IDENTITY_NAMESPACE_LABEL_KEY: "true"
                        }
                    }
                },
                {
                    "namespaceSelector": {
                        "matchLabels": {
                            "kubernetes.io/metadata.name": "lumeflow-local"
                        }
                    },
                    "podSelector": {"matchLabels": {"app": "flow-server"}},
                },
            ],
        )

    def test_aFakeModeLoreHostRendersTheLoreFlagAndNoScpApiUrl(self) -> None:
        """`fake` mode: `--lore-registry-host` from `oci_registry.lore_host` (§8.7).

        No `--scp-api-base-url` is rendered in any mode: the binary no longer
        accepts it.
        """
        args = self._securityControllerContainer(
            SecurityControllerComponent(
                service_identity_authority="fake"
            ).buildResources(
                self._buildContext(
                    extraConfig={"oci_registry.lore_host": "lore.example.test"}
                )
            )
        )["args"]
        self.assertEqual(
            self._registryFlags(args), ["--lore-registry-host=lore.example.test"]
        )

    def test_lumesofModeRendersTheLoreFlagAndNoScpApiUrl(self) -> None:
        """`lumesof` mode: Cluster Manager supplies the keys (design §8.3, §8.7).

        A set `oci_registry.lore_host` renders the `--lore-registry-host`
        flag, never a ConfigMap; Cluster Manager's API URL renders
        `--cluster-manager-api-base-url`, and no `--scp-api-base-url` is
        rendered.
        """
        args = self._securityControllerContainer(
            SecurityControllerComponent(
                service_identity_authority="lumesof"
            ).buildResources(
                self._buildContext(
                    extraConfig={
                        "oci_registry.lore_host": "lore.example.test",
                        "cluster_manager_api.base_url": "https://cmgr.api.example.dev",
                    }
                )
            )
        )["args"]
        self.assertEqual(
            self._registryFlags(args), ["--lore-registry-host=lore.example.test"]
        )
        self.assertIn(
            "--cluster-manager-api-base-url=https://cmgr.api.example.dev", args
        )

    def test_neitherRegistryKeyRendersNeitherFlag(self) -> None:
        """Absent or empty keys omit both flags, in both modes."""
        for authority in ("fake", "lumesof"):
            for extraConfig in (
                {},
                {"oci_registry.lore_host": ""},
            ):
                with self.subTest(authority=authority, extraConfig=extraConfig):
                    args = self._securityControllerContainer(
                        SecurityControllerComponent(
                            service_identity_authority=authority
                        ).buildResources(self._buildContext(extraConfig=extraConfig))
                    )["args"]
                    self.assertEqual(self._registryFlags(args), [])

    def test_noImagePullConnectionsConfigMapIsRenderedInAnyMode(self) -> None:
        """`lumectl` renders no `image-pull-connections` ConfigMap (design §8.7).

        Cluster Manager writes it; the manifest builder renders only the Role's
        `get` on it. Asserted with the LORe host set, the input a ConfigMap
        render would have been built from.
        """
        for authority in ("fake", "lumesof"):
            for extraConfig in (
                {},
                {"oci_registry.lore_host": "lore.example.test"},
            ):
                with self.subTest(authority=authority, extraConfig=extraConfig):
                    resources = SecurityControllerComponent(
                        service_identity_authority=authority
                    ).buildResources(self._buildContext(extraConfig=extraConfig))
                    self.assertEqual(
                        [
                            resource
                            for resource in resources
                            if resource["kind"] == "ConfigMap"
                            and resource["metadata"]["name"]
                            == IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME
                        ],
                        [],
                    )

    def test_theThreeRegistryShapesRenderThePullGrantsOnEveryCluster(self) -> None:
        """`gcr`, `fake` with a LORe host, and `none`, side by side (plan PR 7).

        Each asserts the flags, the ClusterRole `secrets` rules, the
        control-namespace Role's rules, that no `image-pull-connections`
        ConfigMap is rendered, and the control-plane accounts'
        `imagePullSecrets`, which alone stay on the `gcr` condition.
        """
        expectedSecretRules = {
            (("",), ("secrets",), ("update",), (OPERATOR_IMAGE_PULL_SECRET_NAME,)),
            (("",), ("secrets",), ("create",), ()),
        }
        expectedRoleRules = {
            (("",), ("secrets",), ("get",), (OPERATOR_IMAGE_PULL_SECRET_NAME,)),
            (
                ("",),
                ("configmaps",),
                ("get",),
                (IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,),
            ),
        }
        for label, authority, config, expectLoreFlag, expectAccountSecrets in (
            ("gcr", "lumesof", {"oci_registry.type": "gcr"}, [], True),
            (
                "fake-lore",
                "fake",
                {
                    "oci_registry.type": "none",
                    "oci_registry.lore_host": "lore.example.test",
                },
                ["--lore-registry-host=lore.example.test"],
                False,
            ),
            ("none", "fake", {"oci_registry.type": "none"}, [], False),
        ):
            with self.subTest(cluster=label):
                ctx = self._buildContext(extraConfig=config)
                resources = SecurityControllerComponent(
                    service_identity_authority=authority
                ).buildResources(ctx)
                renderedArgs = self._securityControllerContainer(resources)["args"]
                self.assertIn(
                    f"--image-pull-secret-name={OPERATOR_IMAGE_PULL_SECRET_NAME}",
                    renderedArgs,
                )
                self.assertEqual(self._registryFlags(renderedArgs), expectLoreFlag)
                clusterRole = self._resourceByKindAndName(
                    resources,
                    kind="ClusterRole",
                    name=SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
                )
                self.assertEqual(
                    {
                        self._ruleKey(rule)
                        for rule in clusterRole["rules"]
                        if rule["resources"] == ["secrets"]
                    },
                    expectedSecretRules,
                )
                role = self._resourceByKindAndName(
                    resources,
                    kind="Role",
                    name=SECURITY_CONTROLLER_PULL_SECRET_ROLE_NAME,
                )
                self.assertEqual(
                    {self._ruleKey(rule) for rule in role["rules"]},
                    expectedRoleRules,
                )
                self.assertFalse(
                    any(
                        resource["kind"] == "ConfigMap"
                        and resource["metadata"]["name"]
                        == IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME
                        for resource in resources
                    )
                )
                account = self._resourceByKindAndName(
                    resources,
                    kind="ServiceAccount",
                    name=SECURITY_CONTROLLER_SERVICE_ACCOUNT_NAME,
                )
                executorAccount = next(
                    resource
                    for resource in ExecutorControlComponent().buildResources(ctx)
                    if resource["kind"] == "ServiceAccount"
                )
                for controlPlaneAccount in (account, executorAccount):
                    self.assertEqual(
                        controlPlaneAccount.get("imagePullSecrets"),
                        (
                            [{"name": OPERATOR_IMAGE_PULL_SECRET_NAME}]
                            if expectAccountSecrets
                            else None
                        ),
                    )

    @staticmethod
    def _registryFlags(args: list[str]) -> list[str]:
        return [
            arg
            for arg in args
            if arg.startswith(("--lore-registry-host", "--scp-api-base-url"))
        ]

    def _securityControllerContainer(self, resources: list[dict]) -> dict:
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )
        return deployment["spec"]["template"]["spec"]["containers"][0]

    def _securityControllerResources(self) -> list[dict]:
        ctx = BuildContext(
            provider=LocalProvider(),
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "sim_api.base_url": "https://sim.example.dev"},
        )
        return SecurityControllerComponent().buildResources(ctx)

    @staticmethod
    def _ruleKey(rule: dict) -> tuple:
        return (
            tuple(rule["apiGroups"]),
            tuple(rule["resources"]),
            tuple(rule["verbs"]),
            tuple(rule.get("resourceNames", ())),
        )

    def test_securityControllerAnnotationCarriesTheConfiguredBootstrapHash(self) -> None:
        # The annotation is what makes a replaced Secret reach a running pod:
        # the Secret is applied out of band, so only a changed pod template
        # forces the rollout that remounts it.
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "security_controller.bootstrap_hash": "abc123"},
        )
        annotations = self._resourceByKindAndName(
            SecurityControllerComponent().buildResources(ctx),
            kind="Deployment",
            name="security-controller",
        )["spec"]["template"]["metadata"]["annotations"]
        self.assertEqual(annotations[SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION], "abc123")

        blank = self._resourceByKindAndName(
            SecurityControllerComponent().buildResources(self._buildContext()),
            kind="Deployment",
            name="security-controller",
        )
        self.assertEqual(
            blank["spec"]["template"]["metadata"]["annotations"][
                SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION
            ],
            "",
        )

    def test_rotatedTrustMaterialChangesThePodTemplateAndRollsThePod(self) -> None:
        """Design §8.6: read-once at startup is only correct if a rotation rolls.

        `trust.py` reads `sim-anchors.pem`, the one key, once, when the process
        starts. Re-applying the ConfigMap with new anchors changes nothing a
        running pod can see -- the kubelet updates the projected file in place
        and the binary never looks again -- so an anchor rotation would be
        silently ignored until something unrelated restarted the Deployment.
        The pod-template annotation is what closes that: a changed digest is a
        changed pod template, and under `Recreate` the old process is replaced
        by one that reads the new file.

        Both halves are asserted. That different anchors yield a different
        annotation is what forces the roll; that identical anchors yield an
        identical one is what stops every re-apply of unchanged trust from
        restarting the single-writer controller for nothing.
        """
        anchorsPem = "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"

        def annotationFor(*, anchors: str) -> str:
            deployment = self._resourceByKindAndName(
                SecurityControllerComponent().buildResources(
                    self._buildContext(
                        extraConfig={
                            "security_controller.trust.sim_anchors_pem": anchors,
                        }
                    )
                ),
                kind="Deployment",
                name="security-controller",
            )
            return deployment["spec"]["template"]["metadata"]["annotations"][
                SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION
            ]

        original = annotationFor(anchors=anchorsPem)
        self.assertEqual(original, annotationFor(anchors=anchorsPem))
        self.assertNotEqual(
            original, annotationFor(anchors=anchorsPem.replace("AAAA", "BBBB"))
        )
        # And it sits beside the bootstrap hash rather than replacing it: two
        # independent reasons to roll, two annotations.
        annotations = self._resourceByKindAndName(
            SecurityControllerComponent().buildResources(
                self._buildContext(
                    extraConfig={
                        "security_controller.bootstrap_hash": "abc123",
                        "security_controller.trust.sim_anchors_pem": anchorsPem,
                    }
                )
            ),
            kind="Deployment",
            name="security-controller",
        )["spec"]["template"]["metadata"]["annotations"]
        self.assertEqual(annotations[SECURITY_CONTROLLER_TOKEN_HASH_ANNOTATION], "abc123")
        self.assertEqual(annotations[SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION], original)

    def test_theTrustHashIsTakenOverTheOneKeyThePodActuallyMounts(self) -> None:
        """The digest is of the ConfigMap's one value, not of the config keys.

        Hashing the inputs a second time instead of the rendered object is how
        a digest silently stops describing what is mounted -- the ConfigMap
        could reshape a value and the annotation would not move. Recomputed
        here from the rendered ConfigMap, which carries exactly
        `sim-anchors.pem`, and the two must agree; and it changes when the
        anchors change.
        """
        resources = SecurityControllerComponent().buildResources(
            self._buildContext(
                extraConfig={
                    "security_controller.trust.sim_anchors_pem": "ab",
                }
            )
        )
        configMap = self._resourceByKindAndName(
            resources, kind="ConfigMap", name=SECURITY_CONTROLLER_TRUST_CONFIG_MAP_NAME
        )
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="security-controller"
        )
        annotation = deployment["spec"]["template"]["metadata"]["annotations"][
            SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION
        ]

        self.assertEqual(set(configMap["data"]), {SECURITY_CONTROLLER_SIM_ANCHORS_KEY})
        value = configMap["data"][SECURITY_CONTROLLER_SIM_ANCHORS_KEY].encode("utf-8")
        expected = hashlib.sha256()
        expected.update(
            f"{SECURITY_CONTROLLER_SIM_ANCHORS_KEY}:{len(value)}:".encode("utf-8")
        )
        expected.update(value)
        self.assertEqual(annotation, expected.hexdigest())

        rotated = self._resourceByKindAndName(
            SecurityControllerComponent().buildResources(
                self._buildContext(
                    extraConfig={
                        "security_controller.trust.sim_anchors_pem": "ac",
                    }
                )
            ),
            kind="Deployment",
            name="security-controller",
        )["spec"]["template"]["metadata"]["annotations"][
            SECURITY_CONTROLLER_TRUST_HASH_ANNOTATION
        ]
        self.assertNotEqual(annotation, rotated)

    def test_securityControllerImageComesFromClusterConfig(self) -> None:
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "images.security_controller": "example.dev/security-controller:tag"},
        )
        container = self._securityControllerContainer(
            SecurityControllerComponent().buildResources(ctx)
        )
        self.assertEqual(container["image"], "example.dev/security-controller:tag")

    def test_securityControllerWaitsForItsDeploymentRollout(self) -> None:
        policy = SecurityControllerComponent().deployPolicy()
        self.assertEqual(len(policy.wait_rules), 1)
        rule = policy.wait_rules[0]
        self.assertEqual(rule.wait_type, "deployment_rollout")
        self.assertEqual(rule.resource_kind, "Deployment")
        self.assertEqual(rule.resource_name, "security-controller")
        self.assertEqual(rule.timeout_seconds, 600)
        self.assertEqual(policy.stabilization_seconds, 10)

    def test_theSuppliedSimApiBaseUrlIsUsedVerbatimInLumesofMode(self) -> None:
        """`lumesof` renders the Security Controller against the managed frontend.

        Verbatim matters: the URL is a backend address a customer supplied, and
        the last place it could be reshaped without anyone noticing is here.
        """
        builder = buildCluster(
            request=self._materializeRequest(
                service_identity_authority="lumesof",
                sim_api_base_url="https://sim.example.dev",
                token_env=_STAGING_TOKEN_ENV,
                cts_base_url="https://cts.example.dev",
            )
        )
        self.assertIn(
            "security-controller",
            [component.componentId() for component in builder.components],
        )
        self.assertNotIn(
            "fake-identity-authority",
            [component.componentId() for component in builder.components],
        )
        self.assertEqual(
            builder.config["sim_api.base_url"], "https://sim.example.dev"
        )
        # The deploying environment's token environment, narrowed to the
        # Security Controller's five variables: never the user issuer.
        self.assertEqual(
            builder.config[TOKEN_ENV_CONFIG_KEY].asEnvironment(),
            _SECURITY_CONTROLLER_STAGING_ENVIRONMENT,
        )
        self.assertEqual(
            builder.config["cts_api.base_url"], "https://cts.example.dev"
        )

    def test_theCtsBaseUrlIsRequiredInLumesofModeAndRefusedInFakeMode(self) -> None:
        """Materialization applies `resolveCtsBaseUrl` itself (SC design §8.6).

        `lumesof` mode discovers its capability keys from the CTS frontend, so
        an empty URL is a Security Controller that exits on its own flag rule;
        `fake` mode has none, so a URL there names a backend nothing will use.
        Both are refused at render time, and `fake` mode resolves to empty.
        """
        with self.assertRaises(ValueError) as raised:
            buildCluster(
                request=self._materializeRequest(
                    service_identity_authority="lumesof",
                    sim_api_base_url="https://sim.example.dev",
                    token_env=_STAGING_TOKEN_ENV,
                )
            )
        self.assertEqual(
            str(raised.exception),
            "cts_base_url is required when service_identity_authority is "
            "'lumesof': the Security Controller discovers the capability "
            "verification keys from it.",
        )

        with self.assertRaises(ValueError) as raised:
            buildCluster(
                request=self._materializeRequest(
                    service_identity_authority="fake",
                    organization_id=_TEST_ORGANIZATION_ID,
                    cts_base_url="https://cts.example.dev",
                )
            )
        self.assertEqual(
            str(raised.exception),
            "cts_base_url 'https://cts.example.dev' cannot be combined with "
            "service_identity_authority='fake', which has no Capability Token "
            "Service; the cluster admits with its fixed token.",
        )

        fakeBuilder = buildCluster(
            request=self._materializeRequest(
                service_identity_authority="fake",
                organization_id=_TEST_ORGANIZATION_ID,
            )
        )
        self.assertEqual(fakeBuilder.config["cts_api.base_url"], "")

    def test_lumesofModeRequiresEveryTokenVariable(self) -> None:
        """`lumesof` mode is told its token environment, as it is told its URL
        (unified design §4.5): none is refused naming `token_env`, and one
        missing a variable the Security Controller reads is refused naming
        that variable. Nothing is derived."""
        with self.assertRaises(ValueError) as raised:
            buildCluster(
                request=self._materializeRequest(
                    service_identity_authority="lumesof",
                    sim_api_base_url="https://sim.example.dev",
                    cts_base_url="https://cts.example.dev",
                )
            )
        self.assertIn("token_env is required", str(raised.exception))
        for name, keyword in (
            (SIM_ISSUER_ENV, "simIssuer"),
            (CTS_ISSUER_ENV, "ctsIssuer"),
            (ORDINARY_AUDIENCE_ENV, "ordinary"),
            (IDENTITY_AUDIENCE_ENV, "identity"),
            (SERVICES_AUDIENCE_ENV, "services"),
        ):
            with self.subTest(missing=name):
                keywords = dict(
                    simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
                )
                keywords[keyword] = False
                with self.assertRaises(ValueError) as raised:
                    buildCluster(
                        request=self._materializeRequest(
                            service_identity_authority="lumesof",
                            sim_api_base_url="https://sim.example.dev",
                            token_env=readTokenEnv(_STAGING_ENVIRONMENT, **keywords),
                            cts_base_url="https://cts.example.dev",
                        )
                    )
                self.assertIn(name, str(raised.exception))

    def test_lumesofModeWithNoSimApiBaseUrlIsRefused(self) -> None:
        """The one state that used to render no Security Controller at all.

        A cluster with no identity authority is not a state any more: `fake`
        resolves to the authority the framework renders, and `lumesof` has to be
        told where the managed one is. Rendering a Security Controller with an
        empty `--sim-api-base-url` would deploy a pod that answers health and
        enrolls with nothing.
        """
        with self.assertRaises(ValueError) as raised:
            buildCluster(
                request=self._materializeRequest(
                    service_identity_authority="lumesof"
                )
            )
        self.assertIn("service_identity_authority", str(raised.exception))

    def test_securityControllerOrdersAfterTheSecurityDbMigrationInThePlan(self) -> None:
        builder = ClusterBuilder(provider=LocalProvider())
        for configKey, value in _SHAPE_CONFIG.items():
            builder.setConfig(configKey, value)
        builder.setClusterMetadata(
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
        )
        builder.addComponent(NamespaceComponent())
        builder.addComponent(RuntimeConfigComponent())
        builder.addComponent(ConfigQueryExportBundleComponent())
        builder.addComponent(ConfigQueryServerComponent())
        builder.addComponent(FlowDbComponent())
        builder.addComponent(FlowDbMigrationComponent())
        builder.addComponent(FlowDbBootstrapComponent())
        builder.addComponent(SecurityDbCreateComponent())
        # Registered before the migration it depends on, on purpose: the plan
        # order must come from dependencies(), not from registration order.
        builder.addComponent(SecurityControllerComponent())
        builder.addComponent(SecurityDbMigrationComponent())
        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            deployment_plan = json.loads(
                (Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8")
            )
        step_index_by_component = {
            step["component_id"]: step["step_index"] for step in deployment_plan["steps"]
        }
        self.assertLess(
            step_index_by_component["security-db-migrate"],
            step_index_by_component["security-controller"],
        )
        self.assertLess(
            step_index_by_component["runtime-config"],
            step_index_by_component["security-controller"],
        )

    def _materializeRequest(
        self,
        *,
        sim_api_base_url: str = "",
        token_env=None,
        service_identity_authority: str = "fake",
        organization_id: str = "",
        namespace: str = "lumeflow-local",
        cts_base_url: str = "",
    ) -> MaterializeClusterManifestsRequest:
        """A request with the operator resources materialization requires."""
        return MaterializeClusterManifestsRequest(
            shape=_TEST_SHAPE,
            profile="local",
            output_dir="",
            namespace=namespace,
            sim_api_base_url=sim_api_base_url,
            token_env=token_env,
            service_identity_authority=service_identity_authority,
            organization_id=organization_id,
            cts_base_url=cts_base_url,
        )

    def _buildContext(self, *, extraConfig: dict | None = None) -> BuildContext:
        return BuildContext(
            provider=LocalProvider(),
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, **dict(extraConfig or {})},
        )

    def _loadYamlDocs(self, path: Path) -> list[dict[str, object]]:
        with path.open("r", encoding="utf-8") as stream:
            return [doc for doc in yaml.safe_load_all(stream) if doc is not None]

    def _resourceByKindAndName(
        self,
        resources: list[dict[str, object]],
        *,
        kind: str,
        name: str,
    ) -> dict[str, object]:
        for resource in resources:
            if resource.get("kind") != kind:
                continue
            metadata = resource.get("metadata", {})
            if isinstance(metadata, dict) and metadata.get("name") == name:
                return resource
        raise AssertionError(f"Missing {kind}/{name} in resource list.")


_TEST_ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"
_TEST_CLUSTER_ID = "11111111-1111-1111-1111-111111111111"


def _resourceByKindAndName(resources: list[dict], *, kind: str, name: str) -> dict:
    for resource in resources:
        metadata = resource.get("metadata", {})
        if resource.get("kind") == kind and isinstance(metadata, dict):
            if metadata.get("name") == name:
                return resource
    raise AssertionError(f"Missing {kind}/{name} in resource list.")


class FakeIdentityAuthorityComponentTests(unittest.TestCase):
    """The `fake` half of the service identity authority knob (SC design §8.7).

    Everything here goes through the real builder and the real components: the
    subject is what a cluster actually renders, and every value asserted -- the
    argv, the mount path, the Service port, the plan order -- is a contract
    with a binary or with Kubernetes that no isolated unit could check.
    """

    def test_theDefaultKnobRendersTheAuthorityTheSecurityControllerDials(self) -> None:
        resources, plan = self._materialize()

        deployment = _resourceByKindAndName(
            resources, kind="Deployment", name=FAKE_IDENTITY_AUTHORITY_COMPONENT_ID
        )
        podSpec = deployment["spec"]["template"]["spec"]
        container = podSpec["containers"][0]
        # Exactly these four flags. The binary requires three of them and
        # rejects anything it does not know, so an argv asserted loosely would
        # let a renamed flag through as a pod that exits at startup.
        self.assertEqual(
            container["args"],
            [
                f"--bind=tcp://0.0.0.0:{FAKE_IDENTITY_AUTHORITY_PORT}",
                f"--root-key-path={FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH}/"
                f"{FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE}",
                f"--cluster-id={_TEST_CLUSTER_ID}",
                f"--organization-id={_TEST_ORGANIZATION_ID}",
            ],
        )
        # The token variables the authority reads, from the fake set
        # (unified design §4.5; SC design §8.7).
        self.assertEqual(
            {
                entry["name"]: entry["value"]
                for entry in container["env"]
                if entry["name"] != "LUMESOF_LOG_LEVEL"
            },
            {
                SIM_ISSUER_ENV: FAKE_TOKEN_ENV.simIssuer,
                ORDINARY_AUDIENCE_ENV: FAKE_TOKEN_ENV.ordinaryAudience,
                SERVICES_AUDIENCE_ENV: FAKE_TOKEN_ENV.servicesAudience,
            },
        )
        self.assertEqual(deployment["spec"]["replicas"], 1)
        self.assertEqual(deployment["spec"]["strategy"], {"type": "Recreate"})
        for probe in ("readinessProbe", "livenessProbe"):
            self.assertEqual(
                container[probe]["httpGet"],
                {"path": "/healthz", "port": FAKE_IDENTITY_AUTHORITY_PORT},
            )
        # Read-only, because the pod only ever reads its two keys, and from the
        # Secret PR 20 of the workload identity plan writes.
        self.assertEqual(
            container["volumeMounts"],
            [
                {
                    "name": FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
                    "mountPath": FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH,
                    "readOnly": True,
                }
            ],
        )
        self.assertEqual(
            podSpec["volumes"][0]["secret"]["secretName"],
            FAKE_IDENTITY_AUTHORITY_KEYS_SECRET_NAME,
        )

        service = _resourceByKindAndName(
            resources, kind="Service", name=FAKE_IDENTITY_AUTHORITY_SERVICE_NAME
        )
        # `ClusterIP`, and nothing else: the authority's only client is the
        # Security Controller in the same cluster. `lumectl` used to mint every
        # job's capability token here from outside, which is why this was a
        # NodePort; it now submits the cluster's fixed token instead (§8.7), so
        # publishing an unauthenticated identity authority on every node would
        # be exposure for nobody's benefit.
        self.assertEqual(service["spec"]["type"], "ClusterIP")
        self.assertEqual(
            service["spec"]["selector"],
            {"app": FAKE_IDENTITY_AUTHORITY_COMPONENT_ID},
        )
        self.assertEqual(
            [(port["port"], port["targetPort"]) for port in service["spec"]["ports"]],
            [(FAKE_IDENTITY_AUTHORITY_PORT, FAKE_IDENTITY_AUTHORITY_PORT)],
        )
        self.assertNotIn("nodePort", service["spec"]["ports"][0])

        # The cluster reads back which authority it was deployed with; PR 20's
        # `lumectl` uses it to decide where a capability token comes from.
        runtimeConfig = _resourceByKindAndName(
            resources, kind="ConfigMap", name="lumeflow-runtime-config"
        )
        self.assertEqual(runtimeConfig["data"]["SERVICE_IDENTITY_AUTHORITY"], "fake")

        # And the Security Controller dials the Service that was just rendered,
        # qualified with the control namespace.
        securityControllerArgs = _resourceByKindAndName(
            resources, kind="Deployment", name=SECURITY_CONTROLLER_COMPONENT_ID
        )["spec"]["template"]["spec"]["containers"][0]["args"]
        self.assertIn(
            "--sim-api-base-url=http://fake-identity-authority.lumeflow-local:50077",
            securityControllerArgs,
        )
        # And mints with the one issuer and audience that authority accepts:
        # the same fake set is in both pods' environment (SIM design §5; SC
        # design §8.7).
        self.assertFalse(
            any(arg.startswith("--services-audience") for arg in securityControllerArgs)
        )

        # Ordered by the dependency, not by registration: the authority is
        # applied and rolled out before the process that enrolls against it.
        # The plan's own `dependencies` entry is asserted as well as the order,
        # because the executor waits on that list -- and because a plan can
        # order two components correctly by accident, through registration
        # order or a shared dependency, while declaring no relation at all.
        stepByComponent = {step["component_id"]: step for step in plan["steps"]}
        self.assertLess(
            stepByComponent[FAKE_IDENTITY_AUTHORITY_COMPONENT_ID]["step_index"],
            stepByComponent[SECURITY_CONTROLLER_COMPONENT_ID]["step_index"],
        )
        self.assertIn(
            FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
            stepByComponent[SECURITY_CONTROLLER_COMPONENT_ID]["dependencies"],
        )

    def test_theAuthorityIsNeverPublishedOutsideTheClusterOnAnyProvider(
        self,
    ) -> None:
        """Nothing of the fake authority is reachable from outside (§8.7).

        Asserted beside Flow Server's own Service on each provider: neither is
        published (boundary design section 13), and the authority's only
        client is the cluster's Security Controller. It serves an
        unauthenticated enrollment surface, so a node port on it would be an
        identity authority open to whoever can reach a node.
        """
        for profile, flowServerType, authorityType in (
            ("local", "ClusterIP", "ClusterIP"),
            ("gke", "ClusterIP", "ClusterIP"),
        ):
            with self.subTest(profile=profile):
                resources, _plan = self._materialize(profile=profile)
                flowService = _resourceByKindAndName(
                    resources, kind="Service", name="flow-server"
                )
                authorityService = _resourceByKindAndName(
                    resources,
                    kind="Service",
                    name=FAKE_IDENTITY_AUTHORITY_SERVICE_NAME,
                )
                self.assertEqual(flowService["spec"]["type"], flowServerType)
                self.assertEqual(authorityService["spec"]["type"], authorityType)
                self.assertNotIn(
                    "nodePort", authorityService["spec"]["ports"][0]
                )

    def test_theSecurityControllerDependsOnTheAuthorityInFakeModeOnly(self) -> None:
        """The dependency is what puts the two in order, so assert it directly.

        A plan can happen to order two components correctly through an
        unrelated shared dependency; only `dependencies()` makes it a rule.
        """
        self.assertIn(
            FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
            SecurityControllerComponent(service_identity_authority="fake").dependencies(),
        )
        self.assertNotIn(
            FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
            SecurityControllerComponent(
                service_identity_authority="lumesof"
            ).dependencies(),
        )

    def test_lumesofModeRendersNoneOfTheFakeObjects(self) -> None:
        resources, _plan = self._materialize(
            service_identity_authority="lumesof",
            sim_api_base_url="https://sim.example.dev",
            token_env=_STAGING_TOKEN_ENV,
            cts_base_url="https://cts.example.dev",
        )

        self.assertEqual(
            [
                f"{resource.get('kind')}/{resource.get('metadata', {}).get('name')}"
                for resource in resources
                if str(resource.get("metadata", {}).get("name", "")).startswith(
                    FAKE_IDENTITY_AUTHORITY_COMPONENT_ID
                )
            ],
            [],
        )
        runtimeConfig = _resourceByKindAndName(
            resources, kind="ConfigMap", name="lumeflow-runtime-config"
        )
        self.assertEqual(runtimeConfig["data"]["SERVICE_IDENTITY_AUTHORITY"], "lumesof")
        self.assertIn(
            "--sim-api-base-url=https://sim.example.dev",
            _resourceByKindAndName(
                resources, kind="Deployment", name=SECURITY_CONTROLLER_COMPONENT_ID
            )["spec"]["template"]["spec"]["containers"][0]["args"],
        )

    def test_anUnknownKnobValueIsRefusedByName(self) -> None:
        with self.assertRaises(ValueError) as raised:
            buildCluster(request=self._request(service_identity_authority="managed"))
        message = str(raised.exception)
        self.assertIn("managed", message)
        self.assertIn("fake", message)
        self.assertIn("lumesof", message)

    def test_fakeModeRefusesASuppliedSimApiBaseUrl(self) -> None:
        """The knob owns the URL, so two answers are refused rather than ranked.

        Preferring either one silently produces a cluster whose authority and
        whose Security Controller are pointed at different places.
        """
        with self.assertRaises(ValueError) as raised:
            buildCluster(
                request=self._request(sim_api_base_url="https://sim.example.dev")
            )
        self.assertIn("service_identity_authority", str(raised.exception))

        # The URL the knob itself resolves to is accepted, so a request that has
        # already been through the deploy orchestrator can still be rendered.
        buildCluster(
            request=self._request(
                sim_api_base_url="http://fake-identity-authority.lumeflow-local:50077"
            )
        )

    def test_fakeModeRefusesASuppliedTokenEnvironment(self) -> None:
        """The knob owns the token environment, by the same rule as the URL.

        The fake authority is rendered with the fake set, so a Security
        Controller rendered with anything else would enroll with a token its
        own authority refuses.
        """
        with self.assertRaises(ValueError) as raised:
            buildCluster(request=self._request(token_env=_STAGING_TOKEN_ENV))
        self.assertIn("token_env", str(raised.exception))
        self.assertIn("service_identity_authority", str(raised.exception))

        # The value the knob itself resolves to is accepted, and so is none.
        for supplied in (None, FAKE_TOKEN_ENV):
            with self.subTest(supplied=supplied):
                builder = buildCluster(request=self._request(token_env=supplied))
                self.assertEqual(builder.config[TOKEN_ENV_CONFIG_KEY], FAKE_TOKEN_ENV)

    def test_fakeModeRendersTheFakeSetOnBothPods(self) -> None:
        """The pair the whole fake path rests on: the fake authority verifies
        under the fake set's SIM issuer and services audience, and the Security
        Controller mints with them, keeping the identity audience for
        workloads (unified design §4.5; SC design §8.7)."""
        resources, _plan = self._materialize()

        def environmentOf(name: str) -> dict[str, str]:
            container = _resourceByKindAndName(resources, kind="Deployment", name=name)[
                "spec"
            ]["template"]["spec"]["containers"][0]
            return {
                entry["name"]: entry["value"]
                for entry in container["env"]
                if entry["name"] != "LUMESOF_LOG_LEVEL"
            }

        controller = environmentOf(SECURITY_CONTROLLER_COMPONENT_ID)
        authority = environmentOf(FAKE_IDENTITY_AUTHORITY_COMPONENT_ID)
        self.assertEqual(controller, FAKE_TOKEN_ENV.asEnvironment())
        self.assertEqual(
            controller,
            {
                SIM_ISSUER_ENV: "https://sim.api.fake.lumesof.dev",
                CTS_ISSUER_ENV: "https://cts.api.fake.lumesof.dev",
                ORDINARY_AUDIENCE_ENV: "fake.lumesof.dev",
                IDENTITY_AUDIENCE_ENV: "identity.fake.lumesof.dev",
                SERVICES_AUDIENCE_ENV: "services.fake.lumesof.dev",
            },
        )
        for name in (SIM_ISSUER_ENV, ORDINARY_AUDIENCE_ENV, SERVICES_AUDIENCE_ENV):
            self.assertEqual(authority[name], controller[name])
        self.assertNotIn(IDENTITY_AUDIENCE_ENV, authority)

    def _request(
        self,
        *,
        service_identity_authority: str = "fake",
        sim_api_base_url: str = "",
        token_env=None,
        output_dir: str = "",
        profile: str = "local",
        cts_base_url: str = "",
    ) -> MaterializeClusterManifestsRequest:
        return MaterializeClusterManifestsRequest(
            shape=_TEST_SHAPE,
            profile=profile,
            output_dir=output_dir,
            cluster_id=_TEST_CLUSTER_ID,
            namespace="lumeflow-local",
            service_identity_authority=service_identity_authority,
            sim_api_base_url=sim_api_base_url,
            token_env=token_env,
            organization_id=_TEST_ORGANIZATION_ID,
            cts_base_url=cts_base_url,
        )

    def _materialize(
        self,
        *,
        service_identity_authority: str = "fake",
        sim_api_base_url: str = "",
        token_env=None,
        profile: str = "local",
        cts_base_url: str = "",
    ) -> tuple[list[dict], dict]:
        """Render a whole cluster to disk and read back what a deploy applies."""
        with tempfile.TemporaryDirectory() as output_dir:
            builder = buildCluster(
                request=self._request(
                    service_identity_authority=service_identity_authority,
                    sim_api_base_url=sim_api_base_url,
                    token_env=token_env,
                    output_dir=output_dir,
                    profile=profile,
                    cts_base_url=cts_base_url,
                )
            )
            builder.materialize(output_dir=output_dir)
            with (Path(output_dir) / "manifests" / "all-resources.yaml").open(
                "r", encoding="utf-8"
            ) as stream:
                resources = [
                    doc for doc in yaml.safe_load_all(stream) if doc is not None
                ]
            plan = json.loads(
                (Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8")
            )
        return resources, plan


# The components every provider plans, in plan order. None of them is a registry
# for operator images (cluster manifest builder design §4.1).
_PLANNED_COMPONENTS = [
    "namespace",
    "control-network-policy",
    "runtime-config",
    "opnet-substrate",
    "flow-db",
    "flow-db-migrate",
    "flow-db-bootstrap",
    "security-db-create",
    "security-db-migrate",
    "fake-identity-authority",
    "security-controller",
    "kubernetes-operator-namespace",
    "kubernetes-operator-executor",
    "config-query-export-bundle",
    "config-query-server",
    "opnet-server",
    "executor-control",
    "flow-server",
    "cluster-api",
    "hpa",
]


class PlannedComponentsTests(unittest.TestCase):
    """The components every provider plans. No provider runs a registry in the
    cluster: operator images come from a registry the user runs outside it."""

    def _render(self, profile: str) -> tuple[list[dict], dict]:
        request = MaterializeClusterManifestsRequest(
            shape=_TEST_SHAPE,
            profile=profile,
            output_dir="",
            # kubeconfig needs a stateful class for `flow-db`.
            stateful_storage_class="fast-ssd" if profile == "kubeconfig" else "",
            namespace="lumeflow-local",
        )
        with tempfile.TemporaryDirectory() as output_dir:
            request = dataclasses.replace(request, output_dir=output_dir)
            resources = list(materializeClusterManifests(request=request).resources)
            plan = json.loads((Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8"))
        return resources, plan

    def test_everyProviderPlansExactlyTheseComponents(self) -> None:
        for profile in ("local", "kubeconfig", "gke"):
            with self.subTest(profile=profile):
                _, plan = self._render(profile)
                self.assertEqual([step["component_id"] for step in plan["steps"]], _PLANNED_COMPONENTS)


_CONTROL_POOL_SELECTOR = {"lumesof.dev/control-pool": "true"}

# The `durable` profile's class as GKE renders it (schema design section 4.4).
_GKE_REGIONAL_STORAGE_CLASS = {
    "apiVersion": "storage.k8s.io/v1",
    "kind": "StorageClass",
    "metadata": {
        "name": "lumesof-flow-db-regional",
        "labels": {"lumeflow.provider": "gke"},
    },
    "provisioner": "pd.csi.storage.gke.io",
    "parameters": {"type": "pd-ssd", "replication-type": "regional-pd"},
    "volumeBindingMode": "WaitForFirstConsumer",
    "allowVolumeExpansion": True,
    "reclaimPolicy": "Delete",
}


def _shapeWithFlowDbProfile(shapeName: str, flowDbProfile: str):
    """A built-in shape with its Flow DB profile replaced, read back through the loader."""
    document = json.loads(canonicalDocument(loadBuiltinShape(shapeName)))
    document["spec"]["flowDb"]["profile"] = flowDbProfile
    return loadShapeDocument(json.dumps(document), source=f"{shapeName} with a {flowDbProfile} Flow DB")


class FlowDbProfileRenderTests(unittest.TestCase):
    """Each Flow DB profile rendered through the whole cluster render.

    `materializeClusterManifests` is the path `lumectl` and Cluster Manager
    both take; the flow-db manifest and the plan are read back from disk the
    way a deploy reads them. The providers are the real ones.
    """

    def _render(self, *, profile: str, shape) -> tuple[list[dict], dict]:
        """The flow-db manifest's documents, in file order, and the plan."""
        with tempfile.TemporaryDirectory() as output_dir:
            materializeClusterManifests(
                request=MaterializeClusterManifestsRequest(
                    shape=shape,
                    profile=profile,
                    output_dir=output_dir,
                    stateful_storage_class="fast-ssd" if profile == "kubeconfig" else "",
                    namespace="lumeflow-local",
                )
            )
            manifest = Path(output_dir) / "manifests" / "components" / "flow-db.yaml"
            documents = [
                document
                for document in yaml.safe_load_all(manifest.read_text(encoding="utf-8"))
                if document
            ]
            plan = json.loads((Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8"))
        return documents, plan

    def test_durableOnGkeRendersOneReplicaOnTheRegionalClass(self) -> None:
        # The built-in `small` (durable, 25Gi per replica) as the loader reads
        # it, with no `topology_resolved_zones` (`_render` passes none), as
        # Cluster Manager's deploy steps render it.
        documents, plan = self._render(profile="gke", shape=loadBuiltinShape("small"))

        self.assertEqual(
            sorted(f"{document['kind']}/{document['metadata']['name']}" for document in documents),
            [
                "PodDisruptionBudget/flow-db-rw-pdb",
                "Service/flow-db-rw",
                "StatefulSet/flow-db-rw",
                "StorageClass/lumesof-flow-db-regional",
            ],
        )
        (storageClass,) = [document for document in documents if document["kind"] == "StorageClass"]
        self.assertEqual(storageClass, _GKE_REGIONAL_STORAGE_CLASS)

        (statefulSet,) = [document for document in documents if document["kind"] == "StatefulSet"]
        self.assertEqual(statefulSet["spec"]["replicas"], 1)
        self.assertEqual(statefulSet["metadata"]["labels"]["workload-class"], "database")
        (claim,) = statefulSet["spec"]["volumeClaimTemplates"]
        # Named by the component, so the provider's premium-rwo default for
        # `workload-class: database` does not replace it.
        self.assertEqual(claim["spec"]["storageClassName"], "lumesof-flow-db-regional")
        self.assertEqual(claim["spec"]["resources"]["requests"]["storage"], "25Gi")
        podSpec = statefulSet["spec"]["template"]["spec"]
        self.assertNotIn("affinity", podSpec)
        self.assertEqual(
            {key: podSpec["nodeSelector"][key] for key in _CONTROL_POOL_SELECTOR},
            _CONTROL_POOL_SELECTOR,
        )

        stepIds = [step["component_id"] for step in plan["steps"]]
        self.assertNotIn(CNPG_OPERATOR_COMPONENT_ID, stepIds)
        (flowDbStep,) = [step for step in plan["steps"] if step["component_id"] == "flow-db"]
        self.assertNotIn(CNPG_OPERATOR_COMPONENT_ID, flowDbStep["dependencies"])
        self.assertEqual(flowDbStep["wait_rules"][0]["wait_type"], "statefulset_rollout")

    def test_theStorageClassIsAppliedBeforeTheStatefulSetThatNamesIt(self) -> None:
        documents, _ = self._render(profile="gke", shape=_shapeWithFlowDbProfile("small", "durable"))
        kinds = [document["kind"] for document in documents]
        logging.info(f"flow-db.yaml document order: {kinds}")
        self.assertLess(kinds.index("StorageClass"), kinds.index("StatefulSet"))

    def test_durableDiffersFromSingleOnlyInTheStorageClass(self) -> None:
        durable, _ = self._render(profile="gke", shape=_shapeWithFlowDbProfile("small", "durable"))
        single, _ = self._render(profile="gke", shape=_shapeWithFlowDbProfile("small", "single"))

        (durableSet,) = [document for document in durable if document["kind"] == "StatefulSet"]
        (singleSet,) = [document for document in single if document["kind"] == "StatefulSet"]
        self.assertEqual(singleSet["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"], "premium-rwo")

        stripped = copy.deepcopy(durableSet)
        stripped["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"] = "premium-rwo"
        self.assertEqual(stripped, singleSet)
        self.assertEqual(
            [document for document in durable if document["kind"] not in ("StorageClass", "StatefulSet")],
            [document for document in single if document["kind"] != "StatefulSet"],
        )

    def test_durableIsRefusedOnLocalAndKubeconfig(self) -> None:
        for profile in ("local", "kubeconfig"):
            with self.subTest(profile=profile):
                with self.assertRaises(ValueError) as caught:
                    self._render(profile=profile, shape=_shapeWithFlowDbProfile("small", "durable"))
                logging.info(f"{profile} durable refusal: {caught.exception}")
                self.assertIn("'durable'", str(caught.exception))
                self.assertIn(f"provider {profile!r}", str(caught.exception))

    def test_durableNeedsAControlPoolInAtLeastTwoZones(self) -> None:
        # `test`'s control pool is one zone: a regional disk spans two, so the
        # render refuses rather than weakens.
        with self.assertRaises(ValueError) as caught:
            self._render(profile="gke", shape=_shapeWithFlowDbProfile("test", "durable"))
        logging.info(f"one-zone durable refusal: {caught.exception}")
        self.assertIn("'durable'", str(caught.exception))
        self.assertIn("at least two zones", str(caught.exception))
        self.assertIn("shape test has 1", str(caught.exception))

        # `small`'s three-zone control pool renders.
        documents, _ = self._render(profile="gke", shape=_shapeWithFlowDbProfile("small", "durable"))
        self.assertIn("StorageClass", [document["kind"] for document in documents])

    def test_durableIsRefusedWithThePlannedOperator(self) -> None:
        component = FlowDbComponent(ha_profile="durable", cnpg_operator_planned=True)
        with self.assertRaises(ValueError) as caught:
            component.buildResources(BuildContext(provider=GkeProvider(), config=dict(_SHAPE_CONFIG)))
        self.assertIn("'durable'", str(caught.exception))
        self.assertIn("cnpg_operator_planned", str(caught.exception))

    def test_singleAndHaRenderTheShapesStorageSizePerReplica(self) -> None:
        # `test` is single at 10Gi; `standard` is ha at 100Gi per instance.
        single, _ = self._render(profile="gke", shape=loadBuiltinShape("test"))
        (statefulSet,) = [document for document in single if document["kind"] == "StatefulSet"]
        self.assertEqual(statefulSet["spec"]["replicas"], 1)
        self.assertEqual(
            statefulSet["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"],
            "10Gi",
        )

        ha, plan = self._render(profile="gke", shape=loadBuiltinShape("standard"))
        (cluster,) = [document for document in ha if document["kind"] == "Cluster"]
        # Per instance: each of the three gets the full quantity.
        self.assertEqual(cluster["spec"]["instances"], 3)
        self.assertEqual(cluster["spec"]["storage"], {"size": "100Gi"})
        self.assertNotIn("StorageClass", [document["kind"] for document in ha])
        self.assertIn(CNPG_OPERATOR_COMPONENT_ID, [step["component_id"] for step in plan["steps"]])

    def test_aNonDefaultStorageSizeReachesEveryProfile(self) -> None:
        for flowDbProfile in ("single", "durable", "ha"):
            with self.subTest(flowDbProfile=flowDbProfile), tempfile.TemporaryDirectory() as output_dir:
                builder = ClusterBuilder(provider=GkeProvider())
                for configKey, value in _SHAPE_CONFIG.items():
                    builder.setConfig(configKey, value)
                builder.setClusterMetadata(
                    cluster_id="11111111-1111-1111-1111-111111111111",
                    cluster_name="lumeflow-gke-cluster",
                    namespace="lumeflow-local",
                )
                builder.addComponent(NamespaceComponent())
                builder.addComponent(RuntimeConfigComponent())
                builder.addComponent(FlowDbComponent(ha_profile=flowDbProfile, storage_size="25Gi"))
                builder.addComponent(ConfigQueryExportBundleComponent())
                builder.addComponent(ConfigQueryServerComponent())
                resources = list(builder.materialize(output_dir=output_dir).resources)
                if flowDbProfile == "ha":
                    (cluster,) = [resource for resource in resources if resource["kind"] == "Cluster"]
                    self.assertEqual(cluster["spec"]["storage"], {"size": "25Gi"})
                else:
                    (statefulSet,) = [resource for resource in resources if resource["kind"] == "StatefulSet"]
                    (claim,) = statefulSet["spec"]["volumeClaimTemplates"]
                    self.assertEqual(claim["spec"]["resources"]["requests"]["storage"], "25Gi")

    def test_onlyGkeHasAReplicatedStorageClass(self) -> None:
        self.assertIsNone(LocalProvider().replicatedStorageClass())
        self.assertIsNone(KubeconfigProvider(stateful_storage_class="fast-ssd").replicatedStorageClass())
        self.assertEqual(
            GkeProvider().replicatedStorageClass()["metadata"]["name"],
            "lumesof-flow-db-regional",
        )


class ShapeImagesRenderTests(unittest.TestCase):
    """Each image renders from the shape (CLUSTER_SHAPE_SCHEMA_DESIGN.md sections
    6, 7.2, 8 layer 5 and 9.4): a provider reference is bound by the local
    operator's image selection, a literal or user variable renders as written,
    every bound value must be an `ociImage`, and an extension is refused."""

    _EXTENSION = {
        "image": "registry.example/enterprise/authz:release-1",
        "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
    }
    _LITERAL_FLOW_SERVER = "registry.example/team/flow:1"
    _VARIABLE_CONFIG_QUERY = "registry.example/team/config-query:2"
    _FLOW_SERVER_OVERRIDE = "registry.example/override/flow-server@sha256:" + "a" * 64

    def _render(self, shape) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            materializeClusterManifests(
                request=MaterializeClusterManifestsRequest(
                    shape=shape, profile="local", output_dir=output_dir, namespace="lumeflow-local"
                )
            )

    def _renderLocal(self, shape, *, image_overrides=()) -> tuple[list[dict], dict]:
        """The whole local render (tag mode, tag `t1`) and the config it was built from."""
        request = MaterializeClusterManifestsRequest(
            shape=shape,
            profile="local",
            output_dir="",
            namespace="lumeflow-local",
            image_tag="t1",
            image_overrides=tuple(image_overrides),
        )
        with tempfile.TemporaryDirectory() as output_dir:
            resources = list(
                materializeClusterManifests(request=dataclasses.replace(request, output_dir=output_dir)).resources
            )
        return resources, buildCluster(request=request).config

    @staticmethod
    def _containerImage(resources: list[dict], *, kind: str, name: str, container: str) -> str:
        (workload,) = [r for r in resources if r.get("kind") == kind and r["metadata"]["name"] == name]
        (match,) = [c for c in workload["spec"]["template"]["spec"]["containers"] if c["name"] == container]
        return match["image"]

    def _edited(self, edit):
        document = json.loads(canonicalDocument(loadBuiltinShape("test")))
        edit(document)
        return loadShapeDocument(json.dumps(document), source="edited test")

    def test_everyImageRendersFromTheShapeAndAnOverrideLeavesALiteralAlone(self) -> None:
        def _edit(document: dict) -> None:
            document["spec"]["variables"] = {
                "CONFIG_QUERY_IMAGE": {"type": "ociImage", "value": self._VARIABLE_CONFIG_QUERY}
            }
            document["spec"]["images"]["flowServer"] = self._LITERAL_FLOW_SERVER
            document["spec"]["images"]["configQuery"] = "$CONFIG_QUERY_IMAGE"

        # `--image flow_server=...` is an override of the provider variable
        # `$$LUMESOF_FLOW_SERVER`, which this shape no longer names.
        resources, config = self._renderLocal(
            self._edited(_edit), image_overrides=(("flow_server", self._FLOW_SERVER_OVERRIDE),)
        )
        _, baseline = self._renderLocal(loadBuiltinShape("test"))
        logging.info("flow-server renders %s", config["images.flow_server"])

        self.assertEqual(self._LITERAL_FLOW_SERVER, config["images.flow_server"])
        self.assertEqual(
            self._LITERAL_FLOW_SERVER,
            self._containerImage(resources, kind="Deployment", name="flow-server", container="flow-server"),
        )
        self.assertEqual(self._VARIABLE_CONFIG_QUERY, config["images.config_query_server"])
        self.assertEqual(
            self._VARIABLE_CONFIG_QUERY,
            self._containerImage(
                resources, kind="Deployment", name="config-query-server", container="config-query-server"
            ),
        )
        rendered = json.dumps(resources)
        self.assertNotIn(self._FLOW_SERVER_OVERRIDE, rendered)
        # The other twelve bind exactly as the built-in shape's symbols do.
        others = [role for role in STANDARD_IMAGE_ROLES if role.role not in ("flowServer", "configQuery")]
        self.assertEqual(12, len(others))
        for role in others:
            with self.subTest(role=role.role):
                self.assertIn(role.config_key, config)
                self.assertEqual(baseline[role.config_key], config[role.config_key])

    def test_anotherRolesSymbolRendersThatRolesImage(self) -> None:
        def _edit(document: dict) -> None:
            document["spec"]["images"]["flowServer"] = "$$LUMESOF_EXECUTOR_CONTROL"

        resources, config = self._renderLocal(self._edited(_edit))

        _, baseline = self._renderLocal(loadBuiltinShape("test"))

        self.assertTrue(
            config["images.flow_server"].endswith(f"/{releaseImageByKey('executor_control').image_path}:t1"),
            config["images.flow_server"],
        )
        self.assertNotEqual(baseline["images.flow_server"], config["images.flow_server"])
        self.assertEqual(config["images.executor_control"], config["images.flow_server"])
        self.assertEqual(
            config["images.executor_control"],
            self._containerImage(resources, kind="Deployment", name="flow-server", container="flow-server"),
        )

    def test_aMalformedOverrideIsRefusedBeforeAnythingRenders(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(ShapeError) as caught:
                materializeClusterManifests(
                    request=MaterializeClusterManifestsRequest(
                        shape=loadBuiltinShape("test"),
                        profile="local",
                        output_dir=output_dir,
                        namespace="lumeflow-local",
                        image_overrides=(("flow_server", "bad ref"),),
                    )
                )
            self.assertEqual([], list(Path(output_dir).iterdir()))
        logging.info("malformed override refusal: %s", caught.exception)
        self.assertIn("spec.images.flowServer", str(caught.exception))
        self.assertIn("'bad ref' is not an ociImage", str(caught.exception))
        # The refusal names the flag and the symbol it overrode.
        self.assertIn("set by --image flow_server=bad ref for $$LUMESOF_FLOW_SERVER", str(caught.exception))
        self.assertEqual("provider binding", caught.exception.source)

    _SIDECAR_LITERAL = "registry.example/team/sidecar:literal-1"
    _SIDECAR_ALIAS = "registry.example/team/sidecar@sha256:" + "e" * 64

    def _sidecarConfig(self, shape, *, executor_sidecar_image: str) -> dict:
        return buildCluster(
            request=MaterializeClusterManifestsRequest(
                shape=shape,
                profile="local",
                output_dir="",
                namespace="lumeflow-local",
                image_tag="t1",
                executor_sidecar_image=executor_sidecar_image,
            )
        ).config

    def test_theMaterializerNeverLetsTheAliasReplaceALiteralSidecar(self) -> None:
        """Materializer-level behaviour: callers (deploy, the main binary, lumectl
        create) validate first and refuse this alias as an override no role
        takes; a render reached without that check still keeps the literal."""
        def _edit(document: dict) -> None:
            document["spec"]["images"]["braftOpnetSidecar"] = self._SIDECAR_LITERAL

        config = self._sidecarConfig(self._edited(_edit), executor_sidecar_image=self._SIDECAR_ALIAS)

        self.assertEqual(self._SIDECAR_LITERAL, config["images.braft_opnet_sidecar"])
        self.assertEqual(self._SIDECAR_LITERAL, config[kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY])

    def test_theSidecarAliasBindsTheStandardSidecarSymbol(self) -> None:
        config = self._sidecarConfig(loadBuiltinShape("test"), executor_sidecar_image=self._SIDECAR_ALIAS)

        self.assertEqual(self._SIDECAR_ALIAS, config["images.braft_opnet_sidecar"])
        self.assertEqual(self._SIDECAR_ALIAS, config[kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY])

    def test_aMalformedSidecarAliasIsRefused(self) -> None:
        with self.assertRaises(ShapeError) as caught:
            self._sidecarConfig(loadBuiltinShape("test"), executor_sidecar_image="Bad/Sidecar")

        logging.info("malformed alias refusal: %s", caught.exception)
        self.assertIn("spec.images.braftOpnetSidecar", str(caught.exception))
        self.assertIn("--executor-sidecar-image Bad/Sidecar", str(caught.exception))


    def test_anExtensionIsRefused(self) -> None:
        def _edit(document: dict) -> None:
            document["spec"]["extensions"] = {"enterprise-authz.lumesof.dev/v1": self._EXTENSION}

        with self.assertRaises(ValueError) as caught:
            self._render(self._edited(_edit))
        logging.info("extension refusal: %s", caught.exception)
        self.assertIn("enterprise-authz.lumesof.dev/v1", str(caught.exception))
        self.assertIn("no extension is recognized", str(caught.exception))

    def test_userVariablesResolveIntoTheRender(self) -> None:
        def _edit(document: dict) -> None:
            document["spec"]["variables"] = {"FLOW_CPU": {"type": "cpuQuantity", "value": "321m"}}
            document["spec"]["components"]["flowServer"]["requests"]["cpu"] = "$FLOW_CPU"

        shape = self._edited(_edit)
        with tempfile.TemporaryDirectory() as output_dir:
            resources = list(
                materializeClusterManifests(
                    request=MaterializeClusterManifestsRequest(
                        shape=shape, profile="local", output_dir=output_dir, namespace="lumeflow-local"
                    )
                ).resources
            )
        (deployment,) = [
            r for r in resources if r.get("kind") == "Deployment" and r["metadata"]["name"] == "flow-server"
        ]
        (container,) = [c for c in deployment["spec"]["template"]["spec"]["containers"] if c["name"] == "flow-server"]
        self.assertEqual(container["resources"]["requests"]["cpu"], "321m")


class ValidateImageOverridesTests(unittest.TestCase):
    """The deploy's pre-flight image check (`validateImageOverrides`), on real
    loaded shapes."""

    _REF = "registry.example/team/flow-server@sha256:" + "a" * 64

    def _literalFlowServer(self):
        document = json.loads(canonicalDocument(loadBuiltinShape("test")))
        document["spec"]["images"]["flowServer"] = "registry.example/team/flow:1"
        return loadShapeDocument(json.dumps(document), source="test with a literal flowServer")

    def test_anOverrideNoRoleTakesIsRefused(self) -> None:
        with self.assertRaises(ShapeError) as caught:
            validateImageOverrides(
                shape=self._literalFlowServer(), image_overrides=(("flow_server", self._REF),)
            )
        logging.info("untaken override refusal: %s", caught.exception)
        self.assertEqual(
            "--image flow_server: no role of shape 'test' takes $$LUMESOF_FLOW_SERVER; "
            "the override would be ignored",
            caught.exception.reason,
        )

    def test_aCloudNativePgOverrideNoRoleTakesIsRefused(self) -> None:
        # `flow_db_ha` / `cnpg_operator` are held to the rendered-key rule: a
        # literal `flowDbHa` (or `cloudNativePgOperator`) and no other role
        # naming its symbol means the override would be ignored.
        for role, key, symbol in (
            ("flowDbHa", "flow_db_ha", "LUMESOF_FLOW_DB_HA"),
            ("cloudNativePgOperator", "cnpg_operator", "LUMESOF_CLOUDNATIVE_PG_OPERATOR"),
        ):
            document = json.loads(canonicalDocument(loadBuiltinShape("standard")))
            document["spec"]["images"][role] = f"registry.example/team/{key.replace('_', '-')}:1"
            shape = loadShapeDocument(json.dumps(document), source=f"standard with a literal {role}")
            with self.subTest(key=key), self.assertRaises(ShapeError) as caught:
                validateImageOverrides(shape=shape, image_overrides=((key, f"registry.example/cm/x:1@sha256:{'c' * 64}"),))
            logging.info("untaken CloudNativePG override refusal: %s", caught.exception)
            self.assertEqual(
                f"--image {key}: no role of shape 'standard' takes $${symbol}; the override would be ignored",
                caught.exception.reason,
            )

    def test_aFlowDbHaOverrideCloudNativePgWouldRefuseIsRefused(self) -> None:
        for value in (f"registry.example/cm/postgresql@sha256:{'c' * 64}", "registry.example/cm/postgresql:latest"):
            with self.subTest(value=value), self.assertRaises(ShapeError) as caught:
                validateImageOverrides(shape=loadBuiltinShape("standard"), image_overrides=(("flow_db_ha", value),))
            logging.info("CloudNativePG image-name refusal: %s", caught.exception)
            self.assertIn(f"--image flow_db_ha={value}", caught.exception.reason)
            self.assertIn("CloudNativePG", caught.exception.reason)
        validateImageOverrides(
            shape=loadBuiltinShape("standard"),
            image_overrides=(("flow_db_ha", f"registry.example/cm/postgresql:16.14@sha256:{'c' * 64}"),),
        )

    def test_anOverrideARoleTakesAndAnUnrenderedKeyAreAccepted(self) -> None:
        validateImageOverrides(
            shape=loadBuiltinShape("test"),
            image_overrides=(("flow_server", self._REF), ("egress_probe", "busybox:1.37")),
            executor_sidecar_image="registry.example/team/sidecar:1",
        )

    def test_aMalformedOverrideOrAliasIsRefusedNamingItsFlag(self) -> None:
        for overrides, alias, flag in (
            ((("flow_server", "bad ref"),), "", "--image flow_server=bad ref"),
            ((), "Bad/Sidecar", "--executor-sidecar-image Bad/Sidecar"),
        ):
            with self.subTest(flag=flag), self.assertRaises(ShapeError) as caught:
                validateImageOverrides(
                    shape=loadBuiltinShape("test"), image_overrides=overrides, executor_sidecar_image=alias
                )
            self.assertIn(flag, str(caught.exception))
            self.assertIn("is not an ociImage", str(caught.exception))


class CnpgImageNameRuleTests(unittest.TestCase):
    """`requireCnpgImageName`, the mirror of CloudNativePG 1.30.1's
    `validateImageName`, alone and on whole renders."""

    _DIGEST = "sha256:" + "0123456789abcdef" * 4

    def test_versionTaggedImagesAreAccepted(self) -> None:
        for image in (
            f"ghcr.io/cloudnative-pg/postgresql:16.14@{self._DIGEST}",
            f"registry.example/p:16@{self._DIGEST}",
            "host:5000/p:16.14",
            "postgres:16.14-bookworm",
        ):
            with self.subTest(image=image):
                requireCnpgImageName(image)

    def test_imagesTheOperatorRefusesAreRefused(self) -> None:
        for image, reason in (
            (f"ghcr.io/cloudnative-pg/postgresql@{self._DIGEST}", "just the image sha"),
            # A registry port is not a tag.
            (f"host:5000/p@{self._DIGEST}", "just the image sha"),
            (f"registry.example/p:latest@{self._DIGEST}", "'latest'"),
            ("registry.example/p", "'latest'"),
            (f"registry.example/p:stub@{self._DIGEST}", "PostgreSQL version tag"),
            ("registry.example/p:v16", "PostgreSQL version tag"),
            ("registry.example/p:16.", "wrong PostgreSQL minor"),
        ):
            with self.subTest(image=image), self.assertRaises(ValueError) as caught:
                requireCnpgImageName(image)
            logging.info("refused %s: %s", image, caught.exception)
            self.assertIn(reason, str(caught.exception))

    def _standardWith(self, *, flow_db_ha: str, profile: str):
        document = json.loads(canonicalDocument(loadBuiltinShape("standard")))
        document["spec"]["images"]["flowDbHa"] = flow_db_ha
        document["spec"]["flowDb"]["profile"] = profile
        return loadShapeDocument(json.dumps(document), source=f"standard, {profile}, literal flowDbHa")

    def test_anHaRenderRefusesADigestOnlyFlowDbHaBeforeWritingAnything(self) -> None:
        shape = self._standardWith(flow_db_ha=f"registry.example/cm/postgresql@{self._DIGEST}", profile="ha")
        with tempfile.TemporaryDirectory() as output_dir:
            request = MaterializeClusterManifestsRequest(
                profile="gke", output_dir=output_dir, namespace="lumeflow-test", shape=shape
            )
            with self.assertRaises(ShapeError) as caught:
                materializeClusterManifests(request=request)
            written = sorted(str(path) for path in Path(output_dir).rglob("*"))
        logging.info("ha render refusal: %s", caught.exception)
        self.assertIn("spec.images.flowDbHa", str(caught.exception))
        self.assertIn("just the image sha", str(caught.exception))
        self.assertEqual([], written)

    def test_theRuleAppliesOnlyToHa(self) -> None:
        shape = self._standardWith(flow_db_ha=f"registry.example/cm/postgresql@{self._DIGEST}", profile="single")
        config = buildCluster(
            request=MaterializeClusterManifestsRequest(
                profile="gke", output_dir="", namespace="lumeflow-test", shape=shape
            )
        ).config
        self.assertEqual(f"registry.example/cm/postgresql@{self._DIGEST}", config["images.flow_db_ha"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
