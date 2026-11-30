import dataclasses
import json
import os
from pathlib import Path
import tempfile
import unittest

import yaml
from python.runfiles import Runfiles

from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.actgraph.cluster.builder import ClusterBuilder
from lumecode.actgraph.cluster.deploy_orchestration import (
    BAZEL_PUBLISH_TARGETS,
    ociImagePathForPublishTarget,
)
from lumecode.actgraph.cluster.components import (
    BraftOpnetSubstrateComponent,
    ConfigQueryExportBundleComponent,
    ControlNamespaceNetworkPolicyComponent,
    ConfigQueryServerComponent,
    ExecutorControlComponent,
    FlowDbBootstrapComponent,
    FlowDbComponent,
    FlowDbMigrationComponent,
    FlowServerComponent,
    HpaComponent,
    NamespaceComponent,
    OpnetServerComponent,
    RuntimeConfigComponent,
)
from lumecode.actgraph.cluster.components import (
    shapeResourcesConfigKey,
    DEFAULT_OPNET_DELIVERY_LEASE_MS,
    EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
    EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,
    KubernetesOperatorExecutorComponent,
    KubernetesOperatorNamespaceComponent,
    OPERATOR_DEFAULT_DENY_NETWORK_POLICY_NAME,
    OPERATOR_EGRESS_NETWORK_POLICY_NAME,
    OPERATOR_SERVICE_ACCOUNT_NAME,
    SECURITY_CONTROLLER_API_PORT,
    SECURITY_CONTROLLER_CLUSTER_ROLE_NAME,
    SECURITY_CONTROLLER_COMPONENT_ID,
)
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    applyDefaultConfig,
    buildCluster,
    buildProvider,
    materializeClusterManifests,
)
from lumecode.actgraph.cluster.models import (
    DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
    BuildContext,
    DeployRequest,
    MaterializeClusterManifestsRequest,
    SecurityControllerTrust,
)
from lumecode.actgraph.cluster.providers import GkeProvider, LocalProvider
# The Security Controller's own module, imported rather than restated: this
# suite asserts the posture the controller asks `namespace_posture` for, and a
# copy of its account name here would agree with itself forever.
from lumecode.actgraph.security_controller.workload import admission
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)
from lumecode.actgraph.cluster.cluster_shape import OpnetTiming, loadBuiltinShape
from lumecode.actgraph.cluster.shape_adjustments import adjustShapeForProvider
from lumecode.actgraph.cluster.materialize_cluster_manifests import shapeResourcesConfig

# The `test` shape's per-component resources, which a component reads from the
# cluster config (CLUSTER_SHAPES_DESIGN.md section 5).
_SHAPE_CONFIG = shapeResourcesConfig(loadBuiltinShape("test"))

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")


def _flagValue(args, flag: str) -> str:
    """The value of `flag=value` in an argv; fails the test when absent."""
    values = [arg.split("=", 1)[1] for arg in args if arg.startswith(f"{flag}=")]
    if len(values) != 1:
        raise AssertionError(f"expected exactly one {flag} in {args!r}")
    return values[0]

# The trust material of SC design section 8.6, as a cluster is created with it.
# Materialization only copies it into the `security-controller-trust`
# ConfigMap -- the orchestrator is what validates it, and
# `deploy_orchestration_test` is where that validation is tested against
# generated keys -- so a fixed, well-formed anchor is what this render suite
# needs: a real Ed25519 public key in PEM.
_TEST_SIM_ANCHORS_PEM = (
    "-----BEGIN PUBLIC KEY-----\n"
    "MCowBQYDK2VwAyEAFbeb8WUkruj6upiTILc4Q8AQtEvcm50BNVldDZSaKPE=\n"
    "-----END PUBLIC KEY-----\n"
)


# The deploy's opt-in to the substrate's and opnet-server's hibernation flags
# (`HIBERNATION_RUNTIME_FLAGS_CONFIG_KEY`), as Cluster Manager sets it.
_HIBERNATION_RUNTIME_FLAGS_ON = {"hibernation.runtime_flags": True}
# Every flag the opt-in gates: an image older than any of them exits on it.
_HIBERNATION_RUNTIME_FLAG_PREFIXES = (
    "--braft_opnet_substrate_claim_name=",
    "--opnet-substrate-replica-node-targets=",
    "--opnet-substrate-replica-count=",
    "--opnet-hibernation-port=",
)


class RuntimeServiceComponentsTests(unittest.TestCase):
    def test_braftSubstrateQuorumProfilesEmitExpectedReplicaCounts(self) -> None:
        expected_by_quorum = {"1/1": 1, "2/3": 3, "3/5": 5}
        for quorum, expected_replica_count in expected_by_quorum.items():
            with self.subTest(quorum=quorum):
                component = BraftOpnetSubstrateComponent(quorum_profile=quorum)
                resources = component.buildResources(self._buildContext())
                deployments = [
                    resource for resource in resources if resource.get("kind") == "Deployment"
                ]
                self.assertEqual(len(deployments), expected_replica_count)

    def test_braftSubstrateResolvesLogLevelFromTheRuntimeConfigMap(self) -> None:
        # This container previously pinned LUMESOF_LOG_LEVEL to a literal
        # "INFO", so a cluster deployed at DEBUG left the substrate quiet.
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext())
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        self.assertEqual(len(deployments), 3)
        for deployment in deployments:
            container = deployment["spec"]["template"]["spec"]["containers"][0]
            entry = next(e for e in container["env"] if e["name"] == "LUMESOF_LOG_LEVEL")
            self.assertNotIn("value", entry)
            ref = entry["valueFrom"]["configMapKeyRef"]
            self.assertEqual(ref["name"], "lumeflow-runtime-config")
            self.assertEqual(ref["key"], "LUMESOF_LOG_LEVEL")
            self.assertTrue(ref["optional"])

    def test_braftSubstrateCarriesNoOtlpEndpointEnv(self) -> None:
        # The substrate exported its logs to the in-cluster collector through
        # LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT, defaulted to the collector
        # Service even when the cluster configured no collector target at all.
        # The collectors are gone, so that default would point every replica at
        # a Service that does not resolve; the variable is not set, and the
        # substrate's stderr JSON sink carries INFO and WARNING instead.
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext())
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        self.assertEqual(len(deployments), 3)
        for deployment in deployments:
            container = deployment["spec"]["template"]["spec"]["containers"][0]
            envNames = [entry["name"] for entry in container["env"]]
            self.assertNotIn("LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT", envNames)
            self.assertNotIn("OTEL_EXPORTER_OTLP_ENDPOINT", envNames)
            # The log level is the only runtime-config value the Pod reads.
            self.assertEqual(envNames, ["LUMESOF_LOG_LEVEL"])

    def _substrateContainerArgs(self, resources: list) -> list:
        # Select by kind: the component emits a PersistentVolumeClaim ahead of
        # each Deployment, so positional indexing is not stable.
        deployment = next(r for r in resources if r.get("kind") == "Deployment")
        return deployment["spec"]["template"]["spec"]["containers"][0]["args"]

    def _policiedSubstrateResources(self, *, provider, extraConfig=None) -> list:
        # Through applyResourcePolicy, not buildResources: the storage shape is
        # a provider overlay, so a test reading the raw component output cannot
        # tell the two providers apart.
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        ctx = self._buildContext(provider=provider, extraConfig=extraConfig)
        return provider.applyResourcePolicy(
            component_id=component.componentId(),
            resources=list(component.buildResources(ctx)),
            ctx=ctx,
        )

    def test_braftSubstrateRaftDataIsAPerReplicaClaimOnGke(self) -> None:
        # An emptyDir is destroyed when the pod leaves the node, so every
        # reschedule cost a full snapshot transfer from the leader. GKE keeps
        # the claim: its volumes bind to pd.csi.storage.gke.io, whose
        # fsGroupPolicy is File, so the kubelet's ownership pass runs.
        resources = self._policiedSubstrateResources(provider=GkeProvider())
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        claims = [r for r in resources if r.get("kind") == "PersistentVolumeClaim"]
        self.assertEqual(len(deployments), 3)
        self.assertEqual(len(claims), 3)
        for deployment in deployments:
            name = deployment["metadata"]["name"]
            spec = deployment["spec"]
            # ReadWriteOnce is only safe here because each replica is its own
            # single-pod Deployment with Recreate; RollingUpdate would wedge.
            self.assertEqual(spec["strategy"]["type"], "Recreate")
            volumes = spec["template"]["spec"]["volumes"]
            volume = next(v for v in volumes if v["name"] == "substrate-data")
            self.assertNotIn("emptyDir", volume)
            self.assertEqual(volume["persistentVolumeClaim"]["claimName"], f"{name}-data")
        for claim in claims:
            self.assertEqual(claim["spec"]["accessModes"], ["ReadWriteOnce"])
            self.assertEqual(claim["spec"]["resources"]["requests"]["storage"], "20Gi")

    def test_braftSubstrateRaftDataIsAnEmptyDirOnLocal(self) -> None:
        # minikube's default "standard" class provisions an in-tree hostPath
        # volume: created 0755 root:root, and reported Managed: false, which is
        # what gates the kubelet's SetVolumeOwnership -- so fsGroup is never
        # applied and appuser (1001) cannot create its raft log directory.
        # kubelet creates an emptyDir 0777, which is the shape that worked
        # before the claim existed.
        resources = self._policiedSubstrateResources(provider=LocalProvider())
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        self.assertEqual(len(deployments), 3)
        self.assertEqual([r for r in resources if r.get("kind") == "PersistentVolumeClaim"], [])
        for deployment in deployments:
            pod_spec = deployment["spec"]["template"]["spec"]
            volume = next(
                v for v in pod_spec["volumes"] if v["name"] == "substrate-data"
            )
            self.assertEqual(volume["emptyDir"], {})
            self.assertNotIn("persistentVolumeClaim", volume)
            # The whole securityContext goes: fsGroup was its only field, and
            # an empty securityContext is noise in the rendered manifest.
            self.assertNotIn("securityContext", pod_spec)
            # The mount the container reads is untouched -- only its backing
            # volume changed.
            container = pod_spec["containers"][0]
            mount = next(
                m
                for m in container["volumeMounts"]
                if m["name"] == "substrate-data"
            )
            self.assertEqual(mount["mountPath"], "/var/lib/opnet-substrate")

    def test_braftSubstrateTellsEachReplicaItsClaimName(self) -> None:
        # GetReplicaStatus reports the claim the replica's raft directories
        # live on (substrate design section 5.3), so each replica is told the
        # name of the claim its own pod mounts, once the deploy turns on the
        # hibernation runtime flags.
        resources = self._policiedSubstrateResources(
            provider=GkeProvider(), extraConfig=_HIBERNATION_RUNTIME_FLAGS_ON
        )
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        claim_names = {
            r["metadata"]["name"] for r in resources if r.get("kind") == "PersistentVolumeClaim"
        }
        self.assertEqual(len(deployments), 3)
        for deployment in deployments:
            name = deployment["metadata"]["name"]
            pod_spec = deployment["spec"]["template"]["spec"]
            volume = next(v for v in pod_spec["volumes"] if v["name"] == "substrate-data")
            mounted_claim = volume["persistentVolumeClaim"]["claimName"]
            self.assertEqual(mounted_claim, f"{name}-data")
            self.assertIn(mounted_claim, claim_names)
            args = pod_spec["containers"][0]["args"]
            claim_args = [a for a in args if a.startswith("--braft_opnet_substrate_claim_name=")]
            self.assertEqual(claim_args, [f"--braft_opnet_substrate_claim_name={mounted_claim}"])

    def test_braftSubstrateTellsNoClaimNameWhereTheClaimIsAnEmptyDir(self) -> None:
        # The local overlay drops the claim, so the flag would name a claim
        # that does not exist; it goes with the claim.
        resources = self._policiedSubstrateResources(
            provider=LocalProvider(), extraConfig=_HIBERNATION_RUNTIME_FLAGS_ON
        )
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        self.assertEqual(len(deployments), 3)
        for deployment in deployments:
            args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
            self.assertEqual(
                [a for a in args if a.startswith("--braft_opnet_substrate_claim_name=")], []
            )
            # Only that flag goes.
            self.assertIn("--raft_sync_meta=true", args)

    def test_braftSubstrateLocalEmptyDirOverlayLeavesTheTlsVolumeAlone(self) -> None:
        # The overlay rewrites the claim-backed volume only. The substrate pod
        # carries a second volume when TLS is on -- the grpc-server-tls secret
        # -- and an overlay that keyed off position, or off "every volume in
        # the substrate pod", would silently delete the cert the container
        # needs to serve. _buildContext leaves TLS off, so this case has to
        # turn it on explicitly to exist at all.
        resources = self._policiedSubstrateResources(
            provider=LocalProvider(),
            extraConfig={"cluster.tls.enabled": True},
        )
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        self.assertEqual(len(deployments), 3)
        for deployment in deployments:
            pod_spec = deployment["spec"]["template"]["spec"]
            volumes_by_name = {v["name"]: v for v in pod_spec["volumes"]}
            self.assertEqual(
                sorted(volumes_by_name), ["grpc-server-tls", "substrate-data"]
            )
            # The claim-backed volume was rewritten...
            self.assertEqual(volumes_by_name["substrate-data"]["emptyDir"], {})
            # ...and the secret volume came through untouched.
            self.assertEqual(
                volumes_by_name["grpc-server-tls"]["secret"],
                {"secretName": "opnet-substrate-tls"},
            )
            self.assertNotIn("emptyDir", volumes_by_name["grpc-server-tls"])
            container = pod_spec["containers"][0]
            mounts_by_name = {m["name"]: m for m in container["volumeMounts"]}
            self.assertEqual(
                sorted(mounts_by_name), ["grpc-server-tls", "substrate-data"]
            )
            self.assertEqual(
                mounts_by_name["grpc-server-tls"]["mountPath"],
                "/etc/lumeflow/tls/server",
            )

    def test_braftSubstrateSetsFsGroupSoTheGkeClaimIsWritable(self) -> None:
        # A provisioned PVC mounts root:root, where an emptyDir was chowned to
        # the container user. Without fsGroup the container -- appuser, uid
        # 1001 in the base image -- cannot create its raft log directory, and
        # braft exits with FILE_ERROR_ACCESS_DENIED (-5) on every start.
        resources = self._policiedSubstrateResources(provider=GkeProvider())
        deployments = [r for r in resources if r.get("kind") == "Deployment"]
        self.assertEqual(len(deployments), 3)
        for deployment in deployments:
            pod_spec = deployment["spec"]["template"]["spec"]
            self.assertEqual(pod_spec["securityContext"]["fsGroup"], 1001)

    def test_braftSubstrateDiskTypeSelectsTheProviderStorageClass(self) -> None:
        gkeCtx = BuildContext(provider=GkeProvider(), namespace="lumeflow-local", config=dict(_SHAPE_CONFIG))
        claims = [
            r
            for r in BraftOpnetSubstrateComponent(quorum_profile="1/1").buildResources(gkeCtx)
            if r.get("kind") == "PersistentVolumeClaim"
        ]
        # Default tier is balanced, which on GKE is standard-rwo. pd-balanced
        # is a disk type, not a StorageClass -- naming it leaves claims Pending.
        self.assertEqual(claims[0]["spec"]["storageClassName"], "standard-rwo")

        ssdCtx = BuildContext(
            provider=GkeProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "opnet.substrate.disk_type": "ssd", "opnet.substrate.disk_size": "100Gi"},
        )
        ssdClaims = [
            r
            for r in BraftOpnetSubstrateComponent(quorum_profile="1/1").buildResources(ssdCtx)
            if r.get("kind") == "PersistentVolumeClaim"
        ]
        self.assertEqual(ssdClaims[0]["spec"]["storageClassName"], "premium-rwo")
        self.assertEqual(ssdClaims[0]["spec"]["resources"]["requests"]["storage"], "100Gi")

    def test_braftSubstrateFsyncDefaultsOffAndAlwaysSyncsMeta(self) -> None:
        # braft computes meta sync as (raft_sync || raft_sync_meta), so
        # raft_sync=false alone would stop persisting term/vote and let a node
        # vote twice in one term. raft_sync_meta must be pinned true.
        component = BraftOpnetSubstrateComponent(quorum_profile="1/1")
        args = self._substrateContainerArgs(component.buildResources(self._buildContext()))
        self.assertIn("--raft_sync=false", args)
        self.assertIn("--raft_sync_meta=true", args)

        onCtx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "opnet.substrate.fsync": True},
        )
        onArgs = self._substrateContainerArgs(component.buildResources(onCtx))
        self.assertIn("--raft_sync=true", onArgs)
        self.assertIn("--raft_sync_meta=true", onArgs)

    def test_braftSubstrateFsyncAcceptsStringConfigValues(self) -> None:
        # CLI-sourced config arrives as strings, and bool("false") is True.
        component = BraftOpnetSubstrateComponent(quorum_profile="1/1")
        for raw, expected in (("true", "true"), ("false", "false"), ("True", "true")):
            ctx = BuildContext(
                provider=LocalProvider(),
                namespace="lumeflow-local",
                config={**_SHAPE_CONFIG, "opnet.substrate.fsync": raw},
            )
            args = self._substrateContainerArgs(component.buildResources(ctx))
            self.assertIn(f"--raft_sync={expected}", args, msg=f"raw={raw!r}")

    def test_braftSubstrateMaxDeliveryAttemptsDefaultsToTenAndZeroMeansNoCap(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="1/1")
        args = self._substrateContainerArgs(component.buildResources(self._buildContext()))
        self.assertIn("--braft_opnet_state_machine_max_delivery_attempts=10", args)

        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "opnet.substrate.max_delivery_attempts": 0},
        )
        args = self._substrateContainerArgs(component.buildResources(ctx))
        self.assertIn("--braft_opnet_state_machine_max_delivery_attempts=0", args)

    def test_requestsDefaultMaxDeliveryAttemptsToClusterDefault(self) -> None:
        deployRequest = DeployRequest(
            shape=_TEST_SHAPE,
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="localhost",
        )
        self.assertEqual(
            deployRequest.substrate_max_delivery_attempts, DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS
        )
        materializeRequest = MaterializeClusterManifestsRequest(
            shape=_TEST_SHAPE,
            profile="local",
            output_dir="/tmp/does-not-matter",
        )
        self.assertEqual(
            materializeRequest.substrate_max_delivery_attempts,
            DEFAULT_SUBSTRATE_MAX_DELIVERY_ATTEMPTS,
        )

    def test_braftSubstrateMaxDeliveryAttemptsFromConfig(self) -> None:
        # CLI-sourced config arrives as strings; the request path sets an int.
        component = BraftOpnetSubstrateComponent(quorum_profile="1/1")
        for raw in ("7", 7):
            ctx = BuildContext(
                provider=LocalProvider(),
                namespace="lumeflow-local",
                config={**_SHAPE_CONFIG, "opnet.substrate.max_delivery_attempts": raw},
            )
            args = self._substrateContainerArgs(component.buildResources(ctx))
            self.assertIn(
                "--braft_opnet_state_machine_max_delivery_attempts=7", args, msg=f"raw={raw!r}"
            )

    def test_braftSubstrateMaxDeliveryAttemptsRejectsNegative(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="1/1")
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "opnet.substrate.max_delivery_attempts": -1},
        )
        with self.assertRaisesRegex(ValueError, "opnet.substrate.max_delivery_attempts"):
            component.buildResources(ctx)

    def test_braftSubstrateMaxDeliveryAttemptsRejectsNonInteger(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="1/1")
        ctx = BuildContext(
            provider=LocalProvider(),
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, "opnet.substrate.max_delivery_attempts": "abc"},
        )
        with self.assertRaises(ValueError) as caught:
            component.buildResources(ctx)
        self.assertEqual(
            str(caught.exception),
            "opnet.substrate.max_delivery_attempts must be an integer, got 'abc'",
        )

    def test_braftSubstrateExportsBraftSidecarTargets(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        exports = component.buildConfigExports(
            self._buildContext(extraConfig={"cluster.public_host": "demo.example.internal"})
        )
        export_by_key = {entry.key: entry.value for entry in exports}
        self.assertEqual(
            export_by_key["opnet.substrate.manager_target"],
            "tcp://opnet-substrate-manager:50061",
        )
        self.assertEqual(
            export_by_key["opnet.substrate.node_target"],
            "tcp://opnet-substrate-node:50062",
        )
        # The in-cluster node Service, namespace-qualified, whatever the public
        # host: nothing outside the cluster reaches the substrate (boundary
        # design section 13), and there is no failover list of outside
        # addresses to publish.
        self.assertEqual(
            export_by_key["opnet.substrate.node_control_target"],
            "tcp://opnet-substrate-node.lumeflow-local:50062",
        )
        self.assertEqual(
            export_by_key["opnet.substrate.data_plane_target"],
            "tcp://opnet-substrate-node.lumeflow-local:50062",
        )
        self.assertNotIn("opnet.substrate.data_plane_targets", export_by_key)

    def test_braftSubstrateBuildsSharedManagerAndNodeServices(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext())
        manager_service = self._resourceByKindAndName(
            resources,
            kind="Service",
            name="opnet-substrate-manager",
        )
        node_service = self._resourceByKindAndName(
            resources,
            kind="Service",
            name="opnet-substrate-node",
        )
        self.assertEqual(manager_service["spec"]["ports"][0]["port"], 50061)
        self.assertEqual(manager_service["spec"]["ports"][0]["targetPort"], "manager")
        self.assertEqual(node_service["spec"]["ports"][0]["port"], 50062)
        self.assertEqual(node_service["spec"]["ports"][0]["targetPort"], "node")

    def test_braftSubstrateUsesStableReplicaVipsWithoutOverlappingPods(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext())

        for replica_index in range(3):
            name = f"opnet-substrate-replica{replica_index}"
            service = self._resourceByKindAndName(
                resources,
                kind="Service",
                name=name,
            )
            self.assertEqual(service["spec"]["type"], "ClusterIP")
            self.assertNotIn("clusterIP", service["spec"])
            self.assertNotIn("publishNotReadyAddresses", service["spec"])

            deployment = self._resourceByKindAndName(
                resources,
                kind="Deployment",
                name=name,
            )
            self.assertEqual(deployment["spec"]["strategy"], {"type": "Recreate"})
            args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
            self.assertFalse(
                any(
                    arg.startswith(
                        "--braft_opnet_substrate_raft_listen_address="
                    )
                    for arg in args
                )
            )

    def test_braftSubstrateTlsServerRequirementsCoverSharedReplicaAndPublicEndpoints(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        requirements = component.tlsServerRequirements(self._buildContext())

        self.assertEqual(len(requirements), 1)
        requirement = requirements[0]
        self.assertEqual(requirement.component_id, "opnet-substrate")
        self.assertEqual(requirement.requirement_id, "grpc")
        self.assertEqual(requirement.secret_name, "opnet-substrate-tls")
        self.assertTrue(requirement.include_external_hosts)
        self.assertTrue(requirement.include_internal_hosts)
        self.assertEqual(
            requirement.service_names,
            (
                "opnet-substrate-manager",
                "opnet-substrate-node",
                "opnet-substrate-replica0",
                "opnet-substrate-replica1",
                "opnet-substrate-replica2",
            ),
        )

    def test_braftSubstrateRedirectGroup3IsTheBareReplicaNodeTargetsOnEveryProvider(self) -> None:
        # Group 3 used to be the public host and the replicas' NodePorts (or the
        # internal load balancers' VIPs); with no outside address left it is the
        # bare per-replica node target, whatever the public host is.
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                resources = BraftOpnetSubstrateComponent(quorum_profile="2/3").buildResources(
                    self._buildContext(provider=provider, extraConfig={"cluster.public_host": "10.0.0.5"})
                )
                deployment = self._resourceByKindAndName(
                    resources, kind="Deployment", name="opnet-substrate-replica0"
                )
                args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
                self.assertIn(
                    "--opnet_substrate_redirect_group_3_peers="
                    "tcp://opnet-substrate-replica0:50062,"
                    "tcp://opnet-substrate-replica1:50062,"
                    "tcp://opnet-substrate-replica2:50062",
                    args,
                )
                self.assertFalse(any("10.0.0.5" in arg for arg in args), args)

    def test_braftSubstrateUsesExpectedRedirectGroupsAndHints(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext(extraConfig={"cluster.public_host": "10.0.0.5"}))
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-substrate-replica0")
        args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
        redirect_group_1_peers_arg = next(
            arg for arg in args if arg.startswith("--opnet_substrate_redirect_group_1_peers=")
        )
        self.assertEqual(
            redirect_group_1_peers_arg,
            "--opnet_substrate_redirect_group_1_peers="
            "tcp://opnet-substrate-replica0:50061,"
            "tcp://opnet-substrate-replica1:50061,"
            "tcp://opnet-substrate-replica2:50061",
        )
        redirect_group_2_peers_arg = next(
            arg for arg in args if arg.startswith("--opnet_substrate_redirect_group_2_peers=")
        )
        # Group 2 is the in-cluster group and its targets are namespace-qualified.
        # A bare Service name is NXDOMAIN from the operator namespace, so a
        # sidecar redirected to a bare replica address could not dial it. A
        # qualified name also resolves from inside the control namespace, so the
        # in-namespace callers are unaffected.
        self.assertEqual(
            redirect_group_2_peers_arg,
            "--opnet_substrate_redirect_group_2_peers="
            "tcp://opnet-substrate-replica0.lumeflow-local:50062,"
            "tcp://opnet-substrate-replica1.lumeflow-local:50062,"
            "tcp://opnet-substrate-replica2.lumeflow-local:50062",
        )
        redirect_group_3_peers_arg = next(
            arg for arg in args if arg.startswith("--opnet_substrate_redirect_group_3_peers=")
        )
        self.assertEqual(
            redirect_group_3_peers_arg,
            "--opnet_substrate_redirect_group_3_peers="
            "tcp://opnet-substrate-replica0:50062,"
            "tcp://opnet-substrate-replica1:50062,"
            "tcp://opnet-substrate-replica2:50062",
        )
        # No group-3 hint is a hint of group 1 (the manager port) or group 2
        # (qualified names), so a dialed address selects one view.
        self.assertIn(
            "--opnet_substrate_redirect_group_3_hints="
            "tcp://opnet-substrate-replica0:50062,"
            "tcp://opnet-substrate-replica1:50062,"
            "tcp://opnet-substrate-replica2:50062",
            args,
        )
        redirect_group_1_hints_arg = next(
            arg for arg in args if arg.startswith("--opnet_substrate_redirect_group_1_hints=")
        )
        self.assertEqual(
            redirect_group_1_hints_arg,
            "--opnet_substrate_redirect_group_1_hints="
            "tcp://opnet-substrate-manager:50061,"
            "tcp://opnet-substrate-replica0:50061,"
            "tcp://opnet-substrate-replica1:50061,"
            "tcp://opnet-substrate-replica2:50061",
        )
        redirect_group_2_hints_arg = next(
            arg for arg in args if arg.startswith("--opnet_substrate_redirect_group_2_hints=")
        )
        # Hints are matched against the address the caller dialed, as a string.
        # Both spellings of the aggregate Service are listed because both are
        # dialed in practice: control-plane services in this namespace use the
        # bare name, an operator Pod must use the qualified one. Listing only one
        # makes the other caller's dequeue fail redirect resolution with
        # INVALID_ARGUMENT instead of being sent to the leader.
        self.assertEqual(
            redirect_group_2_hints_arg,
            "--opnet_substrate_redirect_group_2_hints="
            "tcp://opnet-substrate-node:50062,"
            "tcp://opnet-substrate-node.lumeflow-local:50062,"
            "tcp://opnet-substrate-replica0.lumeflow-local:50062,"
            "tcp://opnet-substrate-replica1.lumeflow-local:50062,"
            "tcp://opnet-substrate-replica2.lumeflow-local:50062",
        )

    def test_substrateAndOpnetServerRenderOnlyClusterIpServicesOnEveryProvider(self) -> None:
        # No NodePort, no internal or external LoadBalancer: boundary design
        # section 13. The names the retired Services had are absent too.
        for provider in (LocalProvider(), GkeProvider()):
            substrate = BraftOpnetSubstrateComponent(quorum_profile="2/3")
            for component in (substrate, OpnetServerComponent(substrate=substrate)):
                with self.subTest(provider=provider.providerId(), component=type(component).__name__):
                    context = self._buildContext(provider=provider, extraConfig={"executor.type": "kubernetes"})
                    services = [
                        resource
                        for resource in provider.applyResourcePolicy(
                            component_id=component.componentId(),
                            resources=component.buildResources(context),
                            ctx=context,
                        )
                        if resource.get("kind") == "Service"
                    ]
                    self.assertTrue(services)
                    for service in services:
                        name = service["metadata"]["name"]
                        self.assertEqual(service["spec"]["type"], "ClusterIP", name)
                        self.assertFalse(
                            any("nodePort" in port for port in service["spec"]["ports"]), name
                        )
                        self.assertFalse(name.endswith(("-internal", "-node-external")), name)

    def test_braftSubstrateOmitsDataPlaneTargetsWhenThereAreNone(self) -> None:
        # No cluster has an outside address list to publish any more: the
        # internal load balancers and the replicas' NodePorts are gone.
        #
        # The key is omitted rather than exported empty: the consumer falls back
        # to the single data-plane target when the key returns no entry, while an
        # empty list fails export-registry validation -- and that failure takes
        # the whole snapshot down rather than one key.
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                exports = component.buildConfigExports(
                    self._buildContext(
                        provider=provider,
                        extraConfig={"cluster.public_host": "192.168.49.2"},
                    )
                )
                export_keys = {entry.key for entry in exports}
                self.assertNotIn("opnet.substrate.data_plane_targets", export_keys)
                self.assertIn("opnet.substrate.data_plane_target", export_keys)

    def test_braftSubstrateEnablesDiagnosticsForLocal(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext())
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-substrate-replica0")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--opnet_substrate_enable_periodic_diagnostics=true", container["args"])
        self.assertIn(
            "--opnet_substrate_periodic_diagnostics_interval_millis=10000",
            container["args"],
        )

    def test_braftSubstrateResourcesAreTheShapesOnEveryProvider(self) -> None:
        # No provider-dependent literal: the shape's per-replica resources
        # (CLUSTER_SHAPES_DESIGN.md section 5), whatever the provider.
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                resources = BraftOpnetSubstrateComponent(quorum_profile="2/3").buildResources(
                    self._buildContext(provider=provider)
                )
                for index in range(3):
                    deployment = self._resourceByKindAndName(
                        resources, kind="Deployment", name=f"opnet-substrate-replica{index}"
                    )
                    self.assertEqual(
                        deployment["spec"]["template"]["spec"]["containers"][0]["resources"],
                        _SHAPE_CONFIG[shapeResourcesConfigKey("opnetSubstrate")],
                    )

    def test_braftSubstrateIsRefusedWithoutTheShapesResources(self) -> None:
        with self.assertRaisesRegex(ValueError, "no resources for the shape component 'opnetSubstrate'"):
            BraftOpnetSubstrateComponent(quorum_profile="1/1").buildResources(
                BuildContext(provider=LocalProvider(), namespace="lumeflow-local")
            )

    def test_braftSubstrateKeepsDiagnosticsDisabledForGke(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(self._buildContext(provider=GkeProvider()))
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-substrate-replica0")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertNotIn("--opnet_substrate_enable_periodic_diagnostics=true", container["args"])
        self.assertIn(
            "--opnet_substrate_periodic_diagnostics_interval_millis=10000",
            container["args"],
        )

    def test_braftSubstrateUsesHardZoneSpreadWhenTopologyIsResolved(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(
            self._buildContext(
                provider=GkeProvider(),
                extraConfig={
                    "topology.resolved_zones": ("us-central1-c", "us-central1-a", "us-central1-b"),
                }
            )
        )
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-substrate-replica0")
        pod_spec = deployment["spec"]["template"]["spec"]
        spread_constraints = pod_spec["topologySpreadConstraints"]
        self.assertEqual(spread_constraints[0]["topologyKey"], "topology.kubernetes.io/zone")
        self.assertEqual(spread_constraints[0]["whenUnsatisfiable"], "DoNotSchedule")
        self.assertEqual(spread_constraints[1]["topologyKey"], "kubernetes.io/hostname")
        self.assertEqual(spread_constraints[1]["whenUnsatisfiable"], "DoNotSchedule")
        allowed_zones = pod_spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][
            "nodeSelectorTerms"
        ][0]["matchExpressions"][0]["values"]
        self.assertEqual(allowed_zones, ["us-central1-a", "us-central1-b", "us-central1-c"])

    def test_braftSubstrateSpreadIsRelaxedOffGkeWhateverTheConfigSays(self) -> None:
        # The spread is the provider's: strict on GKE, relaxed elsewhere, and
        # no deploy input sets it (CLUSTER_SHAPES_DESIGN.md section 9) -- a
        # leftover `topology.zone_spread_policy` key is not read.
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(
            self._buildContext(
                provider=LocalProvider(),
                extraConfig={"topology.zone_spread_policy": "strict"},
            )
        )
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-substrate-replica0")
        pod_spec = deployment["spec"]["template"]["spec"]
        self.assertEqual(
            {constraint["whenUnsatisfiable"] for constraint in pod_spec["topologySpreadConstraints"]},
            {"ScheduleAnyway"},
        )

    def test_braftSubstrateRejectsTooFewZonesForItsQuorumOnGke(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        with self.assertRaisesRegex(ValueError, "strict zone spread cannot be satisfied"):
            component.buildResources(
                self._buildContext(
                    provider=GkeProvider(),
                    extraConfig={"topology.resolved_zones": ("us-central1-a", "us-central1-b")},
                )
            )

    def test_opnetServerComponentParityFields(self) -> None:
        component = OpnetServerComponent(substrate=BraftOpnetSubstrateComponent(quorum_profile="2/3"))
        resources = component.buildResources(self._buildContext())

        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-server")
        service = self._resourceByKindAndName(resources, kind="Service", name="opnet-server")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--bind=tcp://0.0.0.0:50052", container["args"])
        self.assertIn("--config-service-target=tcp://config-query-server:50074", container["args"])
        self.assertIn("--opnet-substrate-manager-target=$(OPNET_SUBSTRATE_MANAGER_TARGET)", container["args"])
        self.assertIn("--opnet-substrate-node-target=$(OPNET_SUBSTRATE_NODE_TARGET)", container["args"])
        self.assertIn("--opnet-substrate-raft-group-id=$(OPNET_SUBSTRATE_RAFT_GROUP_ID)", container["args"])
        self.assertEqual(service["spec"]["type"], "ClusterIP")
        self.assertNotIn("nodePort", service["spec"]["ports"][0])

    def test_theDeliveryLeaseHasOneSourceForTheServerTheOperatorsAndTheGateway(self) -> None:
        # One value, ten seconds: the OpNet server fixes it into every queue,
        # Flow Server hands it to every operator, and the gateway's sync client
        # reads the export; the substrate replicas run the election timeout the
        # server checks it against.
        context = self._buildContext()
        (configMap,) = RuntimeConfigComponent().buildResources(context)
        self.assertEqual(configMap["data"]["OPNET_DELIVERY_LEASE_MS"], "10000")
        substrate = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        opnetServer = self._resourceByKindAndName(
            OpnetServerComponent(substrate=substrate).buildResources(context), kind="Deployment", name="opnet-server"
        )["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--pending-ack-max-duration-millis=$(OPNET_DELIVERY_LEASE_MS)", opnetServer["args"])
        self.assertIn("--opnet-substrate-raft-election-timeout-millis=1000", opnetServer["args"])
        flowServer = self._resourceByKindAndName(
            FlowServerComponent().buildResources(context), kind="Deployment", name="flow-server"
        )["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--operator-delivery-lease-ms=$(OPNET_DELIVERY_LEASE_MS)", flowServer["args"])
        exports = {entry.key: entry.value for entry in substrate.buildConfigExports(context)}
        self.assertEqual(exports["opnet.substrate.delivery_lease_ms"], "10000")
        replicaArgs = [
            arg
            for resource in substrate.buildResources(context)
            if resource["kind"] == "Deployment"
            for container in resource["spec"]["template"]["spec"]["containers"]
            for arg in container.get("args", [])
        ]
        self.assertIn("--braft_opnet_substrate_raft_election_timeout_ms=1000", replicaArgs)

    def test_braftSubstrateExportsEveryVotingReplicaNodeTarget(self) -> None:
        expected_by_quorum = {
            "1/1": ["tcp://opnet-substrate-replica0:50062"],
            "2/3": [
                "tcp://opnet-substrate-replica0:50062",
                "tcp://opnet-substrate-replica1:50062",
                "tcp://opnet-substrate-replica2:50062",
            ],
        }
        for quorum, expected in expected_by_quorum.items():
            with self.subTest(quorum=quorum):
                exports = BraftOpnetSubstrateComponent(quorum_profile=quorum).buildConfigExports(
                    self._buildContext()
                )
                export_by_key = {entry.key: entry for entry in exports}
                entry = export_by_key["opnet.substrate.replica_node_targets"]
                self.assertEqual(entry.value_type, "list")
                self.assertEqual(entry.value, expected)
                self.assertEqual(
                    export_by_key["opnet.substrate.replica_count"].value, float(len(expected))
                )

    def test_opnetServerRendersEveryVotingReplicaNodeTarget(self) -> None:
        """The hibernation RPCs call each voting replica by its own Service
        (substrate design section 5.3); the targets and the count follow the
        substrate the Manager is rendered with."""
        expected_by_quorum = {
            "1/1": "tcp://opnet-substrate-replica0:50062",
            "2/3": (
                "tcp://opnet-substrate-replica0:50062,"
                "tcp://opnet-substrate-replica1:50062,"
                "tcp://opnet-substrate-replica2:50062"
            ),
        }
        for quorum, expected in expected_by_quorum.items():
            with self.subTest(quorum=quorum):
                component = OpnetServerComponent(
                    substrate=BraftOpnetSubstrateComponent(quorum_profile=quorum)
                )
                deployment = self._resourceByKindAndName(
                    component.buildResources(
                        self._buildContext(extraConfig=_HIBERNATION_RUNTIME_FLAGS_ON)
                    ),
                    kind="Deployment",
                    name="opnet-server",
                )
                args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
                self.assertIn(f"--opnet-substrate-replica-node-targets={expected}", args)
                self.assertIn(
                    f"--opnet-substrate-replica-count={len(expected.split(','))}", args
                )

    def test_renderedClusterPointsOpnetServerAtEachRenderedSubstrateReplica(self) -> None:
        """Through `buildCluster`: the Manager's per-replica targets name exactly
        the replica Services the substrate renders, on their node port, over
        TLS when the cluster requires it, and match the exported list."""
        for shape_name, replica_count in (("test", 1), ("small", 3)):
            for require_tls in (False, True):
                with self.subTest(shape=shape_name, require_tls=require_tls):
                    with tempfile.TemporaryDirectory() as output_dir:
                        # Rendered as `lumectl` and Cluster Manager render a local
                        # cluster: through the provider's adjustments (a `durable`
                        # Flow DB becomes `single`; the substrate quorum is kept).
                        materialized = buildCluster(
                            request=MaterializeClusterManifestsRequest(
                                shape=adjustShapeForProvider(
                                    providerId="local", shape=loadBuiltinShape(shape_name)
                                ).adjusted,
                                profile="local",
                                output_dir=output_dir,
                                require_tls=require_tls,
                                hibernation_runtime_flags=True,
                            )
                        ).materialize(output_dir=output_dir)
                    resources = list(materialized.resources)
                    replica_services = sorted(
                        resource
                        for resource in (
                            r["metadata"]["name"]
                            for r in resources
                            if r.get("kind") == "Service"
                            and str(r["metadata"]["name"]).startswith("opnet-substrate-replica")
                        )
                    )
                    self.assertEqual(len(replica_services), replica_count)
                    scheme = "tls" if require_tls else "tcp"
                    expected_targets = [
                        f"{scheme}://{name}:50062" for name in replica_services
                    ]
                    deployment = self._resourceByKindAndName(
                        resources, kind="Deployment", name="opnet-server"
                    )
                    args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
                    self.assertIn(
                        f"--opnet-substrate-replica-node-targets={','.join(expected_targets)}",
                        args,
                    )
                    self.assertIn(f"--opnet-substrate-replica-count={replica_count}", args)
                    export_by_key = {entry.key: entry.value for entry in materialized.exports}
                    self.assertEqual(
                        export_by_key["opnet.substrate.replica_node_targets"], expected_targets
                    )

    def test_opnetServerServesTheHibernationPortToFlowServerOnly(self) -> None:
        """The hibernation RPCs' own port on the Deployment, the Service and in
        `opnet-server-ingress`, admitting only flow-server pods to it, with the
        policy's existing rule unchanged (substrate design section 5.3)."""
        component = OpnetServerComponent(substrate=BraftOpnetSubstrateComponent(quorum_profile="2/3"))
        resources = component.buildResources(self._buildContext(extraConfig=_HIBERNATION_RUNTIME_FLAGS_ON))
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-server")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--opnet-hibernation-port=50054", container["args"])
        self.assertEqual(
            container["ports"],
            [
                {"name": "grpc", "containerPort": 50052},
                {"name": "manager", "containerPort": 50053},
                {"name": "hibernation", "containerPort": 50054},
            ],
        )
        service = self._resourceByKindAndName(resources, kind="Service", name="opnet-server")
        self.assertEqual(
            service["spec"]["ports"],
            [
                {"name": "grpc", "port": 50052, "targetPort": "grpc"},
                {"name": "manager", "port": 50053, "targetPort": "manager"},
                {"name": "hibernation", "port": 50054, "targetPort": "hibernation"},
            ],
        )

        policies = ControlNamespaceNetworkPolicyComponent().buildResources(self._buildContext())
        ingress = self._resourceByKindAndName(policies, kind="NetworkPolicy", name="opnet-server-ingress")
        self.assertEqual(ingress["spec"]["podSelector"], {"matchLabels": {"app": "opnet-server"}})
        rules = ingress["spec"]["ingress"]
        self.assertEqual(len(rules), 3)
        self.assertEqual(
            rules[2],
            {
                "from": [{"podSelector": {"matchLabels": {"app": "flow-server"}}}],
                "ports": [{"protocol": "TCP", "port": 50054}],
            },
        )

    def test_opnetServerServesTheManagerPortToTheControlPlaneOnly(self) -> None:
        """OpNet Manager's own listener (substrate design section 16): the
        flag, the container and Service port on every render (not gated like
        the hibernation flags), and `opnet-server-ingress` admitting Flow
        Server and the gateway alone to 50053, while the controller port 50052
        admits Flow Server and operator Pods and no longer the gateway."""
        component = OpnetServerComponent(substrate=BraftOpnetSubstrateComponent(quorum_profile="2/3"))
        for extraConfig in ({}, _HIBERNATION_RUNTIME_FLAGS_ON):
            with self.subTest(hibernationRuntimeFlags=bool(extraConfig)):
                resources = component.buildResources(self._buildContext(extraConfig=extraConfig))
                deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-server")
                container = deployment["spec"]["template"]["spec"]["containers"][0]
                self.assertIn("--opnet-manager-port=50053", container["args"])
                self.assertIn("--bind=tcp://0.0.0.0:50052", container["args"])
                self.assertIn({"name": "manager", "containerPort": 50053}, container["ports"])
                service = self._resourceByKindAndName(resources, kind="Service", name="opnet-server")
                self.assertIn(
                    {"name": "manager", "port": 50053, "targetPort": "manager"},
                    service["spec"]["ports"],
                )

        policies = ControlNamespaceNetworkPolicyComponent().buildResources(self._buildContext())
        ingress = self._resourceByKindAndName(policies, kind="NetworkPolicy", name="opnet-server-ingress")
        rules = ingress["spec"]["ingress"]
        rulesByPort = {rule["ports"][0]["port"]: rule for rule in rules}
        self.assertEqual(sorted(rulesByPort), [50052, 50053, 50054])
        for rule in rules:
            self.assertEqual(len(rule["ports"]), 1, rule)
        # The manager: exactly Flow Server and the gateway, no namespace
        # selector, so no operator Pod in any identity namespace.
        self.assertEqual(
            rulesByPort[50053],
            {
                "from": [
                    {"podSelector": {"matchLabels": {"app": "flow-server"}}},
                    {"podSelector": {"matchLabels": {"app": "cluster-api"}}},
                ],
                "ports": [{"protocol": "TCP", "port": 50053}],
            },
        )
        # The controller: Flow Server and the identity namespaces' operator
        # Pods; the gateway is not a controller client.
        self.assertEqual(
            rulesByPort[50052],
            {
                "from": [
                    {"podSelector": {"matchLabels": {"app": "flow-server"}}},
                    {"namespaceSelector": namespacePosture.identityNamespaceSelector()},
                ],
                "ports": [{"protocol": "TCP", "port": 50052}],
            },
        )

    def test_theControlPlaneDialsOpNetManagerOnItsOwnPort(self) -> None:
        """Flow Server (through the runtime ConfigMap's `OPNET_MANAGER_TARGET`)
        and the gateway dial `opnet-server:50053`; the gateway's egress allows
        that port and no longer the controller's 50052; the operator-facing
        target stays the controller's 50052 (substrate design section 16)."""
        for profile in ("local", "gke"):
            with self.subTest(profile=profile):
                with tempfile.TemporaryDirectory() as output_dir:
                    shape = loadBuiltinShape("small")
                    if profile == "local":
                        shape = adjustShapeForProvider(providerId="local", shape=shape).adjusted
                    materialized = buildCluster(
                        request=MaterializeClusterManifestsRequest(
                            shape=shape,
                            profile=profile,
                            output_dir=output_dir,
                        )
                    ).materialize(output_dir=output_dir)
                resources = materialized.resources
                runtimeConfig = self._resourceByKindAndName(
                    resources, kind="ConfigMap", name="lumeflow-runtime-config"
                )
                self.assertEqual(runtimeConfig["data"]["OPNET_MANAGER_TARGET"], "tcp://opnet-server:50053")
                flowServer = self._resourceByKindAndName(resources, kind="Deployment", name="flow-server")
                flowContainer = flowServer["spec"]["template"]["spec"]["containers"][0]
                self.assertIn("--opnet-manager-target=$(OPNET_MANAGER_TARGET)", flowContainer["args"])
                self.assertIn(
                    {"configMapRef": {"name": "lumeflow-runtime-config"}}, flowContainer["envFrom"]
                )
                gateway = self._resourceByKindAndName(resources, kind="StatefulSet", name="cluster-api")
                gatewayContainer = gateway["spec"]["template"]["spec"]["containers"][0]
                self.assertIn(
                    "--opnet-manager-target=tcp://opnet-server:50053", gatewayContainer["args"]
                )
                exports = {entry.key: entry.value for entry in materialized.exports}
                self.assertTrue(
                    str(exports["opnet.operator_target"]).endswith(":50052"),
                    exports["opnet.operator_target"],
                )

                egress = self._resourceByKindAndName(
                    resources, kind="NetworkPolicy", name="cluster-api-egress"
                )
                opnetRules = [
                    rule
                    for rule in egress["spec"]["egress"]
                    if {"podSelector": {"matchLabels": {"app": "opnet-server"}}} in rule.get("to", [])
                ]
                self.assertEqual(
                    opnetRules,
                    [
                        {
                            "to": [{"podSelector": {"matchLabels": {"app": "opnet-server"}}}],
                            "ports": [{"protocol": "TCP", "port": 50053}],
                        }
                    ],
                )

    def _hibernationFlagsByDeployment(self, resources) -> dict[str, list[str]]:
        found: dict[str, list[str]] = {}
        for resource in resources:
            if resource.get("kind") != "Deployment":
                continue
            for container in resource["spec"]["template"]["spec"]["containers"]:
                for arg in container.get("args", []):
                    if arg.startswith(_HIBERNATION_RUNTIME_FLAG_PREFIXES):
                        found.setdefault(resource["metadata"]["name"], []).append(arg)
        return found

    def test_aDefaultRenderHasNoHibernationRuntimeFlag(self) -> None:
        """Cluster Manager renders with its own copy of the components against
        the `stable` images, and an image older than these flags exits on them;
        so nothing renders them unless the deploy opts in -- not a default
        render, not `lumectl`'s, not `fake` mode's."""
        for profile in ("local", "gke"):
            for mode in ("fake", "lumesof"):
                with self.subTest(profile=profile, mode=mode):
                    lumesof = (
                        {
                            "service_identity_authority": "lumesof",
                            "sim_api_base_url": "https://sim.example.dev",
                            "token_env": testTokenEnv(
                                simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
                            ),
                            "cts_base_url": "https://cts.example.dev",
                            "security_controller_trust": SecurityControllerTrust(
                                sim_anchors_pem=_TEST_SIM_ANCHORS_PEM
                            ),
                        }
                        if mode == "lumesof"
                        else {}
                    )
                    with tempfile.TemporaryDirectory() as output_dir:
                        shape = loadBuiltinShape("small")
                        if profile == "local":
                            # As every local render: a `durable` Flow DB becomes
                            # `single` there.
                            shape = adjustShapeForProvider(providerId="local", shape=shape).adjusted
                        materialized = buildCluster(
                            request=MaterializeClusterManifestsRequest(
                                shape=shape,
                                profile=profile,
                                output_dir=output_dir,
                                **lumesof,
                            )
                        ).materialize(output_dir=output_dir)
                    self.assertEqual(self._hibernationFlagsByDeployment(materialized.resources), {})

    def test_theOptInRendersEveryHibernationRuntimeFlag(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            materialized = buildCluster(
                request=MaterializeClusterManifestsRequest(
                    shape=loadBuiltinShape("small"),
                    profile="gke",
                    output_dir=output_dir,
                    hibernation_runtime_flags=True,
                )
            ).materialize(output_dir=output_dir)
        found = self._hibernationFlagsByDeployment(materialized.resources)
        self.assertEqual(
            found,
            {
                **{
                    f"opnet-substrate-replica{index}": [
                        f"--braft_opnet_substrate_claim_name=opnet-substrate-replica{index}-data"
                    ]
                    for index in range(3)
                },
                "opnet-server": [
                    "--opnet-substrate-replica-node-targets="
                    "tcp://opnet-substrate-replica0:50062,tcp://opnet-substrate-replica1:50062,"
                    "tcp://opnet-substrate-replica2:50062",
                    "--opnet-substrate-replica-count=3",
                    "--opnet-hibernation-port=50054",
                ],
            },
        )

    def test_executorControlComponentParityFields(self) -> None:
        component = ExecutorControlComponent()
        resources = component.buildResources(self._buildContext())

        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="executor-control")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--bind=tcp://0.0.0.0:50071", container["args"])
        self.assertEqual(container["ports"][0]["containerPort"], 50071)

    def test_executorControlRefusesToRenderALocalExecutorType(self) -> None:
        """A manifest that cannot start must not be produced.

        `executor_control_server_main` has no `local` controller mode any more
        -- the local operator backend is an in-process development harness, not
        a cluster backend -- so rendering one produced an executor-control that
        cannot start.
        Inspecting the rendered manifest could never catch it, because the
        manifest was well formed; the failure was in the cluster. So the render
        itself refuses, and it refuses before it emits anything.
        """
        component = ExecutorControlComponent(executor_type="local")

        with self.assertRaises(ValueError) as context:
            component.buildResources(
                self._buildContext(extraConfig={"executor.type": "local"})
            )
        self.assertIn("Unsupported executor type: local", str(context.exception))
        self.assertIn("Supported executor types: kubernetes", str(context.exception))
        # The dependency graph is consulted before resources are built, so it
        # has to refuse too rather than quietly planning a step for a component
        # that cannot render.
        with self.assertRaises(ValueError):
            component.dependencies()

    def test_buildClusterRefusesALocalExecutorType(self) -> None:
        """The refusal holds through the top-level entry point, not just the component.

        `buildCluster` is what `materializeClusterManifests` calls, and
        `resolveComponentOrder` asks every component for its `dependencies()`
        before a single file is written -- so a `local` cluster raises with no
        manifest, no plan and no output directory touched. Pinned here because
        the guard lives one call away, on the component, and it would be easy to
        add a caller that never reaches it.
        """
        with self.assertRaises(ValueError) as context:
            buildCluster(
                request=MaterializeClusterManifestsRequest(
                    shape=_TEST_SHAPE,
                    profile="local",
                    output_dir="/tmp/does-not-matter",
                    executor_type="local",
                )
            ).materialize(output_dir="/tmp/does-not-matter")
        self.assertIn("Unsupported executor type: local", str(context.exception))
        self.assertIn("Supported executor types: kubernetes", str(context.exception))

    def test_executorControlRendersNoExecutorTypeFlag(self) -> None:
        """No deployable type may render `--executor-type` at all.

        The flag no longer exists on `executor_control_server_main`: Kubernetes
        is the only controller mode. The rejection above is the gate; this is
        the statement that nothing downstream of it reintroduces the flag by
        another route, which would CrashLoopBackOff on an argparse error.
        """
        component = ExecutorControlComponent(executor_type="kubernetes")
        resources = component.buildResources(
            self._buildContext(extraConfig={"executor.type": "kubernetes"})
        )
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="executor-control"
        )
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertFalse(
            any(arg.startswith("--executor-type") for arg in container["args"]),
            container["args"],
        )

    def test_tlsEnabledComponentsEmitTlsSchemesAndMountTlsMaterial(self) -> None:
        context = self._buildContext(
            provider=GkeProvider(),
            extraConfig={"cluster.tls.enabled": True},
        )

        config_query_resources = ConfigQueryServerComponent().buildResources(context)
        config_query_deployment = self._resourceByKindAndName(
            config_query_resources,
            kind="Deployment",
            name="config-query-server",
        )
        config_query_container = config_query_deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--bind=tls://0.0.0.0:50074", config_query_container["args"])
        self.assertIn("--tls-cert-path=/etc/lumeflow/tls/server/tls.crt", config_query_container["args"])
        self.assertIn("--tls-key-path=/etc/lumeflow/tls/server/tls.key", config_query_container["args"])
        self.assertIn("tcpSocket", config_query_container["readinessProbe"])
        self.assertIn("tcpSocket", config_query_container["livenessProbe"])

        opnet_resources = OpnetServerComponent(
            substrate=BraftOpnetSubstrateComponent(quorum_profile="2/3")
        ).buildResources(context)
        opnet_deployment = self._resourceByKindAndName(opnet_resources, kind="Deployment", name="opnet-server")
        opnet_container = opnet_deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--bind=tls://0.0.0.0:50052", opnet_container["args"])
        self.assertIn("--config-service-target=tls://config-query-server:50074", opnet_container["args"])
        self.assertIn("--tls-ca-cert-path=/etc/lumeflow/tls/ca/ca.crt", opnet_container["args"])
        self.assertIn("tcpSocket", opnet_container["readinessProbe"])
        self.assertIn("tcpSocket", opnet_container["livenessProbe"])
        volume_names = {
            volume["name"] for volume in opnet_deployment["spec"]["template"]["spec"].get("volumes", [])
        }
        self.assertIn("grpc-server-tls", volume_names)
        self.assertIn("grpc-ca-bundle", volume_names)
        ca_volume = next(
            volume
            for volume in opnet_deployment["spec"]["template"]["spec"].get("volumes", [])
            if volume["name"] == "grpc-ca-bundle"
        )
        self.assertEqual(ca_volume["secret"]["secretName"], "lumeflow-tls-trust")

        substrate_resources = BraftOpnetSubstrateComponent(quorum_profile="2/3").buildResources(context)
        substrate_deployment = self._resourceByKindAndName(
            substrate_resources,
            kind="Deployment",
            name="opnet-substrate-replica0",
        )
        substrate_container = substrate_deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--opnet_substrate_manager_target=tls://0.0.0.0:50061", substrate_container["args"])
        self.assertIn("--opnet_substrate_node_target=tls://0.0.0.0:50062", substrate_container["args"])
        self.assertIn(
            "--opnet_substrate_tls_cert_path=/etc/lumeflow/tls/server/tls.crt",
            substrate_container["args"],
        )
        self.assertIn(
            "--opnet_substrate_tls_key_path=/etc/lumeflow/tls/server/tls.key",
            substrate_container["args"],
        )
        self.assertIn("tcpSocket", substrate_container["readinessProbe"])
        self.assertIn("tcpSocket", substrate_container["livenessProbe"])

        flow_resources = FlowServerComponent().buildResources(
            self._buildContext(
                provider=GkeProvider(),
                extraConfig={
                    "cluster.tls.enabled": True,
                    "opnet.operator_target": "tls://opnet-server.lumeflow-local:50052",
                    "opnet.substrate.node_control_target": "tls://opnet-substrate-node.lumeflow-local:50062",
                },
            )
        )
        flow_deployment = self._resourceByKindAndName(flow_resources, kind="Deployment", name="flow-server")
        flow_container = flow_deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--bind=tls://0.0.0.0:50070", flow_container["args"])
        self.assertIn("--config-service-target=tls://config-query-server:50074", flow_container["args"])
        self.assertIn("--tls-ca-cert-path=/etc/lumeflow/tls/ca/ca.crt", flow_container["args"])
        self.assertIn("tcpSocket", flow_container["readinessProbe"])
        self.assertIn("tcpSocket", flow_container["livenessProbe"])

    def test_braftSubstrateTlsExportsAndArgsUseTlsScheme(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        context = self._buildContext(
            provider=GkeProvider(),
            extraConfig={
                "cluster.tls.enabled": True,
                "cluster.public_host": "demo.example.internal",
            },
        )
        resources = component.buildResources(context)
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="opnet-substrate-replica0")
        args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
        self.assertIn("--opnet_substrate_manager_target=tls://0.0.0.0:50061", args)
        self.assertIn("--opnet_substrate_node_target=tls://0.0.0.0:50062", args)
        self.assertTrue(
            any(
                arg.startswith("--opnet_substrate_redirect_group_3_peers=tls://opnet-substrate-replica0:50062")
                for arg in args
            )
        )

        exports = component.buildConfigExports(context)
        export_by_key = {entry.key: entry.value for entry in exports}
        self.assertEqual(export_by_key["opnet.substrate.manager_target"], "tls://opnet-substrate-manager:50061")
        self.assertEqual(export_by_key["opnet.substrate.node_target"], "tls://opnet-substrate-node:50062")
        self.assertEqual(
            export_by_key["opnet.substrate.node_control_target"],
            "tls://opnet-substrate-node.lumeflow-local:50062",
        )

    def test_flowServerComponentBuildsBraftSidecarFlags(self) -> None:
        component = FlowServerComponent()
        resources = component.buildResources(self._buildContext())

        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="flow-server")
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        self.assertNotIn("--sync-rpc-mode=dual", container["args"])
        self.assertFalse(any(arg.startswith("--bridge-replica-link=") for arg in container["args"]))

    def test_flowServerRollsOutWithRecreateSoOnlyOneProcessRuns(self) -> None:
        """Security Controller design §8.3: Flow Server is a single writer.

        Its per-job launch gate, which serializes an operator launch against
        that job's release, is in-process state. Under the default
        RollingUpdate the new pod starts before the old one exits, so for that
        window two Flow Servers hold two independent gates over the same jobs
        and neither one's release stops the other's launches. `replicas: 1`
        does not prevent it -- the surge replica is exactly what the default
        strategy adds -- so the strategy is asserted next to the replica count.

        The Deployment's `replicas` is not what decides how many Flow Servers
        run, though: `HpaComponent` renders a HorizontalPodAutoscaler targeting
        the `flow-server` Deployment, and an HPA overwrites `spec.replicas`
        whenever its bounds allow. The strategy assertion is therefore worth
        nothing on its own -- an HPA with `maxReplicas: 2` would scale a second
        Flow Server up in steady state, with no rollout involved at all. The
        HPA's bounds are asserted here, in the same test, for that reason.
        """
        for provider, extraConfig in (
            (LocalProvider(), None),
            (GkeProvider(), None),
        ):
            with self.subTest(provider=provider.providerId()):
                deployment = self._resourceByKindAndName(
                    FlowServerComponent().buildResources(
                        self._buildContext(provider=provider, extraConfig=extraConfig)
                    ),
                    kind="Deployment",
                    name="flow-server",
                )

                self.assertEqual(deployment["spec"]["replicas"], 1)
                self.assertEqual(
                    deployment["spec"]["strategy"], {"type": "Recreate"}
                )

                horizontalPodAutoscaler = self._resourceByKindAndName(
                    HpaComponent().buildResources(
                        self._buildContext(provider=provider, extraConfig=extraConfig)
                    ),
                    kind="HorizontalPodAutoscaler",
                    name="flow-server",
                )
                self.assertEqual(
                    horizontalPodAutoscaler["spec"]["scaleTargetRef"]["name"],
                    "flow-server",
                )
                self.assertEqual(horizontalPodAutoscaler["spec"]["minReplicas"], 1)
                self.assertEqual(
                    horizontalPodAutoscaler["spec"]["maxReplicas"],
                    1,
                    "the HPA, not spec.replicas, decides how many Flow Servers "
                    "run: a maxReplicas above 1 puts two launch gates over the "
                    "same jobs without any rollout",
                )

    def test_flowServerMountsTheProjectedIdentityTokenForTheExchange(self) -> None:
        """Operator design §17.3: Flow Server's pod mounts the same volume.

        Flow Server authenticates its admission calls with a Lumesof token it
        obtains from the Security Controller's exchange, and the exchange accepts
        only a projected ServiceAccount token with the `security-controller`
        audience. A wrong audience is a TokenReview that returns unauthenticated,
        which surfaces as every job admission failing rather than as a mount
        error, so the audience is asserted and not merely the volume's presence.
        """
        for provider, extraConfig in (
            (LocalProvider(), None),
            (GkeProvider(), None),
        ):
            with self.subTest(provider=provider.providerId()):
                deployment = self._resourceByKindAndName(
                    FlowServerComponent().buildResources(
                        self._buildContext(provider=provider, extraConfig=extraConfig)
                    ),
                    kind="Deployment",
                    name="flow-server",
                )
                pod_spec = deployment["spec"]["template"]["spec"]
                volume = next(
                    item
                    for item in pod_spec["volumes"]
                    if item["name"] == namespacePosture.IDENTITY_TOKEN_VOLUME_NAME
                )
                self.assertEqual(
                    volume["projected"]["sources"],
                    [
                        {
                            "serviceAccountToken": {
                                "audience": "security-controller",
                                # The Kubernetes minimum.
                                "expirationSeconds": 600,
                                "path": "token",
                            }
                        }
                    ],
                )
                container = pod_spec["containers"][0]
                mount = next(
                    item
                    for item in container["volumeMounts"]
                    if item["name"] == namespacePosture.IDENTITY_TOKEN_VOLUME_NAME
                )
                self.assertEqual(mount["mountPath"], "/var/run/lumesof/identity/")
                self.assertIs(mount["readOnly"], True)
                # The ambient Kubernetes API token setting is untouched: this is
                # an additional credential, not a relaxation.
                self.assertNotIn("automountServiceAccountToken", pod_spec)

    def test_flowServerServiceAccountOnGkeIsBoundToNoGoogleAccount(self) -> None:
        # Flow Server calls no Google API, so its ServiceAccount carries no
        # Workload Identity annotation: it keeps its name, which the Security
        # Controller admits it by, and its pull secrets.
        component = FlowServerComponent()
        resources = component.buildResources(
            self._buildContext(
                provider=GkeProvider(),
                extraConfig={"oci_registry.type": "gcr"},
            )
        )

        service_account = self._resourceByKindAndName(resources, kind="ServiceAccount", name="flow-server")
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="flow-server")
        pod_spec = deployment["spec"]["template"]["spec"]

        self.assertEqual(service_account["metadata"], {"name": "flow-server"})
        self.assertEqual(service_account["imagePullSecrets"], [{"name": "gar-pull"}])
        self.assertEqual(pod_spec["serviceAccountName"], "flow-server")
        self.assertEqual(pod_spec["imagePullSecrets"], [{"name": "gar-pull"}])

    def test_flowServerRunsUnderItsServiceAccountOnTheLocalProvider(self) -> None:
        # The Security Controller maps exactly this ServiceAccount name in the
        # control namespace to the Flow Server identity. A local Flow Server
        # that ran as `default` was refused on every SubmitJob.
        resources = FlowServerComponent().buildResources(
            self._buildContext(
                provider=LocalProvider(),
                extraConfig={"oci_registry.type": "gcr"},
            )
        )

        service_account = self._resourceByKindAndName(
            resources,
            kind="ServiceAccount",
            name=namespacePosture.FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        deployment = self._resourceByKindAndName(resources, kind="Deployment", name="flow-server")
        pod_spec = deployment["spec"]["template"]["spec"]

        self.assertEqual(namespacePosture.FLOW_SERVER_SERVICE_ACCOUNT_NAME, "flow-server")
        self.assertEqual(
            pod_spec["serviceAccountName"],
            namespacePosture.FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        )
        self.assertNotIn("annotations", service_account["metadata"])
        self.assertEqual(service_account["imagePullSecrets"], [{"name": "gar-pull"}])
        self.assertEqual(pod_spec["imagePullSecrets"], [{"name": "gar-pull"}])

    def test_flowServerServiceAccountCarriesNoPullSecretOnAPublicRegistry(self) -> None:
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                resources = FlowServerComponent().buildResources(
                    self._buildContext(
                        provider=provider,
                        extraConfig={"oci_registry.type": "none"},
                    )
                )

                service_account = self._resourceByKindAndName(
                    resources, kind="ServiceAccount", name="flow-server"
                )
                deployment = self._resourceByKindAndName(
                    resources, kind="Deployment", name="flow-server"
                )
                pod_spec = deployment["spec"]["template"]["spec"]

                self.assertNotIn("imagePullSecrets", service_account)
                self.assertNotIn("imagePullSecrets", pod_spec)
                self.assertEqual(pod_spec["serviceAccountName"], "flow-server")

    def test_flowServerAndConfigQueryServerAreClusterIpOnEveryProvider(self) -> None:
        # Boundary design section 13: neither has an address outside the
        # cluster. The retired `public_service_type` setting changes nothing.
        for provider in (LocalProvider(), GkeProvider(external_service_type="LoadBalancer")):
            with self.subTest(provider=provider.providerId()):
                context = self._buildContext(
                    provider=provider,
                    extraConfig={
                        "flow_server.public_service_type": "LoadBalancer",
                        "config_query_server.public_service_type": "LoadBalancer",
                    },
                )
                for component, name in (
                    (FlowServerComponent(), "flow-server"),
                    (ConfigQueryServerComponent(), "config-query-server"),
                ):
                    service = self._resourceByKindAndName(
                        provider.applyResourcePolicy(
                            component_id=component.componentId(),
                            resources=component.buildResources(context),
                            ctx=context,
                        ),
                        kind="Service",
                        name=name,
                    )
                    self.assertEqual(service["spec"]["type"], "ClusterIP", name)
                    self.assertNotIn("nodePort", service["spec"]["ports"][0])
                    self.assertNotIn("annotations", service["metadata"])

    def test_flowServerArgsCarryNoSidecarOtlpEndpoint(self) -> None:
        # Flow Server used to render --sidecar-otel-logs-endpoint from
        # otel.lumeflow_logs_target so the operator sidecar could export to the
        # in-cluster collector. The flag is gone from the binary, so rendering
        # it would make every flow-server Pod die in argparse; the config key it
        # was rendered from is gone with the collectors.
        context = self._buildContext()
        deployment = self._resourceByKindAndName(
            FlowServerComponent().buildResources(context),
            kind="Deployment",
            name="flow-server",
        )
        args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]

        self.assertEqual(
            [arg for arg in args if "otel" in arg],
            [],
            msg=str(args),
        )
        # The config service target is still passed: the binary still accepts
        # it, and flow-server still reads otel.operator_log_level through it.
        self.assertIn(
            "--config-service-target=tcp://config-query-server:50074",
            args,
        )

    def test_flowServerDependenciesIncludeFlowDbBootstrap(self) -> None:
        component = FlowServerComponent()
        self.assertIn("flow-db-bootstrap", component.dependencies())
        self.assertNotIn("rpc-bridge", component.dependencies())

    def test_gkeSubstrateOmitsNodeExternalServices(self) -> None:
        component = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        resources = component.buildResources(
            self._buildContext(provider=GkeProvider(), extraConfig={"executor.type": "kubernetes"})
        )
        names = {
            resource["metadata"]["name"]
            for resource in resources
            if resource.get("kind") == "Service"
        }
        self.assertNotIn("opnet-substrate-replica0-node-external", names)
        self.assertNotIn("opnet-substrate-replica1-node-external", names)
        self.assertNotIn("opnet-substrate-replica2-node-external", names)

    def test_hpaComponentGeneration(self) -> None:
        resources = HpaComponent().buildResources(self._buildContext())
        hpa_names = [
            resource["metadata"]["name"]
            for resource in resources
            if resource.get("kind") == "HorizontalPodAutoscaler"
        ]
        self.assertEqual(
            hpa_names,
            [
                "flow-server",
                "opnet-server",
                "executor-control",
            ],
        )

    def test_runtimeStackMaterializesWithParityIntents(self) -> None:
        builder = ClusterBuilder(provider=LocalProvider())
        builder.setClusterMetadata(
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
        )
        builder.addComponent(NamespaceComponent())
        builder.addComponent(RuntimeConfigComponent())
        substrate = BraftOpnetSubstrateComponent(quorum_profile="2/3")
        builder.addComponent(substrate)
        builder.addComponent(FlowDbComponent())
        builder.addComponent(FlowDbMigrationComponent())
        builder.addComponent(FlowDbBootstrapComponent())
        builder.addComponent(ConfigQueryExportBundleComponent())
        builder.addComponent(ConfigQueryServerComponent())
        builder.addComponent(OpnetServerComponent(substrate=substrate))
        # The Kubernetes executor, because it is now the only renderable one:
        # executor-control has no local controller mode to be started in, and
        # the VM executor this test used to reach for is gone. Its two legacy
        # operator components come along because `ExecutorControlComponent`
        # depends on them while the transitional bypass is in effect, and the
        # subject of this test is exactly that step ordering. It renders no
        # *identity* namespace -- the Security Controller creates one per
        # identity at admission.
        builder.addComponent(
            KubernetesOperatorNamespaceComponent(control_namespace="lumeflow-local")
        )
        builder.addComponent(
            KubernetesOperatorExecutorComponent(control_namespace="lumeflow-local")
        )
        builder.addComponent(ExecutorControlComponent(executor_type="kubernetes"))
        builder.addComponent(FlowServerComponent())
        builder.addComponent(HpaComponent())
        builder.setConfig("executor.type", "kubernetes")
        # Every component's resources come from the shape's entries in the
        # cluster config; the stack cannot materialize without them.
        for config_key, value in _SHAPE_CONFIG.items():
            builder.setConfig(config_key, value)

        with tempfile.TemporaryDirectory() as output_dir:
            builder.materialize(output_dir=output_dir)
            docs = self._loadYamlDocs(Path(output_dir) / "manifests" / "all-resources.yaml")
            self._resourceByKindAndName(docs, kind="Deployment", name="flow-server")
            self._resourceByKindAndName(docs, kind="Deployment", name="opnet-server")
            self._resourceByKindAndName(docs, kind="Deployment", name="executor-control")
            self._resourceByKindAndName(docs, kind="HorizontalPodAutoscaler", name="flow-server")
            self._resourceByKindAndName(docs, kind="HorizontalPodAutoscaler", name="executor-control")

            deployment_plan = json.loads((Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8"))
            step_index_by_component = {
                step["component_id"]: step["step_index"] for step in deployment_plan["steps"]
            }
            self.assertLess(
                step_index_by_component["config-query-export-bundle"],
                step_index_by_component["config-query-server"],
            )
            # flow-db and opnet-substrate read no Config Query value, so neither
            # waits for Config Query Server; the services that read it do.
            steps_by_component = {step["component_id"]: step for step in deployment_plan["steps"]}
            self.assertNotIn("config-query-server", steps_by_component["flow-db"]["dependencies"])
            self.assertNotIn("config-query-server", steps_by_component["opnet-substrate"]["dependencies"])
            self.assertLess(step_index_by_component["config-query-server"], step_index_by_component["opnet-server"])
            self.assertLess(step_index_by_component["config-query-server"], step_index_by_component["flow-server"])
            self.assertLess(step_index_by_component["flow-db"], step_index_by_component["flow-db-bootstrap"])
            self.assertLess(step_index_by_component["opnet-substrate"], step_index_by_component["opnet-server"])
            self.assertLess(step_index_by_component["flow-db"], step_index_by_component["opnet-server"])
            self.assertLess(step_index_by_component["flow-db"], step_index_by_component["executor-control"])
            self.assertLess(step_index_by_component["flow-db-bootstrap"], step_index_by_component["flow-server"])

    def _buildContext(
        self,
        *,
        provider: LocalProvider | GkeProvider | None = None,
        extraConfig: dict[str, object] | None = None,
    ):
        resolved_provider = provider or LocalProvider()
        config: dict[str, object] = {}
        if extraConfig:
            config.update(extraConfig)
        return BuildContext(
            provider=resolved_provider,
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace="lumeflow-local",
            config={**_SHAPE_CONFIG, **config},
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


# The exact manifests the operator namespace rendered before this PR, dumped from
# the two components at commit 93503dd6a and pasted verbatim. It is the baseline
# the refactor is diffed against: one renderer replacing two inline renderings is
# only safe if the output is unchanged, and "unchanged" has to mean a comparison
# against what actually shipped rather than against what the new renderer
# produces for itself. Held as JSON text so nothing in this repository can
# rewrite it without the diff showing every changed line.
_PRE_REFACTOR_OPERATOR_NAMESPACE_JSON = """\
[
  {
    "apiVersion": "v1",
    "kind": "Namespace",
    "metadata": {
      "name": "lumeflow-local-operators"
    }
  },
  {
    "apiVersion": "v1",
    "kind": "ServiceAccount",
    "metadata": {
      "name": "lumeflow-operator",
      "namespace": "lumeflow-local-operators"
    },
    "automountServiceAccountToken": false,
    "imagePullSecrets": [
      {
        "name": "gar-pull"
      }
    ]
  },
  {
    "apiVersion": "v1",
    "kind": "ServiceAccount",
    "metadata": {
      "name": "default",
      "namespace": "lumeflow-local-operators"
    },
    "automountServiceAccountToken": false,
    "imagePullSecrets": [
      {
        "name": "gar-pull"
      }
    ]
  },
  {
    "apiVersion": "rbac.authorization.k8s.io/v1",
    "kind": "Role",
    "metadata": {
      "name": "executor-control-operators",
      "namespace": "lumeflow-local-operators"
    },
    "rules": [
      {
        "apiGroups": [
          "apps"
        ],
        "resources": [
          "deployments"
        ],
        "verbs": [
          "create",
          "get",
          "list",
          "delete"
        ]
      },
      {
        "apiGroups": [
          ""
        ],
        "resources": [
          "pods"
        ],
        "verbs": [
          "get",
          "list"
        ]
      }
    ]
  },
  {
    "apiVersion": "rbac.authorization.k8s.io/v1",
    "kind": "RoleBinding",
    "metadata": {
      "name": "executor-control-operators",
      "namespace": "lumeflow-local-operators"
    },
    "roleRef": {
      "apiGroup": "rbac.authorization.k8s.io",
      "kind": "Role",
      "name": "executor-control-operators"
    },
    "subjects": [
      {
        "kind": "ServiceAccount",
        "name": "executor-control-kubernetes",
        "namespace": "lumeflow-local"
      }
    ]
  },
  {
    "apiVersion": "networking.k8s.io/v1",
    "kind": "NetworkPolicy",
    "metadata": {
      "name": "lumeflow-operator-default-deny",
      "namespace": "lumeflow-local-operators"
    },
    "spec": {
      "podSelector": {},
      "policyTypes": [
        "Ingress",
        "Egress"
      ]
    }
  },
  {
    "apiVersion": "networking.k8s.io/v1",
    "kind": "NetworkPolicy",
    "metadata": {
      "name": "lumeflow-operator-egress",
      "namespace": "lumeflow-local-operators"
    },
    "spec": {
      "podSelector": {
        "matchLabels": {
          "app": "lumeflow-operator"
        }
      },
      "policyTypes": [
        "Egress"
      ],
      "egress": [
        {
          "to": [
            {
              "namespaceSelector": {
                "matchLabels": {
                  "kubernetes.io/metadata.name": "kube-system"
                }
              },
              "podSelector": {
                "matchLabels": {
                  "k8s-app": "kube-dns"
                }
              }
            },
            {
              "namespaceSelector": {
                "matchLabels": {
                  "kubernetes.io/metadata.name": "kube-system"
                }
              },
              "podSelector": {
                "matchLabels": {
                  "k8s-app": "node-local-dns"
                }
              }
            }
          ],
          "ports": [
            {
              "protocol": "UDP",
              "port": 53
            },
            {
              "protocol": "TCP",
              "port": 53
            }
          ]
        },
        {
          "to": [
            {
              "namespaceSelector": {
                "matchLabels": {
                  "kubernetes.io/metadata.name": "lumeflow-local"
                }
              },
              "podSelector": {
                "matchLabels": {
                  "app": "opnet-server"
                }
              }
            }
          ],
          "ports": [
            {
              "protocol": "TCP",
              "port": 50052
            }
          ]
        },
        {
          "to": [
            {
              "namespaceSelector": {
                "matchLabels": {
                  "kubernetes.io/metadata.name": "lumeflow-local"
                }
              },
              "podSelector": {
                "matchLabels": {
                  "opnet-substrate-cluster": "opnet-substrate"
                }
              }
            }
          ],
          "ports": [
            {
              "protocol": "TCP",
              "port": 50062
            }
          ]
        },
        {
          "to": [
            {
              "ipBlock": {
                "cidr": "0.0.0.0/0",
                "except": [
                  "10.0.0.0/8",
                  "100.64.0.0/10",
                  "169.254.0.0/16",
                  "172.16.0.0/12",
                  "192.168.0.0/16"
                ]
              }
            }
          ]
        }
      ]
    }
  }
]
"""


#: What `_identityNamespaceSpec` has to be told to reproduce the manifests in
#: `_PRE_REFACTOR_OPERATOR_NAMESPACE_JSON`, which were captured before the
#: Security Controller owned these namespaces. The controller renders neither
#: of them; only the baseline comparison passes them.
_PRE_REFACTOR_SPEC_OVERRIDES = {
    "service_account_name": OPERATOR_SERVICE_ACCOUNT_NAME,
    "image_pull_secret_names": ("gar-pull",),
}


class KubernetesOperatorExecutorComponentsTests(unittest.TestCase):
    """The posture of an identity namespace, and the cluster-scoped RBAC it binds.

    The Deployment for one operator instance is deliberately *not* covered here:
    it is the executor's runtime object, built per Launch by the Kubernetes
    executor's Deployment builder and covered by that builder's tests.

    The subject is the cluster's **default identity's** namespace. Nothing in
    the manifest builder pre-creates it -- the Security Controller creates every
    identity namespace at the first admission that resolves to it (design §8.3)
    -- so these render it through `namespace_posture.renderIdentityNamespace`,
    the same function the Security Controller calls, with the same inputs
    `kubernetes_objects.async_ensureObjects` passes it.

    The legacy `<control-namespace>-operators` namespace this suite used to
    assert against is not retired at this commit: it is still where Flow Server
    places operator Pods under design §8.3's transitional bypass, which is what
    a default deploy renders while no Service Identity Manager exists, and
    `test_kubernetesStackPlacesOperatorStepsInTheOperatorNamespace` below still
    covers it. What changed is only that it is no longer *this* class's
    subject. Of the manifest-builder objects, the one this class still owns is
    the cluster-scoped executor ClusterRole, which `ExecutorControlComponent`
    renders.
    """

    _CONTROL_NAMESPACE = "lumeflow-local"
    # The cluster default of identity design §6.1, and one identity namespace
    # name in the shape operator design §8.1 fixes:
    # `<control-namespace>-id-<key>`, where the key is 20 random base32
    # characters the Security Controller drew when it first admitted the
    # principal. A literal, because that is what the renderer takes -- the name
    # is an input to it, drawn elsewhere and stored on a row this suite does not
    # have. `security_controller_interface_test` checks this shape against the
    # Security Controller's own `newIdentityNamespaceName`.
    _DEFAULT_WORKLOAD_IDENTITY = (
        "service:lumeflow-default@11111111-1111-1111-1111-111111111111-cluster.lumesof.dev"
    )
    _IDENTITY_NAMESPACE = f"{_CONTROL_NAMESPACE}-id-hq4mz7p2vd6nkrs3bwxt"
    # The address a control-namespace Pod is assumed to have. It matters that it
    # is inside the private space the public-egress rule excludes: a Pod-addressed
    # denial is only meaningful when the Pod's own IP is one the policy is
    # supposed to exclude, and an assertion made against an address the public
    # rule permits would be vacuous.
    _DEFAULT_POD_IP = "172.16.4.9"

    def test_theIdentityNamespaceIsRenderedUnderTheNameItIsGiven(
        self,
    ) -> None:
        namespace = self._resourceByKindAndName(
            self._buildOperatorNamespaceResources(),
            kind="Namespace",
            name=self._IDENTITY_NAMESPACE,
        )
        self.assertEqual(namespace["apiVersion"], "v1")
        # And it is not the retired one. A rule that happened to produce
        # `<control-namespace>-operators` again would satisfy every other
        # assertion in this suite.
        self.assertNotEqual(
            self._IDENTITY_NAMESPACE,
            kubernetesExecutor.buildOperatorNamespace(self._CONTROL_NAMESPACE),
        )
        self.assertRegex(
            self._IDENTITY_NAMESPACE,
            rf"^{self._CONTROL_NAMESPACE}-id-[a-z2-7]{{20}}$",
        )
        self.assertLessEqual(
            len(self._IDENTITY_NAMESPACE),
            namespacePosture.MAX_NAMESPACE_NAME_LENGTH,
        )

    def test_operatorServiceAccountsMountNoApiToken(self) -> None:
        resources = self._buildOperatorResources()

        for name in (admission.IDENTITY_SERVICE_ACCOUNT_NAME, "default"):
            with self.subTest(service_account=name):
                service_account = self._resourceByKindAndName(
                    resources, kind="ServiceAccount", name=name
                )
                self.assertEqual(
                    service_account["metadata"]["namespace"], self._IDENTITY_NAMESPACE
                )
                self.assertIs(service_account["automountServiceAccountToken"], False)

    def test_refactorChangesTheOperatorNamespaceOnlyWhereItWasDesignedTo(self) -> None:
        """The one test that says the refactor moved no policy by accident.

        Everything the operator namespace renders now comes from
        `namespace_posture.renderIdentityNamespace`. Four differences from the
        pre-refactor manifests are designed, each undone here explicitly before
        the comparison:

        1. the executor `Role` became a cluster-scoped `ClusterRole` plus a
           `RoleBinding` that references it (design §17.4), and that role later
           gained `create` on Secrets for the node bind token (§10.6);
        2. the §9.3 allowance-4 egress rule to the Security Controller's exchange
           port was added (§17.5 row 6);
        3. the Namespace carries the identity-namespace label and the service
           principal annotation of §17.2, which is what makes the Security
           Controller's ingress policy and the operator anti-affinity terms able
           to select it.

        Anything else -- a reordered rule, a dropped `imagePullSecrets`, a
        selector that lost a label -- fails the comparison.
        """
        rendered = self._buildOperatorNamespaceResources(
            **_PRE_REFACTOR_SPEC_OVERRIDES
        ) + self._buildOperatorResources(**_PRE_REFACTOR_SPEC_OVERRIDES)

        self.assertEqual(
            self._byKindAndName(self._undoDesignedDifferences(rendered)),
            self._byKindAndName(self._preRefactorBaseline()),
        )

    def test_theSameRefactorHoldsOnAPublicRegistryWithNoPullSecrets(self) -> None:
        # The baseline above is the `gcr` branch, which puts `imagePullSecrets`
        # on both ServiceAccounts. On any other registry they are absent, and
        # that is the only difference -- a namespace that lost the secrets on a
        # private registry renders operator Pods stuck in ImagePullBackOff, and a
        # namespace that gained them on a public one names a Secret that does not
        # exist.
        overrides = dict(_PRE_REFACTOR_SPEC_OVERRIDES, image_pull_secret_names=())
        rendered = self._buildOperatorNamespaceResources(
            **overrides
        ) + self._buildOperatorResources(**overrides)
        expected = self._byKindAndName(self._preRefactorBaseline())
        for key in (
            ("ServiceAccount", OPERATOR_SERVICE_ACCOUNT_NAME),
            ("ServiceAccount", "default"),
        ):
            self.assertEqual(expected[key].pop("imagePullSecrets"), [{"name": "gar-pull"}])
        self.assertEqual(
            self._byKindAndName(self._undoDesignedDifferences(rendered)), expected
        )

    def test_theOperatorNamespaceIsMarkedAsAnIdentityNamespace(self) -> None:
        namespace = self._resourceByKindAndName(
            self._buildOperatorNamespaceResources(),
            kind="Namespace",
            name=self._IDENTITY_NAMESPACE,
        )
        self.assertEqual(
            namespace["metadata"]["labels"],
            {namespacePosture.IDENTITY_NAMESPACE_LABEL_KEY: "true"},
        )
        # The full principal, which is far longer than a DNS label and is the
        # only place the namespace name's hash can be read back from.
        self.assertEqual(
            namespace["metadata"]["annotations"],
            {
                namespacePosture.SERVICE_PRINCIPAL_ANNOTATION_KEY: (
                    self._DEFAULT_WORKLOAD_IDENTITY
                )
            },
        )

    def test_twoIdentityNamespacesDifferOnlyInNamesLabelsAndPrincipal(self) -> None:
        """The property that makes this a renderer rather than a template.

        The Security Controller creates one namespace per workload identity from
        this function. If any policy varied with the principal, an identity would
        silently get a posture nobody reviewed.
        """
        alpha = namespacePosture.renderIdentityNamespace(
            namespacePosture.IdentityNamespaceSpec(
                namespace_name="lumeflow-local-id-aaaaaaaaaaaaaaaa",
                control_namespace=self._CONTROL_NAMESPACE,
                service_principal="alpha@lumesof.dev",
            )
        )
        beta = namespacePosture.renderIdentityNamespace(
            namespacePosture.IdentityNamespaceSpec(
                namespace_name="lumeflow-local-id-bbbbbbbbbbbbbbbb",
                control_namespace=self._CONTROL_NAMESPACE,
                service_principal="beta@lumesof.dev",
            )
        )
        self.assertEqual(
            [resource["kind"] for resource in alpha],
            [
                "Namespace",
                "ServiceAccount",
                "ServiceAccount",
                "RoleBinding",
                "NetworkPolicy",
                "NetworkPolicy",
            ],
        )
        substituted = json.loads(
            json.dumps(beta)
            .replace("lumeflow-local-id-bbbbbbbbbbbbbbbb", "lumeflow-local-id-aaaaaaaaaaaaaaaa")
            .replace("beta@lumesof.dev", "alpha@lumesof.dev")
        )
        self.assertEqual(substituted, alpha)
        # And the policies specifically, with no substitution at all beyond the
        # namespace they are written into.
        for alpha_policy, beta_policy in zip(
            [item for item in alpha if item["kind"] == "NetworkPolicy"],
            [item for item in beta if item["kind"] == "NetworkPolicy"],
        ):
            self.assertNotEqual(
                alpha_policy["metadata"]["namespace"],
                beta_policy["metadata"]["namespace"],
            )
            self.assertEqual(alpha_policy["spec"], beta_policy["spec"])

    def test_operatorEgressAllowsTheSecurityControllerExchangeAndNothingElseOnIt(
        self,
    ) -> None:
        # §9.3 allowance 4 / §17.5 row 6: the one destination an operator dials
        # for a credential rather than for data.
        egress = self._egressRules(provider=LocalProvider())
        self.assertTrue(
            self._isAllowed(
                egress,
                namespace=self._CONTROL_NAMESPACE,
                pod_labels={"app": "security-controller"},
                port=SECURITY_CONTROLLER_API_PORT,
            )
        )
        # Not the health port of Security Controller design §8.4, and not another
        # control-namespace pod that happens to listen on the exchange port.
        self.assertFalse(
            self._isAllowed(
                egress,
                namespace=self._CONTROL_NAMESPACE,
                pod_labels={"app": "security-controller"},
                port=50075,
            )
        )
        self.assertFalse(
            self._isAllowed(
                egress,
                namespace=self._CONTROL_NAMESPACE,
                pod_labels={"app": "flow-server"},
                port=SECURITY_CONTROLLER_API_PORT,
            )
        )

    def test_executorControlRoleGrantsOnlyTheVerbsTheExecutorUses(self) -> None:
        # One ClusterRole now (design §17.4), rendered once by the namespace
        # component and bound with a RoleBinding in each identity namespace. The
        # permissions are the namespaced Role's it replaced, plus `create` on
        # Secrets for the node bind token (§10.6) and no other Secret verb.
        resources = self._buildOperatorNamespaceResources()

        role = self._resourceByKindAndName(
            resources, kind="ClusterRole", name=EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
        )
        self.assertEqual(role["apiVersion"], "rbac.authorization.k8s.io/v1")
        self.assertNotIn("namespace", role["metadata"])
        verbs_by_resource = {
            (tuple(rule["apiGroups"]), tuple(rule["resources"])): tuple(rule["verbs"])
            for rule in role["rules"]
        }
        self.assertEqual(
            verbs_by_resource,
            {
                (("apps",), ("deployments",)): ("create", "get", "list", "delete"),
                (("",), ("pods",)): ("get", "list"),
                (("",), ("secrets",)): ("create",),
            },
        )
        # update and patch are withheld on purpose: the executor never mutates an
        # existing Deployment, so granting either would permit exactly the
        # operation the lifecycle design forbids.
        deployment_verbs = verbs_by_resource[(("apps",), ("deployments",))]
        for withheld_verb in ("update", "patch", "watch", "deletecollection"):
            self.assertNotIn(withheld_verb, deployment_verbs)
        self.assertNotIn("delete", verbs_by_resource[(("",), ("pods",))])
        self.assertNotIn("watch", verbs_by_resource[(("",), ("pods",))])
        rendered_resources = {
            resource_name
            for _api_groups, resource_names in verbs_by_resource
            for resource_name in resource_names
        }
        for withheld_resource in (
            "pods/exec",
            "pods/attach",
            "pods/portforward",
            "configmaps",
            "serviceaccounts",
        ):
            self.assertNotIn(withheld_resource, rendered_resources)

    def test_noClusterRoleBindingBindsTheExecutorRole(self) -> None:
        """§17.4 item 5: the executor ClusterRole is bound per namespace only.

        Rendered across the whole cluster rather than one component, because a
        ClusterRoleBinding added anywhere would grant Executor Control's verbs in
        every namespace of the cluster, and the component that rendered it is not
        the component this suite would think to look at.
        """
        cluster_role_bindings = [
            resource
            for resource in self._materializedResources()
            if resource.get("kind") == "ClusterRoleBinding"
        ]
        self.assertNotIn(
            EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,
            [binding["roleRef"]["name"] for binding in cluster_role_bindings],
        )
        # The Security Controller's is the one ClusterRoleBinding the cluster
        # renders, and it binds its own role to its own account.
        self.assertEqual(
            [binding["metadata"]["name"] for binding in cluster_role_bindings],
            [SECURITY_CONTROLLER_CLUSTER_ROLE_NAME],
        )
        # And no namespaced Role survives the refactor.
        self.assertEqual(
            [
                resource
                for resource in self._buildOperatorResources()
                if resource.get("kind") == "Role"
            ],
            [],
        )

    def test_roleBindingNamesExecutorControlInTheControlNamespace(self) -> None:
        resources = self._buildOperatorResources()

        binding = self._resourceByKindAndName(
            resources, kind="RoleBinding", name=EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
        )
        self.assertEqual(binding["metadata"]["namespace"], self._IDENTITY_NAMESPACE)
        self.assertEqual(
            binding["roleRef"],
            {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,
            },
        )
        self.assertEqual(
            binding["subjects"],
            [
                {
                    "kind": "ServiceAccount",
                    "name": EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
                    "namespace": self._CONTROL_NAMESPACE,
                }
            ],
        )

    def test_operatorNamespaceIsDefaultDenyInBothDirections(self) -> None:
        resources = self._buildOperatorResources()

        policy = self._resourceByKindAndName(
            resources,
            kind="NetworkPolicy",
            name=OPERATOR_DEFAULT_DENY_NETWORK_POLICY_NAME,
        )
        self.assertEqual(policy["metadata"]["namespace"], self._IDENTITY_NAMESPACE)
        self.assertEqual(policy["spec"]["podSelector"], {})
        self.assertEqual(sorted(policy["spec"]["policyTypes"]), ["Egress", "Ingress"])
        self.assertNotIn("egress", policy["spec"])
        self.assertNotIn("ingress", policy["spec"])

    def test_operatorEgressAllowsOpnetServicesThroughInClusterDnsOnEveryProvider(self) -> None:
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                egress = self._egressRules(provider=provider)
                for service_host, service_port in (
                    (
                        kubernetesIdentity.OPNET_CONTROLLER_SERVICE_HOST,
                        kubernetesIdentity.OPNET_CONTROLLER_SERVICE_PORT,
                    ),
                    (
                        kubernetesIdentity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
                        kubernetesIdentity.OPNET_SUBSTRATE_NODE_SERVICE_PORT,
                    ),
                ):
                    rule = self._ruleForPort(egress, port=service_port)
                    peer = rule["to"][0]
                    # A Service name, resolved to the Pods behind it. Never an
                    # ipBlock: the launch path dials these Services on every
                    # provider, so a node-address form would allow an address no
                    # sidecar dials and deny the one every sidecar dials.
                    self.assertIn("podSelector", peer)
                    self.assertNotIn("ipBlock", peer)
                    self.assertEqual(
                        peer["namespaceSelector"]["matchLabels"][
                            "kubernetes.io/metadata.name"
                        ],
                        self._CONTROL_NAMESPACE,
                    )
                    self.assertTrue(
                        service_host.startswith("opnet"),
                        msg="the OpNet rows come from the identity module's Service names",
                    )

    def test_operatorEgressAllowsOpnetSidecarTargetsAndDeniesTheirNodePorts(self) -> None:
        # Structural: the address a sidecar dials is allowed, and the NodePort
        # form the provider branch resolves for out-of-cluster consumers is not.
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                egress = self._egressRules(provider=provider)
                self.assertTrue(
                    self._isAllowed(
                        egress,
                        namespace=self._CONTROL_NAMESPACE,
                        pod_labels={"app": "opnet-server"},
                        port=kubernetesIdentity.OPNET_CONTROLLER_SERVICE_PORT,
                    )
                )
                self.assertTrue(
                    self._isAllowed(
                        egress,
                        namespace=self._CONTROL_NAMESPACE,
                        pod_labels={"opnet-substrate-cluster": "opnet-substrate"},
                        port=kubernetesIdentity.OPNET_SUBSTRATE_NODE_SERVICE_PORT,
                    )
                )
                for denied_node_port in (30052, 30062):
                    self.assertFalse(
                        self._isAllowed(egress, ip="192.168.49.2", port=denied_node_port),
                        msg=f"node port {denied_node_port} must not be allowed",
                    )

    def test_operatorEgressAllowsClusterDnsOverUdpAndTcp(self) -> None:
        egress = self._egressRules(provider=LocalProvider())
        for protocol in ("UDP", "TCP"):
            self.assertTrue(
                self._isAllowed(
                    egress,
                    namespace="kube-system",
                    pod_labels={"k8s-app": "kube-dns"},
                    port=53,
                    protocol=protocol,
                )
            )

    def test_operatorEgressAllowsTheNodeLocalDnsCache(self) -> None:
        # Where NodeLocal DNSCache is enabled -- the GKE default -- a query sent
        # to the kube-dns ClusterIP is answered by the per-node cache Pod, which
        # is labelled `node-local-dns` and not `kube-dns`. Allowing only the
        # latter drops every operator DNS query, and because resolv.conf still
        # names the right resolver it surfaces as a lookup timeout rather than a
        # policy denial.
        for provider in (LocalProvider(), GkeProvider()):
            with self.subTest(provider=provider.providerId()):
                egress = self._egressRules(provider=provider)
                for protocol in ("UDP", "TCP"):
                    self.assertTrue(
                        self._isAllowed(
                            egress,
                            namespace="kube-system",
                            pod_labels={"k8s-app": "node-local-dns"},
                            port=53,
                            protocol=protocol,
                        ),
                        msg=f"node-local-dns must be reachable over {protocol}",
                    )

    def test_operatorEgressStillDeniesOtherKubeSystemPodsOnPort53(self) -> None:
        # The DNS allowance is two named selectors, not the whole namespace.
        egress = self._egressRules(provider=GkeProvider())
        self.assertFalse(
            self._isAllowed(
                egress,
                namespace="kube-system",
                pod_labels={"k8s-app": "metrics-server"},
                port=53,
            )
        )

    def test_operatorEgressAllowsPublicInternetButNotMetadataOrPrivateRanges(self) -> None:
        egress = self._egressRules(provider=GkeProvider())
        self.assertTrue(self._isAllowed(egress, ip="93.184.216.34", port=443))
        # The metadata server is the standard path from in-Pod code to node-level
        # cloud credentials, and the API server's in-cluster address is a
        # ClusterIP in private space.
        for denied_ip in (
            "169.254.169.254",
            "10.96.0.1",
            "172.20.1.1",
            "192.168.1.1",
            "100.64.0.1",
            # GKE's managed Service range: a managed cluster's Service addresses.
            "34.118.224.1",
        ):
            self.assertFalse(
                self._isAllowed(egress, ip=denied_ip, port=443),
                msg=f"{denied_ip} must not be reachable",
            )

    def test_publicEgressExclusionsAreTheRangesThePreflightRequires(self) -> None:
        """The policy's exclusions and the preflight's requirement are one set.

        The public allowance denies the Kubernetes API server by excluding private
        space, and the existing-cluster preflight is what confirms a cluster's own
        addresses are inside that space. Those are the same claim, so they read one
        tuple: two lists would be one edit away from a policy that excludes a range
        the preflight does not require, or a preflight that requires one the policy
        does not exclude -- and either way the API server becomes reachable on some
        cluster with nothing reporting it. Beyond that tuple the policy also
        excludes link-local, which no preflight accepts as a cluster range, and
        GKE's managed Service range, which the shared Service-range rule
        (`isInClusterServiceRange`) accepts for Services but never for Pods.
        """
        egress = self._egressRules(provider=GkeProvider())
        publicRules = [
            rule
            for rule in egress
            if any("ipBlock" in peer and peer["ipBlock"]["cidr"] == "0.0.0.0/0" for peer in rule["to"])
        ]
        self.assertEqual(len(publicRules), 1)
        excluded = publicRules[0]["to"][0]["ipBlock"]["except"]
        self.assertEqual(
            sorted(excluded),
            sorted(
                (
                    *kubernetesExecutor.PRIVATE_ADDRESS_SPACE_CIDRS,
                    kubernetesExecutor.LINK_LOCAL_ADDRESS_SPACE_CIDR,
                    kubernetesExecutor.GKE_MANAGED_SERVICE_RANGE_CIDR,
                )
            ),
        )
        # Link-local is excluded by the policy but is acceptable for neither
        # range. GKE's managed Service range is not private space, so it stays
        # out of the Pod rule, and the Service rule accepts it because the
        # policy excludes it.
        link_local = kubernetesExecutor.LINK_LOCAL_ADDRESS_SPACE_CIDR
        managed = kubernetesExecutor.GKE_MANAGED_SERVICE_RANGE_CIDR
        for excludedOnly in (link_local, managed):
            with self.subTest(excludedOnly=excludedOnly):
                self.assertNotIn(excludedOnly, kubernetesExecutor.PRIVATE_ADDRESS_SPACE_CIDRS)
                self.assertIs(kubernetesExecutor.isWithinPrivateAddressSpace(excludedOnly), False)
        self.assertIs(kubernetesExecutor.isInClusterServiceRange(link_local), False)
        self.assertIs(kubernetesExecutor.isInClusterServiceRange(managed), True)
        # Every range a preflight would accept a cluster's Service range inside
        # is one the policy excludes, and the metadata endpoint is covered.
        for cidr in (*kubernetesExecutor.PRIVATE_ADDRESS_SPACE_CIDRS, managed):
            with self.subTest(cidr=cidr):
                self.assertIs(kubernetesExecutor.isInClusterServiceRange(cidr), True)
                self.assertIn(cidr, excluded)

    def test_operatorEgressDeniesTheNearbyPortsTheDesignExcludes(self) -> None:
        egress = self._egressRules(provider=GkeProvider())
        for pod_labels, denied_port, label in (
            ({"opnet-substrate-cluster": "opnet-substrate"}, 50061, "substrate manager"),
            ({"opnet-substrate-cluster": "opnet-substrate"}, 50063, "raft"),
            ({"app": "executor-control"}, 50071, "executor control"),
            # `sidecar-cas` is no longer a rendered component, and this row is
            # kept as a deliberate negative (design §17.5.3 item 4): a renderer
            # working from an older manifest set must not reintroduce the
            # allowance along with the Service.
            ({"app": "sidecar-cas"}, 50073, "CAS"),
            ({"app": "config-query-server"}, 50074, "cluster config query"),
        ):
            with self.subTest(destination=label):
                self.assertFalse(
                    self._isAllowed(
                        egress,
                        namespace=self._CONTROL_NAMESPACE,
                        pod_labels=pod_labels,
                        port=denied_port,
                    )
                )

    def test_operatorNamespaceAcceptsNoIngress(self) -> None:
        resources = self._buildOperatorResources()
        for resource in resources:
            if resource.get("kind") != "NetworkPolicy":
                continue
            self.assertNotIn("ingress", resource["spec"])

    def test_operatorResourcesLandInTheOperatorNamespaceAtDeployTime(self) -> None:
        """The namespaced half of the legacy namespace is applied *with* it.

        `kubectl` refuses an object whose `metadata.namespace` disagrees with an
        explicit `--namespace` rather than quietly retargeting it, so the plan
        step has to name the namespace its manifests were rendered into.
        """
        component = KubernetesOperatorExecutorComponent(
            control_namespace=self._CONTROL_NAMESPACE
        )
        self.assertEqual(
            component.deployPolicy().namespace,
            kubernetesExecutor.buildOperatorNamespace(self._CONTROL_NAMESPACE),
        )

    def test_executorControlKubernetesModeNamesTheOperatorNamespace(self) -> None:
        component = ExecutorControlComponent(executor_type="kubernetes")
        resources = component.buildResources(
            self._buildContext(extraConfig={"executor.type": "kubernetes"})
        )

        service_account = self._resourceByKindAndName(
            resources,
            kind="ServiceAccount",
            name=EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
        )
        self.assertEqual(service_account["metadata"]["name"], "executor-control-kubernetes")
        deployment = self._resourceByKindAndName(
            resources, kind="Deployment", name="executor-control"
        )
        pod_spec = deployment["spec"]["template"]["spec"]
        self.assertEqual(
            pod_spec["serviceAccountName"],
            EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
        )
        container = pod_spec["containers"][0]
        self.assertFalse(
            any(arg.startswith("--executor-type") for arg in container["args"]),
            container["args"],
        )
        # Not the retired `<control-namespace>-operators`, and not an identity
        # namespace either: the flag no longer places anything, because every
        # operator Deployment is created in the identity namespace the launch
        # path names per call. It survives as the namespace a status read falls
        # back to, so it has to name one that exists.
        self.assertIn(
            f"--kubernetes-namespace={self._CONTROL_NAMESPACE}", container["args"]
        )
        self.assertNotIn(
            f"--kubernetes-namespace="
            f"{kubernetesExecutor.buildOperatorNamespace(self._CONTROL_NAMESPACE)}",
            container["args"],
        )
        # The legacy operator namespace is rendered at deploy time and its
        # RoleBinding has to exist before this component starts serving, so the
        # step ordering is still declared. It goes away with the bypass.
        self.assertEqual(
            component.dependencies(),
            (
                "runtime-config",
                "config-query-server",
                "flow-db",
                "kubernetes-operator-executor",
            ),
        )
        # And this component is the one that renders the cluster-scoped executor
        # ClusterRole, beside the ServiceAccount every identity namespace's
        # RoleBinding names as its subject.
        clusterRole = self._resourceByKindAndName(
            resources, kind="ClusterRole", name=EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
        )
        self.assertEqual(
            clusterRole, namespacePosture.renderExecutorClusterRole()
        )

    def test_exportedKeysAreTheOnesTheLaunchPathReads(self) -> None:
        exports = self._materializedExports(profile="gke")
        export_by_key = {entry.key: entry.value for entry in exports}
        # Provenance: the keys come from the executor's concrete-values module,
        # which is also where Flow Server's launch path reads them from. An
        # absent key there is a FAILED_PRECONDITION on every Kubernetes job.
        self.assertIn(kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY, export_by_key)
        self.assertIn(kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY, export_by_key)
        for config_key in kubernetesIdentity.REQUIRED_OPERATOR_RESOURCE_CONFIG_KEYS:
            self.assertIn(config_key, export_by_key)
            self.assertTrue(str(export_by_key[config_key]).strip())
        # The literal names as well as the constants. Comparing only against the
        # constant the renderer itself reads cannot fail -- renaming the constant
        # would rename both sides -- and the name is the whole contract with the
        # launch path.
        self.assertEqual(
            sorted(
                key for key in export_by_key if key.startswith("executor.kubernetes.")
            ),
            [
                "executor.kubernetes.identity_anti_affinity",
                "executor.kubernetes.operator_node_class",
                "executor.kubernetes.operator_resources.cpu_limit",
                "executor.kubernetes.operator_resources.cpu_request",
                "executor.kubernetes.operator_resources.memory_limit",
                "executor.kubernetes.operator_resources.memory_request",
                "executor.kubernetes.runtime_class",
                "executor.kubernetes.sidecar_image",
                # The `test` shape sets `spec.opnet.timing.reconnectAttemptDeadline`.
                "executor.kubernetes.sidecar_reconnect_attempt_deadline_ms",
            ],
        )
        # The `test` shape's default operator resources, canonical quantities.
        operator = _TEST_SHAPE.spec.operators.defaultResources
        self.assertEqual(
            export_by_key[kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY], operator.requests.cpu
        )
        self.assertEqual(
            export_by_key[kubernetesIdentity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY], operator.limits.memory
        )

    def test_sidecarResourcesAreExportedOnlyWhenOverridden(self) -> None:
        export_by_key = {
            entry.key: entry.value for entry in self._materializedExports(profile="gke")
        }
        for config_key in kubernetesIdentity.OPTIONAL_SIDECAR_RESOURCE_CONFIG_KEYS:
            self.assertNotIn(config_key, export_by_key)
        self.assertNotIn("executor.kubernetes.sidecar_resources.cpu_request", export_by_key)

        overridden = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke",
                extraRequest={
                    "executor_sidecar_cpu_request": "750m",
                    "executor_sidecar_memory_request": "2Gi",
                    "executor_sidecar_cpu_limit": "3",
                    "executor_sidecar_memory_limit": "6Gi",
                },
            )
        }
        self.assertEqual(
            overridden[kubernetesIdentity.SIDECAR_CPU_REQUEST_CONFIG_KEY], "750m"
        )
        self.assertEqual(
            overridden[kubernetesIdentity.SIDECAR_MEMORY_LIMIT_CONFIG_KEY], "6Gi"
        )
        self.assertEqual(
            overridden["executor.kubernetes.sidecar_resources.cpu_request"], "750m"
        )
        self.assertEqual(
            overridden["executor.kubernetes.sidecar_resources.memory_request"], "2Gi"
        )
        self.assertEqual(
            overridden["executor.kubernetes.sidecar_resources.cpu_limit"], "3"
        )
        self.assertEqual(
            overridden["executor.kubernetes.sidecar_resources.memory_limit"], "6Gi"
        )

    def test_sidecarVlogLevelIsExportedOnlyWhenTheClusterSetsIt(self) -> None:
        # Off by default, and the default export set must not grow a key: the
        # launch path reads absence as "no -v flag at all", which is what keeps a
        # normal cluster's sidecar argv unchanged.
        export_by_key = {
            entry.key: entry.value for entry in self._materializedExports(profile="gke")
        }
        self.assertNotIn(
            kubernetesIdentity.SIDECAR_VLOG_LEVEL_CONFIG_KEY, export_by_key
        )
        self.assertNotIn("executor.kubernetes.sidecar_vlog_level", export_by_key)

        overridden = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke",
                extraRequest={"executor_sidecar_vlog_level": "2"},
            )
        }
        self.assertEqual(
            overridden[kubernetesIdentity.SIDECAR_VLOG_LEVEL_CONFIG_KEY], "2"
        )
        # The literal name too, so a renamed constant shows up here rather than
        # renaming both sides of the contract at once.
        self.assertEqual(overridden["executor.kubernetes.sidecar_vlog_level"], "2")

    def test_eachShapeExportsItsSidecarReconnectAttemptDeadline(self) -> None:
        # The shape's `spec.opnet.timing.reconnectAttemptDeadline`, in
        # milliseconds, under the key the launch path renders into the
        # sidecar's `--opnet_substrate_stream_reconnect_attempt_deadline_ms`
        # (kubernetes_launch_test renders it into the argv).
        for name, expectedMs in (("test", "1000"), ("small", "500"), ("standard", "500")):
            with self.subTest(shape=name):
                export_by_key = {
                    entry.key: entry.value
                    for entry in self._materializedExports(
                        profile="gke", extraRequest={"shape": loadBuiltinShape(name)}
                    )
                }
                self.assertEqual(
                    export_by_key[
                        kubernetesIdentity.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY
                    ],
                    expectedMs,
                )
                self.assertEqual(
                    export_by_key["executor.kubernetes.sidecar_reconnect_attempt_deadline_ms"],
                    expectedMs,
                )

    def test_eachShapeRendersItsDeliveryLeaseEverywhereTheLeaseIsRead(self) -> None:
        # The shape's `spec.opnet.timing.deliveryLease` is the cluster's one
        # lease: the runtime ConfigMap's `OPNET_DELIVERY_LEASE_MS`, which the
        # OpNet server's `--pending-ack-max-duration-millis` and Flow Server's
        # `--operator-delivery-lease-ms` expand, and the gateway's export.
        # The startup rules of the binaries that read it hold for each shape
        # too: opnet_server_substrate_main_test and sidecar_config_test run
        # the binaries' own checks on these three values.
        for name, expectedMs in (("test", 15_000), ("small", 15_000), ("standard", 10_000)):
            with self.subTest(shape=name):
                rendered = self._renderedLeaseSurfaces(shape=loadBuiltinShape(name))
                self.assertEqual(rendered["configMap"], str(expectedMs))
                self.assertEqual(rendered["export"], str(expectedMs))
                self.assertIn(
                    "--pending-ack-max-duration-millis=$(OPNET_DELIVERY_LEASE_MS)",
                    rendered["opnetServerArgs"],
                )
                self.assertIn(
                    "--operator-delivery-lease-ms=$(OPNET_DELIVERY_LEASE_MS)",
                    rendered["flowServerArgs"],
                )
                # The OpNet server's startup rule, against the election
                # timeout the same render hands it and every replica.
                electionTimeoutMs = int(
                    _flagValue(
                        rendered["opnetServerArgs"],
                        "--opnet-substrate-raft-election-timeout-millis",
                    )
                )
                self.assertEqual(
                    {
                        _flagValue(args, "--braft_opnet_substrate_raft_election_timeout_ms")
                        for args in rendered["replicaArgs"]
                    },
                    {str(electionTimeoutMs)},
                )
                self.assertGreaterEqual(expectedMs, 3 * electionTimeoutMs)

    def test_aShapeWithoutADeliveryLeaseGetsTheDefault(self) -> None:
        shape = loadBuiltinShape("small")
        withoutLease = dataclasses.replace(
            shape,
            spec=dataclasses.replace(
                shape.spec,
                opnet=dataclasses.replace(
                    shape.spec.opnet,
                    timing=dataclasses.replace(shape.spec.opnet.timing, deliveryLease=None),
                ),
            ),
        )
        rendered = self._renderedLeaseSurfaces(shape=withoutLease)
        self.assertEqual(rendered["configMap"], str(DEFAULT_OPNET_DELIVERY_LEASE_MS))
        self.assertEqual(rendered["export"], str(DEFAULT_OPNET_DELIVERY_LEASE_MS))

    def test_aDeliveryLeaseUnderThreeElectionTimeoutsIsRefusedAtRender(self) -> None:
        # The OpNet server would refuse it at startup. The shape's own 3 s floor
        # (cluster_shape's deliveryLease bounds) refuses it before the render's
        # check, which stays as the guard for the rendered election timeout.
        shape = loadBuiltinShape("small")
        tooShort = dataclasses.replace(
            shape,
            spec=dataclasses.replace(
                shape.spec,
                opnet=dataclasses.replace(
                    shape.spec.opnet,
                    timing=dataclasses.replace(shape.spec.opnet.timing, deliveryLease="2s"),
                ),
            ),
        )
        with self.assertRaisesRegex(ValueError, "spec.opnet.timing.deliveryLease: 2s is below the minimum 3s"):
            self._renderedLeaseSurfaces(shape=tooShort)

    def _renderedLeaseSurfaces(self, *, shape):
        with tempfile.TemporaryDirectory() as output_dir:
            materialized = self._materialize(
                profile="gke", output_dir=output_dir, extraRequest={"shape": shape}
            )
            resources = [
                document
                for document in yaml.safe_load_all(
                    (Path(output_dir) / "manifests" / "all-resources.yaml").read_text(
                        encoding="utf-8"
                    )
                )
                if document
            ]
        configMap = self._resourceByKindAndName(
            resources, kind="ConfigMap", name="lumeflow-runtime-config"
        )
        opnetServer = self._resourceByKindAndName(
            resources, kind="Deployment", name="opnet-server"
        )["spec"]["template"]["spec"]["containers"][0]
        flowServer = self._resourceByKindAndName(
            resources, kind="Deployment", name="flow-server"
        )["spec"]["template"]["spec"]["containers"][0]
        replicaArgs = [
            container.get("args", [])
            for resource in resources
            if resource["kind"] in ("Deployment", "StatefulSet")
            for container in resource["spec"]["template"]["spec"]["containers"]
            if container["name"] == "opnet-substrate"
        ]
        self.assertTrue(replicaArgs)
        exports = {entry.key: entry.value for entry in materialized.exports}
        return {
            "configMap": configMap["data"]["OPNET_DELIVERY_LEASE_MS"],
            "export": exports["opnet.substrate.delivery_lease_ms"],
            "opnetServerArgs": opnetServer["args"],
            "flowServerArgs": flowServer["args"],
            "replicaArgs": replicaArgs,
        }

    def test_aShapeWithoutTimingExportsNoReconnectAttemptDeadline(self) -> None:
        # Absent in the shape: no key, so the sidecar keeps its flag default.
        shape = loadBuiltinShape("small")
        withoutTiming = dataclasses.replace(
            shape,
            spec=dataclasses.replace(
                shape.spec, opnet=dataclasses.replace(shape.spec.opnet, timing=OpnetTiming())
            ),
        )
        export_by_key = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke", extraRequest={"shape": withoutTiming}
            )
        }
        self.assertNotIn(
            kubernetesIdentity.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY, export_by_key
        )
        # Nor for the gateway's sync client, which keeps its default.
        self.assertNotIn("opnet.substrate.reconnect_attempt_deadline_ms", export_by_key)

    def test_eachShapeExportsItsReconnectAttemptDeadlineForTheGateway(self) -> None:
        # The shape's `spec.opnet.timing.reconnectAttemptDeadline`, in
        # milliseconds, under the key the gateway's sync client reads
        # (`OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService`),
        # whatever the executor: the gateway runs on every cluster (the local
        # provider takes only the `test` shape).
        for profile, name, expectedMs in (
            ("gke", "test", "1000"),
            ("gke", "small", "500"),
            ("gke", "standard", "500"),
            ("local", "test", "1000"),
        ):
            with self.subTest(profile=profile, shape=name):
                export_by_key = {
                    entry.key: entry.value
                    for entry in self._materializedExports(
                        profile=profile, extraRequest={"shape": loadBuiltinShape(name)}
                    )
                }
                self.assertEqual(
                    export_by_key["opnet.substrate.reconnect_attempt_deadline_ms"],
                    expectedMs,
                )

    def test_sidecarVlogLevelZeroIsTheSameAsUnset(self) -> None:
        export_by_key = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke",
                extraRequest={"executor_sidecar_vlog_level": "0"},
            )
        }
        self.assertNotIn(
            kubernetesIdentity.SIDECAR_VLOG_LEVEL_CONFIG_KEY, export_by_key
        )

    def test_malformedSidecarVlogLevelIsRejectedAtRenderTime(self) -> None:
        for value in ("-1", "loud"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError) as caught:
                    self._materializedExports(
                        profile="gke",
                        extraRequest={"executor_sidecar_vlog_level": value},
                    )
                self.assertIn("--executor-sidecar-vlog-level", str(caught.exception))

    def test_runtimeClassIsGvisorOnGkeAndUnsetOnMinikube(self) -> None:
        gke_exports = {
            entry.key: entry.value for entry in self._materializedExports(profile="gke")
        }
        local_exports = {
            entry.key: entry.value for entry in self._materializedExports(profile="local")
        }
        self.assertEqual(
            gke_exports[kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY], "gvisor"
        )
        self.assertEqual(local_exports[kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY], "")

    def test_providerPlacementIsRenderedPerProvider(self) -> None:
        """The two provider placement keys, as each provider's deploy exports them.

        Every provider places operators by the operator class (cluster shapes
        design section 8): GKE's NAP pools, kubeconfig's administrator-labelled
        nodes and the local simulation's nodes 2 and 3 carry it. GKE and
        kubeconfig render the identity anti-affinity; the local simulation does
        not. Literal key names, for the reason the export-set test uses them.
        """
        expected = {
            "gke": ("operator", "true"),
            "kubeconfig": ("operator", "true"),
            "local": ("operator", "false"),
        }
        for profile, (nodeClass, antiAffinity) in expected.items():
            with self.subTest(profile=profile):
                # kubeconfig derives `stateful-storage` from the class its
                # preflight resolved, so a render without one has no Flow DB.
                extraRequest = (
                    {"stateful_storage_class": "fast-ssd"}
                    if profile == "kubeconfig"
                    else None
                )
                exports = {
                    entry.key: entry.value
                    for entry in self._materializedExports(
                        profile=profile, extraRequest=extraRequest
                    )
                }
                self.assertEqual(
                    exports.get("executor.kubernetes.operator_node_class"), nodeClass
                )
                self.assertEqual(
                    exports.get("executor.kubernetes.identity_anti_affinity"),
                    antiAffinity,
                )

    def test_gvisorCannotBeClearedOnGkeByAnEmptyRuntimeClass(self) -> None:
        # gVisor is required on GKE rather than optional, so an empty value falls
        # back to the provider default instead of clearing it. An explicit
        # non-empty override is still honored -- it is how a cluster names a
        # different sandbox runtime -- but it cannot be used to render no runtime
        # class at all on GKE.
        exports = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke", extraRequest={"executor_runtime_class": "   "}
            )
        }
        self.assertEqual(
            exports[kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY], "gvisor"
        )

        overridden = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke", extraRequest={"executor_runtime_class": "gvisor-rc"}
            )
        }
        self.assertEqual(
            overridden[kubernetesIdentity.RUNTIME_CLASS_CONFIG_KEY], "gvisor-rc"
        )

    def test_sidecarImageIsDiscoveredAndDigestPinnable(self) -> None:
        exports = {
            entry.key: entry.value for entry in self._materializedExports(profile="gke")
        }
        self.assertIn(
            "braft_opnet-sidecar-braft_opnet_sidecar_oci_image",
            str(exports[kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY]),
        )
        pinned = {
            entry.key: entry.value
            for entry in self._materializedExports(
                profile="gke",
                extraRequest={"executor_sidecar_image": "registry.example/sidecar@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
            )
        }
        self.assertEqual(
            pinned[kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY],
            "registry.example/sidecar@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )

    def test_materializationRefusesARequestWithNoShape(self) -> None:
        # No render falls back to a default shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
        with tempfile.TemporaryDirectory() as output_dir:
            request = MaterializeClusterManifestsRequest(
                profile="local",
                output_dir=output_dir,
                namespace=self._CONTROL_NAMESPACE,
                public_host="192.168.49.2",
                executor_type="kubernetes",
            )
            with self.assertRaisesRegex(ValueError, "a cluster render needs a cluster shape"):
                materializeClusterManifests(request=request)

    def test_kubernetesStackPlacesOperatorStepsInTheOperatorNamespace(self) -> None:
        """The legacy namespace is in the plan, and in the right order.

        It is where Flow Server places operator Pods while no Security
        Controller is configured (design §8.3, "Transitional bypass"), so it has
        to be created by the deploy, its namespaced objects applied *with* it,
        and both before Executor Control starts serving. No *identity* namespace
        appears here -- the Security Controller creates those at admission.
        """
        legacy = kubernetesExecutor.buildOperatorNamespace(self._CONTROL_NAMESPACE)
        with tempfile.TemporaryDirectory() as output_dir:
            self._materialize(profile="local", output_dir=output_dir)
            plan = json.loads(
                (Path(output_dir) / "deployment_plan.json").read_text(encoding="utf-8")
            )
            rendered = (Path(output_dir) / "manifests" / "all-resources.yaml").read_text(
                encoding="utf-8"
            )
        step_by_component = {step["component_id"]: step for step in plan["steps"]}
        self.assertEqual(step_by_component["kubernetes-operator-namespace"]["namespace"], "")
        self.assertEqual(
            step_by_component["kubernetes-operator-executor"]["namespace"],
            legacy,
        )
        self.assertLess(
            step_by_component["kubernetes-operator-namespace"]["step_index"],
            step_by_component["kubernetes-operator-executor"]["step_index"],
        )
        # Executor Control must not start serving before its RoleBinding exists.
        self.assertLess(
            step_by_component["kubernetes-operator-executor"]["step_index"],
            step_by_component["executor-control"]["step_index"],
        )
        self.assertIn(legacy, rendered)
        # And no identity namespace is pre-created for the cluster default.
        # Asserted against a render that *does* configure a Security
        # Controller: `rendered` above has none, so the identity namespace
        # could not appear in it whatever the builder did, and the assertion
        # would have been unfalsifiable. `assertIn` on the controller's own
        # Deployment is what proves this render is the configured one.
        withControllerResources = self._materializedResources()
        withController = json.dumps(withControllerResources)
        self.assertIn(SECURITY_CONTROLLER_COMPONENT_ID, withController)
        # ...and it is configured with the default identity, which is what the
        # identity namespace is named after. Without this the absence below is
        # a property of the fixture rather than of the builder: the name could
        # not be rendered by anything, because nothing had been told the
        # principal it is derived from.
        runtimeConfig = self._resourceByKindAndName(
            withControllerResources, kind="ConfigMap", name="lumeflow-runtime-config"
        )
        self.assertEqual(
            runtimeConfig["data"]["CLUSTER_DEFAULT_WORKLOAD_IDENTITY"],
            self._DEFAULT_WORKLOAD_IDENTITY,
        )
        self.assertNotIn(self._IDENTITY_NAMESPACE, withController)

    def test_theExecutorClusterRoleIsRenderedExactlyOnce(self) -> None:
        """One ClusterRole for the whole cluster, from one component.

        It moved from the retired namespace component to
        `ExecutorControlComponent`. Two copies would be two objects racing the
        same name on apply; none at all would leave every identity namespace's
        RoleBinding referencing a role that does not exist, which Kubernetes
        accepts and silently grants nothing for -- the executor then gets a
        Forbidden on the first Launch into a new identity.
        """
        rendered = [
            resource
            for resource in self._materializedResources()
            if resource.get("kind") == "ClusterRole"
            and resource["metadata"]["name"] == EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
        ]
        self.assertEqual(len(rendered), 1)
        # The rules, not the whole object: materialization stamps provider
        # labels onto every resource it writes.
        self.assertEqual(
            rendered[0]["rules"],
            namespacePosture.renderExecutorClusterRole()["rules"],
        )

    # --- helpers ------------------------------------------------------------
    def _materialize(self, *, profile: str, output_dir: str, extraRequest=None):
        payload = {
            "profile": profile,
            "output_dir": output_dir,
            "namespace": self._CONTROL_NAMESPACE,
            "public_host": "192.168.49.2",
            "executor_type": "kubernetes",
            "shape": _TEST_SHAPE,
        }
        payload.update(extraRequest or {})
        return materializeClusterManifests(
            request=MaterializeClusterManifestsRequest(**payload)
        )

    def _materializedExports(self, *, profile: str, extraRequest=None):
        with tempfile.TemporaryDirectory() as output_dir:
            return self._materialize(
                profile=profile, output_dir=output_dir, extraRequest=extraRequest
            ).exports

    @staticmethod
    def _byKindAndName(resources):
        return {
            (resource["kind"], resource["metadata"]["name"]): resource
            for resource in resources
        }

    def _undoDesignedDifferences(self, resources):
        """The rendered manifests with the designed changes reversed.

        Each reversal asserts the change is actually present, so removing one
        from the renderer -- dropping the allowance-4 rule, say -- fails here
        rather than quietly producing manifests that match the old baseline.
        """
        restored = json.loads(json.dumps(resources))
        cluster_roles = [
            resource for resource in restored if resource["kind"] == "ClusterRole"
        ]
        self.assertEqual(
            [role["metadata"]["name"] for role in cluster_roles],
            [EXECUTOR_CONTROL_OPERATOR_ROLE_NAME],
        )
        restored = [resource for resource in restored if resource["kind"] != "ClusterRole"]

        binding = self._resourceByKindAndName(
            restored, kind="RoleBinding", name=EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
        )
        self.assertEqual(binding["roleRef"]["kind"], "ClusterRole")
        binding["roleRef"]["kind"] = "Role"
        # The node bind-token Secret's `create` (design §10.6, §17.4), added to
        # the ClusterRole after the refactor and so absent from the baseline.
        secretRule = {"apiGroups": [""], "resources": ["secrets"], "verbs": ["create"]}
        self.assertIn(secretRule, cluster_roles[0]["rules"])
        # The namespaced Role the ClusterRole replaced, rebuilt from it.
        restored.append(
            {
                "apiVersion": cluster_roles[0]["apiVersion"],
                "kind": "Role",
                "metadata": {
                    "name": EXECUTOR_CONTROL_OPERATOR_ROLE_NAME,
                    "namespace": self._IDENTITY_NAMESPACE,
                },
                "rules": [
                    rule for rule in cluster_roles[0]["rules"] if rule != secretRule
                ],
            }
        )

        egress_policy = self._resourceByKindAndName(
            restored, kind="NetworkPolicy", name=OPERATOR_EGRESS_NETWORK_POLICY_NAME
        )
        expected_allowance = {
            "to": [
                {
                    "namespaceSelector": {
                        "matchLabels": {
                            "kubernetes.io/metadata.name": self._CONTROL_NAMESPACE
                        }
                    },
                    "podSelector": {"matchLabels": {"app": "security-controller"}},
                }
            ],
            "ports": [{"protocol": "TCP", "port": SECURITY_CONTROLLER_API_PORT}],
        }
        rules = egress_policy["spec"]["egress"]
        self.assertIn(expected_allowance, rules)
        egress_policy["spec"]["egress"] = [
            rule for rule in rules if rule != expected_allowance
        ]

        namespace = self._resourceByKindAndName(
            restored, kind="Namespace", name=self._IDENTITY_NAMESPACE
        )
        self.assertEqual(
            namespace["metadata"].pop("labels"),
            {namespacePosture.IDENTITY_NAMESPACE_LABEL_KEY: "true"},
        )
        self.assertEqual(
            namespace["metadata"].pop("annotations"),
            {
                namespacePosture.SERVICE_PRINCIPAL_ANNOTATION_KEY: (
                    self._DEFAULT_WORKLOAD_IDENTITY
                )
            },
        )
        return restored

    def _preRefactorBaseline(self):
        """The pre-refactor manifests, renamed onto the identity namespace.

        The baseline was captured when these objects lived in
        `<control-namespace>-operators`. Only the namespace *name* changed when
        that was retired -- the posture did not -- so the comparison is still
        the one this test was written to make, with the rename applied here so
        it is visible rather than buried in a re-captured blob.
        """
        baseline = json.loads(
            _PRE_REFACTOR_OPERATOR_NAMESPACE_JSON.replace(
                kubernetesExecutor.buildOperatorNamespace(self._CONTROL_NAMESPACE),
                self._IDENTITY_NAMESPACE,
            )
        )
        # The public-egress rule's exclusion gained GKE's managed Service range
        # (#8674) after the capture; added here, visibly, like the rename.
        for resource in baseline:
            for rule in resource.get("spec", {}).get("egress", []):
                for peer in rule.get("to", []):
                    block = peer.get("ipBlock")
                    if block is not None and block["cidr"] == "0.0.0.0/0":
                        block["except"] = sorted(
                            (*block["except"], kubernetesExecutor.GKE_MANAGED_SERVICE_RANGE_CIDR)
                        )
        return baseline

    def _identityNamespaceSpec(
        self,
        *,
        service_account_name: str = "",
        image_pull_secret_names=(),
    ):
        """The default identity's namespace, as the Security Controller builds it.

        The defaults are `kubernetes_objects.async_ensureObjects`'s own inputs,
        imported rather than restated: `admission.IDENTITY_SERVICE_ACCOUNT_NAME`
        for the account, and no `imagePullSecrets` at all. This used to claim to
        mirror the controller while passing `lumeflow-operator` and `gar-pull`,
        neither of which the controller has ever rendered -- assertions built on
        that would have held while the deployed posture said something else.

        The two overrides exist for the pre-refactor baseline comparison alone,
        which is a statement about the *renderer* rather than about what the
        controller asks it for, and whose captured manifests were taken under
        the legacy account name and pull secret.
        """
        return namespacePosture.IdentityNamespaceSpec(
            namespace_name=self._IDENTITY_NAMESPACE,
            control_namespace=self._CONTROL_NAMESPACE,
            service_principal=self._DEFAULT_WORKLOAD_IDENTITY,
            service_account_name=(
                service_account_name or admission.IDENTITY_SERVICE_ACCOUNT_NAME
            ),
            image_pull_secret_names=tuple(image_pull_secret_names),
        )

    def _buildOperatorNamespaceResources(self, *, provider=None, **specKwargs):
        """The cluster-scoped half: the Namespace, and the executor ClusterRole.

        The ClusterRole comes from `ExecutorControlComponent` now, which is
        where the cluster-scoped executor RBAC lives; the Namespace comes from
        the identity renderer. Reading both here keeps every assertion below
        about the pair that has to agree.
        """
        _ = provider
        spec = self._identityNamespaceSpec(**specKwargs)
        return [
            resource
            for resource in namespacePosture.renderIdentityNamespace(spec)
            if not self._isNamespaced(resource)
        ] + [namespacePosture.renderExecutorClusterRole()]

    @staticmethod
    def _isNamespaced(resource) -> bool:
        metadata = resource.get("metadata", {})
        return bool(
            isinstance(metadata, dict) and str(metadata.get("namespace", "")).strip()
        )

    def _materializedResources(self):
        with tempfile.TemporaryDirectory() as output_dir:
            # Every input a Security Controller cluster is created with, not
            # just the SIM URL: the identity backend, the cluster default
            # workload identity of identity design section 6.1, and the trust
            # material of SC design section 8.6. A render missing the default
            # identity is not a controller-configured cluster in the sense the
            # assertions below care about -- the identity namespace is named
            # after that principal, so its absence would be guaranteed by the
            # fixture rather than by the builder.
            self._materialize(
                profile="local",
                output_dir=output_dir,
                extraRequest={
                    "service_identity_authority": "lumesof",
                    "sim_api_base_url": "https://sim.example.dev",
                    "token_env": testTokenEnv(
                        simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
                    ),
                    "cts_base_url": "https://cts.example.dev",
                    "cluster_default_workload_identity": (
                        self._DEFAULT_WORKLOAD_IDENTITY
                    ),
                    "security_controller_trust": SecurityControllerTrust(
                        sim_anchors_pem=_TEST_SIM_ANCHORS_PEM,
                    ),
                },
            )
            path = Path(output_dir) / "manifests" / "all-resources.yaml"
            with path.open("r", encoding="utf-8") as stream:
                return [doc for doc in yaml.safe_load_all(stream) if doc is not None]

    def _buildOperatorResources(self, *, provider=None, **specKwargs):
        """The namespaced half of the identity namespace's posture."""
        _ = provider
        spec = self._identityNamespaceSpec(**specKwargs)
        return [
            resource
            for resource in namespacePosture.renderIdentityNamespace(spec)
            if self._isNamespaced(resource)
        ]

    def _egressRules(self, *, provider=None, **specKwargs):
        resources = self._buildOperatorResources(provider=provider, **specKwargs)
        policy = self._resourceByKindAndName(
            resources, kind="NetworkPolicy", name=OPERATOR_EGRESS_NETWORK_POLICY_NAME
        )
        self.assertEqual(
            policy["spec"]["podSelector"]["matchLabels"],
            {kubernetesIdentity.LABEL_APP_KEY: kubernetesIdentity.LABEL_APP_VALUE},
        )
        return policy["spec"]["egress"]

    def _ruleForPort(self, egress, *, port: int) -> dict:
        matches = [
            rule
            for rule in egress
            if any(int(entry["port"]) == int(port) for entry in rule.get("ports", []))
        ]
        self.assertEqual(len(matches), 1, msg=f"expected one rule for port {port}")
        return matches[0]

    def _isAllowed(
        self,
        egress,
        *,
        namespace: str = "",
        pod_labels=None,
        pod_ip: str = "",
        ip: str = "",
        port: int = 0,
        protocol: str = "TCP",
    ) -> bool:
        """Whether the rendered egress rules permit one concrete destination.

        A structural evaluation of the rules rather than an assertion about their
        shape, so a denial means the destination is genuinely unreachable under
        the policy and not merely absent from the rule this test happened to
        read.

        A destination is one packet, and **every** peer kind is evaluated against
        it. Treating an address destination and a Pod destination as disjoint is
        the mistake that makes a denial assertion unfalsifiable: a Pod has an IP,
        so a Pod-addressed destination is reachable through an `ipBlock` peer that
        contains that IP, and a test that skipped `ipBlock` peers for it would
        report "denied" against a policy allowing the whole Internet. Callers
        therefore pass `pod_ip` alongside `pod_labels`, and `_DEFAULT_POD_IP` is
        used when they do not care which address the Pod has.
        """
        resolvedPodIp = pod_ip or (self._DEFAULT_POD_IP if pod_labels else "")
        for rule in egress:
            if not self._rulePortsAllow(rule=rule, port=port, protocol=protocol):
                continue
            if self._rulePeersAllow(
                rule=rule,
                namespace=namespace,
                pod_labels=pod_labels or {},
                pod_ip=resolvedPodIp,
                ip=ip,
            ):
                return True
        return False

    @staticmethod
    def _rulePortsAllow(*, rule, port: int, protocol: str) -> bool:
        ports = rule.get("ports")
        if not ports:
            return True
        for entry in ports:
            if int(entry["port"]) != int(port):
                continue
            if str(entry.get("protocol", "TCP")) != protocol:
                continue
            return True
        return False

    @classmethod
    def _rulePeersAllow(
        cls,
        *,
        rule,
        namespace: str,
        pod_labels,
        pod_ip: str,
        ip: str,
    ) -> bool:
        peers = rule.get("to")
        if not peers:
            return True
        for peer in peers:
            ip_block = peer.get("ipBlock")
            if ip_block is not None:
                # Both a bare address destination and a Pod destination are
                # matched here: a Pod has an IP, and an ipBlock that contains it
                # permits reaching the Pod.
                for candidate in (ip, pod_ip):
                    if candidate and cls._ipBlockAllows(
                        ip_block=ip_block, address=candidate
                    ):
                        return True
                continue
            if not pod_labels and not namespace:
                # A bare address destination is not a Pod in any namespace, so a
                # selector peer cannot match it.
                continue
            namespace_selector = peer.get("namespaceSelector", {})
            expected_namespace = namespace_selector.get("matchLabels", {}).get(
                "kubernetes.io/metadata.name"
            )
            if expected_namespace is not None and expected_namespace != namespace:
                continue
            pod_selector = peer.get("podSelector", {}).get("matchLabels", {})
            if any(pod_labels.get(key) != value for key, value in pod_selector.items()):
                continue
            return True
        return False

    @staticmethod
    def _ipBlockAllows(*, ip_block, address: str) -> bool:
        import ipaddress

        parsed = ipaddress.ip_address(address)
        if parsed not in ipaddress.ip_network(ip_block["cidr"]):
            return False
        return not any(
            parsed in ipaddress.ip_network(excluded)
            for excluded in ip_block.get("except", [])
        )

    def _buildContext(self, *, provider=None, extraConfig=None):
        resolved_provider = provider or LocalProvider()
        isGke = resolved_provider.providerId() == "gke"
        # The OpNet values materialization actually resolves, including the local
        # provider's NodePort form. They are present on purpose: a fixture that
        # omitted them could not tell a policy rendered from the in-cluster
        # Service constants apart from one rendered from the provider branch,
        # which is the single mistake this suite exists to catch.
        config = {
            "oci_registry.type": "gcr",
            "opnet.operator_target": (
                "tcp://opnet-server:50052" if isGke else "tcp://192.168.49.2:30052"
            ),
            "opnet.substrate.node_control_target": (
                "tcp://opnet-substrate-node:50062"
                if isGke
                else "tcp://192.168.49.2:30062"
            ),
            "opnet.substrate.data_plane_target": (
                "tcp://opnet-substrate-node:50062"
                if isGke
                else "tcp://192.168.49.2:30062"
            ),
        }
        if extraConfig:
            config.update(extraConfig)
        return BuildContext(
            provider=resolved_provider,
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="lumeflow-local-cluster",
            namespace=self._CONTROL_NAMESPACE,
            config={**_SHAPE_CONFIG, **config},
        )

    def _resourceByKindAndName(self, resources, *, kind: str, name: str) -> dict:
        for resource in resources:
            if resource.get("kind") != kind:
                continue
            metadata = resource.get("metadata", {})
            if isinstance(metadata, dict) and metadata.get("name") == name:
                return resource
        raise AssertionError(f"Missing {kind}/{name} in resource list.")


def _publishedRepository(publishLabel: str) -> str:
    """The repository a publish target really pushes to, from its repository file.

    `ociImagePathForPublishTarget` re-derives the macro's default name from the
    label; a target carrying a `repository_name` pin (every ActGraph image, which
    keeps its `lumecode-lumeflow-*` name across the package rename) pushes
    elsewhere, so the manifest is checked against the generated file instead.
    """
    package, _, name = publishLabel.removeprefix("//").partition(":")
    relPath = f"_main/{package}/_{name}_repository_.repository.txt"
    resolved = Runfiles.Create().Rlocation(relPath)
    if not resolved or not os.path.exists(resolved):
        raise RuntimeError(f"could not resolve {relPath} for {publishLabel} from runfiles")
    with open(resolved, encoding="utf-8") as f:
        return f.read().strip().rpartition("/")[2]


class PublishedImageReferenceTests(unittest.TestCase):
    """Every image a manifest pulls must be one the deploy actually publishes.

    These are two hard-coded lists that have to agree: `BAZEL_PUBLISH_TARGETS`
    names what gets pushed, and `applyDefaultConfig` names what Pods pull. A
    package move changes the published repository name and leaves the manifest
    literal untouched, so the cluster keeps pulling whatever the old package
    last published. That is silent: the image exists, it starts, and its baked
    migrations are simply frozen -- which surfaces much later as a column that
    does not exist.
    """

    def _renderedImageReferences(self, *, profile: str) -> dict[str, str]:
        provider = buildProvider(profile=profile)
        builder = ClusterBuilder(provider=provider)
        builder.setClusterMetadata(
            cluster_id="11111111-1111-1111-1111-111111111111",
            cluster_name="test-cluster",
            namespace="lumeflow-local",
        )
        applyDefaultConfig(
            builder,
            request=MaterializeClusterManifestsRequest(
                shape=_TEST_SHAPE,
                profile=profile,
                output_dir="/tmp/unused",
                namespace="lumeflow-local",
                public_host="192.168.49.2",
                image_tag="test-tag",
                # The default executor is kubernetes, which has no defaults for
                # the operator resource settings and refuses a request missing
                # them.
            ),
        )
        return {
            key: str(value)
            for key, value in builder.config.items()
            if key.startswith("images.") and key != "images.registry_base"
        }

    def test_everyPublishedImageIsPulledByAManifest(self) -> None:
        for profile in ("local", "gke"):
            rendered = self._renderedImageReferences(profile=profile)
            joined = " ".join(rendered.values())
            for publish_target in BAZEL_PUBLISH_TARGETS:
                expected = _publishedRepository(publish_target)
                with self.subTest(profile=profile, publish_target=publish_target):
                    self.assertIn(
                        expected,
                        joined,
                        f"{publish_target} publishes {expected!r}, but no rendered image "
                        f"reference names it. The manifest would pull a different image "
                        f"than the deploy pushes. Rendered: {sorted(rendered.items())}",
                    )

    def test_derivationMatchesTheConventionTheMacroUses(self) -> None:
        self.assertEqual(
            ociImagePathForPublishTarget(
                publish_target="//lumecode/crdb/schemas/flow:flow_migration_runner_oci_publish"
            ),
            "lumecode-crdb-schemas-flow-flow_migration_runner_oci_image",
        )
        for bad in ("lumecode/crdb:x_oci_publish", "//lumecode/crdb/schemas/flow:db_orm"):
            with self.subTest(label=bad):
                with self.assertRaises(ValueError):
                    ociImagePathForPublishTarget(publish_target=bad)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
