"""`cluster-api` as rendered into a whole cluster (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md
§7, §8, §11.1, §13).

Every case renders the real cluster through `buildCluster` and the real
materializer, on each provider the builder supports, and reads the gateway's
manifests back out of the policied output. The targets it is given are checked
against what the Flow Server, Config Query Server and OpNet Manager components
render in the same output, not against restated strings.
"""

from __future__ import annotations

import logging
from pathlib import Path
import tempfile
import unittest

from lumecode.iam.common.testing.token_env_fixture import TEST_CTS_ISSUER, testTokenEnv
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster.builder import ClusterBuilder
from lumecode.actgraph.cluster.components import ClusterApiGatewayComponent
from lumecode.actgraph.cluster.deployment_plan_executor import (
    DeploymentPlanExecutor,
    loadDeploymentPlan,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import buildCluster
from lumecode.actgraph.cluster.models import (
    KubeApiEndpoint,
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
)
from lumecode.actgraph.cluster.release_images import releaseImageByKey
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape

# Every render carries a cluster shape (CLUSTER_SHAPES_DESIGN.md section 4.4).
_TEST_SHAPE = loadBuiltinShape("test")

_PROFILES = ("local", "gke", "kubeconfig")
_CLUSTER_ID = "6f1c2b9e-3a4d-4e5f-8a7b-9c0d1e2f3a4b"
_NAMESPACE = "lumeflow-gateway-test"
_REGISTRY_BASE = "registry.example.test/lumeflow"
_IMAGE_TAG = "1.2.3"
_GATEWAY = "cluster-api"
_ORIGIN = "cluster-api-origin"
_ORIGIN_WRITER = "cluster-api-origin-writer"
_REACHABILITY = "cluster_api.reachability"
_CTS_BASE_URL = "https://cts.api.example.dev"
#: What a `lumesof` render needs beyond the default request.
_LUMESOF = {
    "service_identity_authority": "lumesof",
    "sim_api_base_url": "https://sim.example.dev",
    # The managed environment's token variables (unified design §4.5), test-shaped.
    "token_env": testTokenEnv(
        simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
    ),
    "cts_base_url": _CTS_BASE_URL,
}


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


def _request(
    *, profile: str, require_tls: bool, shape=_TEST_SHAPE, **overrides: object
) -> MaterializeClusterManifestsRequest:
    return MaterializeClusterManifestsRequest(
        **overrides,
        shape=shape,
        profile=profile,
        output_dir="/unused",
        require_tls=require_tls,
        cluster_id=_CLUSTER_ID,
        namespace=_NAMESPACE,
        public_host="192.168.49.2",
        registry_base=_REGISTRY_BASE,
        image_tag=_IMAGE_TAG,
        # A kubeconfig cluster's StorageClass comes from the preflight; the
        # other profiles provision their own and refuse the setting.
        stateful_storage_class="standard" if profile == "kubeconfig" else "",
    )


def _materialize(builder: ClusterBuilder) -> MaterializedCluster:
    with tempfile.TemporaryDirectory() as outputDir:
        return builder.materialize(output_dir=outputDir)


def _render(
    *,
    profile: str,
    require_tls: bool = False,
    config: dict[str, object] | None = None,
    **overrides: object,
) -> MaterializedCluster:
    builder = buildCluster(
        request=_request(profile=profile, require_tls=require_tls, **overrides)
    )
    for key, value in (config or {}).items():
        builder.setConfig(key, value)
    return _materialize(builder)


def _renderWithoutGateway(*, profile: str, require_tls: bool) -> MaterializedCluster:
    """The same cluster with every component but the gateway."""
    full = buildCluster(request=_request(profile=profile, require_tls=require_tls))
    builder = ClusterBuilder(provider=full.provider)
    builder.setClusterMetadata(
        cluster_id=_CLUSTER_ID, cluster_name="lumeflow-local-cluster", namespace=_NAMESPACE
    )
    for key, value in full.config.items():
        builder.setConfig(key, value)
    for component in full.components:
        if not isinstance(component, ClusterApiGatewayComponent):
            builder.addComponent(component)
    return _materialize(builder)


def _resource(cluster: MaterializedCluster, *, kind: str, name: str) -> dict:
    matches = [
        resource
        for resource in cluster.resources
        if resource.get("kind") == kind and resource["metadata"]["name"] == name
    ]
    if len(matches) != 1:
        raise AssertionError(f"expected one {kind}/{name}, found {len(matches)}")
    return matches[0]


def _container(cluster: MaterializedCluster, *, kind: str, name: str) -> dict:
    podSpec = _resource(cluster, kind=kind, name=name)["spec"]["template"]["spec"]
    (container,) = [c for c in podSpec["containers"] if c["name"] == name]
    return container


def _argValue(container: dict, flag: str) -> str | None:
    values = [arg.split("=", 1)[1] for arg in container["args"] if arg.startswith(f"{flag}=")]
    if len(values) > 1:
        raise AssertionError(f"{flag} given {len(values)} times: {container['args']}")
    return values[0] if values else None


def _serviceExposure(cluster: MaterializedCluster) -> dict[str, tuple[str, str, tuple]]:
    """Service name -> (kind, spec.type, node ports): what reaches it from where."""
    exposure = {}
    for resource in cluster.resources:
        if resource.get("kind") != "Service":
            continue
        spec = resource.get("spec", {})
        nodePorts = tuple(
            port["nodePort"] for port in spec.get("ports", ()) if "nodePort" in port
        )
        exposure[resource["metadata"]["name"]] = (
            resource["kind"],
            str(spec.get("type")),
            nodePorts,
        )
    return exposure


class ClusterApiGatewayRenderTest(unittest.TestCase):
    def test_gatewayIsAOneReplicaStatefulSetOnEveryProvider(self) -> None:
        """A StatefulSet, never a Deployment (design §11.1): it starts the
        replacement only once the old pod is gone from the API, on a delete,
        an eviction or a drain as well as a rollout."""
        for profile in _PROFILES:
            for requireTls in (False, True):
                with self.subTest(profile=profile, require_tls=requireTls):
                    cluster = _render(profile=profile, require_tls=requireTls)
                    self.assertFalse(
                        [
                            r
                            for r in cluster.resources
                            if r.get("kind") == "Deployment" and r["metadata"]["name"] == _GATEWAY
                        ]
                    )
                    statefulSet = _resource(cluster, kind="StatefulSet", name=_GATEWAY)
                    self.assertEqual(statefulSet["apiVersion"], "apps/v1")
                    self.assertEqual(statefulSet["spec"]["replicas"], 1)
                    self.assertEqual(statefulSet["spec"]["serviceName"], _GATEWAY)
                    self.assertEqual(statefulSet["spec"]["podManagementPolicy"], "Parallel")
                    self.assertEqual(statefulSet["spec"]["updateStrategy"], {"type": "RollingUpdate"})
                    self.assertNotIn("strategy", statefulSet["spec"])
                    # The `cluster-api` Service names it and selects its pod.
                    service = _resource(cluster, kind="Service", name=statefulSet["spec"]["serviceName"])
                    self.assertEqual(
                        statefulSet["spec"]["selector"], {"matchLabels": {"app": _GATEWAY}}
                    )
                    self.assertEqual(
                        statefulSet["spec"]["template"]["metadata"]["labels"], {"app": _GATEWAY}
                    )
                    self.assertEqual(service["spec"]["selector"], {"app": _GATEWAY})
                    # No autoscaler may add a second pod.
                    self.assertFalse(
                        [
                            r
                            for r in cluster.resources
                            if r.get("kind") == "HorizontalPodAutoscaler"
                            and r["spec"]["scaleTargetRef"]["name"] == _GATEWAY
                        ]
                    )

    def test_deployWaitsForTheStatefulSetRollout(self) -> None:
        """The plan the materializer writes, loaded and observed by the real
        deploy executor: the gateway's readiness is `kubectl rollout status
        statefulset/cluster-api`, judged done on kubectl's exit status alone;
        its output is never read, so the fake answers with none."""
        observed: list[list[str]] = []

        def _kubectlOutput(command: list[str]) -> str:
            observed.append(command)
            return ""

        with tempfile.TemporaryDirectory() as outputDir:
            buildCluster(request=_request(profile="gke", require_tls=True)).materialize(
                output_dir=outputDir
            )
            plan = loadDeploymentPlan(plan_path=Path(outputDir) / "deployment_plan.json")
        (step,) = [s for s in plan.steps if s.component_id == _GATEWAY]
        logging.getLogger(__name__).info(f"gateway wait rules: {step.wait_rules}")
        self.assertEqual(
            [(r.wait_type, r.resource_kind, r.resource_name) for r in step.wait_rules],
            [("statefulset_rollout", "StatefulSet", _GATEWAY)],
        )
        status = DeploymentPlanExecutor(
            namespace=_NAMESPACE, output_runner=_kubectlOutput, clock_fn=lambda: 0.0
        ).observeWave(plan=plan, wave=(step,))
        self.assertEqual(status.state, "ROLLING")  # done, then stabilizing
        self.assertEqual(status.observed_done_at, {_GATEWAY: 0.0})
        (command,) = observed
        self.assertEqual(command[command.index("rollout"):][:3], ["rollout", "status", f"statefulset/{_GATEWAY}"])

    def test_serviceIsClusterIpOnEveryProvider(self) -> None:
        for profile in _PROFILES:
            for requireTls in (False, True):
                with self.subTest(profile=profile, require_tls=requireTls):
                    service = _resource(
                        _render(profile=profile, require_tls=requireTls),
                        kind="Service",
                        name=_GATEWAY,
                    )
                    self.assertEqual(service["spec"]["type"], "ClusterIP")
                    self.assertEqual(service["spec"]["selector"], {"app": _GATEWAY})
                    self.assertEqual(
                        [(p["port"], p["targetPort"]) for p in service["spec"]["ports"]],
                        [(80, "http")],
                    )
                    for port in service["spec"]["ports"]:
                        self.assertNotIn("nodePort", port)
                    self.assertNotIn("loadBalancerIP", service["spec"])
                    self.assertNotIn("externalTrafficPolicy", service["spec"])
                    self.assertFalse(
                        [
                            key
                            for key in service["metadata"].get("annotations", {})
                            if "load-balancer" in key
                        ]
                    )

    def test_privateGatewayAddsOnlyItsClusterIpServiceAndChangesNoExistingService(self) -> None:
        for profile in _PROFILES:
            for requireTls in (False, True):
                with self.subTest(profile=profile, require_tls=requireTls):
                    withGateway = _render(profile=profile, require_tls=requireTls)
                    without = _renderWithoutGateway(profile=profile, require_tls=requireTls)
                    exposureWith = _serviceExposure(withGateway)
                    exposureWithout = _serviceExposure(without)
                    self.assertEqual(
                        set(exposureWith.items()) - set(exposureWithout.items()),
                        {(_GATEWAY, ("Service", "ClusterIP", ()))},
                    )
                    self.assertEqual(
                        set(exposureWithout.items()) - set(exposureWith.items()), set()
                    )
                    servicesWithout = {
                        r["metadata"]["name"]: r
                        for r in without.resources
                        if r.get("kind") == "Service"
                    }
                    for name, service in servicesWithout.items():
                        self.assertEqual(
                            _resource(withGateway, kind="Service", name=name), service, name
                        )

    def test_argsNameTheClusterAndTheTargetsTheOtherComponentsRender(self) -> None:
        for profile in _PROFILES:
            for requireTls in (False, True):
                with self.subTest(profile=profile, require_tls=requireTls):
                    cluster = _render(profile=profile, require_tls=requireTls)
                    gateway = _container(cluster, kind="StatefulSet", name=_GATEWAY)
                    flowServer = _container(cluster, kind="Deployment", name="flow-server")
                    scheme = "tls" if requireTls else "tcp"

                    self.assertEqual(_argValue(gateway, "--bind"), "tcp://0.0.0.0:8080")
                    self.assertEqual(
                        gateway["ports"],
                        [
                            {"name": "http", "containerPort": 8080},
                            {"name": "origin", "containerPort": 8443},
                        ],
                    )
                    self.assertEqual(_argValue(gateway, "--cluster-id"), _CLUSTER_ID)
                    runtimeConfig = _resource(
                        cluster, kind="ConfigMap", name="lumeflow-runtime-config"
                    )["data"]
                    self.assertEqual(runtimeConfig["CLUSTER_ID"], _CLUSTER_ID)

                    # Flow Server: its Service's name and gRPC port, in the
                    # scheme Flow Server itself binds with.
                    flowService = _resource(cluster, kind="Service", name="flow-server")
                    (flowPort,) = flowService["spec"]["ports"]
                    self.assertEqual(flowPort["targetPort"], "grpc")
                    self.assertTrue(_argValue(flowServer, "--bind").startswith(f"{scheme}://"))
                    self.assertEqual(
                        _argValue(gateway, "--flow-server-target"),
                        f"{scheme}://flow-server:{flowPort['port']}",
                    )

                    # Config Query Server: exactly the target Flow Server dials,
                    # which names the rendered Service and its port.
                    configTarget = _argValue(gateway, "--config-query-target")
                    self.assertEqual(
                        configTarget, _argValue(flowServer, "--config-service-target")
                    )
                    configService = _resource(
                        cluster, kind="Service", name="config-query-server"
                    )
                    self.assertEqual(
                        configTarget,
                        f"{scheme}://config-query-server:"
                        f"{configService['spec']['ports'][0]['port']}",
                    )

                    # OpNet Manager: the target the runtime ConfigMap publishes,
                    # which Flow Server reads as $(OPNET_MANAGER_TARGET), names
                    # the opnet-server Service's "manager" port.
                    self.assertEqual(
                        _argValue(gateway, "--opnet-manager-target"),
                        runtimeConfig["OPNET_MANAGER_TARGET"],
                    )
                    self.assertIn(
                        "--opnet-manager-target=$(OPNET_MANAGER_TARGET)", flowServer["args"]
                    )
                    (managerPort,) = [
                        port
                        for port in _resource(cluster, kind="Service", name="opnet-server")[
                            "spec"
                        ]["ports"]
                        if port["name"] == "manager"
                    ]
                    self.assertEqual(
                        managerPort["port"],
                        int(runtimeConfig["OPNET_MANAGER_TARGET"].rsplit(":", 1)[1]),
                    )

    def test_tlsMountsTheClusterCaForTheFlowAndOpnetClientsAndPlainHttpDoesNot(self) -> None:
        for profile in _PROFILES:
            with self.subTest(profile=profile, require_tls=True):
                cluster = _render(profile=profile, require_tls=True)
                gateway = _container(cluster, kind="StatefulSet", name=_GATEWAY)
                podSpec = _resource(cluster, kind="StatefulSet", name=_GATEWAY)["spec"][
                    "template"
                ]["spec"]
                flowPodSpec = _resource(cluster, kind="Deployment", name="flow-server")[
                    "spec"
                ]["template"]["spec"]
                (mount,) = [m for m in gateway["volumeMounts"] if m["name"] != _ORIGIN]
                caPath = _argValue(gateway, "--flow-server-ca-cert")
                self.assertIsNotNone(caPath)
                self.assertTrue(caPath.startswith(f"{mount['mountPath']}/"), caPath)
                self.assertTrue(mount["readOnly"])
                (volume,) = [v for v in podSpec["volumes"] if v["name"] != _ORIGIN]
                self.assertEqual(volume["name"], mount["name"])
                # The same trust bundle Secret Flow Server's own client mounts,
                # at the same path it reads the CA from.
                flowCaVolumes = [
                    v for v in flowPodSpec["volumes"] if v["name"] == volume["name"]
                ]
                self.assertEqual(flowCaVolumes, [volume])
                self.assertEqual(
                    caPath, _argValue(_container(cluster, kind="Deployment", name="flow-server"), "--tls-ca-cert-path")
                )
                # The OpNet Manager client trusts the same mounted bundle.
                self.assertEqual(_argValue(gateway, "--opnet-manager-ca-cert"), caPath)
                # The listener stays plain HTTP: no server certificate.
                self.assertFalse([a for a in gateway["args"] if a.startswith("--tls-")])
            with self.subTest(profile=profile, require_tls=False):
                cluster = _render(profile=profile, require_tls=False)
                gateway = _container(cluster, kind="StatefulSet", name=_GATEWAY)
                podSpec = _resource(cluster, kind="StatefulSet", name=_GATEWAY)["spec"][
                    "template"
                ]["spec"]
                self.assertIsNone(_argValue(gateway, "--flow-server-ca-cert"))
                self.assertIsNone(_argValue(gateway, "--opnet-manager-ca-cert"))
                # Only the origin Secret, which every cluster mounts.
                self.assertEqual([m["name"] for m in gateway["volumeMounts"]], [_ORIGIN])
                self.assertEqual([v["name"] for v in podSpec["volumes"]], [_ORIGIN])

    def test_originSecretMountAndWriterRoleRenderOnEveryCluster(self) -> None:
        for profile in _PROFILES:
            for reachability in (None, "private", "public"):
                with self.subTest(profile=profile, reachability=reachability):
                    config = {} if reachability is None else {_REACHABILITY: reachability}
                    cluster = _render(profile=profile, config=config)
                    secret = _resource(cluster, kind="Secret", name=_ORIGIN)
                    # Opaque with no data: the Security Controller fills it,
                    # and client-side apply keeps what it wrote.
                    self.assertEqual(secret["type"], "Opaque")
                    self.assertNotIn("data", secret)
                    self.assertNotIn("stringData", secret)

                    gateway = _container(cluster, kind="StatefulSet", name=_GATEWAY)
                    podSpec = _resource(cluster, kind="StatefulSet", name=_GATEWAY)["spec"][
                        "template"
                    ]["spec"]
                    (mount,) = [m for m in gateway["volumeMounts"] if m["name"] == _ORIGIN]
                    self.assertEqual(
                        mount, {"name": _ORIGIN, "mountPath": "/etc/lumeflow/origin", "readOnly": True}
                    )
                    (volume,) = [v for v in podSpec["volumes"] if v["name"] == _ORIGIN]
                    self.assertEqual(
                        volume["secret"],
                        {"secretName": _ORIGIN, "defaultMode": 0o400, "optional": False},
                    )
                    # The image runs as appuser (gid 1001): the group the
                    # kubelet gives the mounted files so it can read them.
                    self.assertEqual(podSpec["securityContext"], {"fsGroup": 1001})
                    self.assertEqual(
                        _argValue(gateway, "--origin-secret-dir"), mount["mountPath"]
                    )
                    self.assertEqual(_argValue(gateway, "--origin-bind"), "tcp://0.0.0.0:8443")

                    role = _resource(cluster, kind="Role", name=_ORIGIN_WRITER)
                    self.assertEqual(role["metadata"]["namespace"], _NAMESPACE)
                    self.assertEqual(
                        role["rules"],
                        [
                            {
                                "apiGroups": [""],
                                "resources": ["secrets"],
                                "verbs": ["get", "update"],
                                "resourceNames": [_ORIGIN],
                            }
                        ],
                    )
                    binding = _resource(cluster, kind="RoleBinding", name=_ORIGIN_WRITER)
                    self.assertEqual(binding["metadata"]["namespace"], _NAMESPACE)
                    self.assertEqual(
                        binding["roleRef"],
                        {
                            "apiGroup": "rbac.authorization.k8s.io",
                            "kind": "Role",
                            "name": _ORIGIN_WRITER,
                        },
                    )
                    # The Security Controller's own ServiceAccount, as its
                    # Deployment names it.
                    controllerPod = _resource(
                        cluster, kind="Deployment", name="security-controller"
                    )["spec"]["template"]["spec"]
                    self.assertEqual(
                        binding["subjects"],
                        [
                            {
                                "kind": "ServiceAccount",
                                "name": controllerPod["serviceAccountName"],
                                "namespace": _NAMESPACE,
                            }
                        ],
                    )
                    _resource(cluster, kind="ServiceAccount", name=controllerPod["serviceAccountName"])

    def test_publicClusterRendersTheIpv4LoadBalancerToTheOriginPort(self) -> None:
        for profile in _PROFILES:
            with self.subTest(profile=profile):
                cluster = _render(profile=profile, config={_REACHABILITY: "public"})
                service = _resource(cluster, kind="Service", name=_ORIGIN)
                spec = service["spec"]
                self.assertEqual(spec["type"], "LoadBalancer")
                self.assertEqual(spec["ipFamilyPolicy"], "SingleStack")
                self.assertEqual(spec["ipFamilies"], ["IPv4"])
                self.assertEqual(spec["selector"], {"app": _GATEWAY})
                self.assertEqual(
                    spec["ports"],
                    [{"name": "origin", "port": 443, "targetPort": "origin", "protocol": "TCP"}],
                )
                self.assertEqual(service["metadata"]["labels"]["service-role"], "public-origin")
                # The client's address survives the load balancer, for the
                # gateway's per-IP rate limit (design §9 "Origin limits").
                self.assertEqual(spec["externalTrafficPolicy"], "Local")
                self.assertNotIn("loadBalancerSourceRanges", spec)
                # The port it targets is the container's origin listener.
                gateway = _container(cluster, kind="StatefulSet", name=_GATEWAY)
                (originPort,) = [p for p in gateway["ports"] if p["name"] == "origin"]
                self.assertEqual(
                    _argValue(gateway, "--origin-bind"),
                    f"tcp://0.0.0.0:{originPort['containerPort']}",
                )
                # The internal Service is unchanged beside it.
                internal = _resource(cluster, kind="Service", name=_GATEWAY)
                self.assertEqual(internal["spec"]["type"], "ClusterIP")
                # And it is the only Service the public setting adds.
                private = _render(profile=profile, config={_REACHABILITY: "private"})
                self.assertEqual(
                    set(_serviceExposure(cluster).items()) - set(_serviceExposure(private).items()),
                    {(_ORIGIN, ("Service", "LoadBalancer", ()))},
                )

    def test_privateOrUnsetReachabilityRendersNoLoadBalancer(self) -> None:
        for profile in _PROFILES:
            for config in ({}, {_REACHABILITY: "private"}, {_REACHABILITY: " Private "}):
                with self.subTest(profile=profile, config=config):
                    cluster = _render(profile=profile, config=config)
                    self.assertFalse(
                        [
                            r
                            for r in cluster.resources
                            if r.get("kind") == "Service"
                            and (
                                r["metadata"]["name"] == _ORIGIN
                                or r.get("spec", {}).get("type") == "LoadBalancer"
                                and r.get("spec", {}).get("selector") == {"app": _GATEWAY}
                            )
                        ]
                    )

    def test_anUnknownReachabilityIsRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            _render(profile="local", config={_REACHABILITY: "reachable"})
        self.assertIn(_REACHABILITY, str(raised.exception))

    def test_probesAreHttpOnTheNamedPort(self) -> None:
        gateway = _container(_render(profile="local"), kind="StatefulSet", name=_GATEWAY)
        self.assertEqual(gateway["readinessProbe"]["httpGet"], {"path": "/readyz", "port": "http"})
        self.assertEqual(gateway["livenessProbe"]["httpGet"], {"path": "/livez", "port": "http"})

    def test_minSdkVersionDefaultsToAnyAndFollowsTheConfigKey(self) -> None:
        self.assertEqual(
            _argValue(_container(_render(profile="local"), kind="StatefulSet", name=_GATEWAY), "--min-sdk-version"),
            "0",
        )
        configured = _render(profile="local", config={"cluster_api.min_sdk_version": "1.4"})
        self.assertEqual(
            _argValue(_container(configured, kind="StatefulSet", name=_GATEWAY), "--min-sdk-version"), "1.4"
        )

    def test_imageIsTheReleaseImageAndLogLevelComesFromTheRuntimeConfig(self) -> None:
        cluster = _render(profile="local")
        gateway = _container(cluster, kind="StatefulSet", name=_GATEWAY)
        self.assertEqual(
            gateway["image"],
            f"{_REGISTRY_BASE}/{releaseImageByKey('cluster_api').image_path}:{_IMAGE_TAG}",
        )
        self.assertEqual(
            gateway["env"][0]["valueFrom"]["configMapKeyRef"]["name"], "lumeflow-runtime-config"
        )
        self.assertIn(
            "lumesof.dev/deploy-revision",
            _resource(cluster, kind="StatefulSet", name=_GATEWAY)["spec"]["template"]["metadata"][
                "annotations"
            ],
        )

    def test_gatewayDeploysAfterFlowServer(self) -> None:
        order = [component.component_id for component in _render(profile="local").components]
        self.assertLess(order.index("flow-server"), order.index(_GATEWAY))
        self.assertLess(order.index("config-query-server"), order.index(_GATEWAY))
        self.assertLess(order.index("opnet-server"), order.index(_GATEWAY))



def _env(container: dict) -> dict[str, str]:
    """The container's literal env values (not the ConfigMap references)."""
    return {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}


class ClusterApiCapabilityRenderTest(unittest.TestCase):
    """The reusable capability's settings, `/v1/podhealth`'s account and the
    gateway's HTTPS egress (design §9, §10.2, §13)."""

    def _renderMode(self, mode: str, *, profile: str = "gke", shape: str = "test", config=None):
        overrides = dict(_LUMESOF) if mode == "lumesof" else {}
        return _render(
            profile=profile, config=config, shape=loadBuiltinShape(shape), **overrides
        )

    def test_theAuthorityAndTheCtsUrlFollowTheClustersMode(self) -> None:
        for shape in ("test", "standard"):
            # `standard`'s `ha` Flow DB needs the CloudNativePG operator, which
            # the kubeconfig profile cannot host.
            for profile in _PROFILES if shape == "test" else ("local", "gke"):
                with self.subTest(shape=shape, profile=profile, mode="lumesof"):
                    env = _env(
                        _container(
                            self._renderMode("lumesof", profile=profile, shape=shape),
                            kind="StatefulSet",
                            name=_GATEWAY,
                        )
                    )
                    self.assertEqual(env["CLUSTER_API_SERVICE_IDENTITY_AUTHORITY"], "lumesof")
                    self.assertEqual(env["CLUSTER_API_CTS_BASE_URL"], _CTS_BASE_URL)
                    # The deploying environment's CTS issuer, the one `iss` the
                    # gate accepts (unified design §4.5).
                    self.assertEqual(env["LUMESOF_CTS_ISSUER"], TEST_CTS_ISSUER)
                    self.assertEqual(env["CLUSTER_API_CONTROL_NAMESPACE"], _NAMESPACE)
                with self.subTest(shape=shape, profile=profile, mode="fake"):
                    env = _env(
                        _container(
                            self._renderMode("fake", profile=profile, shape=shape),
                            kind="StatefulSet",
                            name=_GATEWAY,
                        )
                    )
                    self.assertEqual(env["CLUSTER_API_SERVICE_IDENTITY_AUTHORITY"], "fake")
                    # No Capability Token Service on a `fake` cluster; the
                    # issuer is the fake set's, as the Security Controller's.
                    self.assertNotIn("CLUSTER_API_CTS_BASE_URL", env)
                    self.assertEqual(env["LUMESOF_CTS_ISSUER"], FAKE_TOKEN_ENV.ctsIssuer)
                    self.assertEqual(env["CLUSTER_API_CONTROL_NAMESPACE"], _NAMESPACE)

    def test_corsOriginsRenderOnlyWhenConfigured(self) -> None:
        origins = "https://app.example.dev,https://www.example.dev"
        configured = _env(
            _container(
                self._renderMode("lumesof", config={"cluster_api.cors_origins": origins}),
                kind="StatefulSet",
                name=_GATEWAY,
            )
        )
        self.assertEqual(configured["CLUSTER_API_ALLOWED_ORIGINS"], origins)
        unset = _env(
            _container(self._renderMode("lumesof"), kind="StatefulSet", name=_GATEWAY)
        )
        self.assertNotIn("CLUSTER_API_ALLOWED_ORIGINS", unset)
        # Through the materialize request, as Cluster Manager's deploy sets it.
        viaRequest = _env(
            _container(
                _render(profile="local", cluster_api_cors_origins=origins),
                kind="StatefulSet",
                name=_GATEWAY,
            )
        )
        self.assertEqual(viaRequest["CLUSTER_API_ALLOWED_ORIGINS"], origins)

    def test_theGatewayRunsAsItsOwnAccountThatReadsOnlyControlNamespacePods(self) -> None:
        for shape in ("test", "standard"):
            for mode in ("lumesof", "fake"):
                with self.subTest(shape=shape, mode=mode):
                    cluster = self._renderMode(mode, shape=shape)
                    account = _resource(cluster, kind="ServiceAccount", name=_GATEWAY)
                    self.assertTrue(account["automountServiceAccountToken"])
                    podSpec = _resource(cluster, kind="StatefulSet", name=_GATEWAY)["spec"][
                        "template"
                    ]["spec"]
                    self.assertEqual(podSpec["serviceAccountName"], _GATEWAY)
                    self.assertTrue(podSpec["automountServiceAccountToken"])
                    role = _resource(cluster, kind="Role", name="cluster-api-pod-reader")
                    self.assertEqual(role["metadata"]["namespace"], _NAMESPACE)
                    self.assertEqual(
                        role["rules"],
                        [{"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list"]}],
                    )
                    binding = _resource(
                        cluster, kind="RoleBinding", name="cluster-api-pod-reader"
                    )
                    self.assertEqual(binding["metadata"]["namespace"], _NAMESPACE)
                    self.assertEqual(
                        binding["roleRef"],
                        {
                            "apiGroup": "rbac.authorization.k8s.io",
                            "kind": "Role",
                            "name": "cluster-api-pod-reader",
                        },
                    )
                    self.assertEqual(
                        binding["subjects"],
                        [{"kind": "ServiceAccount", "name": _GATEWAY, "namespace": _NAMESPACE}],
                    )
                    # No ClusterRole grants the gateway anything.
                    for resource in cluster.resources:
                        if resource.get("kind") == "ClusterRoleBinding":
                            self.assertNotIn(
                                _GATEWAY,
                                [subject.get("name") for subject in resource.get("subjects", [])],
                            )

    def _egressRules(self, mode: str, *, profile: str, endpoints=()) -> list[dict]:
        overrides = dict(_LUMESOF) if mode == "lumesof" else {}
        cluster = _render(
            profile=profile,
            cluster_api_kube_api_endpoints=tuple(endpoints),
            **overrides,
        )
        return _resource(cluster, kind="NetworkPolicy", name="cluster-api-egress")["spec"][
            "egress"
        ]

    def test_theApiServerRuleIsTheEndpointsAddressesOnTheirPort(self) -> None:
        # A kubeadm-style control plane with two API servers on 6443, and GKE's
        # single control-plane endpoint on 443, as `default/kubernetes` names them.
        for label, endpoints, expected in (
            (
                "two addresses on 6443",
                (KubeApiEndpoint(ip="10.0.0.11", port=6443), KubeApiEndpoint(ip="10.0.0.12", port=6443)),
                {
                    "to": [
                        {"ipBlock": {"cidr": "10.0.0.11/32"}},
                        {"ipBlock": {"cidr": "10.0.0.12/32"}},
                    ],
                    "ports": [{"protocol": "TCP", "port": 6443}],
                },
            ),
            (
                "GKE's one address on 443",
                (KubeApiEndpoint(ip="172.16.0.2", port=443),),
                {
                    "to": [{"ipBlock": {"cidr": "172.16.0.2/32"}}],
                    "ports": [{"protocol": "TCP", "port": 443}],
                },
            ),
        ):
            for mode in ("lumesof", "fake"):
                for profile in _PROFILES:
                    with self.subTest(endpoints=label, mode=mode, profile=profile):
                        rules = self._egressRules(mode, profile=profile, endpoints=endpoints)
                        self.assertIn(expected, rules)
                        # The API-server rule names host-length blocks only.
                        for rule in rules:
                            for peer in rule.get("to", []):
                                block = peer.get("ipBlock")
                                if block is not None and "except" not in block:
                                    self.assertTrue(block["cidr"].endswith("/32"), rule)

    def test_noEndpointsRendersNoApiServerRuleAndNeverAWildcard(self) -> None:
        for mode in ("lumesof", "fake"):
            with self.subTest(mode=mode):
                rules = self._egressRules(mode, profile="gke")
                for rule in rules:
                    for peer in rule.get("to", []):
                        block = peer.get("ipBlock")
                        if block is None:
                            continue
                        # Only CTS's rule may name 0.0.0.0/0, with its exclusion.
                        self.assertEqual(mode, "lumesof", rule)
                        self.assertEqual(
                            block["except"], list(namespacePosture.PUBLIC_EGRESS_EXCEPT_CIDRS)
                        )

    def test_theCtsRuleIsPublic443OnLumesofOnly(self) -> None:
        endpoints = (KubeApiEndpoint(ip="192.168.49.2", port=8443),)
        ctsRule = {
            "to": [
                {
                    "ipBlock": {
                        "cidr": "0.0.0.0/0",
                        "except": list(namespacePosture.PUBLIC_EGRESS_EXCEPT_CIDRS),
                    }
                }
            ],
            "ports": [{"protocol": "TCP", "port": 443}],
        }
        # The operators' own public egress excludes the same ranges.
        self.assertEqual(
            sorted(namespacePosture.PUBLIC_EGRESS_EXCEPT_CIDRS),
            sorted(
                (
                    "10.0.0.0/8",
                    "100.64.0.0/10",
                    "172.16.0.0/12",
                    "192.168.0.0/16",
                    "169.254.0.0/16",
                    # GKE's managed Service range, a managed cluster's Service addresses.
                    "34.118.224.0/20",
                )
            ),
        )
        for profile in _PROFILES:
            with self.subTest(profile=profile, mode="lumesof"):
                rules = self._egressRules("lumesof", profile=profile, endpoints=endpoints)
                self.assertIn(ctsRule, rules)
                addressRules = [rule for rule in rules if "ipBlock" in str(rule)]
                self.assertEqual(len(addressRules), 2, rules)
            with self.subTest(profile=profile, mode="fake"):
                rules = self._egressRules("fake", profile=profile, endpoints=endpoints)
                self.assertNotIn(ctsRule, rules)
                addressRules = [rule for rule in rules if "ipBlock" in str(rule)]
                self.assertEqual(
                    addressRules,
                    [
                        {
                            "to": [{"ipBlock": {"cidr": "192.168.49.2/32"}}],
                            "ports": [{"protocol": "TCP", "port": 8443}],
                        }
                    ],
                )

    def test_malformedEndpointsAreRefusedRatherThanWidened(self) -> None:
        for label, value in (
            ("a CIDR, not an address", [{"ip": "10.0.0.0/8", "port": 6443}]),
            ("no port", [{"ip": "10.0.0.11"}]),
            ("a port out of range", [{"ip": "10.0.0.11", "port": 70000}]),
            ("a string", "10.0.0.11:6443"),
        ):
            with self.subTest(case=label):
                with self.assertRaises(ValueError):
                    _render(profile="gke", config={"cluster_api.kube_api_endpoints": value})


if __name__ == "__main__":
    unittest.main()
