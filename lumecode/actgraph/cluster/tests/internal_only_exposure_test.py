"""Only the gateway reaches outside the cluster (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md §13, §19).

Every case renders the real cluster through `buildCluster` and the real
materializer, on each provider the builder supports, and reads the policied
output back. The exposure cases assert what reaches the cluster from where;
the NetworkPolicy cases evaluate every rendered NetworkPolicy -- the control
namespace's, the Security Controller's and the legacy operator namespace's --
against Pods carrying the labels the rendered workloads actually carry, so a
policy that selects a label no Pod has fails here rather than in a cluster.
"""

from __future__ import annotations

import ipaddress
import json
import logging
import re
import tempfile
import unittest
from dataclasses import dataclass

from lumecode.iam.common.testing.token_env_fixture import testTokenEnv
from lumecode.actgraph.cluster.materialize_cluster_manifests import buildCluster
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.models import (
    KubeApiEndpoint,
    MaterializeClusterManifestsRequest,
    MaterializedCluster,
)
from lumecode.actgraph.cluster.cluster_shape import canonicalDocument, loadBuiltinShape, loadShapeDocument

_PROFILES = ("local", "gke", "kubeconfig")
_CLUSTER_ID = "6f1c2b9e-3a4d-4e5f-8a7b-9c0d1e2f3a4b"
_NAMESPACE = "lumeflow-exposure-test"
_PUBLIC_HOST = "192.168.49.2"
_REACHABILITY = "cluster_api.reachability"
_NAME_LABEL = "kubernetes.io/metadata.name"
#: An address outside the cluster: a client on the internet, or a node's
#: NodePort reached from one.
_OUTSIDE = "203.0.113.7"
#: The `default/kubernetes` Endpoints the renders are given: the local
#: profile's minikube API server, on its node address and port.
_API_SERVER_IP = "192.168.49.2"
_API_SERVER_PORT = 8443
_KUBE_API_ENDPOINTS = (KubeApiEndpoint(ip=_API_SERVER_IP, port=_API_SERVER_PORT),)
#: What a `lumesof` render needs beyond the default request.
_LUMESOF = {
    "service_identity_authority": "lumesof",
    "sim_api_base_url": "https://sim.example.dev",
    # The managed environment's token variables (unified design §4.5), test-shaped.
    "token_env": testTokenEnv(
        simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
    ),
    "cts_base_url": "https://cts.api.example.dev",
}


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


def _smallWithASingleFlowDb():
    """`small` with a `single` Flow DB, read back through the loader.

    `small` itself is `durable`, which local and kubeconfig refuse (they have
    no replicated storage); the policy under test does not depend on the
    Flow DB's storage.
    """
    document = json.loads(canonicalDocument(loadBuiltinShape("small")))
    document["spec"]["flowDb"]["profile"] = "single"
    return loadShapeDocument(json.dumps(document), source="small with a single Flow DB")


def _render(
    *, profile: str, require_tls: bool = False, config: dict[str, object] | None = None,
    flow_db_ha_profile: str = "single",
    mode: str = "fake",
) -> MaterializedCluster:
    request = MaterializeClusterManifestsRequest(
        **(_LUMESOF if mode == "lumesof" else {}),
        cluster_api_kube_api_endpoints=_KUBE_API_ENDPOINTS,
        # `small`: a `2/3` quorum, so the policy is checked across three
        # substrate replicas. The Flow DB profile is the shape's: `standard`'s
        # is `ha`; `small`'s is set to `single` here.
        shape=loadBuiltinShape("standard") if flow_db_ha_profile == "ha" else _smallWithASingleFlowDb(),
        profile=profile,
        output_dir="/unused",
        require_tls=require_tls,
        cluster_id=_CLUSTER_ID,
        namespace=_NAMESPACE,
        public_host=_PUBLIC_HOST,
        registry_base="registry.example.test/lumeflow",
        image_tag="1.2.3",
        stateful_storage_class="standard" if profile == "kubeconfig" else "",
    )
    builder = buildCluster(request=request)
    for key, value in (config or {}).items():
        builder.setConfig(key, value)
    with tempfile.TemporaryDirectory() as outputDir:
        return builder.materialize(output_dir=outputDir)


# --- A NetworkPolicy evaluator over the rendered objects ---------------------


@dataclass(frozen=True)
class _Pod:
    """A Pod as a policy sees it: its namespace's labels and its own."""

    namespace: str
    namespace_labels: dict[str, str]
    labels: dict[str, str]
    #: The Pod's address, read only under Calico semantics.
    ip: str = ""


@dataclass(frozen=True)
class _Outside:
    """A peer that is not a Pod: an address outside the cluster."""

    ip: str


def _matchLabels(selector: dict, labels: dict[str, str]) -> bool:
    if "matchExpressions" in selector:
        raise AssertionError(f"the evaluator handles matchLabels only: {selector}")
    return all(labels.get(key) == value for key, value in selector.get("matchLabels", {}).items())


def _peerMatches(peer: dict, *, policy_namespace: str, other, calico: bool = False) -> bool:
    """Whether `peer` selects `other`. An `ipBlock` never selects a Pod under
    Dataplane V2; under Calico (`calico`) it selects any Pod whose address it
    covers, which is how the local profile enforces it."""
    if "ipBlock" in peer:
        if isinstance(other, _Pod):
            if not calico:
                return False
            if not other.ip:
                raise AssertionError(f"a Pod judged under Calico needs an address: {other}")
        address = ipaddress.ip_address(other.ip)
        block = peer["ipBlock"]
        return address in ipaddress.ip_network(block["cidr"]) and not any(
            address in ipaddress.ip_network(excluded) for excluded in block.get("except", [])
        )
    if isinstance(other, _Outside):
        return False
    if "namespaceSelector" in peer:
        if not _matchLabels(peer["namespaceSelector"], other.namespace_labels):
            return False
    elif other.namespace != policy_namespace:
        # A podSelector alone selects Pods in the policy's own namespace.
        return False
    return _matchLabels(peer.get("podSelector", {}), other.labels)


def _portMatches(rule: dict, port: int) -> bool:
    ports = rule.get("ports")
    if not ports:
        return True
    return any(
        int(entry["port"]) == port and entry.get("protocol", "TCP") == "TCP" for entry in ports
    )


def _policyNamespace(policy: dict) -> str:
    return policy["metadata"].get("namespace") or _NAMESPACE


def _allows(
    policies: list[dict], *, pod: _Pod, other, port: int, direction: str, calico: bool = False
) -> bool:
    """Whether `pod` admits `other` (Ingress) or may reach it (Egress) on `port`."""
    peerKey = "from" if direction == "Ingress" else "to"
    rulesKey = direction.lower()
    selecting = [
        policy
        for policy in policies
        if _policyNamespace(policy) == pod.namespace
        and direction in policy["spec"].get("policyTypes", ["Ingress"])
        and _matchLabels(policy["spec"]["podSelector"], pod.labels)
    ]
    if not selecting:
        return True
    for policy in selecting:
        for rule in policy["spec"].get(rulesKey, []):
            peers = rule.get(peerKey)
            peerOk = not peers or any(
                _peerMatches(
                    peer, policy_namespace=_policyNamespace(policy), other=other, calico=calico
                )
                for peer in peers
            )
            if peerOk and _portMatches(rule, port):
                return True
    return False


def _connects(policies: list[dict], *, source, destination: _Pod, port: int) -> bool:
    """Egress from `source` (when it is a Pod) and ingress to `destination`."""
    if isinstance(source, _Pod) and not _allows(
        policies, pod=source, other=destination, port=port, direction="Egress"
    ):
        return False
    return _allows(policies, pod=destination, other=source, port=port, direction="Ingress")


class _RenderedCluster:
    """The Pods of a rendered cluster, by the workload that runs them."""

    def __init__(self, cluster: MaterializedCluster) -> None:
        self.policies = [r for r in cluster.resources if r.get("kind") == "NetworkPolicy"]
        self._namespaceLabels: dict[str, dict[str, str]] = {}
        for resource in cluster.resources:
            if resource.get("kind") == "Namespace":
                name = resource["metadata"]["name"]
                self._namespaceLabels[name] = {
                    **resource["metadata"].get("labels", {}),
                    _NAME_LABEL: name,
                }
        self._podLabels: dict[str, dict[str, str]] = {}
        for resource in cluster.resources:
            if resource.get("kind") in ("Deployment", "StatefulSet", "Job"):
                self._podLabels[resource["metadata"]["name"]] = dict(
                    resource["spec"]["template"]["metadata"].get("labels", {})
                )

    def workloadLabels(self):
        return self._podLabels.values()

    def pod(self, workload: str) -> _Pod:
        """A Pod of a rendered workload, with the labels its template gives it."""
        return _Pod(
            namespace=_NAMESPACE,
            namespace_labels=self._namespaceLabels[_NAMESPACE],
            labels=self._podLabels[workload],
        )

    def operatorPod(self) -> _Pod:
        """An operator Pod in the rendered legacy operator namespace, which
        carries the identity-namespace label every identity namespace has."""
        namespace = f"{_NAMESPACE}-operators"
        labels = next(
            policy["spec"]["podSelector"]["matchLabels"]
            for policy in self.policies
            if _policyNamespace(policy) == namespace and "Egress" in policy["spec"]["policyTypes"]
            and policy["spec"]["podSelector"]
        )
        return _Pod(namespace=namespace, namespace_labels=self._namespaceLabels[namespace], labels=dict(labels))

    @staticmethod
    def podIn(namespace: str, labels: dict[str, str], *, ip: str = "") -> _Pod:
        return _Pod(
            namespace=namespace, namespace_labels={_NAME_LABEL: namespace}, labels=labels, ip=ip
        )

    def connects(self, source, destination: _Pod, port: int) -> bool:
        return _connects(self.policies, source=source, destination=destination, port=port)


# --- The cases ---------------------------------------------------------------

_FLOW = 50070
_CONFIG = 50074
_OPNET = 50052
_OPNET_MANAGER = 50053
_OPNET_HIBERNATION = 50054
_SUBSTRATE_MANAGER = 50061
_SUBSTRATE_NODE = 50062
_SUBSTRATE_RAFT = 50063
_EXECUTOR = 50071
_SECURITY_CONTROLLER = 50076
_FAKE_AUTHORITY = 50077
_DB = 5432
_GATEWAY_HTTP = 8080
_GATEWAY_ORIGIN = 8443


class ExposureRenderTest(unittest.TestCase):
    def test_onlyThePublicOriginIsReachableFromOutsideOnEveryProvider(self) -> None:
        for profile in _PROFILES:
            for reachability in ("private", "public"):
                for requireTls in (False, True):
                    if profile == "kubeconfig" and requireTls:
                        continue  # The kubeconfig profile refuses internal TLS.
                    with self.subTest(profile=profile, reachability=reachability, tls=requireTls):
                        cluster = _render(
                            profile=profile, require_tls=requireTls, config={_REACHABILITY: reachability}
                        )
                        services = [r for r in cluster.resources if r.get("kind") == "Service"]
                        external = {
                            service["metadata"]["name"]: service["spec"]["type"]
                            for service in services
                            if service["spec"].get("type", "ClusterIP") != "ClusterIP"
                        }
                        expected = {"cluster-api-origin": "LoadBalancer"} if reachability == "public" else {}
                        self.assertEqual(external, expected)
                        for service in services:
                            name = service["metadata"]["name"]
                            self.assertFalse(
                                any("nodePort" in port for port in service["spec"]["ports"]), name
                            )
                            self.assertNotIn(
                                "networking.gke.io/load-balancer-type",
                                service["metadata"].get("annotations", {}),
                                name,
                            )
                            self.assertNotIn("loadBalancerIP", service["spec"], name)
                        gateway = next(s for s in services if s["metadata"]["name"] == "cluster-api")
                        self.assertEqual(gateway["spec"]["type"], "ClusterIP")

    def test_noPublishedAddressNamesTheNodeOrAPortOutsideTheCluster(self) -> None:
        """Every OpNet and Config Query address the cluster publishes, and every
        substrate redirect target, is an in-cluster Service: the node's address
        and the retired NodePorts appear nowhere a client reads an address."""
        retiredPorts = re.compile(r":(3005[0-9]|3006[0-9]|3007[0-9])\b")
        for profile in _PROFILES:
            with self.subTest(profile=profile):
                cluster = _render(profile=profile)
                exports = {entry.key: entry.value for entry in cluster.exports}
                self.assertEqual(
                    exports["opnet.operator_target"], f"tcp://opnet-server.{_NAMESPACE}:50052"
                )
                for key in ("opnet.substrate.node_control_target", "opnet.substrate.data_plane_target"):
                    self.assertEqual(exports[key], f"tcp://opnet-substrate-node.{_NAMESPACE}:50062", key)
                self.assertEqual(
                    exports["cluster.config_service.url"], f"tcp://config-query-server.{_NAMESPACE}:50074"
                )
                self.assertNotIn("opnet.substrate.data_plane_targets", exports)
                for key, value in exports.items():
                    if key.startswith(("opnet.", "cluster.config_service")):
                        self.assertNotIn(_PUBLIC_HOST, str(value), key)
                        self.assertIsNone(retiredPorts.search(str(value)), key)
                for resource in cluster.resources:
                    if resource.get("kind") != "Deployment":
                        continue
                    for container in resource["spec"]["template"]["spec"]["containers"]:
                        for arg in container.get("args", []):
                            self.assertNotIn(_PUBLIC_HOST, arg, resource["metadata"]["name"])
                            self.assertIsNone(retiredPorts.search(arg), arg)


class ControlNamespaceNetworkPolicyTest(unittest.TestCase):
    def _clusters(self):
        for profile in _PROFILES:
            yield profile, _RenderedCluster(_render(profile=profile))

    def test_theInternalCallGraphIsAllowed(self) -> None:
        for profile, cluster in self._clusters():
            gateway = cluster.pod("cluster-api")
            flow = cluster.pod("flow-server")
            opnet = cluster.pod("opnet-server")
            executor = cluster.pod("executor-control")
            config = cluster.pod("config-query-server")
            replica0 = cluster.pod("opnet-substrate-replica0")
            replica1 = cluster.pod("opnet-substrate-replica1")
            securityController = cluster.pod("security-controller")
            authority = cluster.pod("fake-identity-authority")
            database = cluster.pod("flow-db-rw")
            operator = cluster.operatorPod()
            allowed = (
                # The gateway's dependencies (design §8).
                ("gateway", gateway, "flow-server", flow, _FLOW),
                ("gateway", gateway, "config-query-server", config, _CONFIG),
                # OpNet Manager's own port; the gateway is not a controller
                # client (boundary design §13).
                ("gateway", gateway, "opnet-server manager", opnet, _OPNET_MANAGER),
                ("gateway", gateway, "substrate node", replica1, _SUBSTRATE_NODE),
                # Flow and OpNet internal dependencies.
                ("flow-server", flow, "config-query-server", config, _CONFIG),
                ("flow-server", flow, "opnet-server", opnet, _OPNET),
                ("flow-server", flow, "opnet-server manager", opnet, _OPNET_MANAGER),
                # The hibernation RPCs: Flow Server alone (substrate design §5.3).
                ("flow-server", flow, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                ("flow-server", flow, "executor-control", executor, _EXECUTOR),
                ("flow-server", flow, "security-controller", securityController, _SECURITY_CONTROLLER),
                ("flow-server", flow, "flow-db", database, _DB),
                ("opnet-server", opnet, "config-query-server", config, _CONFIG),
                ("opnet-server", opnet, "substrate manager", replica0, _SUBSTRATE_MANAGER),
                ("opnet-server", opnet, "substrate node", replica0, _SUBSTRATE_NODE),
                ("opnet-server", opnet, "flow-db", database, _DB),
                ("executor-control", executor, "config-query-server", config, _CONFIG),
                ("replica0", replica0, "replica1 raft", replica1, _SUBSTRATE_RAFT),
                ("replica0", replica0, "replica1 manager", replica1, _SUBSTRATE_MANAGER),
                ("replica0", replica0, "replica1 node", replica1, _SUBSTRATE_NODE),
                # The Security Controller's paths.
                ("security-controller", securityController, "fake authority", authority, _FAKE_AUTHORITY),
                ("security-controller", securityController, "flow-db", database, _DB),
                ("security-db-migrate", cluster.pod("security-db-migrate"), "flow-db", database, _DB),
                ("flow-db-migrate", cluster.pod("flow-db-migrate"), "flow-db", database, _DB),
                # Sidecar and operator traffic, unchanged.
                ("operator", operator, "opnet-server", opnet, _OPNET),
                ("operator", operator, "substrate node", replica1, _SUBSTRATE_NODE),
                ("operator", operator, "security-controller", securityController, _SECURITY_CONTROLLER),
                # The public origin, from anywhere.
                ("outside", _Outside(_OUTSIDE), "gateway origin", gateway, _GATEWAY_ORIGIN),
            )
            for sourceName, source, destinationName, destination, port in allowed:
                with self.subTest(profile=profile, path=f"{sourceName} -> {destinationName}:{port}"):
                    self.assertTrue(cluster.connects(source, destination, port))

    def test_directPathsToEveryOtherComponentAreDenied(self) -> None:
        for profile, cluster in self._clusters():
            outside = _Outside(_OUTSIDE)
            gateway = cluster.pod("cluster-api")
            flow = cluster.pod("flow-server")
            opnet = cluster.pod("opnet-server")
            config = cluster.pod("config-query-server")
            replica0 = cluster.pod("opnet-substrate-replica0")
            database = cluster.pod("flow-db-rw")
            operator = cluster.operatorPod()
            otherNamespace = cluster.podIn("default", {"app": "anything"})
            denied = (
                # Nothing outside reaches any component but the origin.
                ("outside", outside, "flow-server", flow, _FLOW),
                ("outside", outside, "config-query-server", config, _CONFIG),
                ("outside", outside, "opnet-server", opnet, _OPNET),
                ("outside", outside, "substrate node", replica0, _SUBSTRATE_NODE),
                ("outside", outside, "substrate manager", replica0, _SUBSTRATE_MANAGER),
                ("outside", outside, "executor-control", cluster.pod("executor-control"), _EXECUTOR),
                ("outside", outside, "security-controller", cluster.pod("security-controller"), _SECURITY_CONTROLLER),
                ("outside", outside, "fake authority", cluster.pod("fake-identity-authority"), _FAKE_AUTHORITY),
                ("outside", outside, "flow-db", database, _DB),
                ("outside", outside, "gateway HTTP", gateway, _GATEWAY_HTTP),
                # Another namespace is outside the graph too.
                ("default namespace", otherNamespace, "flow-server", flow, _FLOW),
                ("default namespace", otherNamespace, "substrate node", replica0, _SUBSTRATE_NODE),
                ("default namespace", otherNamespace, "flow-db", database, _DB),
                # Operators reach only OpNet's sidecar ports and the Security Controller.
                ("operator", operator, "flow-server", flow, _FLOW),
                ("operator", operator, "config-query-server", config, _CONFIG),
                ("operator", operator, "substrate manager", replica0, _SUBSTRATE_MANAGER),
                ("operator", operator, "flow-db", database, _DB),
                ("operator", operator, "gateway HTTP", gateway, _GATEWAY_HTTP),
                # The gateway reaches only its four dependencies.
                ("gateway", gateway, "executor-control", cluster.pod("executor-control"), _EXECUTOR),
                ("gateway", gateway, "security-controller", cluster.pod("security-controller"), _SECURITY_CONTROLLER),
                ("gateway", gateway, "flow-db", database, _DB),
                ("gateway", gateway, "substrate manager", replica0, _SUBSTRATE_MANAGER),
                # Nothing but Flow Server reaches the hibernation port.
                ("outside", outside, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                ("default namespace", otherNamespace, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                ("operator", operator, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                ("gateway", gateway, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                ("config-query-server", config, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                ("substrate replica", replica0, "opnet-server hibernation", opnet, _OPNET_HIBERNATION),
                # OpNet Manager returns node bind tokens and the controller
                # node's connection IDs: the control plane alone reaches it,
                # never an operator Pod (substrate design §16).
                ("operator", operator, "opnet-server manager", opnet, _OPNET_MANAGER),
                ("outside", outside, "opnet-server manager", opnet, _OPNET_MANAGER),
                ("default namespace", otherNamespace, "opnet-server manager", opnet, _OPNET_MANAGER),
                ("config-query-server", config, "opnet-server manager", opnet, _OPNET_MANAGER),
                ("substrate replica", replica0, "opnet-server manager", opnet, _OPNET_MANAGER),
                ("executor-control", cluster.pod("executor-control"), "opnet-server manager", opnet, _OPNET_MANAGER),
                # The gateway's OpNet client is the manager alone.
                ("gateway", gateway, "opnet-server controller", opnet, _OPNET),
                # And nothing but the gateway reaches Flow Server.
                ("opnet-server", opnet, "flow-server", flow, _FLOW),
                ("config-query-server", config, "flow-server", flow, _FLOW),
            )
            for sourceName, source, destinationName, destination, port in denied:
                with self.subTest(profile=profile, path=f"{sourceName} -> {destinationName}:{port}"):
                    self.assertFalse(cluster.connects(source, destination, port))

    def test_opnetServerIngressAdmitsNoOperatorPodToTheManagerPort(self) -> None:
        """The ingress side alone, so the operators' own egress policy cannot
        mask it: `opnet-server-ingress` admits an identity-namespace operator
        Pod to the controller's 50052 and never to the manager's 50053
        (substrate design §16, Kubernetes execution design §17.5.3)."""
        for profile, cluster in self._clusters():
            opnet = cluster.pod("opnet-server")
            for name, source in (
                ("legacy operator namespace", cluster.operatorPod()),
                (
                    "an identity namespace",
                    _Pod(
                        namespace="lumeflow-exposure-test-id-abc",
                        namespace_labels={
                            **namespacePosture.identityNamespaceSelector()["matchLabels"],
                            _NAME_LABEL: "lumeflow-exposure-test-id-abc",
                        },
                        labels={"app": "lumeflow-operator"},
                    ),
                ),
            ):
                with self.subTest(profile=profile, source=name):
                    self.assertTrue(
                        _allows(cluster.policies, pod=opnet, other=source, port=_OPNET, direction="Ingress")
                    )
                    self.assertFalse(
                        _allows(
                            cluster.policies, pod=opnet, other=source, port=_OPNET_MANAGER, direction="Ingress"
                        )
                    )

    def test_theGatewayEgressIsClusterDnsItsFourDependenciesTheApiServerAndCtsOnly(self) -> None:
        # The API server is the rendered Endpoints' address on their port
        # (`GET /v1/podhealth`); public 443 is CTS's `GET /v1/jwks`, on a
        # `lumesof` cluster only (boundary design sections 10.2 and 13).
        for mode in ("fake", "lumesof"):
            for profile in _PROFILES:
                cluster = _RenderedCluster(_render(profile=profile, mode=mode))
                gateway = cluster.pod("cluster-api")
                for name, destination, port, expected in (
                    ("kube-dns", cluster.podIn("kube-system", {"k8s-app": "kube-dns"}), 53, True),
                    ("node-local-dns", cluster.podIn("kube-system", {"k8s-app": "node-local-dns"}), 53, True),
                    ("flow-server", cluster.pod("flow-server"), _FLOW, True),
                    ("opnet-server manager", cluster.pod("opnet-server"), _OPNET_MANAGER, True),
                    ("opnet-server controller", cluster.pod("opnet-server"), _OPNET, False),
                    ("the API server", _Outside(_API_SERVER_IP), _API_SERVER_PORT, True),
                    ("the API server's address on 443", _Outside(_API_SERVER_IP), 443, False),
                    ("another node on the API server's port", _Outside("192.168.49.3"), _API_SERVER_PORT, False),
                    ("an outside address on 443", _Outside(_OUTSIDE), 443, mode == "lumesof"),
                    ("an outside address on 6443", _Outside(_OUTSIDE), 6443, False),
                    ("an outside address on 8443", _Outside(_OUTSIDE), 8443, False),
                    ("an outside address on 80", _Outside(_OUTSIDE), 80, False),
                    ("an outside address on 5432", _Outside(_OUTSIDE), _DB, False),
                    ("the metadata server on 443", _Outside("169.254.169.254"), 443, False),
                    ("a private address on 443", _Outside("10.20.30.40"), 443, False),
                    # A Service address in GKE's managed Service range, where a
                    # managed cluster that names no Service range gets them.
                    ("a GKE managed-range Service on 443", _Outside("34.118.224.10"), 443, False),
                    ("flow-db", cluster.pod("flow-db-rw"), _DB, False),
                ):
                    with self.subTest(mode=mode, profile=profile, destination=name):
                        self.assertEqual(
                            _allows(cluster.policies, pod=gateway, other=destination, port=port, direction="Egress"),
                            expected,
                        )

    def test_operatorPublicEgressDoesNotAdmitGkesManagedServiceRange(self) -> None:
        """The operators' public allowance reaches an outside address but not a
        Service address in GKE's managed Service range `34.118.224.0/20`, which
        is public space a managed cluster's Services are allocated from."""
        for profile, cluster in self._clusters():
            operator = cluster.operatorPod()
            for name, destination, expected in (
                ("an outside address", _Outside(_OUTSIDE), True),
                ("a GKE managed-range Service", _Outside("34.118.224.10"), False),
                ("the last address of GKE's managed range", _Outside("34.118.239.255"), False),
                ("the address after GKE's managed range", _Outside("34.118.240.0"), True),
            ):
                with self.subTest(profile=profile, destination=name):
                    self.assertEqual(
                        _allows(cluster.policies, pod=operator, other=destination, port=443, direction="Egress"),
                        expected,
                    )

    def test_underCalicoTheGatewaysAddressRulesReachNoPodOrServiceRange(self) -> None:
        """Calico matches an `ipBlock` against Pod addresses too (the local
        profile), so an address rule wider than the API server's `/32`s or
        public space would let the gateway reach other namespaces' Pods. Pods
        and Services sit in the cluster's private ranges (minikube's
        10.244.0.0/16 and 10.96.0.0/12, GKE's 10.x), as the kubeconfig
        preflight requires."""
        for mode in ("fake", "lumesof"):
            cluster = _RenderedCluster(_render(profile="local", mode=mode))
            gateway = cluster.pod("cluster-api")
            kubeSystem = cluster.podIn("kube-system", {"k8s-app": "metrics-server"}, ip="10.244.0.5")
            webhook = cluster.podIn("kube-system", {"app": "webhook"}, ip="10.244.0.9")
            identityPod = cluster.podIn(
                "lumeflow-exposure-test-id-abc", {"app": "operator"}, ip="10.244.1.7"
            )
            otherNamespace = cluster.podIn("default", {"app": "anything"}, ip="10.244.2.3")
            for name, destination, port, expected in (
                ("the API server", _Outside(_API_SERVER_IP), _API_SERVER_PORT, True),
                ("public 443", _Outside(_OUTSIDE), 443, mode == "lumesof"),
                ("a Service ClusterIP on 443", _Outside("10.96.0.1"), 443, False),
                ("a Service ClusterIP on the API server's port", _Outside("10.96.0.1"), _API_SERVER_PORT, False),
                *(
                    (f"{label} on {port}", pod, port, False)
                    for label, pod in (
                        ("a kube-system Pod", kubeSystem),
                        ("a kube-system webhook", webhook),
                        ("an identity-namespace Pod", identityPod),
                        ("a Pod in another namespace", otherNamespace),
                    )
                    for port in (443, 6443, _API_SERVER_PORT, 10250)
                ),
            ):
                with self.subTest(mode=mode, destination=name):
                    self.assertEqual(
                        _allows(
                            cluster.policies,
                            pod=gateway,
                            other=destination,
                            port=port,
                            direction="Egress",
                            calico=True,
                        ),
                        expected,
                    )

    def test_theHaDatabaseAdmitsTheControlNamespaceAndTheCnpgOperatorOnly(self) -> None:
        cluster = _RenderedCluster(_render(profile="gke", flow_db_ha_profile="ha"))
        # CloudNativePG creates the instance Pods; this is the label it gives them.
        instance = cluster.podIn(_NAMESPACE, {"cnpg.io/cluster": "flow-db"})
        self.assertTrue(cluster.connects(cluster.pod("flow-server"), instance, _DB))
        self.assertTrue(cluster.connects(instance, instance, _DB))
        self.assertTrue(cluster.connects(cluster.podIn("cnpg-system", {"app": "cnpg"}), instance, 8000))
        self.assertFalse(cluster.connects(_Outside(_OUTSIDE), instance, _DB))
        self.assertFalse(cluster.connects(cluster.operatorPod(), instance, _DB))

    def test_everyPolicySelectsARenderedWorkload(self) -> None:
        """A policy over a label no Pod carries protects nothing and admits
        nobody; each control-namespace policy selects at least one rendered
        workload (the HA database's Pods are CloudNativePG's, checked above)."""
        cluster = _RenderedCluster(_render(profile="gke"))
        workloadLabels = list(cluster.workloadLabels())
        for policy in cluster.policies:
            if _policyNamespace(policy) != _NAMESPACE:
                continue
            with self.subTest(policy=policy["metadata"]["name"]):
                self.assertTrue(
                    any(_matchLabels(policy["spec"]["podSelector"], labels) for labels in workloadLabels)
                )


if __name__ == "__main__":
    unittest.main()
