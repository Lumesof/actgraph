import contextlib
import dataclasses
import io
import json
import logging
import re
import tempfile
import unittest
from pathlib import Path

import yaml
from python.runfiles import Runfiles

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.cluster_shape import (
    BUILTIN_SHAPE_NAMES,
    loadBuiltinShape,
    parseResourceList,
)
from lumecode.actgraph.cluster.components import (
    CNPG_OPERATOR_DEPLOYMENT_NAME,
    loadVendoredCnpgOperatorManifest,
)
from lumecode.actgraph.cluster.local_provisioner import (
    ControlPlaneRequests,
    HostCapacity,
    MINIKUBE_SYSTEM_RESERVE_MEMORY_BYTES,
    MINIKUBE_SYSTEM_RESERVE_MILLICORES,
    LocalProvisioner,
    MinikubeNodeSize,
    controlPlaneRequests,
    minikubeNodeSize,
)
from lumecode.actgraph.cluster.shape_adjustments import adjustShapeForProvider
from lumecode.actgraph.cluster.materialize_cluster_manifests import materializeClusterManifests
from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    MaterializeClusterManifestsRequest,
    ProvisionRequest,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

_SMOKE_SCRIPT_RUNFILES_PATH = "_main/lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh"
_ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"


def _nodeItem(*, name: str, labels: dict, taints=(), kubelet_version: str = "v1.29.4") -> dict:
    """One `kubectl get nodes -o json` item, shaped as the API returns it."""
    return {
        "metadata": {"name": name, "labels": dict(labels)},
        "spec": {
            "taints": [
                {"key": key, "value": value, "effect": effect} for key, value, effect in taints
            ]
        },
        "status": {"nodeInfo": {"kubeletVersion": kubelet_version}},
    }


# The simulation's node split (CLUSTER_SHAPES_DESIGN.md section 8), written out:
# the keys are the contract with every control-plane workload and operator Pod.
_CONTROL_LABEL = {"lumesof.dev/control-pool": "true"}
_OPERATOR_LABEL = {"lumesof.dev/workload": "operator"}
_OPERATOR_TAINT = (("lumesof.dev/workload", "operator", "NoSchedule"),)
_KUBECTL = "kubectl --context minikube"
# The label and taint an older profile carries: two of its three nodes were
# reserved for operators and one for control services. Taken from the module
# under test rather than restated, so a test that proves the marker is stripped
# cannot pass against a provisioner that strips a different key.
_LEGACY_ROLE_KEY = kubernetesExecutor.LEGACY_NODE_ROLE_MARKER_KEY
_LEGACY_OPERATOR_LABEL = {_LEGACY_ROLE_KEY: "operator"}
_LEGACY_CONTROL_LABEL = {_LEGACY_ROLE_KEY: "control"}
_LEGACY_OPERATOR_TAINT = ((_LEGACY_ROLE_KEY, "operator", "NoSchedule"),)


def _controlLabelWrite(node: str) -> str:
    return f"{_KUBECTL} label node {node} lumesof.dev/control-pool=true --overwrite"


def _operatorWrites(node: str) -> list[str]:
    return [
        f"{_KUBECTL} label node {node} lumesof.dev/workload=operator --overwrite",
        f"{_KUBECTL} taint node {node} lumesof.dev/workload=operator:NoSchedule --overwrite",
    ]


#: A host far larger than any shape's local simulation needs.
_LARGE_HOST = HostCapacity(cpus=256, memoryBytes=2048 * 1024**3)


def _compliantNodesJson() -> str:
    """Node 1 the control node, nodes 2 and 3 operator nodes (section 8)."""
    return json.dumps(
        {
            "items": [
                _nodeItem(name="minikube", labels=_CONTROL_LABEL),
                _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                _nodeItem(name="minikube-m03", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
            ]
        }
    )


def _legacyNodesJson() -> str:
    """A profile created before pools existed: role labels and role taints."""
    return json.dumps(
        {
            "items": [
                _nodeItem(name="minikube", labels=dict(_LEGACY_CONTROL_LABEL)),
                _nodeItem(
                    name="minikube-m02",
                    labels=dict(_LEGACY_OPERATOR_LABEL),
                    taints=_LEGACY_OPERATOR_TAINT,
                ),
                _nodeItem(
                    name="minikube-m03",
                    labels=dict(_LEGACY_OPERATOR_LABEL),
                    taints=_LEGACY_OPERATOR_TAINT,
                ),
            ]
        }
    )


_PROFILE_LIST_COMMAND = ("minikube", "profile", "list", "-o", "json")
_MINIKUBE_STATUS_COMMAND = ("minikube", "--profile=minikube", "status")
_GET_NODES_COMMAND = ("kubectl", "--context", "minikube", "get", "nodes", "-o", "json")
_GET_CALICO_COMMAND = (
    "kubectl",
    "--context",
    "minikube",
    "get",
    "daemonset",
    "calico-node",
    "-n",
    "kube-system",
    "-o",
    "jsonpath={.metadata.name}",
)


def _profileListJson(
    *,
    name: str = "minikube",
    node_count: int = 3,
    cni: str = "calico",
    kubernetes_version: str = "v1.29.0",
    group: str = "valid",
) -> str:
    """`minikube profile list -o json`, shaped as minikube emits it."""
    return json.dumps(
        {
            group: [
                {
                    "Name": name,
                    "Config": {
                        "Name": name,
                        "Nodes": [{"Name": f"m{index:02d}"} for index in range(node_count)],
                        "KubernetesConfig": {
                            "CNI": cni,
                            "KubernetesVersion": kubernetes_version,
                        },
                    },
                }
            ]
        }
    )


_NO_PROFILES_JSON = json.dumps({"valid": [], "invalid": []})


class _TopologyProvisioner(LocalProvisioner):
    """A provisioner whose reads are configured and whose writes are recorded.

    `commands` records every `_runCommand`, not only kubectl, because the point
    of some of these tests is that `minikube start` and `minikube delete` were
    never issued.
    """

    def __init__(
        self,
        *,
        nodes_json: str = "",
        calico_name: str = "calico-node",
        profile_list_json: str = _NO_PROFILES_JSON,
        minikube_status: str = "",
    ) -> None:
        super().__init__(sleep_fn=lambda _: None)
        self._nodes_json = nodes_json
        self._calico_name = calico_name
        self._profile_list_json = profile_list_json
        self._minikube_status = minikube_status
        self.commands: list[tuple[str, ...]] = []
        self.captures: list[tuple[str, ...]] = []

    @property
    def kubectl_writes(self) -> list[tuple[str, ...]]:
        return self.commands

    def _captureCommand(self, *, command: list[str], check: bool = True) -> str:
        self.captures.append(tuple(command))
        if tuple(command) == _PROFILE_LIST_COMMAND:
            return self._profile_list_json
        if tuple(command) == _MINIKUBE_STATUS_COMMAND:
            return self._minikube_status
        if tuple(command) == _GET_NODES_COMMAND:
            return self._nodes_json
        if tuple(command) == _GET_CALICO_COMMAND:
            return self._calico_name
        raise AssertionError(f"Unexpected capture command: {command}")

    def _runCommand(self, *, command, check=True, stdout=None, stderr=None, start_new_session=False):
        self.commands.append(tuple(command))

        class _Completed:
            returncode = 0

        return _Completed()


class _ReconfiguringTopologyProvisioner(_TopologyProvisioner):
    """A profile whose node facts change once the reconfigure has run.

    A real reused profile does exactly this: the pre-start read sees the old
    shape, `configureMinikubeOperatorNodes` relabels, and the validation read
    that follows sees the new one. A fixed answer would let a reconfigure that
    did nothing still pass the validation after it.
    """

    def __init__(self, *, reconfigured_nodes_json: str, **kwargs) -> None:
        super().__init__(**kwargs)
        self._reconfigured_nodes_json = reconfigured_nodes_json

    def configureMinikubeOperatorNodes(self, *, request: ProvisionRequest) -> None:
        super().configureMinikubeOperatorNodes(request=request)
        self._nodes_json = self._reconfigured_nodes_json


_KUBERNETES_REQUEST = ProvisionRequest(
    provider_id="local",
    kube_context="minikube",
    namespace="lumeflow-local",
    executor_type=kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES,
)


class _TestLocalProvisioner(LocalProvisioner):
    def __init__(self, *, outputs: dict[tuple[str, ...], str]) -> None:
        super().__init__()
        self._outputs = outputs

    def _captureCommand(self, *, command: list[str], check: bool = True) -> str:
        _ = check
        try:
            return self._outputs[tuple(command)]
        except KeyError as exc:  # pragma: no cover - test setup bug
            raise AssertionError(f"Unexpected capture command: {command}") from exc


class _RecordingLocalProvisioner(LocalProvisioner):
    def __init__(self, *, host: HostCapacity = _LARGE_HOST) -> None:
        super().__init__(sleep_fn=lambda _: None, host_capacity_fn=lambda: host)
        self.events: list[str] = []

    def _requireHostTools(self) -> None:
        self.events.append("tools")

    def _requireSudoSession(self) -> None:
        self.events.append("sudo")

    def _stopSudoKeepalive(self) -> None:
        self.events.append("stop-sudo")

    def _startMinikubeRobust(self, *, request: ProvisionRequest) -> None:
        _ = request
        self.events.append("start-minikube")

    def _reconcileHostRoutingPolicy(self, *, request: ProvisionRequest) -> None:
        _ = request
        self.events.append("routing")

    def _switchKubectlContext(self, *, request: ProvisionRequest) -> None:
        _ = request
        self.events.append("switch")

    def _waitForKubeApiReady(self, *, request: ProvisionRequest) -> None:
        _ = request
        self.events.append("wait")

    def _getPublicHost(self, *, request: ProvisionRequest) -> str:
        _ = request
        return "192.168.49.2"

    def _removeHostRoutingPolicy(self, *, request: ProvisionRequest) -> None:
        _ = request
        self.events.append("remove-routing")

    def _resetMinikubeProfile(
        self, *, request: ProvisionRequest, requireDeleted: bool = False
    ) -> None:
        _ = request
        self.events.append("reset-require-deleted" if requireDeleted else "reset")


class LocalProvisionerTests(unittest.TestCase):
    def test_renderLaunchCommandMatchesLumectlWorkflow(self) -> None:
        provisioner = LocalProvisioner()
        request = ProvisionRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="192.168.49.2",
            executor_type=kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES,
            oci_registry_type="gcr",
        )
        command = provisioner.renderLaunchCommand(
            request=request,
            context=provisioner.resolveRuntimeContext(request=request),
        )

        # The installed lumectl is the command; the text names no repo path and
        # no Bazel, so a self-hoster can paste it.
        self.assertIn("  lumectl clusters create \\", command)
        self.assertIn("--provider=local \\", command)
        self.assertIn("--context=minikube \\", command)
        self.assertIn("--namespace=lumeflow-local \\", command)
        self.assertIn("--public-host=192.168.49.2 \\", command)
        self.assertIn("--oci-registry-type=gcr \\", command)
        self.assertIn("    --release=stable", command)
        self.assertIn("  lumectl clusters delete minikube \\\n    --provider=local\n", command)
        self.assertNotIn("bazel", command)
        self.assertNotIn("--build", command)
        self.assertNotIn("./lumecode/", command)

    def test_provisionRefusesWhenAHostToolIsMissing(self) -> None:
        """A clean VM without minikube got a FileNotFoundError traceback from
        subprocess; the provider now says what is missing before it runs sudo."""
        events: list[str] = []

        class _NoSudo(LocalProvisioner):
            def _requireSudoSession(self) -> None:
                events.append("sudo")

        provisioner = _NoSudo(which_fn=lambda tool: None if tool == "minikube" else f"/usr/bin/{tool}")
        with self.assertRaises(RuntimeError) as raised:
            provisioner.provision(request=ProvisionRequest(provider_id="local"))
        self.assertEqual(
            "minikube not found in PATH. The local provider needs minikube, kubectl and "
            "docker on this machine. The actgraph-local-k8s-tools package installs "
            "minikube and kubectl.",
            str(raised.exception),
        )
        self.assertEqual([], events)

    def test_provisionAndTeardownUseExpectedSteps(self) -> None:
        provisionEvents = _RecordingLocalProvisioner()
        provisionEvents.provision(request=ProvisionRequest(provider_id="local"))
        teardownEvents = _RecordingLocalProvisioner()
        teardownEvents.teardown(request=ProvisionRequest(provider_id="local"))

        self.assertEqual(
            provisionEvents.events,
            ["tools", "sudo", "start-minikube", "routing", "switch", "wait", "stop-sudo"],
        )
        self.assertEqual(
            teardownEvents.events,
            ["tools", "sudo", "remove-routing", "reset-require-deleted", "stop-sudo"],
        )


class MinikubeOperatorTopologyTests(unittest.TestCase):
    def test_startArgsAddThreeNodesCalicoAndPinnedVersion(self) -> None:
        provisioner = LocalProvisioner()

        args = provisioner.minikubeStartArgs(request=_KUBERNETES_REQUEST, profile_exists=False)

        self.assertIn("--nodes=3", args)
        self.assertIn("--cni=calico", args)
        self.assertIn(
            f"--kubernetes-version={kubernetesExecutor.DEFAULT_MINIKUBE_KUBERNETES_VERSION}",
            args,
        )

    def test_configureOperatorNodesLabelsNodeOneControlAndTaintsTheOthers(self) -> None:
        # The section 8 split, in minikube's name order: node 1 gets the
        # control label every control-plane workload requires, nodes 2 and 3
        # the operator class's label and taint. Nothing is removed from a
        # node that carries none of it.
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube-m03", labels={}),
                    _nodeItem(name="minikube", labels={}),
                    _nodeItem(name="minikube-m02", labels={}),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        provisioner.configureMinikubeOperatorNodes(request=_KUBERNETES_REQUEST)

        writes = [" ".join(command) for command in provisioner.kubectl_writes]
        self.assertEqual(
            writes,
            [
                _controlLabelWrite("minikube"),
                *_operatorWrites("minikube-m02"),
                *_operatorWrites("minikube-m03"),
            ],
        )

    def test_configureOperatorNodesMovesAReusedProfilesNodesToTheSplit(self) -> None:
        # A reused profile whose first node carries the operator class and whose
        # last carries the control label: the operator taint would keep every
        # control-plane workload off node 1, and the control label on node 3
        # would let the control plane land on an operator node.
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(name="minikube-m02", labels={}),
                    _nodeItem(name="minikube-m03", labels=_CONTROL_LABEL),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        provisioner.configureMinikubeOperatorNodes(request=_KUBERNETES_REQUEST)

        writes = [" ".join(command) for command in provisioner.kubectl_writes]
        self.assertEqual(
            writes,
            [
                _controlLabelWrite("minikube"),
                f"{_KUBECTL} label node minikube lumesof.dev/workload-",
                f"{_KUBECTL} taint node minikube lumesof.dev/workload-",
                *_operatorWrites("minikube-m02"),
                *_operatorWrites("minikube-m03"),
                f"{_KUBECTL} label node minikube-m03 lumesof.dev/control-pool-",
            ],
        )

    def test_configureOperatorNodesStripsTheRoleLabelAndTaintOfAnOlderProfile(self) -> None:
        # The regression this exists for: the stale role *taint* is not inert.
        # An operator Pod tolerates only the operator class's taint, so on a
        # reused profile it would stay Pending on a node still carrying it, and
        # nothing in a Pod's status would say why.
        provisioner = _TopologyProvisioner(nodes_json=_legacyNodesJson())

        provisioner.configureMinikubeOperatorNodes(request=_KUBERNETES_REQUEST)

        writes = [" ".join(command) for command in provisioner.kubectl_writes]
        for node in ("minikube", "minikube-m02", "minikube-m03"):
            self.assertIn(
                f"kubectl --context minikube label node {node} {_LEGACY_ROLE_KEY}-",
                writes,
            )
        for node in ("minikube-m02", "minikube-m03"):
            self.assertIn(
                f"kubectl --context minikube taint node {node} {_LEGACY_ROLE_KEY}-",
                writes,
            )

    def test_configureOperatorNodesLeavesEveryOtherLabelAlone(self) -> None:
        # Exactly one marker key is this provisioner's to remove. The Kubernetes
        # and minikube labels are load-bearing -- stripping
        # `node-role.kubernetes.io/control-plane`, whose key merely begins with
        # the marker's, or `kubernetes.io/hostname` would break the cluster --
        # and `team=blue` belongs to whoever put it there. A reconcile that
        # quietly deleted a self-hoster's own node labels would be a far worse
        # bug than a leftover marker.
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(
                        name="minikube",
                        labels={
                            "kubernetes.io/hostname": "minikube",
                            f"{_LEGACY_ROLE_KEY}.kubernetes.io/control-plane": "",
                            "minikube.k8s.io/primary": "true",
                            **_CONTROL_LABEL,
                        },
                    ),
                    _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(
                        name="minikube-m03",
                        labels={"team": "blue", "gpu": "true", **_OPERATOR_LABEL},
                        taints=_OPERATOR_TAINT,
                    ),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        provisioner.configureMinikubeOperatorNodes(request=_KUBERNETES_REQUEST)

        writes = [" ".join(command) for command in provisioner.kubectl_writes]
        self.assertEqual(
            [command for command in writes if command.endswith("-")], [], writes
        )
        self.assertEqual(
            writes,
            [
                _controlLabelWrite("minikube"),
                *_operatorWrites("minikube-m02"),
                *_operatorWrites("minikube-m03"),
            ],
        )

    def test_configureOperatorNodesStripsTheMarkerAndNothingBesideIt(self) -> None:
        # The two halves of the same reused profile: the marker goes, the
        # unrelated bare label stays.
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=dict(_LEGACY_CONTROL_LABEL)),
                    _nodeItem(
                        name="minikube-m02",
                        labels=dict(_LEGACY_OPERATOR_LABEL),
                        taints=_LEGACY_OPERATOR_TAINT,
                    ),
                    _nodeItem(name="minikube-m03", labels={"team": "blue"}),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        provisioner.configureMinikubeOperatorNodes(request=_KUBERNETES_REQUEST)

        writes = [" ".join(command) for command in provisioner.kubectl_writes]
        self.assertEqual(
            writes,
            [
                _controlLabelWrite("minikube"),
                f"kubectl --context minikube label node minikube {_LEGACY_ROLE_KEY}-",
                *_operatorWrites("minikube-m02"),
                f"kubectl --context minikube label node minikube-m02 {_LEGACY_ROLE_KEY}-",
                f"kubectl --context minikube taint node minikube-m02 {_LEGACY_ROLE_KEY}-",
                *_operatorWrites("minikube-m03"),
            ],
        )

    def test_configureOperatorNodesRejectsAProfileWithTheWrongNodeCount(self) -> None:
        nodes_json = json.dumps({"items": [_nodeItem(name="minikube", labels={})]})
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        with self.assertRaisesRegex(RuntimeError, "expected 3 minikube nodes but found 1"):
            provisioner.configureMinikubeOperatorNodes(request=_KUBERNETES_REQUEST)

        self.assertEqual(provisioner.kubectl_writes, [])

    def test_validateTopologyAcceptsACompliantProfile(self) -> None:
        provisioner = _TopologyProvisioner(nodes_json=_compliantNodesJson())

        provisioner.validateMinikubeOperatorTopology(request=_KUBERNETES_REQUEST)

    def test_validateTopologyRejectsAPreExistingSingleNodeProfile(self) -> None:
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels={}, kubelet_version="v1.28.3"),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json, calico_name="")

        with self.assertRaises(RuntimeError) as raised:
            provisioner.validateMinikubeOperatorTopology(request=_KUBERNETES_REQUEST)

        message = str(raised.exception)
        self.assertIn("does not match the Kubernetes operator executor topology", message)
        self.assertIn("expected 3 nodes but found 1", message)
        self.assertIn("calico-node DaemonSet is absent", message)
        self.assertIn("node(s) minikube should be the control node", message)
        self.assertIn("kubelet reports 'v1.28.3'", message)

    def test_validateTopologyRejectsAControlNodeCarryingTheOperatorTaint(self) -> None:
        # The operator taint keeps every control-plane workload off a node, so a
        # control-labelled node carrying it is not a control node.
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=_CONTROL_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(name="minikube-m03", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        with self.assertRaisesRegex(
            RuntimeError, r"node\(s\) minikube should be the control node"
        ):
            provisioner.validateMinikubeOperatorTopology(request=_KUBERNETES_REQUEST)

    def test_validateTopologyRejectsAnOperatorNodeMissingTheTaint(self) -> None:
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=_CONTROL_LABEL),
                    _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(name="minikube-m03", labels=_OPERATOR_LABEL),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        with self.assertRaisesRegex(
            RuntimeError, r"node\(s\) minikube-m03 should be operator nodes"
        ):
            provisioner.validateMinikubeOperatorTopology(request=_KUBERNETES_REQUEST)

    def test_validateTopologyRejectsAnOperatorNodeCarryingTheControlLabel(self) -> None:
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=_CONTROL_LABEL),
                    _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(
                        name="minikube-m03",
                        labels={**_OPERATOR_LABEL, **_CONTROL_LABEL},
                        taints=_OPERATOR_TAINT,
                    ),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        with self.assertRaisesRegex(RuntimeError, r"only the first node is the control node"):
            provisioner.validateMinikubeOperatorTopology(request=_KUBERNETES_REQUEST)

    def test_validateTopologyRejectsAnOldKubeletEvenWhenLabelledCorrectly(self) -> None:
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=_CONTROL_LABEL),
                    _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                    _nodeItem(
                        name="minikube-m03",
                        labels=_OPERATOR_LABEL,
                        taints=_OPERATOR_TAINT,
                        kubelet_version="v1.28.9",
                    ),
                ]
            }
        )
        provisioner = _TopologyProvisioner(nodes_json=nodes_json)

        with self.assertRaisesRegex(RuntimeError, r"node 'minikube-m03' kubelet reports 'v1.28.9'"):
            provisioner.validateMinikubeOperatorTopology(request=_KUBERNETES_REQUEST)

    def test_runtimeContextHasNoNamedPodRangeOrNodePoolForKubernetesExecutor(self) -> None:
        provisioner = _TopologyProvisioner(nodes_json=_compliantNodesJson())
        provisioner._getPublicHost = lambda *, request: "192.168.49.2"

        context = provisioner.resolveRuntimeContext(request=_KUBERNETES_REQUEST)

        self.assertEqual(context.executor_type, "kubernetes")
        # Minikube uses the cluster Pod CIDR rather than a second VPC subnet, so
        # there is no named Pod range; and no provider carries a node pool.
        self.assertEqual(context.executor_operator_pod_range_name, "")
        self.assertFalse(hasattr(context, "executor_operator_node_pool"))

    def test_launchCommandShowsKubernetesExecutorWorkflow(self) -> None:
        provisioner = LocalProvisioner()
        request = ProvisionRequest(
            provider_id="local",
            kube_context="minikube",
            namespace="lumeflow-local",
            public_host="192.168.49.2",
            executor_type=kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES,
            oci_registry_type="gcr",
        )

        command = provisioner.renderLaunchCommand(
            request=request,
            context=provisioner.resolveRuntimeContext(request=request),
        )

        self.assertIn("Executor type: kubernetes", command)
        self.assertIn(
            "Nodes: 1 control node (lumesof.dev/control-pool=true) and 2 operator nodes "
            "(lumesof.dev/workload=operator, tainted NoSchedule)",
            command,
        )
        # Kubernetes is the only executor, so the printed command names none.
        self.assertNotIn("--executor-type", command)

    def test_startRefusesAStoppedMismatchedProfileWithoutStartingOrDeletingIt(self) -> None:
        # The route that destroyed user state: a profile that exists but is
        # stopped skipped validation, got started with --nodes/--cni/--version it
        # cannot accept, failed, and the retry loop answered with
        # `minikube delete --purge`, which removes every profile on the machine.
        provisioner = _TopologyProvisioner(
            profile_list_json=_profileListJson(node_count=1, cni="", kubernetes_version="v1.28.3"),
            minikube_status="host: Stopped\nkubelet: Stopped\napiserver: Stopped",
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        # Asserted first, deliberately: this is the one that fails when the gate
        # regresses to requiring a *running* profile, and `--purge` deletes every
        # minikube profile on the machine, not only this one.
        issued = [" ".join(command) for command in provisioner.commands]
        self.assertEqual(
            [command for command in issued if "delete" in command or "--purge" in command],
            [],
            f"a mismatched profile must never be deleted: {issued}",
        )
        self.assertEqual(
            [command for command in issued if "start" in command],
            [],
            f"a mismatched profile must never be started: {issued}",
        )
        message = str(raised.exception)
        self.assertIn("will not delete it for you", message)
        self.assertIn("1 node(s)", message)
        self.assertIn("CNI '<default>'", message)
        self.assertIn("Kubernetes 'v1.28.3'", message)

    def test_startRefusesAStoppedProfileWithTheWrongCniEvenWhenOtherwiseCorrect(self) -> None:
        provisioner = _TopologyProvisioner(
            profile_list_json=_profileListJson(cni="bridge"),
            minikube_status="host: Stopped",
        )

        with self.assertRaisesRegex(RuntimeError, r"uses CNI 'bridge'"):
            provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        self.assertEqual(provisioner.commands, [])

    def test_startRefusesAProfileWhoseConfigCannotBeRead(self) -> None:
        # Fails closed. The alternative is a start that fails and a caller that
        # deletes the profile in response.
        provisioner = _TopologyProvisioner(
            profile_list_json=_profileListJson(node_count=3, cni="calico", kubernetes_version=""),
            minikube_status="host: Stopped",
        )

        with self.assertRaisesRegex(RuntimeError, r"Kubernetes '<unknown>'"):
            provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        self.assertEqual(provisioner.commands, [])

    def test_startValidatesLiveTopologyOfAMatchingRunningProfileBeforeReuse(self) -> None:
        # A running profile whose config matches but whose live nodes do not:
        # `configureMinikubeOperatorNodes` cannot repair a two-node cluster, so
        # reuse has to be refused rather than attempted.
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(name="minikube", labels=_CONTROL_LABEL),
                    _nodeItem(name="minikube-m02", labels=_OPERATOR_LABEL, taints=_OPERATOR_TAINT),
                ]
            }
        )
        provisioner = _TopologyProvisioner(
            nodes_json=nodes_json,
            profile_list_json=_profileListJson(),
            minikube_status="host: Running\nkubelet: Running\napiserver: Running",
        )

        with self.assertRaisesRegex(RuntimeError, r"expected 3 nodes but found 2"):
            provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        issued = [" ".join(command) for command in provisioner.commands]
        self.assertEqual([command for command in issued if "start" in command], [])
        self.assertEqual([command for command in issued if "delete" in command], [])

    def test_startProceedsWhenNoProfileExistsYet(self) -> None:
        provisioner = _TopologyProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_NO_PROFILES_JSON,
            minikube_status="host: Running\nkubelet: Running\napiserver: Running",
        )

        provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        issued = [" ".join(command) for command in provisioner.commands]
        self.assertTrue(
            any("start --install-addons=false" in command and "--nodes=3" in command for command in issued),
            issued,
        )
        self.assertEqual([command for command in issued if "delete" in command], [])

    def test_startSplitsTheNodesOfAReusedProfileThatPredatesTheSplit(self) -> None:
        # A profile created before the split: three nodes, correct CNI and
        # kubelet, role labels and role taints in place, and neither the
        # control label nor the operator class anywhere. Reuse must add them
        # and remove the stale taint, or no Pod on that cluster is placeable.
        #
        # The live validation that runs after the reconfigure reads the node
        # facts a second time, and by then the nodes are split -- so the read
        # answers with the reconfigured shape.
        provisioner = _ReconfiguringTopologyProvisioner(
            nodes_json=_legacyNodesJson(),
            reconfigured_nodes_json=_compliantNodesJson(),
            profile_list_json=_profileListJson(),
            minikube_status="host: Running\nkubelet: Running\napiserver: Running",
        )

        provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        writes = [" ".join(command) for command in provisioner.commands]
        self.assertIn(_controlLabelWrite("minikube"), writes)
        for node in ("minikube-m02", "minikube-m03"):
            for write in _operatorWrites(node):
                self.assertIn(write, writes)
        for node in ("minikube", "minikube-m02", "minikube-m03"):
            self.assertIn(
                f"kubectl --context minikube label node {node} {_LEGACY_ROLE_KEY}-",
                writes,
            )
        for node in ("minikube-m02", "minikube-m03"):
            self.assertIn(
                f"kubectl --context minikube taint node {node} {_LEGACY_ROLE_KEY}-",
                writes,
            )
        self.assertEqual([command for command in writes if "delete" in command], [])

    def test_startTreatsAnInvalidProfileAsExisting(self) -> None:
        # minikube reports a corrupt profile under "invalid". It is still on disk,
        # so a purge would take it -- refusing is the only safe answer.
        provisioner = _TopologyProvisioner(
            profile_list_json=_profileListJson(node_count=1, group="invalid"),
            minikube_status="",
        )

        with self.assertRaisesRegex(RuntimeError, r"1 node\(s\)"):
            provisioner._startMinikubeRobust(request=_KUBERNETES_REQUEST)

        self.assertEqual(provisioner.commands, [])

    def test_provisionProducesAKubernetesRuntimeContext(self) -> None:
        provisioner = _RecordingLocalProvisioner()

        result = provisioner.provision(request=_KUBERNETES_REQUEST)

        self.assertTrue(result.created)
        self.assertEqual(result.runtime_context.executor_type, "kubernetes")


class _FailingFirstStartProvisioner(_TopologyProvisioner):
    """The first `minikube start` fails, as a broken start does.

    A `minikube delete --purge` removes the profile, so the profile list read
    after it answers with no profiles, as minikube would.
    """

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self._startFailed = False

    def _runCommand(self, *, command, check=True, stdout=None, stderr=None, start_new_session=False):
        completed = super()._runCommand(command=command, check=check)
        if "delete" in command and "--purge" in command:
            self._profile_list_json = _NO_PROFILES_JSON
        if "start" in command and not self._startFailed:
            self._startFailed = True

            class _Failed:
                returncode = 1

            return _Failed()
        return completed


class _AlwaysFailingStartProvisioner(_TopologyProvisioner):
    """Every `minikube start` fails."""

    def _runCommand(self, *, command, check=True, stdout=None, stderr=None, start_new_session=False):
        completed = super()._runCommand(command=command, check=check)
        if "start" in command:

            class _Failed:
                returncode = 1

            return _Failed()
        return completed


class _UnhealthyFirstStartProvisioner(_TopologyProvisioner):
    """The first `minikube start` succeeds but the control plane never comes up.

    `minikube status` reports the profile stopped until a `minikube delete
    --purge` removes it; the profile created after that runs.
    """

    def _runCommand(self, *, command, check=True, stdout=None, stderr=None, start_new_session=False):
        completed = super()._runCommand(command=command, check=check)
        if "delete" in command and "--purge" in command:
            self._profile_list_json = _NO_PROFILES_JSON
            self._minikube_status = _RUNNING_STATUS
        return completed


_TWO_INSECURE_REGISTRIES = ("host.minikube.internal:5000", "10.0.0.0/8")
_INSECURE_REGISTRY_FLAGS = [
    "--insecure-registry=host.minikube.internal:5000",
    "--insecure-registry=10.0.0.0/8",
]
_INSECURE_REGISTRY_WARNING = "WARNING: --insecure-registry is a setting of the minikube profile"
_INSECURE_REGISTRY_RECREATED = (
    "The profile is created again with --insecure-registry host.minikube.internal:5000, 10.0.0.0/8."
)
_RUNNING_STATUS = "host: Running\nkubelet: Running\napiserver: Running"


class MinikubeInsecureRegistryTests(unittest.TestCase):
    """`--insecure-registry` reaches `minikube start` only when it creates the profile."""

    def _request(self, *insecure_registries: str) -> ProvisionRequest:
        return dataclasses.replace(_KUBERNETES_REQUEST, insecure_registries=tuple(insecure_registries))

    def _startCommands(self, provisioner: _TopologyProvisioner) -> list[list[str]]:
        return [
            list(command)
            for command in provisioner.commands
            if command[:2] == ("minikube", "--profile=minikube") and command[2] == "start"
        ]

    def _start(self, provisioner: _TopologyProvisioner, request: ProvisionRequest) -> str:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            provisioner._startMinikubeRobust(request=request)
        return printed.getvalue()

    def test_aNewProfileStartsWithEachInsecureRegistry(self) -> None:
        provisioner = _TopologyProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_NO_PROFILES_JSON,
            minikube_status=_RUNNING_STATUS,
        )

        printed = self._start(provisioner, self._request(*_TWO_INSECURE_REGISTRIES))

        starts = self._startCommands(provisioner)
        self.assertEqual(len(starts), 1, starts)
        self.assertEqual(starts[0][-2:], _INSECURE_REGISTRY_FLAGS)
        self.assertNotIn(_INSECURE_REGISTRY_WARNING, printed)

    def test_withoutInsecureRegistriesTheStartArgsAreUnchanged(self) -> None:
        provisioner = _TopologyProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_NO_PROFILES_JSON,
            minikube_status=_RUNNING_STATUS,
        )

        self._start(provisioner, self._request())

        self.assertEqual(
            self._startCommands(provisioner),
            [
                [
                    "minikube",
                    "--profile=minikube",
                    "start",
                    "--install-addons=false",
                    "--network=bridge",
                    "--nodes=3",
                    "--cni=calico",
                    f"--kubernetes-version={kubernetesExecutor.DEFAULT_MINIKUBE_KUBERNETES_VERSION}",
                    *minikubeNodeSize(loadBuiltinShape("test")).startArgs(),
                ]
            ],
        )

    def test_anExistingProfileStartsWithoutThemAndWarnsOnce(self) -> None:
        provisioner = _TopologyProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_profileListJson(),
            minikube_status=_RUNNING_STATUS,
        )

        printed = self._start(provisioner, self._request(*_TWO_INSECURE_REGISTRIES))

        starts = self._startCommands(provisioner)
        self.assertEqual(len(starts), 1, starts)
        self.assertEqual([arg for arg in starts[0] if "insecure-registry" in arg], [])
        self.assertEqual(printed.count(_INSECURE_REGISTRY_WARNING), 1, printed)
        self.assertIn("minikube delete --profile=minikube", printed)
        issued = [" ".join(command) for command in provisioner.commands]
        self.assertEqual([command for command in issued if "delete" in command], [])

    def test_theStartAfterAResetCreatesTheProfileWithThem(self) -> None:
        # The profile exists, so the first start leaves the flags out. It fails,
        # the reset deletes the profile, and the retry creates it with the flags.
        provisioner = _FailingFirstStartProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_profileListJson(),
            minikube_status=_RUNNING_STATUS,
        )

        printed = self._start(provisioner, self._request(*_TWO_INSECURE_REGISTRIES))

        starts = self._startCommands(provisioner)
        self.assertEqual(len(starts), 2, starts)
        self.assertEqual([arg for arg in starts[0] if "insecure-registry" in arg], [])
        self.assertEqual(starts[1][-2:], _INSECURE_REGISTRY_FLAGS)
        issued = [" ".join(command) for command in provisioner.commands]
        self.assertIn("minikube --profile=minikube delete --purge", issued)
        self.assertEqual(printed.count(_INSECURE_REGISTRY_WARNING), 1, printed)
        self.assertEqual(printed.count(_INSECURE_REGISTRY_RECREATED), 1, printed)

    def test_theStartAfterAnUnhealthyResetCreatesTheProfileWithThem(self) -> None:
        # The first start succeeds on the existing profile but the control plane
        # never comes up. The reset deletes the profile and the retry creates it
        # with the flags.
        provisioner = _UnhealthyFirstStartProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_profileListJson(),
            minikube_status="host: Stopped\nkubelet: Stopped\napiserver: Stopped",
        )

        printed = self._start(provisioner, self._request(*_TWO_INSECURE_REGISTRIES))

        starts = self._startCommands(provisioner)
        self.assertEqual(len(starts), 2, starts)
        self.assertEqual([arg for arg in starts[0] if "insecure-registry" in arg], [])
        self.assertEqual(starts[1][-2:], _INSECURE_REGISTRY_FLAGS)
        self.assertIn("minikube reported unhealthy control-plane after start.", printed)
        issued = [" ".join(command) for command in provisioner.commands]
        self.assertIn("minikube --profile=minikube delete --purge", issued)
        self.assertEqual(printed.count(_INSECURE_REGISTRY_WARNING), 1, printed)
        self.assertEqual(printed.count(_INSECURE_REGISTRY_RECREATED), 1, printed)

    def test_whenEveryStartFailsTheRecreateLineNeverPrintsAfterTheLastReset(self) -> None:
        # Each failed start resets the profile. No start follows the last reset,
        # so the line would name a profile that is never created. The first two
        # resets are each followed by a start, so the line prints twice.
        provisioner = _AlwaysFailingStartProvisioner(
            nodes_json=_compliantNodesJson(),
            profile_list_json=_NO_PROFILES_JSON,
            minikube_status=_RUNNING_STATUS,
        )

        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            with self.assertRaisesRegex(RuntimeError, "minikube failed to start after 3 attempts"):
                provisioner._startMinikubeRobust(request=self._request(*_TWO_INSECURE_REGISTRIES))

        self.assertEqual(len(self._startCommands(provisioner)), 3)
        lines = [line.strip() for line in printed.getvalue().splitlines()]
        self.assertEqual(lines.count(_INSECURE_REGISTRY_RECREATED), 2, lines)
        lastStart = max(
            index for index, line in enumerate(lines) if line.startswith("==> Starting minikube")
        )
        self.assertNotIn(_INSECURE_REGISTRY_RECREATED, lines[lastStart:], lines)

    def test_withoutValuesNoProfileListIsRead(self) -> None:
        # A local-executor request runs no operator-executor validation, so a
        # `minikube profile list` here could only come from the flag's check.
        provisioner = _TopologyProvisioner(
            profile_list_json=_profileListJson(),
            minikube_status=_RUNNING_STATUS,
        )

        self._start(
            provisioner,
            ProvisionRequest(provider_id="local", kube_context="minikube", executor_type="local"),
        )

        self.assertEqual(len(self._startCommands(provisioner)), 1)
        self.assertNotIn(_PROFILE_LIST_COMMAND, provisioner.captures)


class HostCapacityTests(unittest.TestCase):
    """The refusal before minikube starts (CLUSTER_SHAPES_DESIGN.md section 8)."""

    def _request(self, shapeName: str) -> ProvisionRequest:
        # The adjusted shape, as `lumectl clusters create` passes it.
        shape = adjustShapeForProvider(providerId="local", shape=loadBuiltinShape(shapeName)).adjusted
        return dataclasses.replace(_KUBERNETES_REQUEST, shape=shape)

    def test_aHostTooSmallForThreeNodesIsRefusedBeforeMinikubeStarts(self) -> None:
        request = self._request("standard")
        size = minikubeNodeSize(request.shape)
        # One CPU and one GiB short of three nodes.
        host = HostCapacity(cpus=size.cpus * 3 - 1, memoryBytes=(size.memoryGib * 3 - 1) * 1024**3)
        provisioner = _RecordingLocalProvisioner(host=host)

        with self.assertRaises(RuntimeError) as raised:
            provisioner.provision(request=request)

        message = str(raised.exception)
        logger.info(f"refusal: {message}")
        self.assertIn(f"{size.cpus * 3} CPUs (this host has {size.cpus * 3 - 1})", message)
        self.assertIn(f"{size.memoryGib * 3} GiB of memory", message)
        self.assertIn("--shape=standard on --provider=local needs 3 minikube nodes", message)
        self.assertIn("Try a smaller shape: --shape=small.", message)
        self.assertIn("Nothing was started.", message)
        # Before sudo, and before anything starts.
        self.assertEqual(provisioner.events, ["tools"])

    def test_onlyTheShortResourceIsNamed(self) -> None:
        request = self._request("test")
        size = minikubeNodeSize(request.shape)
        host = HostCapacity(cpus=size.cpus * 3, memoryBytes=(size.memoryGib * 3 - 1) * 1024**3)

        with self.assertRaises(RuntimeError) as raised:
            _RecordingLocalProvisioner(host=host).provision(request=request)

        message = str(raised.exception)
        self.assertIn("GiB of memory", message)
        self.assertNotIn("CPUs (this host has", message)
        self.assertIn("--shape=test is the smallest built-in shape", message)

    def test_aHostOfExactlyThreeNodesIsAccepted(self) -> None:
        request = self._request("standard")
        size = minikubeNodeSize(request.shape)
        host = HostCapacity(cpus=size.cpus * 3, memoryBytes=size.memoryGib * 3 * 1024**3)
        provisioner = _RecordingLocalProvisioner(host=host)

        provisioner.provision(request=request)

        self.assertIn("start-minikube", provisioner.events)


def _renderLocal(shapeName: str) -> list[dict]:
    """Every resource a real local deploy of `shapeName` renders, fake authority included."""
    with tempfile.TemporaryDirectory() as outputDir:
        materializeClusterManifests(
            request=MaterializeClusterManifestsRequest(
                profile="local",
                output_dir=outputDir,
                image_tag="test-tag",
                service_identity_authority="fake",
                organization_id=_ORGANIZATION_ID,
                shape=loadBuiltinShape(shapeName),
            )
        )
        with (Path(outputDir) / "manifests" / "all-resources.yaml").open(encoding="utf-8") as stream:
            return [doc for doc in yaml.safe_load_all(stream) if doc is not None]


def _summedRequests(pods: list[tuple[str, int, list[dict]]]) -> ControlPlaneRequests:
    cpu = 0
    memory = 0
    for name, count, resourcesBlocks in pods:
        for resources in resourcesBlocks:
            requests = parseResourceList(resources["requests"], source=name)
            cpu += requests.cpuMillicores() * count
            memory += requests.memoryBytes() * count
    return ControlPlaneRequests(cpuMillicores=cpu, memoryBytes=memory)


def _longRunningPods(docs: list[dict]) -> list[tuple[str, int, list[dict]]]:
    """(name, pod count, each container's resources) for every rendered pod that
    stays up: Deployments and StatefulSets by replicas, a CloudNativePG
    `Cluster` by instances. Jobs run to completion before the deploy ends."""
    pods = []
    for doc in docs:
        kind = doc.get("kind")
        name = doc["metadata"]["name"]
        if kind in ("Deployment", "StatefulSet"):
            podSpec = doc["spec"]["template"]["spec"]
            containers = [*podSpec.get("initContainers", []), *podSpec["containers"]]
            blocks = [c["resources"] for c in containers if c.get("resources", {}).get("requests")]
            pods.append((f"{kind}/{name}", int(doc["spec"].get("replicas", 1)), blocks))
        elif kind == "Cluster" and doc["apiVersion"].startswith("postgresql.cnpg.io/"):
            pods.append((f"Cluster/{name}", int(doc["spec"]["instances"]), [doc["spec"]["resources"]]))
    return pods


def _vendoredCnpgOperatorPods() -> list[tuple[str, int, list[dict]]]:
    for doc in loadVendoredCnpgOperatorManifest():
        if doc.get("kind") == "Deployment" and doc["metadata"]["name"] == CNPG_OPERATOR_DEPLOYMENT_NAME:
            return [
                (
                    f"Deployment/{CNPG_OPERATOR_DEPLOYMENT_NAME}",
                    int(doc["spec"].get("replicas", 1)),
                    [c["resources"] for c in doc["spec"]["template"]["spec"]["containers"]],
                )
            ]
    raise AssertionError("the vendored CloudNativePG manifest has no operator Deployment")


class MinikubeNodeSizeTests(unittest.TestCase):
    """The section 8 sizing rule against what a real local deploy renders."""

    def test_theTestShapeSizesEachNodeAtNineGibAndThreeCpus(self) -> None:
        # test: 1600m and 7140Mi of requests (its eight rendered components, the
        # fake identity authority's 50m/128Mi and the CloudNativePG operator's
        # 100m/100Mi). CPU: the larger of plus 25% (2000m) and plus the
        # 1100m kube-system reserve (2700m) is 3 CPUs; memory: the larger of
        # plus 25% (8925Mi) and plus the 1 GiB reserve (8164Mi) is 9 GiB.
        requests = controlPlaneRequests(loadBuiltinShape("test"))
        self.assertEqual(
            requests, ControlPlaneRequests(cpuMillicores=1600, memoryBytes=7140 * 1024**2)
        )
        self.assertEqual(minikubeNodeSize(loadBuiltinShape("test")), MinikubeNodeSize(cpus=3, memoryGib=9))

    def test_everyBuiltinShapeFitsItsControlPlaneBesideTheSystemPods(self) -> None:
        # Sized as the production caller sizes it, `minikubeNodeSize(localShape(...))`:
        # from the shape adjusted for local. Each node must hold the control
        # plane's requests and the kube-system pods node 1 also runs.
        for shapeName in BUILTIN_SHAPE_NAMES:
            with self.subTest(shape=shapeName):
                adjusted = adjustShapeForProvider(
                    providerId="local", shape=loadBuiltinShape(shapeName)
                ).adjusted
                requests = controlPlaneRequests(adjusted)
                size = minikubeNodeSize(adjusted)
                logger.info(f"{shapeName}: requests {requests}, node size {size}")
                self.assertGreaterEqual(
                    size.cpus * 1000, requests.cpuMillicores + MINIKUBE_SYSTEM_RESERVE_MILLICORES
                )
                self.assertGreaterEqual(
                    size.memoryGib * 1024**3,
                    requests.memoryBytes + MINIKUBE_SYSTEM_RESERVE_MEMORY_BYTES,
                )

    def test_theSizingCountsEveryControlPlanePodTheLocalRenderRuns(self) -> None:
        # Every long-running pod of a real local render of the shape, plus the
        # CloudNativePG operator at its vendored manifest's requests whether or
        # not this profile plans it (section 8 counts it either way). `standard`
        # renders three substrate replicas and three Flow DB instances.
        for shapeName in ("test", "standard"):
            with self.subTest(shape=shapeName):
                docs = _renderLocal(shapeName)
                pods = _longRunningPods(docs)
                if not any(name == f"Deployment/{CNPG_OPERATOR_DEPLOYMENT_NAME}" for name, _, _ in pods):
                    pods += _vendoredCnpgOperatorPods()
                for name, count, blocks in pods:
                    logger.info(f"{shapeName}: {name} x{count} {[b['requests'] for b in blocks]}")
                self.assertEqual(
                    controlPlaneRequests(loadBuiltinShape(shapeName)), _summedRequests(pods)
                )

    def test_startArgsSizeEveryNodeFromTheAdjustedShape(self) -> None:
        # Local renders every component at `test`'s resources (section 8.1), so
        # a `standard` node is sized from the adjusted shape -- its three
        # substrate replicas and three Flow DB instances at `test`'s requests --
        # whether the request carries the adjusted shape or the one as written.
        provisioner = LocalProvisioner()
        standard = loadBuiltinShape("standard")
        adjusted = adjustShapeForProvider(providerId="local", shape=standard).adjusted
        for shape, expected in (
            (None, minikubeNodeSize(loadBuiltinShape("test"))),
            (adjusted, minikubeNodeSize(adjusted)),
            (standard, minikubeNodeSize(adjusted)),
        ):
            with self.subTest(shape=None if shape is None else shape.metadata.name):
                args = provisioner.minikubeStartArgs(
                    request=dataclasses.replace(_KUBERNETES_REQUEST, shape=shape), profile_exists=False
                )
                self.assertEqual(args[-2:], [f"--memory={expected.memoryGib}g", f"--cpus={expected.cpus}"])
        self.assertNotEqual(minikubeNodeSize(adjusted), minikubeNodeSize(standard))
        self.assertNotEqual(minikubeNodeSize(adjusted), minikubeNodeSize(loadBuiltinShape("test")))

    def test_aSmallControlPlaneIsRaisedToTheMinimumNodeSize(self) -> None:
        test = loadBuiltinShape("test")
        tiny = test.spec.components.flowServer.__class__(
            requests=parseResourceList({"cpu": "1m", "memory": "1Mi"}, source="tiny"),
            limits=parseResourceList({"cpu": "1m", "memory": "1Mi"}, source="tiny"),
        )
        components = dataclasses.replace(
            test.spec.components,
            **{field.name: tiny for field in dataclasses.fields(test.spec.components)},
        )
        shape = dataclasses.replace(test, spec=dataclasses.replace(test.spec, components=components))

        self.assertEqual(minikubeNodeSize(shape), MinikubeNodeSize(cpus=2, memoryGib=4))

    def test_theSmokeScriptStartsMinikubeAtTheTestShapesSize(self) -> None:
        path = Runfiles.Create().Rlocation(_SMOKE_SCRIPT_RUNFILES_PATH)
        script = Path(path).read_text(encoding="utf-8")
        block = re.search(r"^MINIKUBE_START_ARGS=\(\n(.*?)^\)", script, re.MULTILINE | re.DOTALL)
        self.assertIsNotNone(block)
        scriptArgs = block.group(1).split()
        expected = minikubeNodeSize(loadBuiltinShape("test")).startArgs()
        self.assertEqual([a for a in scriptArgs if a.startswith(("--memory=", "--cpus="))], expected)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
