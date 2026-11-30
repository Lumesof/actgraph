"""Unit tests for the kubeconfig provisioner.

Every test drives the real provisioner against a fake command runner keyed on
exact command strings, and the canned answers are shaped like the Kubernetes
API's own JSON. The point of most of these tests is which commands were issued,
so asserting on the returned facts alone would not be enough: a reader that
wrote to the cluster would still produce the right facts.
"""

from __future__ import annotations

import contextlib
import io
import json
import subprocess
import unittest

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.kubeconfig_preflight import (
    CLUSTER_DNS_POD_SELECTOR,
    KUBECONFIG_RBAC_CHECKS,
    KubeconfigPreflightOptions,
    describeRbacCheck,
)
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.kubeconfig_provisioner import (
    DEFAULT_KUBECONFIG_NAMESPACE,
    EGRESS_PROBE_IMAGE,
    EGRESS_PROBE_POD_NAME,
    KubeconfigProvisioner,
)
from lumecode.actgraph.cluster.image_pinning import ImageLookup, LookupOutcome
from lumecode.actgraph.cluster.models import ProvisionRequest


_CONTEXT = "byo"
_PREFIX = f"kubectl --context {_CONTEXT}"
_NAMESPACE = "actgraph"
_OPERATOR_NAMESPACE = "actgraph-operators"
# The node split a cluster's administrator gives its nodes (CLUSTER_SHAPES_DESIGN.md
# section 8), written out: the keys are the contract with the cluster.
_CONTROL_LABELS = {"lumesof.dev/control-pool": "true"}
_OPERATOR_LABELS = {"lumesof.dev/workload": "operator"}
_OPERATOR_TAINTS = (("lumesof.dev/workload", "operator", "NoSchedule"),)
_STORAGE_CLASS = "standard-csi"
_CSI_PROVISIONER = "ebs.csi.example.com"

_VERSION_COMMAND = f"{_PREFIX} version -o json"
_NODES_COMMAND = f"{_PREFIX} get nodes -o json"
_DNS_COMMAND = f"{_PREFIX} -n kube-system get pods -l {CLUSTER_DNS_POD_SELECTOR} -o json"
_SERVICE_IP_COMMAND = f"{_PREFIX} get svc kubernetes -o jsonpath={{.spec.clusterIP}}"
_APISERVER_COMMAND = f"{_PREFIX} -n kube-system get pods -l component=kube-apiserver -o json"
_STORAGE_CLASS_COMMAND = f"{_PREFIX} get storageclass -o json"
_CSI_DRIVER_COMMAND = f"{_PREFIX} get csidriver -o json"
_NETWORK_AGENT_COMMAND = f"{_PREFIX} -n kube-system get daemonsets,deployments -o json"
_CALICO_SYSTEM_AGENT_COMMAND = (
    f"{_PREFIX} -n calico-system get daemonsets,deployments -o json"
)
_PROBE_NAMESPACE_READ = f"{_PREFIX} get namespace {_OPERATOR_NAMESPACE}"
_PROBE_NAMESPACE_CREATE = f"{_PREFIX} create namespace {_OPERATOR_NAMESPACE}"
_PROBE_APPLY = f"{_PREFIX} -n {_OPERATOR_NAMESPACE} apply -f -"
_PROBE_WAIT = (
    f"{_PREFIX} -n {_OPERATOR_NAMESPACE} wait "
    f"--for=jsonpath={{.status.phase}}=Succeeded pod/{EGRESS_PROBE_POD_NAME} --timeout=60s"
)
_PROBE_STATUS = f"{_PREFIX} -n {_OPERATOR_NAMESPACE} get pod {EGRESS_PROBE_POD_NAME} -o json"


def _probePodJson(
    *,
    phase: str = "Succeeded",
    waiting_reason: str = "",
    waiting_message: str = "",
    scheduled: bool = True,
    schedule_reason: str = "",
) -> str:
    """The probe Pod, shaped as `kubectl get pod -o json` returns it."""
    container = {"name": "probe", "state": {"running": {}}}
    if waiting_reason:
        container["state"] = {
            "waiting": {"reason": waiting_reason, "message": waiting_message}
        }
    conditions = [
        {
            "type": "PodScheduled",
            "status": "True" if scheduled else "False",
            "reason": schedule_reason,
            "message": "",
        }
    ]
    return json.dumps(
        {
            "metadata": {"name": EGRESS_PROBE_POD_NAME},
            "status": {
                "phase": phase,
                "containerStatuses": [container],
                "conditions": conditions,
            },
        }
    )
_PROBE_DELETE = (
    f"{_PREFIX} -n {_OPERATOR_NAMESPACE} delete pod {EGRESS_PROBE_POD_NAME} "
    "--ignore-not-found --wait"
)

#: The commands the preflight is allowed to issue that are not reads. Anything
#: else it issues is a write to a cluster ActGraph did not create.
_ALLOWED_PREFLIGHT_WRITES = (
    _PROBE_NAMESPACE_CREATE,
    _PROBE_APPLY,
    _PROBE_WAIT,
    _PROBE_DELETE,
)

#: The kubectl commands that only read. `auth can-i ` is spelled out because
#: `kubectl auth reconcile` writes RBAC objects.
_READ_ONLY_VERBS = ("version ", "get ", "auth can-i ")


def _nodeItem(
    *,
    name: str,
    labels: dict,
    taints=(),
    kubelet_version: str = "v1.29.4",
    ready: bool = True,
    pod_cidr: str = "10.244.0.0/24",
) -> dict:
    """One `kubectl get nodes -o json` item, shaped as the API returns it."""
    return {
        "metadata": {"name": name, "labels": dict(labels)},
        "spec": {
            "podCIDR": pod_cidr,
            "taints": [
                {"key": key, "value": value, "effect": effect} for key, value, effect in taints
            ],
        },
        "status": {
            "nodeInfo": {"kubeletVersion": kubelet_version},
            "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
        },
    }


def _compliantNodesJson() -> str:
    return json.dumps(
        {
            "items": [
                _nodeItem(
                    name="node-a",
                    labels=_CONTROL_LABELS,
                    pod_cidr="10.244.0.0/24",
                ),
                _nodeItem(
                    name="node-b",
                    labels=_OPERATOR_LABELS,
                    taints=_OPERATOR_TAINTS,
                    pod_cidr="10.244.1.0/24",
                ),
            ]
        }
    )


def _compliantCaptures(**overrides) -> dict[str, str]:
    """What a cluster that satisfies every check answers to each read."""
    captures = {
        _VERSION_COMMAND: json.dumps({"serverVersion": {"gitVersion": "v1.31.2"}}),
        _NODES_COMMAND: _compliantNodesJson(),
        _DNS_COMMAND: json.dumps(
            {"items": [{"metadata": {"name": "coredns-a"}}, {"metadata": {"name": "coredns-b"}}]}
        ),
        _SERVICE_IP_COMMAND: "10.96.0.1",
        _APISERVER_COMMAND: json.dumps(
            {
                "items": [
                    {
                        "spec": {
                            "containers": [
                                {
                                    "name": "kube-apiserver",
                                    "command": [
                                        "kube-apiserver",
                                        "--service-cluster-ip-range=10.96.0.0/12",
                                    ],
                                }
                            ]
                        }
                    }
                ]
            }
        ),
        _STORAGE_CLASS_COMMAND: json.dumps(
            {
                "items": [
                    {
                        "metadata": {
                            "name": _STORAGE_CLASS,
                            "annotations": {
                                "storageclass.kubernetes.io/is-default-class": "true"
                            },
                        },
                        "provisioner": _CSI_PROVISIONER,
                    }
                ]
            }
        ),
        _CSI_DRIVER_COMMAND: json.dumps(
            {
                "items": [
                    {
                        "metadata": {"name": _CSI_PROVISIONER},
                        "spec": {"fsGroupPolicy": "File"},
                    }
                ]
            }
        ),
        _NETWORK_AGENT_COMMAND: json.dumps({"items": [{"metadata": {"name": "calico-node"}}]}),
        _CALICO_SYSTEM_AGENT_COMMAND: json.dumps({"items": []}),
        _PROBE_STATUS: _probePodJson(),
    }
    captures.update(overrides)
    return captures


class _FakeKubeconfigProvisioner(KubeconfigProvisioner):
    """The real provisioner with its three command methods answered by hand.

    Records every command in issue order, so a test can assert both what was
    read and that nothing else was written.
    """

    def __init__(
        self,
        *,
        captures: dict[str, str] | None = None,
        exit_codes: dict[str, int] | None = None,
        rbac_denied: tuple[str, ...] = (),
        status_answers: dict[str, tuple[int, str, str]] | None = None,
        capture_failures: dict[str, str] | None = None,
        image_digest_resolver=None,
    ) -> None:
        if image_digest_resolver is None:
            super().__init__()
        else:
            super().__init__(image_digest_resolver=image_digest_resolver)
        self._captures = dict(captures or {})
        self._exitCodes = dict(exit_codes or {})
        self._rbacDenied = tuple(rbac_denied)
        self._statusAnswers = dict(status_answers or {})
        self._captureFailures = dict(capture_failures or {})
        self.commands: list[str] = []
        #: The stdin each command was given, keyed by the command. The probe
        #: manifest is the one thing this provisioner puts on a user's cluster.
        self.inputs: dict[str, str] = {}

    def _runCommand(
        self,
        *,
        command: list[str],
        check: bool = True,
        input_text: str = "",
        quiet: bool = False,
    ) -> subprocess.CompletedProcess[bytes]:
        _ = (input_text, quiet)
        text = " ".join(command)
        self.commands.append(text)
        code = self._exitCodes.get(text, 0)
        if check and code != 0:
            raise subprocess.CalledProcessError(returncode=code, cmd=command)
        return subprocess.CompletedProcess(args=command, returncode=code)

    def _captureCommand(self, *, command: list[str], check: bool = True) -> str:
        text = " ".join(command)
        self.commands.append(text)
        if text in self._captureFailures:
            if check:
                raise subprocess.CalledProcessError(
                    returncode=1, cmd=command, output="", stderr=self._captureFailures[text]
                )
            return ""
        try:
            return self._captures[text]
        except KeyError as exc:  # pragma: no cover - test setup bug
            raise AssertionError(f"Unexpected capture command: {text}") from exc

    def _captureCommandStatus(
        self, *, command: list[str], input_text: str = ""
    ) -> tuple[int, str, str]:
        text = " ".join(command)
        self.commands.append(text)
        if input_text:
            self.inputs[text] = input_text
        if text in self._statusAnswers:
            return self._statusAnswers[text]
        if text in self._rbacDenied:
            return 1, "no\n", ""
        if text.endswith("apply -f -"):
            return 0, f"pod/{EGRESS_PROBE_POD_NAME} created\n", ""
        return 0, "yes\n", ""


def _request(**overrides) -> ProvisionRequest:
    base = {
        "provider_id": "kubeconfig",
        "kube_context": _CONTEXT,
        "namespace": _NAMESPACE,
        "public_host": "10.0.0.5",
        "executor_type": kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES,
        "config": {},
    }
    base.update(overrides)
    return ProvisionRequest(**base)


def _options(**overrides) -> KubeconfigPreflightOptions:
    base = {
        "kube_context": _CONTEXT,
        "public_host": "10.0.0.5",
        "control_namespace": _NAMESPACE,
        "operator_namespace": _OPERATOR_NAMESPACE,
    }
    base.update(overrides)
    return KubeconfigPreflightOptions(**base)


def _commandBody(command: str) -> str:
    """One recorded command without its kubectl prefix and namespace flag."""
    body = command[len(_PREFIX) :].strip()
    if body.startswith("-n "):
        body = body.split(" ", 2)[2]
    return body


class KubeconfigProvisionerIdentityTest(unittest.TestCase):
    def test_providerIdIsKubeconfig(self) -> None:
        self.assertEqual("kubeconfig", KubeconfigProvisioner().providerId())

    def test_defaultNamespaceIsActgraph(self) -> None:
        self.assertEqual("actgraph", DEFAULT_KUBECONFIG_NAMESPACE)


class KubeconfigProvisionerRequiredFlagsTest(unittest.TestCase):
    def test_missingContextRaisesBeforeAnyCommandRuns(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        with self.assertRaisesRegex(
            ValueError, r"--context is required with --provider=kubeconfig"
        ):
            provisioner.preflightKubernetesExecutorOptIn(request=_request(kube_context=""))

        self.assertEqual([], provisioner.commands)

    def test_missingPublicHostRaisesBeforeAnyCommandRuns(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        with self.assertRaisesRegex(
            ValueError, r"--public-host is required with --provider=kubeconfig"
        ):
            provisioner.preflightKubernetesExecutorOptIn(request=_request(public_host=""))

        self.assertEqual([], provisioner.commands)


class KubeconfigProvisionerPreflightTest(unittest.TestCase):
    def test_compliantClusterPassesAndCarriesStorageAndSubstrateChoice(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())
        request = _request(config={"kubeconfig.ephemeral_substrate": "true"})

        result = provisioner.provision(request=request)

        self.assertFalse(result.created)
        self.assertEqual(_STORAGE_CLASS, result.runtime_context.stateful_storage_class)
        self.assertTrue(result.runtime_context.ephemeral_substrate)
        self.assertEqual("kubeconfig", result.runtime_context.provider_id)
        self.assertEqual(_NAMESPACE, result.runtime_context.namespace)
        self.assertFalse(hasattr(result.runtime_context, "executor_operator_node_pool"))
        self.assertEqual("none", result.runtime_context.oci_registry_type)
        self.assertFalse(result.runtime_context.require_tls)
        # No Flow Server or Config Query target outside the cluster: the
        # context carries none (boundary design section 13).
        self.assertFalse(hasattr(result.runtime_context, "flow_server_public_target"))
        self.assertFalse(hasattr(result.runtime_context, "config_service_public_target"))
        self.assertIn(f"storage class: {_STORAGE_CLASS}", result.message)

    def test_everyPreflightCommandIsReadOnlyExceptTheProbeAndItsNamespace(self) -> None:
        # The provider deploys onto a cluster it did not create, so a write it
        # does not name here is a write to someone else's cluster.
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        provisioner.preflightKubernetesExecutorOptIn(request=_request())

        unexpected = [
            command
            for command in provisioner.commands
            if command not in _ALLOWED_PREFLIGHT_WRITES
            and not _commandBody(command).startswith(_READ_ONLY_VERBS)
        ]
        self.assertEqual([], unexpected)
        self.assertIn(_PROBE_APPLY, provisioner.commands)
        self.assertNotIn(_PROBE_NAMESPACE_CREATE, provisioner.commands)

    def test_theProbeNamespaceIsCreatedOnlyWhenItIsAbsent(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), exit_codes={_PROBE_NAMESPACE_READ: 1}
        )

        provisioner.preflightKubernetesExecutorOptIn(request=_request())

        self.assertIn(_PROBE_NAMESPACE_CREATE, provisioner.commands)
        self.assertLess(
            provisioner.commands.index(_PROBE_NAMESPACE_CREATE),
            provisioner.commands.index(_PROBE_APPLY),
        )

    def test_theProbePodIsDeletedBeforeTheApplyAndAfterTheWait(self) -> None:
        # `kubectl apply` of the same spec onto a Pod left by an interrupted run
        # changes nothing, so that Pod's old phase would be read as this run's.
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        provisioner.preflightKubernetesExecutorOptIn(request=_request())

        self.assertEqual(2, provisioner.commands.count(_PROBE_DELETE))
        self.assertLess(
            provisioner.commands.index(_PROBE_DELETE),
            provisioner.commands.index(_PROBE_APPLY),
        )
        self.assertGreater(
            len(provisioner.commands) - 1 - provisioner.commands[::-1].index(_PROBE_DELETE),
            provisioner.commands.index(_PROBE_WAIT),
        )

    def test_aProbeThatNeverSucceedsRefusesAndNamesTheFlag(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_PROBE_STATUS: _probePodJson(phase="Failed")}),
            exit_codes={_PROBE_WAIT: 1},
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("egress check", message)
        self.assertIn("--allow-no-egress", message)
        # The probe is still cleaned up on the refusing path.
        self.assertIn(_PROBE_DELETE, provisioner.commands)

    def test_allowNoEgressSkipsTheProbeEntirely(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        provisioner.preflightKubernetesExecutorOptIn(
            request=_request(config={"kubeconfig.allow_no_egress": "true"})
        )

        for command in (
            _PROBE_NAMESPACE_READ,
            _PROBE_NAMESPACE_CREATE,
            _PROBE_APPLY,
            _PROBE_WAIT,
            _PROBE_DELETE,
        ):
            self.assertNotIn(command, provisioner.commands)

    def test_aDeniedAuthCanICarriesTheCommandThatWasDenied(self) -> None:
        entry = KUBECONFIG_RBAC_CHECKS[0]
        denied_command = describeRbacCheck(entry, _options())
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(denied_command,)
        )

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual(1, len(facts.missing_rbac))
        denial = facts.missing_rbac[0]
        self.assertEqual(entry[0], denial.verb)
        self.assertEqual(entry[1], denial.resource)
        self.assertEqual(denied_command, denial.command)
        self.assertIn(denied_command, provisioner.commands)

    def test_aDeniedAuthCanISurfacesAsARefusalNamingTheCheck(self) -> None:
        denied_command = describeRbacCheck(KUBECONFIG_RBAC_CHECKS[0], _options())
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(denied_command,)
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("RBAC check", message)
        self.assertIn(denied_command, message)

    def test_anIdentityThatCannotDeleteServicesInTheControlNamespaceIsRefused(self) -> None:
        # Every deploy deletes the retired outside-facing Services, and
        # `--ignore-not-found` does not mask Forbidden.
        denied_command = f"{_PREFIX} auth can-i delete services -n {_NAMESPACE}"
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(denied_command,)
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("RBAC check", message)
        self.assertIn(f"delete services in namespace {_NAMESPACE}.", message)
        self.assertIn(denied_command, message)

    def test_anIdentityThatCannotDeleteDeploymentsInTheControlNamespaceIsRefused(self) -> None:
        # Every deploy deletes the gateway's retired `cluster-api` Deployment,
        # and `--ignore-not-found` does not mask Forbidden.
        denied_command = f"{_PREFIX} auth can-i delete deployments -n {_NAMESPACE}"
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(denied_command,)
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("RBAC check", message)
        self.assertIn(f"delete deployments in namespace {_NAMESPACE}.", message)
        self.assertIn(denied_command, message)

    def test_anIdentityThatCannotCreateControlNamespacePoliciesIsRefused(self) -> None:
        # The control namespace's default-deny and per-server allowances.
        denied_command = f"{_PREFIX} auth can-i create networkpolicies -n {_NAMESPACE}"
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(denied_command,)
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("RBAC check", message)
        self.assertIn(f"create networkpolicies in namespace {_NAMESPACE}.", message)
        self.assertIn(denied_command, message)

    def test_anIdentityThatCannotGrantTheGatewaysPodReaderIsRefused(self) -> None:
        # `cluster-api`'s Role and RoleBinding for `GET /v1/podhealth`; a Role
        # may grant only what the deploying identity holds, so `get` and
        # `list` on pods are checked too (boundary design section 13).
        for verb, resource in (
            ("create", "roles"),
            ("create", "rolebindings"),
            ("get", "pods"),
            ("list", "pods"),
        ):
            with self.subTest(verb=verb, resource=resource):
                denied_command = f"{_PREFIX} auth can-i {verb} {resource} -n {_NAMESPACE}"
                provisioner = _FakeKubeconfigProvisioner(
                    captures=_compliantCaptures(), rbac_denied=(denied_command,)
                )

                with self.assertRaises(RuntimeError) as raised:
                    provisioner.preflightKubernetesExecutorOptIn(request=_request())

                message = str(raised.exception)
                self.assertIn("RBAC check", message)
                self.assertIn(f"{verb} {resource} in namespace {_NAMESPACE}.", message)
                self.assertIn(denied_command, message)

    def test_theDeploysKubernetesEndpointsReadIsCheckedInTheDefaultNamespace(self) -> None:
        # Every deploy runs `kubectl get endpoints kubernetes -n default` to
        # render the gateway's API-server egress (boundary design section 13).
        # Allowed, the preflight passes having asked; denied, it refuses and
        # names the check, before any namespace is written.
        command = f"{_PREFIX} auth can-i get endpoints -n default"

        allowed = _FakeKubeconfigProvisioner(captures=_compliantCaptures())
        allowed.preflightKubernetesExecutorOptIn(request=_request())
        self.assertIn(command, allowed.commands)

        denied = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(command,)
        )
        with self.assertRaises(RuntimeError) as raised:
            denied.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("RBAC check", message)
        self.assertIn("get endpoints in namespace default", message)
        self.assertIn(command, message)

    def test_anOldControlPlaneRefusesWithTheCommandThatReRunsTheCheck(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{_VERSION_COMMAND: json.dumps({"serverVersion": {"gitVersion": "v1.28.9"}})}
            )
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("Kubernetes API server version check", message)
        self.assertIn(_VERSION_COMMAND, message)
        # The namespace already existed in this fixture, so the only change is
        # the probe Pod, and the header must not claim a namespace create.
        self.assertIn(
            "This preflight changed your cluster only in these ways: it ran a probe "
            "Pod in the ActGraph operator namespace and deleted it.",
            message,
        )

    def test_aManagedControlPlaneOnGkesDefaultServiceRangePasses(self) -> None:
        # A GKE Standard 1.29+ cluster created with the defaults: no
        # kube-apiserver Pod to read, and the `kubernetes` ClusterIP is in GKE's
        # managed Service range, which the operator egress policy excludes.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{_APISERVER_COMMAND: "", _SERVICE_IP_COMMAND: "34.118.224.1"}
            )
        )

        result = provisioner.provision(request=_request())

        self.assertFalse(result.created)
        self.assertEqual("kubeconfig", result.runtime_context.provider_id)

    def test_aManagedControlPlaneOnAPublicServiceRangeRefuses(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{_APISERVER_COMMAND: "", _SERVICE_IP_COMMAND: "35.200.0.1"}
            )
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("Service range check", message)
        self.assertIn("35.200.0.1", message)

    def test_unlabelledNodesRefuseWithTheCommandsAndNothingIsWrittenToANode(self) -> None:
        nodes_json = json.dumps(
            {"items": [_nodeItem(name="node-a", labels={}), _nodeItem(name="node-b", labels={})]}
        )
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_NODES_COMMAND: nodes_json})
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.provision(request=_request())

        message = str(raised.exception)
        self.assertIn("control node check", message)
        self.assertIn(f"{_PREFIX} label node node-a lumesof.dev/control-pool=true", message)
        self.assertIn("operator node check", message)
        self.assertIn(
            f"{_PREFIX} label node node-b lumesof.dev/workload=operator && "
            f"{_PREFIX} taint node node-b lumesof.dev/workload=operator:NoSchedule",
            message,
        )
        self.assertNotIn("--node-names", message)
        self.assertEqual(
            [], [c for c in provisioner.commands if " label node " in c or " taint node " in c]
        )

    def test_aOneNodeClusterIsRefused(self) -> None:
        nodes_json = json.dumps(
            {
                "items": [
                    _nodeItem(
                        name="node-a",
                        labels={**_CONTROL_LABELS, **_OPERATOR_LABELS},
                        taints=_OPERATOR_TAINTS,
                    )
                ]
            }
        )
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_NODES_COMMAND: nodes_json})
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.provision(request=_request())

        self.assertIn("A one-node kubeconfig cluster is unsupported", str(raised.exception))


class KubeconfigProvisionerFactsTest(unittest.TestCase):
    def test_factsAreReadFromTheApiShapesTheClusterReturns(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual("v1.31.2", facts.server_version)
        self.assertEqual(("node-a", "node-b"), tuple(node.name for node in facts.nodes))
        self.assertTrue(all(node.ready for node in facts.nodes))
        self.assertEqual(2, facts.dns_pod_count)
        self.assertEqual(("10.244.0.0/24", "10.244.1.0/24"), facts.pod_cidrs)
        self.assertEqual("10.96.0.1", facts.service_cluster_ip)
        self.assertEqual("10.96.0.0/12", facts.service_cidr_from_apiserver)
        self.assertEqual((_STORAGE_CLASS,), tuple(item.name for item in facts.storage_classes))
        self.assertTrue(facts.storage_classes[0].is_default)
        self.assertEqual({_CSI_PROVISIONER: "File"}, dict(facts.csi_drivers))
        self.assertEqual(("calico-node",), facts.network_agents_found)
        self.assertTrue(facts.egress_probe)

    def test_anAbsentApiserverPodLeavesTheServiceRangeUnread(self) -> None:
        # A managed control plane runs no kube-apiserver Pod. That is not an
        # error: the decision table falls back to the Service ClusterIP.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_APISERVER_COMMAND: ""})
        )

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual("", facts.service_cidr_from_apiserver)
        self.assertEqual("10.96.0.1", facts.service_cluster_ip)


class KubeconfigProvisionerWritesNoNodeTest(unittest.TestCase):
    def test_aPassingProvisionWritesNoNodeLabelOrTaint(self) -> None:
        # lumectl writes nothing to a kubeconfig cluster's nodes
        # (CLUSTER_SHAPES_DESIGN.md section 8): a labelled cluster passes and
        # no command touches a node.
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        result = provisioner.provision(request=_request())

        self.assertFalse(result.created)
        self.assertEqual(
            [], [c for c in provisioner.commands if " label node " in c or " taint node " in c]
        )


class KubeconfigProvisionerTeardownTest(unittest.TestCase):
    def test_teardownDeletesOnlyTheTwoNamespaces(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        provisioner.teardown(request=_request())

        self.assertEqual(
            [
                f"{_PREFIX} delete namespace {_NAMESPACE} --ignore-not-found",
                f"{_PREFIX} delete namespace {_OPERATOR_NAMESPACE} --ignore-not-found",
            ],
            provisioner.commands,
        )


class KubeconfigProvisionerLaunchCommandTest(unittest.TestCase):
    def test_launchCommandNamesTheProviderContextAndNamespace(self) -> None:
        provisioner = KubeconfigProvisioner()
        request = _request(config={"kubeconfig.storage_class": _STORAGE_CLASS})

        command = provisioner.prepareLaunchCommand(request=request)

        self.assertIn("    --provider=kubeconfig \\", command)
        self.assertIn(f"    --context={_CONTEXT} \\", command)
        self.assertIn(f"    --namespace={_NAMESPACE} \\", command)
        self.assertIn("    --public-host=10.0.0.5 \\", command)
        self.assertIn("    --oci-registry-type=none \\", command)
        self.assertIn(f"    --storage-class={_STORAGE_CLASS} \\", command)
        self.assertIn("    --release=stable", command)
        self.assertNotIn("--image-tag", command)


class KubeconfigProvisionerRbacAnswerTest(unittest.TestCase):
    """`auth can-i` has three outcomes, and the third one is not "allowed"."""

    def test_yesOnExitZeroIsAllowed(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual((), facts.missing_rbac)

    def test_noOnExitOneIsDenied(self) -> None:
        denied = describeRbacCheck(KUBECONFIG_RBAC_CHECKS[0], _options())
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), rbac_denied=(denied,)
        )

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual((denied,), tuple(item.command for item in facts.missing_rbac))

    def test_anyOtherAnswerRaisesAndNamesTheCommandAndTheError(self) -> None:
        # A credential that cannot issue SelfSubjectAccessReview answers every
        # check with an error. Counting that as allowed would pass the preflight
        # and fail the deploy on the first create.
        command = describeRbacCheck(KUBECONFIG_RBAC_CHECKS[0], _options())
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(),
            status_answers={
                command: (1, "", 'Error from server (Forbidden): selfsubjectaccessreviews')
            },
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.readClusterFacts(request=_request())

        message = str(raised.exception)
        self.assertIn(command, message)
        self.assertIn("selfsubjectaccessreviews", message)


class KubeconfigProvisionerStorageClassTest(unittest.TestCase):
    def test_theBetaDefaultAnnotationCountsAsTheClusterDefault(self) -> None:
        # The DefaultStorageClass admission plugin honours the beta key, and
        # older addon manifests carry only that one.
        storage_classes = json.dumps(
            {
                "items": [
                    {
                        "metadata": {
                            "name": _STORAGE_CLASS,
                            "annotations": {
                                "storageclass.beta.kubernetes.io/is-default-class": "true"
                            },
                        },
                        "provisioner": _CSI_PROVISIONER,
                    }
                ]
            }
        )
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_STORAGE_CLASS_COMMAND: storage_classes})
        )

        facts = provisioner.readClusterFacts(request=_request())
        result = provisioner.provision(request=_request())

        self.assertTrue(facts.storage_classes[0].is_default)
        self.assertEqual(_STORAGE_CLASS, result.runtime_context.stateful_storage_class)


class KubeconfigProvisionerProbeFailureTest(unittest.TestCase):
    def test_aRejectedApplyRaisesInsteadOfReportingNoEgress(self) -> None:
        # A Pod Security Admission rejection is a cluster error. Reporting it as
        # "no egress" would tell the user to pass --allow-no-egress, which does
        # not help and lets the deploy run into the same rejection.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(),
            status_answers={
                _PROBE_APPLY: (1, "", "Error from server (Forbidden): violates PodSecurity")
            },
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("apply -f -", message)
        self.assertIn("violates PodSecurity", message)
        self.assertNotIn("--allow-no-egress", message)
        self.assertIn(_PROBE_DELETE, provisioner.commands)

    def test_aPodThatRanAndDidNotSucceedIsReportedAsNoEgress(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_PROBE_STATUS: _probePodJson(phase="Failed")}),
            exit_codes={_PROBE_WAIT: 1},
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("egress check", message)
        self.assertIn("--allow-no-egress", message)


class KubeconfigProvisionerProbeManifestTest(unittest.TestCase):
    def test_theAppliedManifestIsTheProbePodThisModuleDescribes(self) -> None:
        # This manifest is the one thing the preflight runs on the user's
        # cluster, so the test checks its content, not only the command.
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        provisioner.preflightKubernetesExecutorOptIn(request=_request())

        manifest = json.loads(provisioner.inputs[_PROBE_APPLY])
        self.assertEqual("Pod", manifest["kind"])
        self.assertEqual(EGRESS_PROBE_POD_NAME, manifest["metadata"]["name"])
        # The labels the operator egress policy selects on, taken from the
        # module that renders that policy. A probe without them is blocked by
        # the default-deny policy on any cluster that has been deployed once,
        # and the preflight refuses a cluster that is fine.
        self.assertEqual(
            dict(namespacePosture.OPERATOR_POD_LABELS),
            manifest["metadata"]["labels"],
        )
        self.assertEqual("Never", manifest["spec"]["restartPolicy"])
        container = manifest["spec"]["containers"][0]
        self.assertEqual(EGRESS_PROBE_IMAGE, container["image"])
        self.assertEqual(["nc", "-z", "-w", "5", "1.1.1.1", "443"], container["command"])


_SDK_BUSYBOX = (
    "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/busybox"
)
_PROBE_DIGEST = "sha256:" + "c" * 64


class KubeconfigProvisionerProbeImageTest(unittest.TestCase):
    """The probe image follows the deploy's image source (RELEASE_DESIGN.md §6)."""

    def _probeImage(self, *, request: ProvisionRequest, resolver=None) -> str:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(), image_digest_resolver=resolver
        )
        with contextlib.redirect_stdout(io.StringIO()) as stdout:
            provisioner.preflightKubernetesExecutorOptIn(request=request)
        self.printed = stdout.getvalue()
        return json.loads(provisioner.inputs[_PROBE_APPLY])["spec"]["containers"][0]["image"]

    def test_releaseModePinsTheSdkMirror(self) -> None:
        looked_up: list[str] = []

        def _resolver(ref: str) -> ImageLookup:
            looked_up.append(ref)
            return ImageLookup(LookupOutcome.FOUND, _PROBE_DIGEST)

        image = self._probeImage(
            request=_request(image_source="release", release_tag="1.1.0"), resolver=_resolver
        )

        self.assertEqual(f"{_SDK_BUSYBOX}@{_PROBE_DIGEST}", image)
        self.assertEqual([f"{_SDK_BUSYBOX}:1.1.0"], looked_up)

    def test_releaseModeKeepsTheTagWhenTheRegistryCannotBeReached(self) -> None:
        image = self._probeImage(
            request=_request(image_source="release", release_tag="1.1.0"),
            resolver=lambda ref: ImageLookup(LookupOutcome.UNREACHABLE, reason="HTTP 503"),
        )

        self.assertEqual(f"{_SDK_BUSYBOX}:1.1.0", image)
        self.assertIn(
            f"==> WARNING: could not resolve {_SDK_BUSYBOX}:1.1.0 to a digest (HTTP 503); "
            "egress_probe uses the tag.",
            self.printed,
        )

    def test_releaseModeRaisesWhenTheTagDoesNotExist(self) -> None:
        # The namespace is absent, so a create would follow the read.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(),
            exit_codes={_PROBE_NAMESPACE_READ: 1},
            image_digest_resolver=lambda ref: ImageLookup(LookupOutcome.MISSING),
        )

        with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError) as raised:
                provisioner.preflightKubernetesExecutorOptIn(
                    request=_request(image_source="release", release_tag="9.9.9")
                )

        self.assertEqual(
            "The SDK registry has no image for release tag '9.9.9':\n"
            f"  egress_probe: {_SDK_BUSYBOX}:9.9.9\n"
            "Pass --release <tag> for a release that exists, or --image-tag <tag> "
            "to deploy a developer tag.",
            str(raised.exception),
        )
        self.assertNotIn(_PROBE_APPLY, provisioner.inputs)
        # The lookup runs before the namespace is created, so a missing tag
        # leaves nothing behind on the cluster.
        self.assertNotIn(_PROBE_NAMESPACE_CREATE, provisioner.commands)

    def test_releaseModeWithoutPinningMakesNoLookup(self) -> None:
        image = self._probeImage(
            request=_request(image_source="release", release_tag="stable", pin_images=False),
            resolver=lambda ref: self.fail(f"unexpected lookup of {ref}"),
        )

        self.assertEqual(f"{_SDK_BUSYBOX}:stable", image)

    def test_tagModeUsesDockerHubAndMakesNoLookup(self) -> None:
        image = self._probeImage(
            request=_request(),
            resolver=lambda ref: self.fail(f"unexpected lookup of {ref}"),
        )

        self.assertEqual("busybox:1.36", image)

    def test_anOverrideWinsInEitherMode(self) -> None:
        override = f"registry.example/busybox@{_PROBE_DIGEST}"
        for request in (
            _request(image_overrides=(("egress_probe", override),)),
            _request(
                image_source="release",
                release_tag="1.1.0",
                image_overrides=(("egress_probe", override),),
            ),
        ):
            with self.subTest(mode=request.image_source):
                image = self._probeImage(
                    request=request,
                    resolver=lambda ref: self.fail(f"unexpected lookup of {ref}"),
                )
                self.assertEqual(override, image)


class KubeconfigProvisionerFailedReadTest(unittest.TestCase):
    def test_aRequiredReadThatFailsRaisesWithTheCommandAndTheError(self) -> None:
        # A bare CalledProcessError prints a traceback and an exit code. The
        # user needs the command and what the cluster said about it.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(),
            capture_failures={
                _NODES_COMMAND: 'Error from server (Forbidden): nodes is forbidden'
            },
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.readClusterFacts(request=_request())

        message = str(raised.exception)
        self.assertIn(_NODES_COMMAND, message)
        self.assertIn("nodes is forbidden", message)


class KubeconfigProvisionerServiceRangeTest(unittest.TestCase):
    def test_theTwoTokenApiserverFlagIsRead(self) -> None:
        apiserver = json.dumps(
            {
                "items": [
                    {
                        "spec": {
                            "containers": [
                                {
                                    "command": ["kube-apiserver"],
                                    "args": ["--service-cluster-ip-range", "10.96.0.0/12"],
                                }
                            ]
                        }
                    }
                ]
            }
        )
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(**{_APISERVER_COMMAND: apiserver})
        )

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual("10.96.0.0/12", facts.service_cidr_from_apiserver)


class KubeconfigProvisionerNetworkAgentTest(unittest.TestCase):
    def test_calicoInstalledByTheTigeraOperatorIsFound(self) -> None:
        # Installed through the operator, calico-node runs in calico-system.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{
                    _NETWORK_AGENT_COMMAND: json.dumps({"items": []}),
                    _CALICO_SYSTEM_AGENT_COMMAND: json.dumps(
                        {"items": [{"metadata": {"name": "calico-node"}}]}
                    ),
                }
            )
        )

        facts = provisioner.readClusterFacts(request=_request())

        self.assertEqual(("calico-node",), facts.network_agents_found)


class KubeconfigProvisionerChangeAccountingTest(unittest.TestCase):
    """The refusal header and the pass line report only what actually happened."""

    def test_allowNoEgressRefusalSaysNothingWasChanged(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{_VERSION_COMMAND: json.dumps({"serverVersion": {"gitVersion": "v1.28.9"}})}
            )
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(
                request=_request(config={"kubeconfig.allow_no_egress": "true"})
            )

        message = str(raised.exception)
        self.assertIn("This preflight made no changes to your cluster.", message)
        self.assertNotIn("probe Pod", message.split("Resolve each item:")[0])

    def test_aCreatedNamespaceIsNamedInTheRefusal(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{_VERSION_COMMAND: json.dumps({"serverVersion": {"gitVersion": "v1.28.9"}})}
            ),
            exit_codes={_PROBE_NAMESPACE_READ: 1},
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        self.assertIn("it created the ActGraph operator namespace", str(raised.exception))

    def test_thePassLineReportsTheSameChanges(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        with contextlib.redirect_stdout(io.StringIO()) as printed:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        output = printed.getvalue()
        self.assertIn("Kubeconfig preflight passed.", output)
        self.assertIn(
            "it ran a probe Pod in the ActGraph operator namespace and deleted it", output
        )
        self.assertNotIn("The cluster was not changed.", output)

    def test_thePassLineSaysNothingChangedWhenTheProbeWasSkipped(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(captures=_compliantCaptures())

        with contextlib.redirect_stdout(io.StringIO()) as printed:
            provisioner.preflightKubernetesExecutorOptIn(
                request=_request(config={"kubeconfig.allow_no_egress": "true"})
            )

        self.assertIn("This preflight made no changes to your cluster.", printed.getvalue())


class KubeconfigProvisionerProbeNeverStartedTest(unittest.TestCase):
    def test_imagePullBackOffRaisesAndIsNotReportedAsNoEgress(self) -> None:
        # The probe container never ran, so the run says nothing about egress.
        # Calling it "no egress" would print --allow-no-egress as the fix.
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{
                    _PROBE_STATUS: _probePodJson(
                        phase="Pending",
                        waiting_reason="ImagePullBackOff",
                        waiting_message="Back-off pulling image \"busybox:1.36\"",
                    )
                }
            ),
            exit_codes={_PROBE_WAIT: 1},
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        message = str(raised.exception)
        self.assertIn("never started", message)
        self.assertIn("ImagePullBackOff", message)
        self.assertIn("Back-off pulling image", message)
        self.assertNotIn("could not open TCP 443", message)
        self.assertIn(_PROBE_DELETE, provisioner.commands)

    def test_anUnschedulablePodRaisesNamingTheSchedulerReason(self) -> None:
        provisioner = _FakeKubeconfigProvisioner(
            captures=_compliantCaptures(
                **{
                    _PROBE_STATUS: _probePodJson(
                        phase="Pending", scheduled=False, schedule_reason="Unschedulable"
                    )
                }
            ),
            exit_codes={_PROBE_WAIT: 1},
        )

        with self.assertRaises(RuntimeError) as raised:
            provisioner.preflightKubernetesExecutorOptIn(request=_request())

        self.assertIn("Unschedulable", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
