"""Unit tests for the kubeconfig preflight decision table.

Each test builds real frozen facts and asserts on the substring that names the
check and the substring that names the fix. A count of refusals would pass even
when the wrong check fired or the printed fix does not resolve it.
"""

from __future__ import annotations

import logging
import unittest

from lumecode.actgraph.cluster.kubeconfig_preflight import (
    ACCEPTED_CSI_FS_GROUP_POLICIES,
    BASE_KUBECONFIG_CAPABILITIES,
    CLUSTER_DNS_POD_SELECTOR,
    HOSTPATH_PROVISIONERS,
    KUBECONFIG_RBAC_CHECKS,
    KubeconfigClusterFacts,
    KubeconfigNodeFacts,
    KubeconfigPreflightOptions,
    KubeconfigPreflightOutcome,
    KubeconfigRbacDenial,
    KubeconfigStorageClassFacts,
    STATEFUL_STORAGE_CAPABILITY,
    buildKubeconfigNodeFacts,
    buildKubeconfigRejectionMessage,
    buildRbacDenial,
    describeKubeconfigPreflightChanges,
    describeRbacCheck,
    describeRbacRequirement,
    evaluateKubeconfigPreflight,
    formatKubeconfigPreflightSummary,
)


_CONTEXT = "byo-cluster"
# The node keys, written out: they are the contract with the cluster's
# administrator (CLUSTER_SHAPES_DESIGN.md sections 6.1 and 8).
_CONTROL_LABEL = ("lumesof.dev/control-pool", "true")
_OPERATOR_LABEL = ("lumesof.dev/workload", "operator")
_OPERATOR_TAINT = ("lumesof.dev/workload", "operator", "NoSchedule")
_KUBEADM_CONTROL_PLANE_TAINT = ("node-role.kubernetes.io/control-plane", "", "NoSchedule")
_ROLE_CONTROL = "control"
_ROLE_OPERATOR = "operator"
_CSI_PROVISIONER = "ebs.csi.example.com"
_STORAGE_CLASS = "standard-csi"


def _node(
    *,
    name: str,
    kubelet_version: str = "v1.31.2",
    role: str | None = _ROLE_OPERATOR,
    controlLabel: bool | None = None,
    operatorLabel: bool | None = None,
    operatorTaint: bool | None = None,
    extraTaints: tuple[tuple[str, str, str], ...] = (),
    ready: bool = True,
) -> KubeconfigNodeFacts:
    """One node as `kubectl get nodes` reports it.

    `role` sets the labels and taint the administrator gives a control or an
    operator node; the three switches override each piece on its own, and
    `extraTaints` adds taints beside the operator one.
    """
    hasControl = role == _ROLE_CONTROL if controlLabel is None else controlLabel
    hasOperator = role == _ROLE_OPERATOR if operatorLabel is None else operatorLabel
    hasTaint = role == _ROLE_OPERATOR if operatorTaint is None else operatorTaint
    labels: dict[str, str] = {}
    if hasControl:
        labels[_CONTROL_LABEL[0]] = _CONTROL_LABEL[1]
    if hasOperator:
        labels[_OPERATOR_LABEL[0]] = _OPERATOR_LABEL[1]
    return KubeconfigNodeFacts(
        name=name,
        kubelet_version=kubelet_version,
        labels=labels,
        taints=((_OPERATOR_TAINT,) if hasTaint else ()) + tuple(extraTaints),
        ready=ready,
    )


def _compliantFacts(**overrides) -> KubeconfigClusterFacts:
    """A cluster that satisfies every row of the table."""
    base = {
        "server_version": "v1.31.2",
        "nodes": (_node(name="node-a", role=_ROLE_CONTROL), _node(name="node-b")),
        "dns_pod_count": 2,
        "missing_rbac": (),
        "pod_cidrs": ("10.244.0.0/24", "10.244.1.0/24"),
        "service_cluster_ip": "10.96.0.1",
        "service_cidr_from_apiserver": "10.96.0.0/12",
        "storage_classes": (
            KubeconfigStorageClassFacts(
                name=_STORAGE_CLASS,
                is_default=True,
                provisioner=_CSI_PROVISIONER,
            ),
        ),
        "csi_drivers": {_CSI_PROVISIONER: "File"},
        "network_agents_found": ("calico-node",),
        "egress_probe": True,
    }
    base.update(overrides)
    return KubeconfigClusterFacts(**base)


def _options(**overrides) -> KubeconfigPreflightOptions:
    base = {
        "kube_context": _CONTEXT,
        "public_host": "10.0.0.5",
        "control_namespace": "lumeflow",
    }
    base.update(overrides)
    return KubeconfigPreflightOptions(**base)


def _joined(findings: tuple[str, ...]) -> str:
    return "\n".join(findings)


class KubeconfigPreflightCompliantClusterTest(unittest.TestCase):
    def test_compliantClusterIsAcceptedWithNoFindings(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(), _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.refusals)
        self.assertEqual((), outcome.degradations)
        self.assertEqual((), outcome.warnings)
        self.assertEqual(_STORAGE_CLASS, outcome.stateful_storage_class)
        self.assertFalse(outcome.ephemeral_substrate)

    def test_okIsFalseWhenAnyRefusalIsPresent(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(server_version="v1.28.9"), _options()
        )
        self.assertFalse(outcome.ok)


class KubeconfigPreflightVersionTest(unittest.TestCase):
    def test_serverVersionBelowMinimumRefuses(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(server_version="v1.28.9"), _options()
        )
        body = _joined(outcome.refusals)
        self.assertIn("Kubernetes API server version check", body)
        self.assertIn("v1.28.9", body)
        self.assertIn("below 1.29", body)
        self.assertIn(f"kubectl --context {_CONTEXT} version -o json", body)

    def test_aServerThatCannotChangeAServiceTypeInPlaceRefuses(self):
        # A redeploy changes the Flow Server, Config Query and OpNet Manager
        # Services from NodePort/LoadBalancer to ClusterIP in place, which only
        # API servers from 1.20 accept (they clear the allocated nodePort).
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(server_version="v1.19.16"), _options()
        )
        self.assertFalse(outcome.ok)
        self.assertIn("Kubernetes API server version check", _joined(outcome.refusals))
        self.assertIn("v1.19.16", _joined(outcome.refusals))

    def test_unparseableServerVersionRefusesAndNamesTheObservedString(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(server_version="unknown-build"), _options()
        )
        body = _joined(outcome.refusals)
        self.assertIn("Kubernetes API server version check", body)
        self.assertIn("unknown-build", body)
        self.assertIn("cannot read", body)

    def test_everyOffendingKubeletIsListedInOneRefusal(self):
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a"),
                _node(name="node-b", kubelet_version="v1.27.4"),
                _node(name="node-c", kubelet_version="garbage"),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        kubelet = [item for item in outcome.refusals if "kubelet version check" in item]
        self.assertEqual(1, len(kubelet), msg=_joined(outcome.refusals))
        self.assertIn("node-b (v1.27.4)", kubelet[0])
        self.assertIn("node-c (garbage)", kubelet[0])
        self.assertNotIn("node-a", kubelet[0])
        self.assertIn(f"kubectl --context {_CONTEXT} get nodes -o wide", kubelet[0])


class KubeconfigPreflightClusterDnsTest(unittest.TestCase):
    def test_noDnsPodRefusesWithTheSelectorAndTheLabelFix(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(dns_pod_count=0), _options())
        body = _joined(outcome.refusals)
        self.assertIn("cluster DNS check", body)
        self.assertIn(CLUSTER_DNS_POD_SELECTOR, body)
        self.assertIn("k8s-app=kube-dns", body)
        self.assertIn("CoreDNS", body)


class KubeconfigPreflightRbacTest(unittest.TestCase):
    def test_everyDeniedRbacEntryIsListedInOneRefusal(self):
        options = _options()
        facts = _compliantFacts(
            missing_rbac=(
                buildRbacDenial(("create", "networkpolicies", "operator"), options),
                buildRbacDenial(("create", "namespaces", "cluster"), options),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, options)
        rbac = [item for item in outcome.refusals if "RBAC check" in item]
        self.assertEqual(1, len(rbac), msg=_joined(outcome.refusals))
        self.assertIn("create networkpolicies in namespace lumeflow-operators", rbac[0])
        self.assertIn("create namespaces cluster-wide", rbac[0])

    def test_theRbacRefusalRePrintsOnlyTheDeniedCommands(self):
        options = _options()
        denied = ("create", "networkpolicies", "operator")
        facts = _compliantFacts(missing_rbac=(buildRbacDenial(denied, options),))
        outcome = evaluateKubeconfigPreflight(facts, options)
        rbac = [item for item in outcome.refusals if "RBAC check" in item][0]
        self.assertIn(f"Re-check with: {describeRbacCheck(denied, options)}", rbac)
        # Checks that passed stay out of the message. The commands are compared
        # whole: `-n lumeflow` is a prefix of `-n lumeflow-operators`.
        printed = rbac.split("Re-check with: ", 1)[1].split("; ")
        self.assertEqual([describeRbacCheck(denied, options)], printed)
        for entry in KUBECONFIG_RBAC_CHECKS:
            if entry == denied:
                continue
            self.assertNotIn(describeRbacCheck(entry, options), printed)

    def test_rbacDenialCarriesTheVerbResourceNamespaceAndCommand(self):
        options = _options()
        denial = buildRbacDenial(("delete", "pods", "operator"), options)
        self.assertEqual(
            KubeconfigRbacDenial(
                verb="delete",
                resource="pods",
                namespace="lumeflow-operators",
                command=(
                    f"kubectl --context {_CONTEXT} auth can-i delete pods "
                    "-n lumeflow-operators"
                ),
            ),
            denial,
        )
        self.assertEqual("delete pods in namespace lumeflow-operators", denial.description)

    def test_describeRbacCheckRendersTheCommandPerScope(self):
        options = _options()
        self.assertEqual(
            f"kubectl --context {_CONTEXT} auth can-i create namespaces",
            describeRbacCheck(("create", "namespaces", "cluster"), options),
        )
        self.assertEqual(
            f"kubectl --context {_CONTEXT} auth can-i create deployments -n lumeflow",
            describeRbacCheck(("create", "deployments", "control"), options),
        )
        self.assertEqual(
            f"kubectl --context {_CONTEXT} auth can-i create networkpolicies "
            "-n lumeflow-operators",
            describeRbacCheck(("create", "networkpolicies", "operator"), options),
        )

    def test_aDefaultScopeCheckRunsInTheKubernetesDefaultNamespace(self):
        options = _options()
        entry = ("get", "endpoints", "default")
        self.assertEqual(
            f"kubectl --context {_CONTEXT} auth can-i get endpoints -n default",
            describeRbacCheck(entry, options),
        )
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(missing_rbac=(buildRbacDenial(entry, options),)), options
        )
        self.assertFalse(outcome.ok)
        rbac = [item for item in outcome.refusals if "RBAC check" in item]
        self.assertEqual(1, len(rbac), msg=_joined(outcome.refusals))
        self.assertIn("get endpoints in namespace default", rbac[0])

    def test_describeRbacCheckHonoursAnExplicitOperatorNamespace(self):
        options = _options(operator_namespace="custom-ops")
        self.assertEqual(
            f"kubectl --context {_CONTEXT} auth can-i delete pods -n custom-ops",
            describeRbacCheck(("delete", "pods", "operator"), options),
        )

    def test_describeRbacRequirementNamesTheScopeInWords(self):
        options = _options()
        self.assertEqual(
            "create networkpolicies in namespace lumeflow-operators",
            describeRbacRequirement(("create", "networkpolicies", "operator"), options),
        )
        self.assertEqual(
            "create namespaces cluster-wide",
            describeRbacRequirement(("create", "namespaces", "cluster"), options),
        )

    def test_rbacCheckListCoversEveryObjectTheDeployCreates(self):
        entries = {(verb, resource, scope) for verb, resource, scope in KUBECONFIG_RBAC_CHECKS}
        self.assertIn(("create", "namespaces", "cluster"), entries)
        for resource in (
            "deployments",
            "statefulsets",
            "services",
            "serviceaccounts",
            "configmaps",
            "jobs",
            "poddisruptionbudgets",
            "horizontalpodautoscalers",
            "persistentvolumeclaims",
            "secrets",
            "networkpolicies",
        ):
            self.assertIn(("create", resource, "control"), entries)
        # The deploy deletes the retired outside-facing Services on every run.
        self.assertIn(("delete", "services", "control"), entries)
        # And the gateway's retired Deployment.
        self.assertIn(("delete", "deployments", "control"), entries)
        # The gateway's pod-reading Role, its binding, and the pod reads a Role
        # may grant only if the deploying identity holds them.
        for entry in (
            ("create", "roles", "control"),
            ("create", "rolebindings", "control"),
            ("get", "pods", "control"),
            ("list", "pods", "control"),
        ):
            self.assertIn(entry, entries)
        # The deploy's read of the `default/kubernetes` Endpoints.
        self.assertIn(("get", "endpoints", "default"), entries)
        for resource in ("roles", "rolebindings", "networkpolicies", "serviceaccounts"):
            self.assertIn(("create", resource, "operator"), entries)
        self.assertIn(("create", "pods", "operator"), entries)
        self.assertIn(("delete", "pods", "operator"), entries)

    def test_theExecutorRolesSecretCreateIsCheckedInTheOperatorNamespace(self):
        """The ClusterRole bound there grants `create` on Secrets (design §17.4).

        A deploying identity without it cannot grant it, so the preflight
        refuses, naming the command, rather than the deploy failing at the
        binding.
        """
        options = _options()
        entry = ("create", "secrets", "operator")
        self.assertIn(entry, KUBECONFIG_RBAC_CHECKS)
        self.assertEqual(
            f"kubectl --context {_CONTEXT} auth can-i create secrets -n lumeflow-operators",
            describeRbacCheck(entry, options),
        )
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(missing_rbac=(buildRbacDenial(entry, options),)), options
        )
        self.assertFalse(outcome.ok)
        rbac = [item for item in outcome.refusals if "RBAC check" in item]
        self.assertEqual(1, len(rbac), msg=_joined(outcome.refusals))
        self.assertIn("create secrets in namespace lumeflow-operators", rbac[0])


class KubeconfigPreflightAddressRangeTest(unittest.TestCase):
    def test_publicPodRangeRefuses(self):
        # GKE's managed Service range is accepted for Services only: as a Pod
        # range it is public space the egress policy does not cover for Pods.
        facts = _compliantFacts(pod_cidrs=("10.244.0.0/24", "34.118.224.0/20"))
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("Pod range check", body)
        self.assertIn("34.118.224.0/20", body)
        self.assertIn("outside private address space", body)
        self.assertNotIn("10.244.0.0/24 is outside", body)

    def test_publicServiceRangeFromApiserverRefuses(self):
        facts = _compliantFacts(service_cidr_from_apiserver="35.200.0.0/20")
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("Service range check", body)
        self.assertIn("35.200.0.0/20", body)
        self.assertIn("GKE's managed Service range (34.118.224.0/20)", body)

    def test_serviceRangeFallsBackToTheClusterIpWhenTheApiserverFlagIsUnreadable(self):
        facts = _compliantFacts(
            service_cidr_from_apiserver="",
            service_cluster_ip="35.200.0.1",
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("Service range check", body)
        self.assertIn("35.200.0.1", body)

    def test_gkesManagedServiceRangeIsAcceptedAsTheServiceRange(self):
        # A GKE Standard 1.29+ cluster created with the defaults has its
        # Service range in 34.118.224.0/20 and a managed control plane, so the
        # preflight sees only the `kubernetes` ClusterIP. The operator egress
        # policy excludes that range, so the cluster is acceptable.
        for apiserver, cluster_ip in (
            ("", "34.118.224.1"),
            ("34.118.224.0/20", "34.118.224.1"),
            ("", "34.118.239.254"),
        ):
            with self.subTest(apiserver=apiserver, cluster_ip=cluster_ip):
                facts = _compliantFacts(
                    service_cidr_from_apiserver=apiserver, service_cluster_ip=cluster_ip
                )
                outcome = evaluateKubeconfigPreflight(facts, _options())
                self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
                self.assertEqual((), outcome.warnings)

    def test_aServiceRangeOverlappingTheManagedRangeEdgeRefuses(self):
        # 34.118.240.1 is the first address past the managed range, and a
        # 34.118.0.0/16 Service range contains it plus public space.
        for apiserver, cluster_ip in (("", "34.118.240.1"), ("34.118.0.0/16", "34.118.224.1")):
            with self.subTest(apiserver=apiserver, cluster_ip=cluster_ip):
                facts = _compliantFacts(
                    service_cidr_from_apiserver=apiserver, service_cluster_ip=cluster_ip
                )
                outcome = evaluateKubeconfigPreflight(facts, _options())
                self.assertIn("Service range check", _joined(outcome.refusals))

    def test_serviceCidrFlagInTheManagedRangeStandsInAndPasses(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(service_cidr_from_apiserver="", service_cluster_ip=""),
            _options(service_cidr="34.118.224.0/20"),
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.warnings)

    def test_privateClusterIpFallbackIsAccepted(self):
        facts = _compliantFacts(service_cidr_from_apiserver="", service_cluster_ip="10.96.0.1")
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.warnings)

    def test_unreadablePodRangeWithNoFlagWarnsOnly(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(pod_cidrs=()), _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("Pod range check", body)
        self.assertIn("--pod-cidr=<cidr>", body)

    def test_podCidrFlagStandsInForAnUnreadableRangeAndRefusesWhenPublic(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(pod_cidrs=()), _options(pod_cidr="34.118.224.0/20")
        )
        body = _joined(outcome.refusals)
        self.assertIn("Pod range check", body)
        self.assertIn("34.118.224.0/20", body)

    def test_podCidrFlagStandsInForAnUnreadableRangeAndPassesWhenPrivate(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(pod_cidrs=()), _options(pod_cidr="10.244.0.0/16")
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.warnings)

    def test_unsetServiceRangeWithNoFlagWarnsOnly(self):
        facts = _compliantFacts(service_cidr_from_apiserver="", service_cluster_ip="")
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("Service range check", body)
        self.assertIn("--service-cidr=<cidr>", body)

    def test_unparseableApiserverRangeStillChecksThePublicClusterIp(self):
        # A dual-stack `--service-cluster-ip-range` does not parse as one IPv4
        # network, but the ClusterIP is an address from the Service range.
        facts = _compliantFacts(
            service_cidr_from_apiserver="10.96.0.0/12,fd00::/108",
            service_cluster_ip="35.200.0.1",
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("Service range check", body)
        self.assertIn("35.200.0.1", body)
        self.assertIn("outside private address space", body)

    def test_unparseableApiserverRangeWithAPrivateClusterIpPassesWithAWarning(self):
        facts = _compliantFacts(
            service_cidr_from_apiserver="10.96.0.0/12,fd00::/108",
            service_cluster_ip="10.96.0.1",
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("Service range check", body)
        self.assertIn("cannot read (10.96.0.0/12,fd00::/108)", body)
        self.assertIn("used 10.96.0.1 instead", body)

    def test_theClusterIpInsideTheApiserverRangeIsNotReportedTwice(self):
        facts = _compliantFacts(
            service_cidr_from_apiserver="35.200.0.0/20",
            service_cluster_ip="35.200.0.1",
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        service = [item for item in outcome.refusals if "Service range check" in item]
        self.assertEqual(1, len(service), msg=_joined(outcome.refusals))
        self.assertIn("35.200.0.0/20", service[0])

    def test_unparseablePodCidrFlagRefusesEvenWhenTheClusterRangeIsReadable(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(pod_cidr="10.244.0.0./16")
        )
        body = _joined(outcome.refusals)
        self.assertIn("Pod range check", body)
        self.assertIn("--pod-cidr=10.244.0.0./16", body)
        self.assertIn("must be an IPv4 CIDR", body)

    def test_unparseableServiceCidrFlagRefusesWhenTheClusterRangeIsUnreadable(self):
        facts = _compliantFacts(service_cidr_from_apiserver="", service_cluster_ip="")
        outcome = evaluateKubeconfigPreflight(facts, _options(service_cidr="not-a-cidr"))
        body = _joined(outcome.refusals)
        self.assertIn("Service range check", body)
        self.assertIn("--service-cidr=not-a-cidr", body)
        self.assertIn("must be an IPv4 CIDR", body)

    def test_serviceCidrFlagThatDisagreesWithTheReadRangeWarns(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(service_cidr="192.168.0.0/16")
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("Service range check", body)
        self.assertIn("--service-cidr=192.168.0.0/16", body)
        self.assertIn("10.96.0.0/12", body)

    def test_flagThatDisagreesWithTheReadRangeWarnsButDoesNotRefuse(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(pod_cidr="192.168.0.0/16")
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("Pod range check", body)
        self.assertIn("--pod-cidr=192.168.0.0/16", body)
        self.assertIn("10.244.0.0/24", body)

    def test_flagThatContainsTheReadRangeDoesNotWarn(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(pod_cidr="10.244.0.0/16")
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.warnings)


class KubeconfigPreflightStorageTest(unittest.TestCase):
    def test_namedStorageClassThatDoesNotExistRefuses(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(storage_class="fast-nvme")
        )
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("--storage-class=fast-nvme", body)
        self.assertIn(_STORAGE_CLASS, body)
        self.assertEqual("", evaluateKubeconfigPreflight(
            _compliantFacts(), _options(storage_class="fast-nvme")
        ).stateful_storage_class)

    def test_namedStorageClassThatExistsIsResolvedEvenWhenNotDefault(self):
        facts = _compliantFacts(
            storage_classes=(
                KubeconfigStorageClassFacts(
                    name=_STORAGE_CLASS, is_default=True, provisioner=_CSI_PROVISIONER
                ),
                KubeconfigStorageClassFacts(
                    name="fast-nvme", is_default=False, provisioner=_CSI_PROVISIONER
                ),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options(storage_class="fast-nvme"))
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual("fast-nvme", outcome.stateful_storage_class)

    def test_noDefaultStorageClassRefusesAndListsTheClasses(self):
        facts = _compliantFacts(
            storage_classes=(
                KubeconfigStorageClassFacts(
                    name="slow-hdd", is_default=False, provisioner=_CSI_PROVISIONER
                ),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("--storage-class=<name>", body)
        self.assertIn("slow-hdd", body)

    def test_twoDefaultStorageClassesRefuse(self):
        facts = _compliantFacts(
            storage_classes=(
                KubeconfigStorageClassFacts(
                    name=_STORAGE_CLASS, is_default=True, provisioner=_CSI_PROVISIONER
                ),
                KubeconfigStorageClassFacts(
                    name="fast-nvme", is_default=True, provisioner=_CSI_PROVISIONER
                ),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("--storage-class=<name>", body)
        self.assertIn("fast-nvme", body)
        self.assertIn(_STORAGE_CLASS, body)

    def test_hostpathProvisionerListCoversTheSingleNodeDistributions(self):
        for provisioner in (
            "k8s.io/minikube-hostpath",
            "kubernetes.io/host-path",
            "rancher.io/local-path",
            "docker.io/hostpath",
            "microk8s.io/hostpath",
        ):
            self.assertIn(provisioner, HOSTPATH_PROVISIONERS)

    def test_dockerDesktopHostpathProvisionerRefuses(self):
        facts = _compliantFacts(
            storage_classes=(
                KubeconfigStorageClassFacts(
                    name="hostpath", is_default=True, provisioner="docker.io/hostpath"
                ),
            ),
            csi_drivers={},
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("docker.io/hostpath", body)
        self.assertIn("--ephemeral-substrate", body)
        # The hostPath check runs before the 'no CSIDriver object' warning.
        self.assertNotIn("CSIDriver", _joined(outcome.warnings))

    def test_inTreeHostpathProvisionerRefusesAndNamesTheEphemeralFlag(self):
        facts = _compliantFacts(
            storage_classes=(
                KubeconfigStorageClassFacts(
                    name="standard",
                    is_default=True,
                    provisioner="k8s.io/minikube-hostpath",
                ),
            ),
            csi_drivers={},
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("k8s.io/minikube-hostpath", body)
        self.assertIn("--ephemeral-substrate", body)

    def test_inTreeHostpathProvisionerDegradesWithTheEphemeralFlag(self):
        facts = _compliantFacts(
            storage_classes=(
                KubeconfigStorageClassFacts(
                    name="standard",
                    is_default=True,
                    provisioner="k8s.io/minikube-hostpath",
                ),
            ),
            csi_drivers={},
        )
        outcome = evaluateKubeconfigPreflight(facts, _options(ephemeral_substrate=True))
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.degradations)
        self.assertIn("emptyDir", body)
        self.assertIn("--ephemeral-substrate", body)
        # The flow database still binds a claim through the class, so the class
        # resolves and the capability is derived.
        self.assertEqual("standard", outcome.stateful_storage_class)
        self.assertIn(STATEFUL_STORAGE_CAPABILITY, outcome.capabilities)
        self.assertTrue(outcome.ephemeral_substrate)

    def test_csiDriverWithNonFileFsGroupPolicyRefuses(self):
        facts = _compliantFacts(csi_drivers={_CSI_PROVISIONER: "None"})
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("fsGroupPolicy 'None'", body)
        self.assertIn("--ephemeral-substrate", body)

    def test_csiDriverWithNonFileFsGroupPolicyDegradesWithTheEphemeralFlag(self):
        facts = _compliantFacts(csi_drivers={_CSI_PROVISIONER: "None"})
        outcome = evaluateKubeconfigPreflight(facts, _options(ephemeral_substrate=True))
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.degradations)
        self.assertIn("fsGroupPolicy 'None'", body)
        self.assertIn("emptyDir", body)
        self.assertEqual(_STORAGE_CLASS, outcome.stateful_storage_class)
        self.assertIn(STATEFUL_STORAGE_CAPABILITY, outcome.capabilities)

    def test_unsetFsGroupPolicyIsAccepted(self):
        facts = _compliantFacts(csi_drivers={_CSI_PROVISIONER: ""})
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.warnings)

    def test_explicitReadWriteOnceWithFsTypePolicyIsAccepted(self):
        # The CSIDriver API default. The kubelet applies the fsGroup under this
        # policy for a ReadWriteOnce claim with an fsType, which ActGraph uses.
        facts = _compliantFacts(csi_drivers={_CSI_PROVISIONER: "ReadWriteOnceWithFSType"})
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual((), outcome.warnings)
        self.assertIn(STATEFUL_STORAGE_CAPABILITY, outcome.capabilities)

    def test_bothAcceptedFsGroupPoliciesArePublished(self):
        self.assertEqual(("File", "ReadWriteOnceWithFSType"), ACCEPTED_CSI_FS_GROUP_POLICIES)

    def test_anUnknownFsGroupPolicyRefuses(self):
        facts = _compliantFacts(csi_drivers={_CSI_PROVISIONER: "SomethingNew"})
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("StorageClass check", body)
        self.assertIn("fsGroupPolicy 'SomethingNew'", body)

    def test_provisionerWithNoCsiDriverEntryWarnsOnly(self):
        facts = _compliantFacts(csi_drivers={})
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("StorageClass check", body)
        self.assertIn("CSIDriver", body)
        self.assertIn(_CSI_PROVISIONER, body)
        self.assertIn(f"kubectl --context {_CONTEXT} get csidriver", body)


class KubeconfigPreflightPublicHostTest(unittest.TestCase):
    def test_blankPublicHostRefuses(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(), _options(public_host="  "))
        body = _joined(outcome.refusals)
        self.assertIn("public host check", body)
        self.assertIn("--public-host is required", body)


class KubeconfigPreflightEgressTest(unittest.TestCase):
    def test_failedEgressProbeRefuses(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(egress_probe=False), _options()
        )
        body = _joined(outcome.refusals)
        self.assertIn("egress check", body)
        self.assertIn("probe failed", body)
        self.assertIn("--allow-no-egress", body)

    def test_failedEgressProbeDegradesWithTheFlag(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(egress_probe=False), _options(allow_no_egress=True)
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertIn("--allow-no-egress", _joined(outcome.degradations))

    def test_skippedEgressProbeDegradesWithTheFlag(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(egress_probe=None), _options(allow_no_egress=True)
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertIn("not checked", _joined(outcome.degradations))

    def test_missingEgressProbeResultWithoutTheFlagRefuses(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(egress_probe=None), _options())
        body = _joined(outcome.refusals)
        self.assertIn("egress check", body)
        self.assertIn("did not run", body)
        self.assertIn("--allow-no-egress", body)


class KubeconfigPreflightFlowDbProfileTest(unittest.TestCase):
    def test_haFlowDbProfileRefuses(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(flow_db_ha_profile="ha")
        )
        body = _joined(outcome.refusals)
        self.assertIn("flow database profile check", body)
        self.assertIn("the shape's Flow DB profile ha", body)
        self.assertIn("--shape=test", body)
        self.assertNotIn("--flow-db-ha-profile", body)

    def test_singleFlowDbProfileIsAccepted(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(), _options(flow_db_ha_profile="single")
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))


class KubeconfigPreflightNodeSplitTest(unittest.TestCase):
    """The control and operator node checks (CLUSTER_SHAPES_DESIGN.md section 8)."""

    def test_aClusterWithOneControlAndOneOperatorNodePasses(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(), _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))

    def test_noControlNodeRefusesAndPrintsTheLabelCommand(self):
        facts = _compliantFacts(
            nodes=(_node(name="node-a", role=None), _node(name="node-b"))
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("control node check", body)
        self.assertIn("Ready nodes observed: node-a, node-b", body)
        # node-b carries the operator taint, so the command names node-a.
        self.assertIn(
            f"kubectl --context {_CONTEXT} label node node-a lumesof.dev/control-pool=true",
            body,
        )
        self.assertNotIn("--node-names", body)

    def test_anOperatorLabelledNodeWithoutTheTaintRefusesAndPrintsTheTaintCommand(self):
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL),
                _node(name="node-b", operatorTaint=False),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("operator node check", body)
        self.assertIn("node(s) node-b carry the operator label", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoSchedule",
            body,
        )
        self.assertNotIn(f"kubectl --context {_CONTEXT} label node", body)

    def test_noOperatorNodeRefusesAndPrintsTheLabelAndTaintForAnotherNode(self):
        facts = _compliantFacts(
            nodes=(_node(name="node-a", role=_ROLE_CONTROL), _node(name="node-b", role=None))
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("operator node check", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} label node node-b lumesof.dev/workload=operator "
            f"&& kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoSchedule",
            body,
        )
        self.assertNotIn("label node node-a lumesof.dev/workload", body)

    def test_aNodeWithBothLabelsAndTheTaintIsNotAControlNode(self):
        # node-a is labelled for both and tainted: it is an operator node, and
        # the operator taint keeps the control plane off it, so the cluster has
        # no control node. The command names the untainted node.
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", controlLabel=True),
                _node(name="node-b", role=None),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertFalse(outcome.ok)
        self.assertIn("control node check", body)
        self.assertIn("A node carrying the operator taint is not a control node", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} label node node-b lumesof.dev/control-pool=true",
            body,
        )

    def test_aOneNodeClusterIsRefusedBecauseANodeCannotBeBoth(self):
        facts = _compliantFacts(nodes=(_node(name="node-a", controlLabel=True),))
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("the cluster has one node (node-a)", body)
        self.assertIn("A node cannot be both", body)
        self.assertIn("A one-node kubeconfig cluster is unsupported", body)
        self.assertNotIn("kubectl --context", body)

    def test_labelsOnANotReadyNodeDoNotSatisfyTheChecks(self):
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL, ready=False),
                _node(name="node-b"),
                _node(name="node-c", role=None),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertIn("control node check", body)
        self.assertIn("Ready nodes observed: node-b, node-c", body)
        self.assertIn("label node node-c lumesof.dev/control-pool=true", body)


    def test_controlLabelledNodeWithControlPlaneTaintIsRefused(self):
        # A kubeadm control-plane node keeps its taint; control-plane workloads
        # carry no tolerations, so the control label alone does not make it a
        # control node, and the finding names the taint.
        facts = _compliantFacts(
            nodes=(
                _node(
                    name="node-a",
                    role=_ROLE_CONTROL,
                    extraTaints=(_KUBEADM_CONTROL_PLANE_TAINT,),
                ),
                _node(name="node-b"),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("control node check", body)
        self.assertIn("node-a (node-role.kubernetes.io/control-plane:NoSchedule)", body)
        self.assertIn("control-plane workloads tolerate none", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} taint node node-a "
            "node-role.kubernetes.io/control-plane:NoSchedule-",
            body,
        )

    def test_operatorNodeWithSecondTaintIsRefused(self):
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL),
                _node(name="node-b", extraTaints=(("dedicated", "gpu", "NoSchedule"),)),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("operator node check", body)
        self.assertIn("node-b (dedicated=gpu:NoSchedule)", body)
        self.assertIn("operator Pods tolerate only the operator taint", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} taint node node-b dedicated=gpu:NoSchedule-", body
        )

    def test_operatorKeyWithNoExecuteIsNotAnOperatorNode(self):
        # node-b carries the exact operator taint and the operator key again
        # with NoExecute. Operator Pods tolerate only the NoSchedule one, so the
        # NoExecute taint evicts them and node-b is not an operator node.
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL),
                _node(
                    name="node-b",
                    extraTaints=(("lumesof.dev/workload", "operator", "NoExecute"),),
                ),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("operator node check", body)
        self.assertIn("node-b (lumesof.dev/workload=operator:NoExecute)", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoExecute-",
            body,
        )
        self.assertNotIn("NoExecute- &&", body)

    def test_operatorKeyWithOnlyNoExecuteGetsTheRightTaint(self):
        # The operator key with NoExecute alone is not the operator taint:
        # the command swaps it for the NoSchedule one.
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL),
                _node(
                    name="node-b",
                    operatorTaint=False,
                    extraTaints=(("lumesof.dev/workload", "operator", "NoExecute"),),
                ),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoExecute- && "
            f"kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoSchedule",
            body,
        )

    def test_preferNoScheduleTaintDoesNotDisqualify(self):
        # PreferNoSchedule is only a preference: it keeps no Pod off a node.
        prefer = ("example.com/soft", "yes", "PreferNoSchedule")
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL, extraTaints=(prefer,)),
                _node(name="node-b", extraTaints=(prefer,)),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))

    def test_taintSuggestionSkipsTheOnlyControlNode(self):
        # node-a carries both labels and no taint: it is the control node, so
        # tainting it would trade the control node for the operator one. The
        # suggestion names node-b instead.
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", controlLabel=True, operatorLabel=True, operatorTaint=False),
                _node(name="node-b", role=None),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("operator node check", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} label node node-b lumesof.dev/workload=operator "
            f"&& kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoSchedule",
            body,
        )
        self.assertNotIn("taint node node-a", body)
        # The reason says why the labelled node does not count.
        self.assertIn(
            "the only Ready node carrying the operator label, node-a, is the control node",
            body,
        )
        self.assertNotIn("no Ready node carries the operator label", body)

    def test_suggestionsAvoidTheTaintedAndOperatorLabelledNodes(self):
        # node-a is a kubeadm control-plane node (control label, its taint
        # kept), node-b carries the operator label without the taint, and
        # node-c carries nothing. The control label goes to node-c, leaving
        # node-b to the operator check, whose command taints node-b.
        facts = _compliantFacts(
            nodes=(
                _node(
                    name="node-a",
                    role=_ROLE_CONTROL,
                    extraTaints=(_KUBEADM_CONTROL_PLANE_TAINT,),
                ),
                _node(name="node-b", operatorTaint=False),
                _node(name="node-c", role=None),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(2, len(outcome.refusals), msg=body)
        control = next(f for f in outcome.refusals if f.startswith("control node check"))
        operator = next(f for f in outcome.refusals if f.startswith("operator node check"))
        self.assertIn(
            f"kubectl --context {_CONTEXT} label node node-c lumesof.dev/control-pool=true",
            control,
        )
        self.assertIn(
            f"kubectl --context {_CONTEXT} taint node node-b "
            "lumesof.dev/workload=operator:NoSchedule",
            operator,
        )
        self.assertNotIn("taint node node-a lumesof.dev/workload", operator)
        self.assertNotIn("no Ready node carries the operator label", body)

    def test_fallbackOperatorTargetSkipsBlockingTaintedNodes(self):
        # No node carries the operator label. node-b carries an unrelated
        # NoSchedule taint operator Pods do not tolerate, so the label-and-taint
        # command names the clean node-c.
        facts = _compliantFacts(
            nodes=(
                _node(name="node-a", role=_ROLE_CONTROL),
                _node(
                    name="node-b",
                    role=None,
                    extraTaints=(("dedicated", "gpu", "NoSchedule"),),
                ),
                _node(name="node-c", role=None),
            )
        )
        outcome = evaluateKubeconfigPreflight(facts, _options())
        body = _joined(outcome.refusals)
        self.assertEqual(1, len(outcome.refusals), msg=body)
        self.assertIn("operator node check", body)
        self.assertIn("no Ready node carries the operator label", body)
        self.assertIn(
            f"kubectl --context {_CONTEXT} label node node-c lumesof.dev/workload=operator "
            f"&& kubectl --context {_CONTEXT} taint node node-c "
            "lumesof.dev/workload=operator:NoSchedule",
            body,
        )
        self.assertNotIn("label node node-b", body)


class KubeconfigPreflightNetworkPolicyAgentTest(unittest.TestCase):
    def test_noKnownAgentWarnsOnly(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(network_agents_found=()), _options()
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        body = _joined(outcome.warnings)
        self.assertIn("NetworkPolicy enforcement check", body)
        self.assertIn("calico-node", body)
        self.assertIn("cilium", body)
        self.assertIn("anetd", body)

    def test_ciliumWarnsAboutCidrMatchingOfANodeHostedApiServer(self):
        # `cluster-api-egress` admits the API server by ipBlock, which Cilium
        # matches against node addresses only with `policy-cidr-match-mode:
        # nodes` (boundary design section 13); the preflight cannot read that
        # setting, so it warns and still passes.
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(network_agents_found=("cilium",)), _options()
        )
        self.assertTrue(outcome.ok, msg=_joined(outcome.refusals))
        self.assertEqual(len(outcome.warnings), 1, outcome.warnings)
        body = _joined(outcome.warnings)
        self.assertIn("API server egress check", body)
        self.assertIn("policy-cidr-match-mode: nodes", body)
        self.assertIn("GET /v1/podhealth", body)

    def test_calicoGivesNoApiServerEgressWarning(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(network_agents_found=("calico-node",)), _options()
        )
        self.assertNotIn("policy-cidr-match-mode", _joined(outcome.warnings))


class KubeconfigPreflightCapabilityTest(unittest.TestCase):
    def test_capabilitiesGainStatefulStorageWhenAClassResolves(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(), _options())
        self.assertEqual(
            set(BASE_KUBECONFIG_CAPABILITIES) | {STATEFUL_STORAGE_CAPABILITY},
            set(outcome.capabilities),
        )
        self.assertNotIn("loadbalancer", outcome.capabilities)
        self.assertNotIn("cnpg-operator", outcome.capabilities)

    def test_capabilitiesStayBaseWhenNoClassResolves(self):
        facts = _compliantFacts(storage_classes=())
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertEqual(set(BASE_KUBECONFIG_CAPABILITIES), set(outcome.capabilities))
        self.assertEqual("", outcome.stateful_storage_class)

    def test_capabilitiesStayBaseWhenTheResolvedClassIsRefused(self):
        facts = _compliantFacts(csi_drivers={_CSI_PROVISIONER: "None"})
        outcome = evaluateKubeconfigPreflight(facts, _options())
        self.assertFalse(outcome.ok)
        self.assertNotIn(STATEFUL_STORAGE_CAPABILITY, outcome.capabilities)


class KubeconfigNodeFactsBuilderTest(unittest.TestCase):
    def test_taintEffectsAreNormalizedToTheKubernetesSpelling(self):
        node = buildKubeconfigNodeFacts(
            name="node-a",
            kubelet_version="v1.31.2",
            labels=dict([_OPERATOR_LABEL]),
            taints=(("lumesof.dev/workload", "operator", "NO_SCHEDULE"),),
        )
        self.assertEqual((_OPERATOR_TAINT,), node.taints)
        self.assertTrue(node.ready)


class KubeconfigRejectionMessageTest(unittest.TestCase):
    def test_messageCarriesTheHeaderAndOneBulletPerRefusal(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(dns_pod_count=0, egress_probe=False), _options()
        )
        message = buildKubeconfigRejectionMessage(kube_context=_CONTEXT, outcome=outcome)
        self.assertIn(
            f"cluster at kubectl context '{_CONTEXT}' cannot host ActGraph.", message
        )
        self.assertIn("This preflight made no changes to your cluster.", message)
        self.assertIn("Resolve each item:", message)
        self.assertIn("cluster DNS check", message)
        self.assertIn("egress check", message)
        self.assertEqual(
            len(outcome.refusals), sum(1 for line in message.splitlines() if line.startswith("  - "))
        )

    def test_warningsAreAppendedUnderTheirOwnHeading(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(dns_pod_count=0, network_agents_found=()), _options()
        )
        message = buildKubeconfigRejectionMessage(kube_context=_CONTEXT, outcome=outcome)
        self.assertIn("Warnings:", message)
        self.assertIn("NetworkPolicy enforcement check", message)

    def test_messageNamesOnlyTheChangesThatHappened(self):
        # Each flag is one thing the preflight may or may not have done. The
        # header must not claim a namespace or a Pod this run did not create.
        outcome = evaluateKubeconfigPreflight(_compliantFacts(dns_pod_count=0), _options())
        message = buildKubeconfigRejectionMessage(
            kube_context=_CONTEXT, outcome=outcome, probe_ran=True
        )
        self.assertIn(
            "This preflight changed your cluster only in these ways: it ran a probe "
            "Pod in the ActGraph operator namespace and deleted it.",
            message,
        )
        self.assertNotIn("created the ActGraph operator namespace", message)

class KubeconfigPreflightChangeDescriptionTest(unittest.TestCase):
    def test_noFlagsMeansNoChanges(self):
        self.assertEqual(
            "This preflight made no changes to your cluster.",
            describeKubeconfigPreflightChanges(),
        )

    def test_eachFlagAddsItsOwnClause(self):
        described = describeKubeconfigPreflightChanges(namespace_created=True, probe_ran=True)
        self.assertEqual(2, described.count(";") + 1)
        self.assertIn("it created the ActGraph operator namespace", described)

    def test_messageRaisesWhenThereIsNothingToRefuse(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(), _options())
        with self.assertRaises(ValueError):
            buildKubeconfigRejectionMessage(kube_context=_CONTEXT, outcome=outcome)


class KubeconfigPreflightSummaryTest(unittest.TestCase):
    def test_summaryPrintsCapabilitiesAndStorageClass(self):
        outcome = evaluateKubeconfigPreflight(_compliantFacts(), _options())
        summary = formatKubeconfigPreflightSummary(outcome)
        self.assertIn(f"storage class: {_STORAGE_CLASS}", summary)
        self.assertIn("capabilities: basic, nodeport, stateful-storage", summary)

    def test_summaryPrintsEveryDegradationAndWarning(self):
        outcome = evaluateKubeconfigPreflight(
            _compliantFacts(egress_probe=False, network_agents_found=()),
            _options(allow_no_egress=True),
        )
        summary = formatKubeconfigPreflightSummary(outcome)
        self.assertIn("degraded: egress check", summary)
        self.assertIn("warning: NetworkPolicy enforcement check", summary)

    def test_summaryNamesTheAbsenceOfAStorageClass(self):
        outcome = KubeconfigPreflightOutcome()
        self.assertIn("storage class: <none>", formatKubeconfigPreflightSummary(outcome))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
