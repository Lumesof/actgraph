"""The kubeconfig preflight: cluster facts in, refuse/degrade/warn out.

ActGraph does not create a kubeconfig cluster, so the preflight checks what the
`local` and `gke` provisioners would otherwise set up: Kubernetes 1.29 on the
control plane and on every kubelet, cluster DNS, the RBAC the deploy needs,
private Pod and Service ranges, a usable StorageClass, Pod egress, and the node
split of cluster shapes design section 8: at least one Ready control node and at
least one Ready operator node, labelled (and the operator node tainted) by the
cluster's administrator. The preflight writes nothing to a node; when one is
missing it prints the exact `kubectl label node` / `kubectl taint node`
commands, and a one-node cluster is refused, because a node cannot be both.

This module has no client, subprocess or kubectl. It only decides, over a
`KubeconfigClusterFacts` a test can build by hand. `KubeconfigProvisioner`
reads the cluster.

Every finding names the check, the observed value and the fix command.
`describeRbacCheck` is shared with the reader, so the command a refusal prints
is the command that was run.

Version, private-range, control-label and operator-class constants come from
`kubernetes_executor_provisioning` so every preflight uses the same values.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field
from typing import Callable, Iterable, Mapping, Sequence

from lumecode.actgraph.cluster.kubernetes_executor_provisioning import (
    CONTROL_POOL_LABEL_KEY,
    CONTROL_POOL_LABEL_VALUE,
    GKE_MANAGED_SERVICE_RANGE_CIDR,
    MINIMUM_KUBERNETES_VERSION_TEXT,
    OPERATOR_NODE_CLASS_LABEL_KEY,
    OPERATOR_NODE_CLASS_OPERATOR,
    OPERATOR_NODE_CLASS_TAINT_EFFECT,
    PRIVATE_ADDRESS_SPACE_CIDRS,
    blockingTaints,
    buildOperatorNamespace,
    hasOperatorTaint,
    isControlNode,
    isInClusterServiceRange,
    isKubernetesVersionSupported,
    isOperatorNode,
    isWithinPrivateAddressSpace,
    normalizeTaintEffect,
    parseKubernetesVersion,
)


PROVIDER_ID = "kubeconfig"

#: The shape Flow DB profile this provider refuses. That profile runs on
#: CloudNativePG, which ActGraph does not install on a cluster it did not create.
HA_FLOW_DB_PROFILE = "ha"

#: The RBAC the deploy needs, as `(verb, resource, scope)` with scope one of the
#: four names below. The provisioner runs one `auth can-i` per entry and the
#: refusal reports the denied ones, so both read this tuple.
RBAC_SCOPE_CLUSTER = "cluster"
RBAC_SCOPE_CONTROL = "control"
RBAC_SCOPE_OPERATOR = "operator"
#: The Kubernetes `default` namespace, which holds the `kubernetes` Service and
#: its Endpoints.
RBAC_SCOPE_DEFAULT = "default"
KUBERNETES_DEFAULT_NAMESPACE = "default"

KUBECONFIG_RBAC_CHECKS: tuple[tuple[str, str, str], ...] = (
    # The deploy creates both ActGraph namespaces, which is the only
    # cluster-scoped object it writes.
    ("create", "namespaces", RBAC_SCOPE_CLUSTER),
    # Everything the control-plane manifests render.
    ("create", "deployments", RBAC_SCOPE_CONTROL),
    ("create", "statefulsets", RBAC_SCOPE_CONTROL),
    ("create", "services", RBAC_SCOPE_CONTROL),
    ("create", "serviceaccounts", RBAC_SCOPE_CONTROL),
    ("create", "configmaps", RBAC_SCOPE_CONTROL),
    ("create", "jobs", RBAC_SCOPE_CONTROL),
    ("create", "poddisruptionbudgets", RBAC_SCOPE_CONTROL),
    ("create", "horizontalpodautoscalers", RBAC_SCOPE_CONTROL),
    ("create", "persistentvolumeclaims", RBAC_SCOPE_CONTROL),
    ("create", "secrets", RBAC_SCOPE_CONTROL),
    # The control namespace's default-deny ingress and its per-server
    # allowances, which `ControlNamespaceNetworkPolicyComponent` and the
    # Security Controller's ingress policy render.
    ("create", "networkpolicies", RBAC_SCOPE_CONTROL),
    # Every deploy deletes the Services earlier deploys rendered for outside
    # clients (`opnet-server-internal`, each replica's `-internal` and
    # `-node-external`). `--ignore-not-found` masks NotFound, not Forbidden, so
    # the delete needs the verb even on a cluster that never had them.
    ("delete", "services", RBAC_SCOPE_CONTROL),
    # Every deploy deletes the gateway's retired `cluster-api` Deployment, now a
    # StatefulSet, and the same holds: Forbidden is not NotFound.
    ("delete", "deployments", RBAC_SCOPE_CONTROL),
    # `cluster-api`'s pod-reading Role and its RoleBinding (`GET /v1/podhealth`,
    # MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13), and the
    # `cluster-api-origin-writer` pair beside them. Kubernetes lets an identity
    # grant a Role only the permissions it holds itself, so the deploying
    # identity also needs `get` and `list` on pods there.
    ("create", "roles", RBAC_SCOPE_CONTROL),
    ("create", "rolebindings", RBAC_SCOPE_CONTROL),
    ("get", "pods", RBAC_SCOPE_CONTROL),
    ("list", "pods", RBAC_SCOPE_CONTROL),
    # Every deploy reads the `default/kubernetes` Endpoints (`kubectl get
    # endpoints kubernetes -n default`) to render the gateway's API-server
    # egress (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13); a denied read
    # fails the deploy after the namespaces are written.
    ("get", "endpoints", RBAC_SCOPE_DEFAULT),
    # The operator namespace's own RBAC and default-deny policy, which the flow
    # server needs before it can launch an operator Pod.
    ("create", "roles", RBAC_SCOPE_OPERATOR),
    ("create", "rolebindings", RBAC_SCOPE_OPERATOR),
    ("create", "networkpolicies", RBAC_SCOPE_OPERATOR),
    ("create", "serviceaccounts", RBAC_SCOPE_OPERATOR),
    # Operator Pods, and the short-lived egress probe Pod the preflight itself
    # creates and deletes.
    ("create", "pods", RBAC_SCOPE_OPERATOR),
    ("delete", "pods", RBAC_SCOPE_OPERATOR),
    # The Executor Control ClusterRole bound in the operator namespace carries
    # `create` on Secrets, for the node bind token (operator execution design
    # §10.6, §17.4). Kubernetes lets an identity grant only the permissions it
    # holds itself, so the deploying identity needs it there too.
    ("create", "secrets", RBAC_SCOPE_OPERATOR),
)

#: Workload names that indicate a NetworkPolicy implementation. Name match only,
#: so a miss warns and never refuses.
KNOWN_NETWORK_POLICY_AGENTS: tuple[str, ...] = ("calico-node", "cilium", "anetd")

#: The label selector that finds cluster DNS, covering both CoreDNS/kube-dns and
#: NodeLocal DNSCache.
CLUSTER_DNS_POD_SELECTOR = "k8s-app in (kube-dns,node-local-dns)"

#: hostPath provisioners, from the single-node distributions ActGraph is likely
#: to meet. Their volumes are plain directories on the node, so the kubelet does
#: not apply the Pod's fsGroup to them and the substrate cannot write its raft
#: directory. `--ephemeral-substrate` moves that directory to an emptyDir
#: instead. Some of these provisioners are in-tree and some are not
#: (`rancher.io/local-path` is K3s's external default class); what they share is
#: hostPath backing.
HOSTPATH_PROVISIONERS: tuple[str, ...] = (
    "k8s.io/minikube-hostpath",
    "kubernetes.io/host-path",
    "rancher.io/local-path",
    "docker.io/hostpath",
    "microk8s.io/hostpath",
)

#: The `fsGroupPolicy` values under which the kubelet applies the Pod's fsGroup
#: to the volume. `File` always does; `ReadWriteOnceWithFSType` does for a
#: ReadWriteOnce volume with an fsType, which ActGraph's claims are. It is also
#: the CSIDriver API default, so an unset field ("") is accepted. Under `None`
#: the kubelet never applies the fsGroup.
ACCEPTED_CSI_FS_GROUP_POLICIES: tuple[str, ...] = ("File", "ReadWriteOnceWithFSType")

#: The capabilities every kubeconfig cluster has. There is no cloud controller,
#: so `loadbalancer`, `pd-ssd` and `cnpg-operator` are never derived.
BASE_KUBECONFIG_CAPABILITIES: frozenset[str] = frozenset({"basic", "nodeport"})

#: Added when a StorageClass resolved and is usable for stateful volumes.
STATEFUL_STORAGE_CAPABILITY = "stateful-storage"


@dataclass(frozen=True)
class KubeconfigPreflightOptions:
    """The flags the operator passed, plus the kubectl context.

    `kube_context` is here so every printed fix command names the context. The
    same command without it would run against whatever context is current.
    """

    kube_context: str
    public_host: str
    control_namespace: str
    operator_namespace: str = ""
    storage_class: str = ""
    pod_cidr: str = ""
    service_cidr: str = ""
    ephemeral_substrate: bool = False
    allow_no_egress: bool = False
    flow_db_ha_profile: str = "single"

    @property
    def resolvedOperatorNamespace(self) -> str:
        """The operator namespace, derived from the control one when unset.

        Uses `buildOperatorNamespace`, so the namespace checked for RBAC is the
        namespace the renderer writes into.
        """
        explicit = str(self.operator_namespace).strip()
        if explicit:
            return explicit
        control = str(self.control_namespace).strip()
        if not control:
            return ""
        return buildOperatorNamespace(control)


@dataclass(frozen=True)
class KubeconfigNodeFacts:
    """One node as `kubectl get nodes -o json` reports it."""

    name: str
    kubelet_version: str
    labels: Mapping[str, str] = field(default_factory=dict)
    taints: tuple[tuple[str, str, str], ...] = ()
    ready: bool = True


def buildKubeconfigNodeFacts(
    *,
    name: str,
    kubelet_version: str,
    labels: Mapping[str, str] | None = None,
    taints: Iterable[tuple[str, str, object]] = (),
    ready: bool = True,
) -> KubeconfigNodeFacts:
    """Build node facts, normalizing taint effects to the Kubernetes spelling.

    A node's JSON can carry `no-schedule` or `NO_SCHEDULE`. `normalizeTaintEffect`
    maps those to `NoSchedule` and is shared with the GKE preflight.
    """
    return KubeconfigNodeFacts(
        name=str(name),
        kubelet_version=str(kubelet_version),
        labels=dict(labels or {}),
        taints=tuple(
            (str(key), str(value), normalizeTaintEffect(effect))
            for key, value, effect in taints
        ),
        ready=bool(ready),
    )


@dataclass(frozen=True)
class KubeconfigRbacDenial:
    """One `auth can-i` check that came back denied.

    Carries the command that was denied so the refusal can print it.
    `namespace` is "" for a cluster-scoped check.
    """

    verb: str
    resource: str
    namespace: str = ""
    command: str = ""

    @property
    def description(self) -> str:
        """The sentence fragment a refusal lists this denial as."""
        if self.namespace:
            return f"{self.verb} {self.resource} in namespace {self.namespace}"
        return f"{self.verb} {self.resource} cluster-wide"


@dataclass(frozen=True)
class KubeconfigStorageClassFacts:
    """One StorageClass, with the annotation that marks the cluster default."""

    name: str
    is_default: bool = False
    provisioner: str = ""


@dataclass(frozen=True)
class KubeconfigClusterFacts:
    """What the preflight read from the cluster.

    `missing_rbac` holds one `KubeconfigRbacDenial` per denied check.
    `egress_probe` is `True` or `False` for a probe that ran, and `None` when it
    did not run.
    """

    server_version: str = ""
    nodes: tuple[KubeconfigNodeFacts, ...] = ()
    dns_pod_count: int = 0
    missing_rbac: tuple[KubeconfigRbacDenial, ...] = ()
    pod_cidrs: tuple[str, ...] = ()
    service_cluster_ip: str = ""
    service_cidr_from_apiserver: str = ""
    storage_classes: tuple[KubeconfigStorageClassFacts, ...] = ()
    csi_drivers: Mapping[str, str] = field(default_factory=dict)
    network_agents_found: tuple[str, ...] = ()
    egress_probe: bool | None = None


@dataclass(frozen=True)
class KubeconfigPreflightOutcome:
    """The decision: what refuses, what degrades, what warns.

    `stateful_storage_class` and `ephemeral_substrate` are the two values the
    renderer needs, and they reach it as named fields on the request.
    """

    refusals: tuple[str, ...] = ()
    degradations: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    capabilities: frozenset[str] = BASE_KUBECONFIG_CAPABILITIES
    stateful_storage_class: str = ""
    ephemeral_substrate: bool = False

    @property
    def ok(self) -> bool:
        """Whether the deploy may proceed. Degradations and warnings do not block."""
        return not self.refusals


def describeRbacCheck(
    entry: tuple[str, str, str],
    options: KubeconfigPreflightOptions,
) -> str:
    """The `kubectl auth can-i` command for one RBAC entry.

    Used by the provisioner that runs the check and by the refusal that reports
    it, so both name the same command.
    """
    verb, resource, scope = entry
    context = str(options.kube_context).strip()
    command = f"kubectl --context {context} auth can-i {verb} {resource}"
    namespace = _rbacNamespace(scope, options)
    if namespace:
        return f"{command} -n {namespace}"
    return command


def describeRbacRequirement(
    entry: tuple[str, str, str],
    options: KubeconfigPreflightOptions,
) -> str:
    """One RBAC entry as the sentence fragment a refusal lists."""
    verb, resource, scope = entry
    namespace = _rbacNamespace(scope, options)
    if namespace:
        return f"{verb} {resource} in namespace {namespace}"
    return f"{verb} {resource} cluster-wide"


def buildRbacDenial(
    entry: tuple[str, str, str],
    options: KubeconfigPreflightOptions,
) -> "KubeconfigRbacDenial":
    """One denied `auth can-i` result, carrying the command that produced it.

    Built for each denied check; the refusal prints only these commands.
    """
    verb, resource, scope = entry
    return KubeconfigRbacDenial(
        verb=str(verb),
        resource=str(resource),
        namespace=_rbacNamespace(scope, options),
        command=describeRbacCheck(entry, options),
    )


def _rbacNamespace(scope: str, options: KubeconfigPreflightOptions) -> str:
    """The namespace an RBAC scope resolves to, or "" for a cluster-scoped check."""
    if scope == RBAC_SCOPE_CONTROL:
        return str(options.control_namespace).strip()
    if scope == RBAC_SCOPE_OPERATOR:
        return options.resolvedOperatorNamespace
    if scope == RBAC_SCOPE_DEFAULT:
        return KUBERNETES_DEFAULT_NAMESPACE
    return ""


def evaluateKubeconfigPreflight(
    facts: KubeconfigClusterFacts,
    options: KubeconfigPreflightOptions,
) -> KubeconfigPreflightOutcome:
    """Decide whether this cluster can host ActGraph, and say why when it cannot.

    Reads only the facts passed in. Every refusal names its check, the observed
    value and the command that fixes it.
    """
    refusals: list[str] = []
    degradations: list[str] = []
    warnings: list[str] = []
    context = str(options.kube_context).strip()

    refusals.extend(_serverVersionFindings(facts, context))
    refusals.extend(_kubeletVersionFindings(facts, context))
    refusals.extend(_clusterDnsFindings(facts, context))
    refusals.extend(_rbacFindings(facts, options, context))

    address_refusals, address_warnings = _addressRangeFindings(facts, options, context)
    refusals.extend(address_refusals)
    warnings.extend(address_warnings)

    storage_class, storage_refusals, storage_degradations, storage_warnings = (
        _storageFindings(facts, options, context)
    )
    refusals.extend(storage_refusals)
    degradations.extend(storage_degradations)
    warnings.extend(storage_warnings)

    refusals.extend(_publicHostFindings(options))

    egress_refusals, egress_degradations = _egressFindings(facts, options)
    refusals.extend(egress_refusals)
    degradations.extend(egress_degradations)

    refusals.extend(_flowDbProfileFindings(options))
    refusals.extend(_controlAndOperatorNodeFindings(facts, context))
    warnings.extend(_networkPolicyAgentWarnings(facts))
    warnings.extend(_ciliumApiServerEgressWarnings(facts))

    capabilities = set(BASE_KUBECONFIG_CAPABILITIES)
    # A class whose volumes were refused is not usable. With
    # `--ephemeral-substrate` the storage row degrades instead of refusing, and
    # the class is still used by the flow database, so the capability stays.
    if storage_class and not storage_refusals:
        capabilities.add(STATEFUL_STORAGE_CAPABILITY)

    return KubeconfigPreflightOutcome(
        refusals=tuple(refusals),
        degradations=tuple(degradations),
        warnings=tuple(warnings),
        capabilities=frozenset(capabilities),
        stateful_storage_class=storage_class,
        ephemeral_substrate=bool(options.ephemeral_substrate),
    )


def _serverVersionFindings(facts: KubeconfigClusterFacts, context: str) -> list[str]:
    """Refuse an API server below the native-sidecar minimum, or unreadable."""
    observed = str(facts.server_version).strip()
    if isKubernetesVersionSupported(observed):
        return []
    detail = observed or "<unset>"
    if parseKubernetesVersion(observed) is None:
        reason = "reports a version this preflight cannot read"
    else:
        reason = f"is below {MINIMUM_KUBERNETES_VERSION_TEXT}"
    return [
        f"Kubernetes API server version check: the control plane {reason} "
        f"(observed: {detail}). ActGraph operator Pods use native sidecars, which "
        f"need {MINIMUM_KUBERNETES_VERSION_TEXT} or later. Upgrade the control "
        f"plane, then re-check with: kubectl --context {context} version -o json"
    ]


def _kubeletVersionFindings(facts: KubeconfigClusterFacts, context: str) -> list[str]:
    """Refuse when any kubelet is below the minimum version."""
    offenders = [
        f"{node.name} ({str(node.kubelet_version).strip() or '<unset>'})"
        for node in facts.nodes
        if not isKubernetesVersionSupported(node.kubelet_version)
    ]
    if not offenders:
        return []
    return [
        f"kubelet version check: node(s) {', '.join(offenders)} do not report "
        f"{MINIMUM_KUBERNETES_VERSION_TEXT} or later. Native sidecars need "
        f"{MINIMUM_KUBERNETES_VERSION_TEXT} on the kubelet, not only on the control "
        "plane. Upgrade those nodes, then re-check with: "
        f"kubectl --context {context} get nodes -o wide"
    ]


def _clusterDnsFindings(facts: KubeconfigClusterFacts, context: str) -> list[str]:
    """Refuse a cluster with no DNS Pod."""
    if int(facts.dns_pod_count) > 0:
        return []
    return [
        "cluster DNS check: no Pod in namespace kube-system matched "
        f"'{CLUSTER_DNS_POD_SELECTOR}' (observed: 0 Pods). ActGraph components "
        "reach each other by Service DNS name. Install CoreDNS, or label the "
        "existing DNS Pods "
        "k8s-app=kube-dns, then re-check with: kubectl --context "
        f"{context} -n kube-system get pods -l '{CLUSTER_DNS_POD_SELECTOR}'"
    ]


def _rbacFindings(
    facts: KubeconfigClusterFacts,
    options: KubeconfigPreflightOptions,
    context: str,
) -> list[str]:
    """Refuse once, listing every denied check."""
    denials = tuple(facts.missing_rbac)
    if not denials:
        return []
    described = "; ".join(denial.description for denial in denials)
    commands = "; ".join(denial.command for denial in denials if denial.command)
    recheck = f" Re-check with: {commands}" if commands else ""
    return [
        f"RBAC check: the kubectl context '{context}' is not allowed to "
        f"{described}. Grant those permissions to the account the context "
        f"authenticates as.{recheck}"
    ]


def _parseIpv4Network(value: str) -> ipaddress.IPv4Network | None:
    """One value as an IPv4 network, or None when it is not one.

    A bare address parses as a /32, so the `kubernetes` Service ClusterIP can
    stand in for the Service range.
    """
    candidate = str(value).strip()
    if not candidate:
        return None
    try:
        network = ipaddress.ip_network(candidate, strict=False)
    except ValueError:
        return None
    if network.version != 4:
        return None
    return network


def _readableNetworks(
    values: Sequence[str],
) -> tuple[list[tuple[str, ipaddress.IPv4Network]], list[str]]:
    """Split observed values into the ones that parse and the ones that do not.

    A value contained in one already kept is dropped. The Service range and the
    ClusterIP inside it are two readings of one range, and keeping both would
    print the same finding twice.
    """
    readable: list[tuple[str, ipaddress.IPv4Network]] = []
    unreadable: list[str] = []
    for value in values:
        candidate = str(value).strip()
        if not candidate:
            continue
        network = _parseIpv4Network(candidate)
        if network is None:
            unreadable.append(candidate)
            continue
        if any(network.subnet_of(kept) for _, kept in readable):
            continue
        readable.append((candidate, network))
    return readable, unreadable


def _rangeFindings(
    *,
    label: str,
    flag_name: str,
    observed: Sequence[str],
    flag_value: str,
    context: str,
    read_command: str,
    judge: Callable[[str], bool | None],
    accepted: str,
) -> tuple[list[str], list[str]]:
    """Refuse an in-cluster range inside the public allowance; warn when it
    cannot be read.

    The operator NetworkPolicy allows public egress as `0.0.0.0/0` minus private
    space and GKE's managed Service range, so an in-cluster range outside both
    stays reachable from operator Pods and the policy denies nothing. `judge`
    is the shared rule for the range: `isWithinPrivateAddressSpace` for Pods,
    `isInClusterServiceRange` for Services; `accepted` names what it accepts. A
    range that cannot be read only warns, because a managed control plane does
    not expose `--service-cluster-ip-range`; `--pod-cidr` and `--service-cidr`
    supply the value in that case.
    """
    refusals: list[str] = []
    warnings: list[str] = []
    checked, unreadable = _readableNetworks(observed)
    flag = str(flag_value).strip()
    flag_network = _parseIpv4Network(flag) if flag else None

    # A flag that does not parse is refused, not ignored: it is operator input,
    # and a typo would otherwise pass silently.
    if flag and flag_network is None:
        refusals.append(
            f"{label} range check: {flag_name}={flag} must be an IPv4 CIDR "
            f"(for example {flag_name}=10.0.0.0/8). Correct it, or drop the flag "
            f"and let the preflight read the range with: {read_command}"
        )
        return refusals, warnings

    if not checked:
        if flag_network is None:
            warnings.append(
                f"{label} range check: the cluster does not report a readable IPv4 "
                f"{label} range (observed: "
                f"{', '.join(str(value).strip() or '<unset>' for value in observed) or '<unset>'}"
                "). The operator egress policy assumes in-cluster addresses are "
                f"private, and that could not be confirmed. Pass {flag_name}=<cidr>, "
                f"or read the range with: {read_command}"
            )
            return refusals, warnings
        checked = [(flag, flag_network)]
    else:
        if unreadable:
            warnings.append(
                f"{label} range check: the cluster reports {label} range value(s) "
                f"this preflight cannot read ({', '.join(unreadable)}); the check "
                f"used {', '.join(value for value, _ in checked)} instead. Pass "
                f"{flag_name}=<cidr> to state the range explicitly."
            )
        if flag_network is not None:
            disagreeing = [
                value for value, network in checked if not network.subnet_of(flag_network)
            ]
            if disagreeing:
                warnings.append(
                    f"{label} range check: {flag_name}={flag} does not contain the "
                    f"{label} range(s) the cluster reports ({', '.join(disagreeing)}). "
                    "The value read from the cluster is the one being checked; correct "
                    f"{flag_name} or drop it."
                )

    for value, _ in checked:
        if judge(value) is True:
            continue
        refusals.append(
            f"{label} range check: the cluster's {label} range {value} is outside "
            f"{accepted}. The operator egress policy allows public egress and "
            "excludes private ranges and GKE's managed Service range "
            f"({GKE_MANAGED_SERVICE_RANGE_CIDR}) only, so on this cluster the "
            "Kubernetes API server and the in-cluster Services it should deny stay "
            f"reachable from operator Pods. Move the cluster's {label} range inside "
            "that space, or deploy on a cluster whose range is; re-check with: "
            f"{read_command}"
        )
    return refusals, warnings


def _addressRangeFindings(
    facts: KubeconfigClusterFacts,
    options: KubeconfigPreflightOptions,
    context: str,
) -> tuple[list[str], list[str]]:
    """Pod and Service range findings, in that order."""
    refusals: list[str] = []
    warnings: list[str] = []

    pod_refusals, pod_warnings = _rangeFindings(
        label="Pod",
        flag_name="--pod-cidr",
        observed=facts.pod_cidrs,
        flag_value=options.pod_cidr,
        context=context,
        judge=isWithinPrivateAddressSpace,
        accepted=f"private address space ({', '.join(PRIVATE_ADDRESS_SPACE_CIDRS)})",
        read_command=(
            f"kubectl --context {context} get nodes "
            "-o jsonpath='{.items[*].spec.podCIDR}'"
        ),
    )
    refusals.extend(pod_refusals)
    warnings.extend(pod_warnings)

    # Pass both readings, apiserver flag first. If the flag parses, the
    # ClusterIP is inside it and is dropped as a duplicate. If it does not
    # (dual-stack list, mangled scrape), the ClusterIP is still checked.
    service_observed = (
        str(facts.service_cidr_from_apiserver).strip(),
        str(facts.service_cluster_ip).strip(),
    )
    service_refusals, service_warnings = _rangeFindings(
        label="Service",
        flag_name="--service-cidr",
        observed=service_observed,
        flag_value=options.service_cidr,
        context=context,
        judge=isInClusterServiceRange,
        accepted=(
            f"private address space ({', '.join(PRIVATE_ADDRESS_SPACE_CIDRS)}) and "
            f"GKE's managed Service range ({GKE_MANAGED_SERVICE_RANGE_CIDR})"
        ),
        read_command=(
            f"kubectl --context {context} get svc kubernetes "
            "-o jsonpath='{.spec.clusterIP}'"
        ),
    )
    refusals.extend(service_refusals)
    warnings.extend(service_warnings)
    return refusals, warnings


def _storageFindings(
    facts: KubeconfigClusterFacts,
    options: KubeconfigPreflightOptions,
    context: str,
) -> tuple[str, list[str], list[str], list[str]]:
    """Resolve the StorageClass and decide whether its volumes are usable.

    A class must resolve even with `--ephemeral-substrate`. That flag moves the
    substrate's raft directory to an emptyDir; the flow database still binds a
    PersistentVolumeClaim through the class.
    """
    refusals: list[str] = []
    degradations: list[str] = []
    warnings: list[str] = []
    names = tuple(storage_class.name for storage_class in facts.storage_classes)
    requested = str(options.storage_class).strip()
    list_command = f"kubectl --context {context} get storageclass"

    if requested:
        matches = [
            storage_class
            for storage_class in facts.storage_classes
            if storage_class.name == requested
        ]
        if not matches:
            refusals.append(
                f"StorageClass check: --storage-class={requested} names a class the "
                f"cluster does not have (observed: {', '.join(names) or '<none>'}). "
                f"Name one of those, or create the class; list them with: {list_command}"
            )
            return "", refusals, degradations, warnings
        resolved = matches[0]
    else:
        defaults = [
            storage_class for storage_class in facts.storage_classes if storage_class.is_default
        ]
        if len(defaults) != 1:
            observed = (
                ", ".join(storage_class.name for storage_class in defaults)
                if defaults
                else "<none>"
            )
            refusals.append(
                "StorageClass check: the cluster does not have exactly one default "
                f"StorageClass (observed defaults: {observed}; all classes: "
                f"{', '.join(names) or '<none>'}). ActGraph does not guess which "
                "one to use, so pass --storage-class=<name>; "
                f"list them with: {list_command}"
            )
            return "", refusals, degradations, warnings
        resolved = defaults[0]

    provisioner = str(resolved.provisioner).strip()
    unusable = ""
    if provisioner in HOSTPATH_PROVISIONERS:
        unusable = (
            f"its provisioner '{provisioner}' backs volumes with a plain host "
            "directory, and the kubelet does not apply the Pod's fsGroup to those"
        )
    elif provisioner in facts.csi_drivers:
        policy = str(facts.csi_drivers[provisioner]).strip()
        if policy and policy not in ACCEPTED_CSI_FS_GROUP_POLICIES:
            unusable = (
                f"its CSI driver '{provisioner}' reports fsGroupPolicy '{policy}' "
                f"rather than one of {', '.join(ACCEPTED_CSI_FS_GROUP_POLICIES)}, so "
                "the kubelet will not chown the volume to the Pod's fsGroup"
            )
    else:
        warnings.append(
            f"StorageClass check: no CSIDriver object describes provisioner "
            f"'{provisioner or '<unset>'}' behind StorageClass '{resolved.name}', so "
            "the preflight could not confirm the kubelet applies the Pod's fsGroup to "
            "its volumes. If the substrate fails to write its raft directory, "
            "re-run with --ephemeral-substrate; inspect the driver with: "
            f"kubectl --context {context} get csidriver"
        )

    if unusable:
        if options.ephemeral_substrate:
            degradations.append(
                f"StorageClass '{resolved.name}': {unusable}. Running with "
                "--ephemeral-substrate, so the substrate keeps its raft data on an "
                "emptyDir and loses it when a substrate Pod restarts."
            )
        else:
            refusals.append(
                f"StorageClass check: the resolved class '{resolved.name}' cannot host "
                f"the substrate's raft directory because {unusable}. Re-run with "
                "--ephemeral-substrate to keep that data on an emptyDir instead, or "
                "pass --storage-class=<name> naming a class with a CSI driver whose "
                f"fsGroupPolicy is one of {', '.join(ACCEPTED_CSI_FS_GROUP_POLICIES)}; "
                f"list them with: {list_command}"
            )

    return resolved.name, refusals, degradations, warnings


def _publicHostFindings(options: KubeconfigPreflightOptions) -> list[str]:
    """Refuse when no public host was given."""
    if str(options.public_host).strip():
        return []
    return [
        "public host check: --public-host is required for "
        f"--provider={PROVIDER_ID} and was empty. ActGraph records the node "
        "address the cluster is deployed at and cannot discover it. Re-run with "
        f"--provider={PROVIDER_ID} --public-host=<node address or DNS name>"
    ]


def _egressFindings(
    facts: KubeconfigClusterFacts,
    options: KubeconfigPreflightOptions,
) -> tuple[list[str], list[str]]:
    """Refuse a cluster whose Pods cannot reach the Internet."""
    refusals: list[str] = []
    degradations: list[str] = []
    probe = facts.egress_probe
    if probe is True:
        return refusals, degradations
    if probe is False:
        if options.allow_no_egress:
            degradations.append(
                "egress check: the probe Pod could not open TCP 443 to a public "
                "address, and --allow-no-egress was passed. Components that pull "
                "images or call external services will fail at runtime."
            )
        else:
            refusals.append(
                "egress check: a probe Pod in the operator namespace could not open "
                "TCP 443 to a public address (observed: probe failed). ActGraph pulls "
                "images and calls external services from Pods. Open egress on the "
                "cluster, or re-run with --allow-no-egress to deploy anyway."
            )
        return refusals, degradations
    # `None`: the probe did not run.
    if options.allow_no_egress:
        degradations.append(
            "egress check: not checked, because --allow-no-egress was passed. "
            "Components that pull images or call external services may fail at runtime."
        )
    else:
        refusals.append(
            "egress check: the egress probe did not run, so Pod egress is unknown "
            "(observed: no probe result). Re-run the preflight, or pass "
            "--allow-no-egress to proceed without the check."
        )
    return refusals, degradations


def _flowDbProfileFindings(options: KubeconfigPreflightOptions) -> list[str]:
    """Refuse the HA flow-database profile."""
    if str(options.flow_db_ha_profile).strip().lower() != HA_FLOW_DB_PROFILE:
        return []
    return [
        f"flow database profile check: the shape's Flow DB profile {HA_FLOW_DB_PROFILE} is "
        f"not supported with --provider={PROVIDER_ID} (observed: "
        f"{options.flow_db_ha_profile}). The HA profile is CloudNativePG, which "
        "ActGraph does not install on a cluster it did not create. Re-run with "
        "a shape whose Flow DB profile is single (--shape=test)"
    ]


def _formatTaint(taint: tuple[str, str, str]) -> str:
    """One taint as `kubectl taint` spells it: `key=value:effect`, or `key:effect` with no value."""
    key, value, effect = taint
    return f"{key}={value}:{effect}" if value else f"{key}:{effect}"


def _taintRemovalCommand(
    *, context: str, node: str, taints: tuple[tuple[str, str, str], ...]
) -> str:
    """The `kubectl taint node` command that removes exactly these taints from `node`."""
    removals = " ".join(f"{_formatTaint(taint)}-" for taint in taints)
    return f"kubectl --context {context} taint node {node} {removals}"


def _controlAndOperatorNodeFindings(
    facts: KubeconfigClusterFacts,
    context: str,
) -> list[str]:
    """Refuse a cluster without a Ready control node and a Ready operator node.

    Cluster shapes design section 8: every control-plane workload requires the
    control label, and every operator Pod selects and tolerates the operator
    class, so the cluster needs at least one Ready node of each. lumectl writes
    nothing to a node: each refusal prints the exact `kubectl label node` /
    `kubectl taint node` commands that would satisfy it. Control-plane
    workloads carry no tolerations, so a control node carries no `NoSchedule`
    or `NoExecute` taint (the operator taint among them), and operator Pods
    tolerate only the operator taint, so an operator node carries no other
    one. A node cannot be both, and a one-node cluster is refused with that
    reason rather than commands.
    """
    if len(facts.nodes) == 1:
        only = facts.nodes[0].name
        return [
            f"node check: the cluster has one node ({only}), and a kubeconfig cluster "
            "needs at least two: a control node, labelled "
            f"{CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE}, for the ActGraph "
            "control plane, and an operator node, labelled and tainted "
            f"{OPERATOR_NODE_CLASS_LABEL_KEY}={OPERATOR_NODE_CLASS_OPERATOR}:"
            f"{OPERATOR_NODE_CLASS_TAINT_EFFECT}, for operators. A node cannot be both: "
            "the operator taint keeps the control plane off it. A one-node kubeconfig "
            "cluster is unsupported; add a node."
        ]
    ready = tuple(node for node in facts.nodes if node.ready)
    observed = ", ".join(node.name for node in ready) or "<none>"
    findings: list[str] = []
    controlNodes = tuple(node for node in ready if isControlNode(node))
    operatorNodes = tuple(node for node in ready if isOperatorNode(node))
    operatorTaint = (
        OPERATOR_NODE_CLASS_LABEL_KEY,
        OPERATOR_NODE_CLASS_OPERATOR,
        OPERATOR_NODE_CLASS_TAINT_EFFECT,
    )
    # A suggestion never names a node it cannot fix or the other check needs:
    # the control candidate is a node with no blocking taint, preferring one
    # without the operator label (that node is the operator candidate), and
    # the operator candidate is neither the control node nor a node with a
    # blocking taint.
    untaintedReady = tuple(node for node in ready if blockingTaints(node) == ())
    controlCandidate = next(
        (
            node
            for node in untaintedReady
            if str(node.labels.get(OPERATOR_NODE_CLASS_LABEL_KEY, ""))
            != OPERATOR_NODE_CLASS_OPERATOR
        ),
        next(iter(untaintedReady), None),
    )
    if not controlNodes:
        target = controlCandidate.name if controlCandidate is not None else "<node>"
        # Control-labelled nodes refused only because of a blocking taint:
        # name each node and its taints, since the label alone looks right.
        taintedControl = tuple(
            node
            for node in ready
            if str(node.labels.get(CONTROL_POOL_LABEL_KEY, "")) == CONTROL_POOL_LABEL_VALUE
            and blockingTaints(node)
        )
        tainted = ""
        removal = ""
        if taintedControl:
            named = "; ".join(
                f"{node.name} ({', '.join(_formatTaint(t) for t in blockingTaints(node))})"
                for node in taintedControl
            )
            tainted = (
                f" Node(s) carrying the control label are refused for their NoSchedule or "
                f"NoExecute taints: {named}; control-plane workloads tolerate none."
            )
            first = taintedControl[0]
            removal = ", or remove the taints with: " + _taintRemovalCommand(
                context=context, node=first.name, taints=blockingTaints(first)
            )
        findings.append(
            "control node check: no Ready node carries "
            f"{CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE} without a NoSchedule or "
            "NoExecute taint, so every ActGraph "
            f"control-plane workload would stay Pending (Ready nodes observed: {observed})."
            f"{tainted} A node carrying the operator taint is not a control node. Label a node "
            f"with: kubectl --context {context} label node {target} "
            f"{CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE}{removal}"
        )
    if not operatorNodes:
        controlName = (
            controlNodes[0].name
            if controlNodes
            else (controlCandidate.name if controlCandidate is not None else "")
        )
        operatorLabelled = tuple(
            node
            for node in ready
            if str(node.labels.get(OPERATOR_NODE_CLASS_LABEL_KEY, ""))
            == OPERATOR_NODE_CLASS_OPERATOR
        )
        # Operator-labelled nodes with a blocking taint other than the operator
        # taint: operator Pods tolerate only the operator taint.
        extraTainted = tuple(
            (node, tuple(t for t in blockingTaints(node) if t != operatorTaint))
            for node in operatorLabelled
            if any(t != operatorTaint for t in blockingTaints(node))
        )
        extraTaintedNames = {node.name for node, _extra in extraTainted}
        # The taint suggestion never names the control node: tainting it would
        # trade the operator node for the control one.
        labelledUntainted = tuple(
            node
            for node in operatorLabelled
            if not hasOperatorTaint(node)
            and node.name not in extraTaintedNames
            and node.name != controlName
        )
        taint = _formatTaint(operatorTaint)
        if labelledUntainted:
            target = labelledUntainted[0].name
            fix = f"Taint it with: kubectl --context {context} taint node {target} {taint}"
            reason = (
                f"node(s) {', '.join(node.name for node in labelledUntainted)} carry the "
                f"operator label {OPERATOR_NODE_CLASS_LABEL_KEY}={OPERATOR_NODE_CLASS_OPERATOR} "
                "but not the operator taint, and without it they would take control-plane "
                "Pods"
            )
        elif extraTainted:
            node, extra = extraTainted[0]
            named = "; ".join(
                f"{each.name} ({', '.join(_formatTaint(t) for t in taints)})"
                for each, taints in extraTainted
            )
            reason = (
                f"node(s) carrying the operator label are refused for NoSchedule or "
                f"NoExecute taints other than the operator taint: {named}; operator Pods "
                "tolerate only the operator taint"
            )
            fix = "Remove them with: " + _taintRemovalCommand(
                context=context, node=node.name, taints=extra
            )
            if not hasOperatorTaint(node):
                fix += f" && kubectl --context {context} taint node {node.name} {taint}"
        else:
            target = next(
                (
                    node.name
                    for node in ready
                    if node.name != controlName and blockingTaints(node) == ()
                ),
                "<node>",
            )
            fix = (
                f"Label and taint a node other than the control node with: kubectl "
                f"--context {context} label node {target} "
                f"{OPERATOR_NODE_CLASS_LABEL_KEY}={OPERATOR_NODE_CLASS_OPERATOR} && "
                f"kubectl --context {context} taint node {target} {taint}"
            )
            if operatorLabelled:
                # Every operator-labelled node was set aside as the control node.
                reason = (
                    "the only Ready node carrying the operator label, "
                    f"{', '.join(node.name for node in operatorLabelled)}, is the control node"
                )
            else:
                reason = "no Ready node carries the operator label"
        findings.append(
            "operator node check: no Ready node carries both the operator label "
            f"{OPERATOR_NODE_CLASS_LABEL_KEY}={OPERATOR_NODE_CLASS_OPERATOR} and the "
            f"operator taint {taint} with no other NoSchedule or NoExecute taint, so every "
            "operator Pod would stay Pending; "
            f"{reason} (Ready nodes observed: {observed}). {fix}"
        )
    return findings


def _networkPolicyAgentWarnings(facts: KubeconfigClusterFacts) -> list[str]:
    """Warn when no known NetworkPolicy implementation was found.

    Name match only; a cluster may enforce policy with another agent, so a miss
    warns. A miss means the operator namespace's default-deny policy may not be
    enforced.
    """
    if facts.network_agents_found:
        return []
    return [
        "NetworkPolicy enforcement check: none of "
        f"{', '.join(KNOWN_NETWORK_POLICY_AGENTS)} was found in kube-system, so the "
        "preflight could not confirm the operator namespace's default-deny "
        "NetworkPolicy will be enforced. This is a name match only; a cluster may "
        "enforce policy with another agent."
    ]


#: The workload name by which the preflight recognises Cilium.
CILIUM_AGENT_NAME = "cilium"


def _ciliumApiServerEgressWarnings(facts: KubeconfigClusterFacts) -> list[str]:
    """Warn on Cilium that the gateway's API-server egress may not match.

    `cluster-api-egress` admits the `default/kubernetes` Endpoints by `ipBlock`
    (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13). Cilium does not apply
    CIDR rules to node addresses unless `policy-cidr-match-mode: nodes` is set,
    so on a cluster whose API server runs on a node (kubeadm, k3s) the rule
    admits nothing. Name match only, and the setting is not readable here, so
    this warns and never refuses.
    """
    if CILIUM_AGENT_NAME not in facts.network_agents_found:
        return []
    return [
        "API server egress check: Cilium was found in kube-system. The cluster-api "
        "gateway reaches the Kubernetes API server through a CIDR (ipBlock) egress "
        "rule for the default/kubernetes Endpoints, and Cilium matches CIDR rules "
        "against node addresses only with `policy-cidr-match-mode: nodes`; if the API "
        "server runs on a node, set it in the cilium-config ConfigMap, or "
        "GET /v1/podhealth will answer 503."
    ]


def describeKubeconfigPreflightChanges(
    *,
    namespace_created: bool = False,
    probe_ran: bool = False,
) -> str:
    """One sentence saying what the preflight changed on the cluster.

    The preflight is read-only except for two things, and neither is certain
    to happen: the ActGraph operator namespace is created only when it is
    absent, and the probe Pod runs only without `--allow-no-egress` and is
    deleted again. It never writes to a node. The message lists the ones that
    happened so a user can check what was left behind.
    """
    changes: list[str] = []
    if namespace_created:
        changes.append("it created the ActGraph operator namespace")
    if probe_ran:
        changes.append("it ran a probe Pod in the ActGraph operator namespace and deleted it")
    if not changes:
        return "This preflight made no changes to your cluster."
    return f"This preflight changed your cluster only in these ways: {'; '.join(changes)}."


def buildKubeconfigRejectionMessage(
    *,
    kube_context: str,
    outcome: KubeconfigPreflightOutcome,
    namespace_created: bool = False,
    probe_ran: bool = False,
) -> str:
    """Render the refusals, and any warnings, as one message.

    The two flags say what the preflight did to the cluster before it
    refused. The caller passes what actually happened, so the header never
    claims a namespace or a Pod that this run did not create.
    """
    if not outcome.refusals:
        raise ValueError(
            "a kubeconfig preflight rejection message requires at least one refusal."
        )
    body = "\n".join(f"  - {refusal}" for refusal in outcome.refusals)
    changes = describeKubeconfigPreflightChanges(
        namespace_created=namespace_created,
        probe_ran=probe_ran,
    )
    message = (
        f"cluster at kubectl context '{kube_context}' cannot host ActGraph. "
        f"{changes} Resolve each item:\n"
        f"{body}"
    )
    if outcome.warnings:
        warnings = "\n".join(f"  - {warning}" for warning in outcome.warnings)
        message = f"{message}\nWarnings:\n{warnings}"
    return message


def formatKubeconfigPreflightSummary(outcome: KubeconfigPreflightOutcome) -> str:
    """The summary printed when the preflight passes."""
    lines: list[str] = []
    for degradation in outcome.degradations:
        lines.append(f"degraded: {degradation}")
    for warning in outcome.warnings:
        lines.append(f"warning: {warning}")
    lines.append(f"capabilities: {', '.join(sorted(outcome.capabilities))}")
    lines.append(f"storage class: {outcome.stateful_storage_class or '<none>'}")
    return "\n".join(lines)
