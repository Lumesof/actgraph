"""Kubernetes-executor provisioning values and provider-independent decisions.

This module holds everything the Kubernetes operator executor opt-in needs that
is *not* a cloud API call: the option names and defaults, the control pool's
name and label, the operator class, Kubernetes version parsing, node facts, and
the existing-cluster preflight decision.

Two properties are deliberate.

1. The operator class's node label and taint are re-exported from
   ``//lumecode/actgraph/runtime/v1/executor/kubernetes:kubernetes_identity``.
   A labelled node and the Pod that wants it have to agree on one key, and the
   flow server is what puts that key on a Pod's nodeSelector and toleration, so
   a second literal here would be one edit away from an operator Pod that is
   Pending with nothing naming the cause.
2. The preflight decision is a pure function over a facts dataclass and has no
   client of any kind. The existing-cluster preflight must not mutate a cluster,
   and the cheapest way to guarantee that is for the code that decides to have
   nothing to mutate with. Reading the facts is the provisioner's job, and it
   uses only ``getCluster``.
"""

from __future__ import annotations

import ipaddress
import json
import re
from dataclasses import dataclass, field
from typing import Mapping

from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)


EXECUTOR_TYPE_KUBERNETES = "kubernetes"

# The executor execution design's platform-prerequisites section: native
# sidecars are gated by `SidecarContainers`, which is beta and on by default
# from 1.29. The gate has to be active on the kubelet, which is why the node
# pool version is checked and not only the control plane version.
MINIMUM_KUBERNETES_VERSION = (1, 29)
MINIMUM_KUBERNETES_VERSION_TEXT = "1.29"

# The control pool a GKE cluster is created with (cluster shapes design section
# 6.1): labelled, not tainted. The GKE preflight looks for it by name and label.
# The label is the one every control-plane workload requires on every provider:
# the local provisioner gives it to minikube's first node, and a kubeconfig
# cluster's administrator to the nodes they choose (section 8).
CONTROL_POOL_NAME = "control"
CONTROL_POOL_LABEL_KEY = "lumesof.dev/control-pool"
CONTROL_POOL_LABEL_VALUE = "true"

# The label and taint key clusters provisioned before operator node pools
# carried: two of a minikube profile's three nodes were reserved for operators
# with `node-role=operator:NoSchedule` and one for control services with
# `node-role=control`. Nothing writes it any more.
# `configureMinikubeOperatorNodes` removes it from a reused profile, and that
# removal is the only thing this constant exists for. The stale label is inert,
# but the stale taint is not: an operator Pod tolerates only the operator
# class's taint, so a reused profile would leave it Pending on that node, with
# nothing in a Pod's status naming the cause.
LEGACY_NODE_ROLE_MARKER_KEY = "node-role"

# Minikube simulates the shape on three nodes (cluster shapes design section 8):
# node 1 carries the control label, nodes 2 and 3 the operator class's label and
# taint. The count is checked, because the split and the multi-node
# NetworkPolicy path both depend on there being three.
MINIKUBE_TOTAL_NODE_COUNT = 3
MINIKUBE_CONTROL_NODE_COUNT = 1
MINIKUBE_CNI = "calico"
MINIKUBE_CALICO_DAEMONSET_NAME = "calico-node"
MINIKUBE_CALICO_DAEMONSET_NAMESPACE = "kube-system"
# Pinned rather than left to whatever minikube defaults to, because the whole
# topology depends on native sidecars being available on the kubelet.
DEFAULT_MINIKUBE_KUBERNETES_VERSION = "v1.29.0"

_VERSION_PATTERN = re.compile(r"^v?(\d+)\.(\d+)")
# GKE and Kubernetes spell the same taint effect differently on the wire.
_TAINT_EFFECT_ALIASES = {
    "NO_SCHEDULE": "NoSchedule",
    "NOSCHEDULE": "NoSchedule",
    "NO_EXECUTE": "NoExecute",
    "NOEXECUTE": "NoExecute",
    "PREFER_NO_SCHEDULE": "PreferNoSchedule",
    "PREFERNOSCHEDULE": "PreferNoSchedule",
}


# The dedicated operator namespace, and the runtime class rendered into operator
# Pods. Both are read by more than one place here: the namespace by the manifest
# builder that renders it and by the executor-control argument that names it, the
# runtime class by the config export and by the tests that pin the asymmetry.
#
# The runtime class is this package's decision -- the manifest builder design
# makes it authoritative for the provider-dependent parts of the operator Pod
# shape. The namespace is *not*, any more: Flow Server names the same namespace
# as the placement it launches operator Pods into while no Security Controller
# is configured, so the suffix and its derivation live in `kubernetes_identity`
# with the ServiceAccount they pair with, and are re-exported here for the same
# reason the operator class is.
OPERATOR_NAMESPACE_SUFFIX = kubernetesIdentity.OPERATOR_NAMESPACE_SUFFIX
# gVisor is required on GKE and deliberately absent on Minikube, which uses its
# normal runtime. The asymmetry has to stay visible: a local run exercises the
# manifest topology, scheduling, and NetworkPolicy, but it is not evidence about
# sandboxed syscall behavior.
OPERATOR_RUNTIME_CLASS_NAME = "gvisor"
_GVISOR_PROVIDERS = ("gke",)

# Provider placement (operator execution design §14.4). Every provider's
# operator nodes carry the operator class's label and taint: on GKE NAP creates
# operator pools carrying them, on local `LocalProvisioner` gives them to
# minikube's nodes 2 and 3, and on kubeconfig the cluster's administrator gives
# them to the nodes they choose (cluster shapes design section 8). The required
# identity anti-affinity is on everywhere but the local simulation, whose two
# shared operator nodes cannot hold it (section 8.1).
OPERATOR_NODE_CLASS_LABEL_KEY = kubernetesIdentity.OPERATOR_NODE_CLASS_LABEL_KEY
OPERATOR_NODE_CLASS_OPERATOR = kubernetesIdentity.OPERATOR_NODE_CLASS_OPERATOR
OPERATOR_NODE_CLASS_TAINT_EFFECT = kubernetesIdentity.OPERATOR_NODE_CLASS_TAINT_EFFECT
_IDENTITY_ANTI_AFFINITY_PROVIDERS = ("gke", "kubeconfig")

# Private address space, in the single sense two places need it: the operator
# egress policy subtracts these ranges from its `0.0.0.0/0` allowance, and the
# existing-cluster preflight requires the cluster's own Pod and Service ranges to
# be inside them. Those two uses are the same claim -- "in-cluster addresses are
# not reachable through the public allowance" -- so they read one tuple. Two
# lists would be one edit away from a policy that excludes a range the preflight
# does not require, or a preflight that requires one the policy does not exclude.
PRIVATE_ADDRESS_SPACE_CIDRS = (
    "10.0.0.0/8",
    "100.64.0.0/10",
    "172.16.0.0/12",
    "192.168.0.0/16",
)
# Link-local, which carries the cloud metadata endpoint at 169.254.169.254. The
# egress policy excludes it too, but it is *not* acceptable space for a cluster's
# own Pod or Service range, so it is kept separate from the tuple above rather
# than widening what the preflight will accept.
LINK_LOCAL_ADDRESS_SPACE_CIDR = "169.254.0.0/16"
# GKE's managed Service range. A GKE Standard cluster on 1.29 or later that
# names no Service secondary range gets its Service addresses from it, even
# when the create asks for a netmask-only `services_ipv4_cidr_block`: "If you
# specify only a range size using the --services-ipv4-cidr flag (for example,
# /22), GKE still uses the GKE-managed range"
# (https://docs.cloud.google.com/kubernetes-engine/docs/how-to/alias-ips).
# It is public address space, but "Google Cloud uses [it] for private purposes
# and doesn't publish any routes on the public internet"
# (https://docs.cloud.google.com/kubernetes-engine/docs/concepts/alias-ips).
# The egress policy excludes it so a managed cluster's in-cluster Services stay
# outside the public allowance, and Cluster Manager accepts it as a created
# cluster's Service range (never its Pod range). It is kept out of
# `PRIVATE_ADDRESS_SPACE_CIDRS` because it is not private space and must not be
# accepted as a Pod range; every Service-range check reads it through
# `isInClusterServiceRange` instead.
GKE_MANAGED_SERVICE_RANGE_CIDR = "34.118.224.0/20"


#: Re-exported alongside the suffix it uses, so that every caller derives the
#: name through one function.
buildOperatorNamespace = kubernetesIdentity.buildOperatorNamespace


def resolveOperatorRuntimeClass(*, provider_id: str) -> str:
    """The runtime class operator Pods are rendered with, or "" for none."""
    if str(provider_id).strip().lower() in _GVISOR_PROVIDERS:
        return OPERATOR_RUNTIME_CLASS_NAME
    return ""


def resolveOperatorNodeClass(*, provider_id: str) -> str:
    """The operator node class operator Pods are placed by: `operator`, on every provider."""
    _ = provider_id
    return OPERATOR_NODE_CLASS_OPERATOR


def resolveIdentityAntiAffinity(*, provider_id: str) -> str:
    """The `identity_anti_affinity` config value for a provider."""
    if str(provider_id).strip().lower() in _IDENTITY_ANTI_AFFINITY_PROVIDERS:
        return kubernetesIdentity.IDENTITY_ANTI_AFFINITY_ON
    return kubernetesIdentity.IDENTITY_ANTI_AFFINITY_OFF


def isKubernetesExecutorType(executor_type: str) -> bool:
    """Whether this executor type selects the Kubernetes operator executor."""
    return str(executor_type).strip().lower() == EXECUTOR_TYPE_KUBERNETES


def defaultedExecutorType(executor_type: object) -> str:
    """The executor type a blank value means.

    A blank value is `kubernetes`, because that is the default every parser and
    every request dataclass applies. Reading a blank as "not kubernetes" is the
    bug this exists to prevent: two callers that disagree only on the empty
    string still disagree on a real request, because `DeployRequest` can be
    built directly with one.
    """
    normalized = str(executor_type or "").strip().lower()
    return normalized or EXECUTOR_TYPE_KUBERNETES


def normalizeTaintEffect(raw_effect: object) -> str:
    """Normalize a taint effect from either the GKE enum form or the K8s form."""
    candidate = getattr(raw_effect, "name", None)
    if not isinstance(candidate, str):
        candidate = str(raw_effect or "")
    normalized = candidate.strip().replace("-", "_").upper()
    return _TAINT_EFFECT_ALIASES.get(normalized, candidate.strip())


def parseKubernetesVersion(raw_version: str) -> tuple[int, int] | None:
    """Reduce a version string to ``(major, minor)``, or ``None`` if unreadable.

    GKE reports ``1.29.5-gke.1234`` and a kubelet reports ``v1.29.5``. Anything
    that does not parse yields ``None``, and callers treat that as a failed
    check rather than a pass: an unreadable version is not evidence of a
    supported one.
    """
    match = _VERSION_PATTERN.match(str(raw_version).strip())
    if match is None:
        return None
    return (int(match.group(1)), int(match.group(2)))


def isKubernetesVersionSupported(raw_version: str) -> bool:
    """Whether a reported version meets the native-sidecar minimum."""
    parsed = parseKubernetesVersion(raw_version)
    if parsed is None:
        return False
    return parsed >= MINIMUM_KUBERNETES_VERSION


@dataclass(frozen=True)
class ControlPoolFacts:
    """What a read of an existing GKE cluster says about its control pool."""

    name: str
    node_labels: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ExistingClusterFacts:
    """A read-only snapshot of the prerequisites an opt-in depends on."""

    cluster_name: str
    dataplane_v2_enabled: bool = False
    network_policy_enabled: bool = False
    control_plane_version: str = ""
    # The cluster's own Pod and Service ranges. They are carried because the
    # operator egress policy narrows public egress by excluding private space
    # and GKE's managed Service range only, so a cluster whose in-cluster
    # addresses lie elsewhere would have that narrowing silently miss them. See
    # `_addressPlanFindings`.
    pod_ipv4_cidr: str = ""
    service_ipv4_cidr: str = ""
    # Node auto-provisioning, which creates the operator pools (cluster shapes
    # design section 6.2), and the labelled control pool (section 6.1).
    node_autoprovisioning_enabled: bool = False
    control_pool: ControlPoolFacts | None = None


def evaluateExistingClusterPreflight(facts: ExistingClusterFacts) -> tuple[str, ...]:
    """Return one actionable finding per unmet prerequisite.

    Every finding names the remedy, and distinguishes the ones that can be
    fixed in place from the ones that require recreating the cluster. That
    distinction is the point: the dataplane cannot be changed in place, so "fix
    it automatically" would mean recreating a cluster as a side effect of a
    flag.
    """
    findings: list[str] = []

    findings.extend(_addressPlanFindings(facts))

    if not facts.dataplane_v2_enabled and not facts.network_policy_enabled:
        findings.append(
            f"cluster '{facts.cluster_name}' has neither Dataplane V2 nor the Calico "
            "NetworkPolicy addon enabled, so NetworkPolicy is not enforced. Enable "
            "Calico NetworkPolicy on the cluster, or recreate the cluster with "
            "Dataplane V2."
        )

    if not isKubernetesVersionSupported(facts.control_plane_version):
        findings.append(
            f"cluster '{facts.cluster_name}' control plane reports Kubernetes version "
            f"'{facts.control_plane_version or '<unknown>'}' but native sidecars require "
            f"{MINIMUM_KUBERNETES_VERSION_TEXT} or later. Upgrade the control plane, or "
            "recreate the cluster."
        )

    # Operator Pods name no pool; NAP creates one for them from the operator
    # class's selector and toleration. Without NAP every operator Pod stays
    # Pending with nothing naming the cause.
    if not facts.node_autoprovisioning_enabled:
        findings.append(
            f"cluster '{facts.cluster_name}' does not have node auto-provisioning "
            "enabled, and operator Pods are placed only on the pools it creates. "
            "Enable node auto-provisioning on the cluster, or recreate the cluster."
        )

    pool = facts.control_pool
    if pool is None:
        findings.append(
            f"control pool '{CONTROL_POOL_NAME}' is absent from cluster "
            f"'{facts.cluster_name}'. This preflight is read-only and will not create "
            f"it: create a node pool named '{CONTROL_POOL_NAME}' with node label "
            f"{CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE} and no taint, or "
            "recreate the cluster."
        )
    elif pool.node_labels.get(CONTROL_POOL_LABEL_KEY) != CONTROL_POOL_LABEL_VALUE:
        findings.append(
            f"control pool '{pool.name}' is missing node label "
            f"{CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE}. Apply the label to "
            "the pool, or recreate the cluster."
        )

    return tuple(findings)


def isWithinPrivateAddressSpace(cidr: str) -> bool | None:
    """Whether a CIDR is inside private space, or None if it does not parse.

    Shared by the GKE and kubeconfig preflights so both use
    `PRIVATE_ADDRESS_SPACE_CIDRS`.
    """
    candidate = str(cidr).strip()
    if not candidate:
        return None
    try:
        network = ipaddress.ip_network(candidate, strict=False)
    except ValueError:
        return None
    if network.version != 4:
        return None
    return any(
        network.subnet_of(ipaddress.ip_network(private))
        for private in PRIVATE_ADDRESS_SPACE_CIDRS
    )


def isInClusterServiceRange(cidr: str) -> bool | None:
    """Whether a Service range or address is outside the public allowance, or
    None if it does not parse.

    The one rule every Service-range check reads: the existing-GKE preflight
    (`_addressPlanFindings`), the kubeconfig preflight's `kubernetes` ClusterIP
    check, and Cluster Manager's `requireInClusterRanges`. A Service range is
    in-cluster when it lies inside `PRIVATE_ADDRESS_SPACE_CIDRS` or inside
    `GKE_MANAGED_SERVICE_RANGE_CIDR`, because the operators' and gateway's
    public-egress rules exclude both. A Pod range is judged by
    `isWithinPrivateAddressSpace` alone: GKE never allocates Pods from the
    managed Service range, so it is not acceptable Pod space.
    """
    private = isWithinPrivateAddressSpace(cidr)
    if private is not False:
        return private
    network = ipaddress.ip_network(str(cidr).strip(), strict=False)
    return network.subnet_of(ipaddress.ip_network(GKE_MANAGED_SERVICE_RANGE_CIDR))


def _addressPlanFindings(facts: ExistingClusterFacts) -> list[str]:
    """Reject a cluster whose in-cluster addresses are inside the public allowance.

    The operator NetworkPolicy allows public Internet egress as `0.0.0.0/0` with
    private space and GKE's managed Service range (`34.118.224.0/20`)
    subtracted, and that subtraction is what denies the Kubernetes API server
    and the control-plane Services the design lists as denied. It works for a
    cluster whose Pod range is private and whose Service range is private or
    the managed range, which covers every cluster this repository provisions
    and a GKE cluster created with the defaults. It does **not** work for a
    cluster using any other public address space in-cluster: there the API
    server's ClusterIP and every other in-cluster Service fall inside the
    public allowance. The Service range is judged by `isInClusterServiceRange`,
    the Pod range by `isWithinPrivateAddressSpace`.

    Materialization renders manifests and cannot query a cluster, so the exclusion
    list cannot be derived from real CIDRs at render time. This preflight is the
    one place that has read the cluster, so it is where the mismatch is caught --
    before any manifest is deployed, like every other check here.

    A range that cannot be read is a finding, not a pass: an unreadable range is
    not evidence of a private one, and the whole point is to confirm the policy's
    assumption holds.
    """
    findings: list[str] = []
    for label, cidr, judge, accepted, remedy in (
        (
            "Pod",
            facts.pod_ipv4_cidr,
            isWithinPrivateAddressSpace,
            "private address space",
            "an RFC1918 Pod range",
        ),
        (
            "Service",
            facts.service_ipv4_cidr,
            isInClusterServiceRange,
            f"private address space or GKE's managed Service range ({GKE_MANAGED_SERVICE_RANGE_CIDR})",
            f"an RFC1918 Service range or GKE's managed Service range ({GKE_MANAGED_SERVICE_RANGE_CIDR})",
        ),
    ):
        verdict = judge(cidr)
        observed = str(cidr).strip()
        if verdict is True:
            continue
        if verdict is None:
            findings.append(
                f"cluster '{facts.cluster_name}' does not report a readable IPv4 "
                f"{label} range (observed: {observed or '<unset>'}), so the operator "
                "egress policy's assumption that in-cluster addresses are private "
                "cannot be confirmed. Recreate the cluster."
            )
            continue
        findings.append(
            f"cluster '{facts.cluster_name}' has a {label} range outside {accepted} "
            f"(observed: {observed}). The operator egress policy narrows public "
            "Internet egress by excluding private ranges and GKE's managed Service "
            "range only, so this range is inside the public allowance and on this "
            "cluster the Kubernetes API server and the in-cluster Services the "
            "design denies would stay reachable from operator Pods. Recreate the "
            f"cluster with {remedy}, or opt in on a "
            "cluster that has one."
        )
    return findings


def buildPreflightRejectionMessage(
    *,
    cluster_name: str,
    findings: tuple[str, ...],
) -> str:
    """Render the preflight findings as one actionable rejection message."""
    if not findings:
        raise ValueError("a preflight rejection message requires at least one finding.")
    body = "\n".join(f"  - {finding}" for finding in findings)
    return (
        f"existing GKE cluster '{cluster_name}' cannot opt in to the Kubernetes operator "
        f"executor. This preflight is read-only and changed nothing. Resolve each item "
        f"below, or recreate the cluster:\n"
        f"{body}"
    )


@dataclass(frozen=True)
class MinikubeProfileFacts:
    """What the on-disk profile config says, readable while the profile is stopped.

    A stopped profile cannot be read through `kubectl`, and it is exactly the
    case that must be refused rather than started: `--cni` and
    `--kubernetes-version` cannot be changed on an existing profile, so starting
    a one-node default-CNI profile with the opt-in's flags fails deterministically
    and lands in the caller's reset-and-retry path.
    """

    exists: bool = False
    node_count: int = 0
    cni: str = ""
    kubernetes_version: str = ""


def evaluateMinikubeProfileConfig(facts: MinikubeProfileFacts) -> tuple[str, ...]:
    """Return one finding per profile-config property a start cannot change.

    Deliberately fails closed on an unreadable value: refusing a profile whose
    config cannot be parsed is the safe direction, because the alternative is a
    start that fails and a caller that deletes the profile in response.
    """
    if not facts.exists:
        return ()
    findings: list[str] = []
    if facts.node_count != MINIKUBE_TOTAL_NODE_COUNT:
        findings.append(
            f"the profile has {facts.node_count} node(s) but the operator executor needs "
            f"{MINIKUBE_TOTAL_NODE_COUNT}, and an existing profile's node count "
            "cannot be changed by a start."
        )
    if facts.cni.strip().lower() != MINIKUBE_CNI:
        findings.append(
            f"the profile uses CNI '{facts.cni or '<default>'}' but NetworkPolicy "
            f"enforcement needs '{MINIKUBE_CNI}', and an existing profile's CNI cannot be "
            "changed by a start."
        )
    if not isKubernetesVersionSupported(facts.kubernetes_version):
        findings.append(
            f"the profile is on Kubernetes '{facts.kubernetes_version or '<unknown>'}' but "
            f"native sidecars need {MINIMUM_KUBERNETES_VERSION_TEXT} or later, and an "
            "existing profile's Kubernetes version cannot be changed by a start."
        )
    return tuple(findings)


@dataclass(frozen=True)
class KubectlNodeFacts:
    """A read of one node's scheduling-relevant state.

    Filled from `kubectl get nodes -o json` (`parseNodeFacts`), so it
    describes a node on any cluster kubectl can reach, not only a minikube one.
    `ready` is True only when the node's `Ready` condition reads `True`; the
    kubeconfig preflight uses it to decide whether a control or operator node
    is one a Pod could actually run on.
    """

    name: str
    labels: Mapping[str, str] = field(default_factory=dict)
    taints: tuple[tuple[str, str, str], ...] = ()
    kubelet_version: str = ""
    ready: bool = True


#: The name this type had while minikube was the only cluster that read nodes
#: this way. Kept so existing callers and their tests keep working.
MinikubeNodeFacts = KubectlNodeFacts


def parseNodeFacts(raw: str) -> tuple[KubectlNodeFacts, ...]:
    """Read `kubectl get nodes -o json` into node facts, sorted by name.

    A node counts as Ready only when its `Ready` condition reads `True`. A node
    with no conditions at all is not Ready: the API server reports conditions
    for every registered node, so an empty list means the read did not see one.
    Taint effects are normalized to the Kubernetes spelling.
    """
    parsed = json.loads(raw) if str(raw).strip() else {}
    facts: list[KubectlNodeFacts] = []
    for item in parsed.get("items", []) or []:
        metadata = item.get("metadata", {}) or {}
        spec = item.get("spec", {}) or {}
        status = item.get("status", {}) or {}
        facts.append(
            KubectlNodeFacts(
                name=str(metadata.get("name", "")),
                labels=dict(metadata.get("labels", {}) or {}),
                taints=tuple(
                    (
                        str(taint.get("key", "")),
                        str(taint.get("value", "")),
                        normalizeTaintEffect(taint.get("effect", "")),
                    )
                    for taint in (spec.get("taints", []) or [])
                ),
                kubelet_version=str((status.get("nodeInfo", {}) or {}).get("kubeletVersion", "")),
                ready=any(
                    str(condition.get("type", "")) == "Ready"
                    and str(condition.get("status", "")) == "True"
                    for condition in (status.get("conditions", []) or [])
                ),
            )
        )
    return tuple(sorted(facts, key=lambda node: node.name))


def hasTaintKey(*, node: KubectlNodeFacts, key: str) -> bool:
    """Whether the node carries a taint under this key, whatever its effect."""
    return any(str(taint_key) == key for taint_key, _value, _effect in node.taints)


def hasOperatorTaint(node: KubectlNodeFacts) -> bool:
    """Whether the node carries the operator class's taint, exactly."""
    return (
        OPERATOR_NODE_CLASS_LABEL_KEY,
        OPERATOR_NODE_CLASS_OPERATOR,
        OPERATOR_NODE_CLASS_TAINT_EFFECT,
    ) in tuple(node.taints)


def blockingTaints(node: KubectlNodeFacts) -> tuple[tuple[str, str, str], ...]:
    """The node's taints that keep an untolerating Pod off it: `NoSchedule` and `NoExecute`.

    `PreferNoSchedule` is only a preference, so it does not block.
    """
    return tuple(
        (str(key), str(value), str(effect))
        for key, value, effect in node.taints
        if str(effect) in ("NoSchedule", "NoExecute")
    )


_OPERATOR_TAINT = (
    OPERATOR_NODE_CLASS_LABEL_KEY,
    OPERATOR_NODE_CLASS_OPERATOR,
    OPERATOR_NODE_CLASS_TAINT_EFFECT,
)


def isControlNode(node: KubectlNodeFacts) -> bool:
    """A node control-plane workloads can run on: the control label, no blocking taint.

    Control-plane workloads carry no tolerations, so any `NoSchedule` or
    `NoExecute` taint -- the operator taint, kubeadm's
    `node-role.kubernetes.io/control-plane`, or any other -- keeps every one of
    them off the node, and it is not a control node (cluster shapes design
    section 8).
    """
    return (
        str(node.labels.get(CONTROL_POOL_LABEL_KEY, "")) == CONTROL_POOL_LABEL_VALUE
        and blockingTaints(node) == ()
    )


def isOperatorNode(node: KubectlNodeFacts) -> bool:
    """A node operator Pods are placed on: the operator label and no blocking taint but its taint.

    Operator Pods tolerate only the operator taint, so a second `NoSchedule` or
    `NoExecute` taint, or the operator key with another effect, keeps them off
    the node (cluster shapes design section 8).
    """
    return (
        str(node.labels.get(OPERATOR_NODE_CLASS_LABEL_KEY, "")) == OPERATOR_NODE_CLASS_OPERATOR
        and hasOperatorTaint(node)
        and all(taint == _OPERATOR_TAINT for taint in blockingTaints(node))
    )


def evaluateMinikubeTopology(
    *,
    nodes: tuple[MinikubeNodeFacts, ...],
    calico_present: bool,
    require_pools: bool = True,
) -> tuple[str, ...]:
    """Return one finding per unmet Minikube topology requirement.

    Validating rather than assuming is the point: a profile created before the
    opt-in existed is a single node with the default CNI, and reusing it would
    leave operator Pods pending with no NetworkPolicy enforced.

    ``require_pools`` separates the two questions this function is asked. Node
    count, CNI, and kubelet version cannot be changed by a start, so a profile
    that fails them has to be refused *before* anything is attempted. The node
    split -- node 1 the control node, nodes 2 and 3 operator nodes -- can be
    changed by a start: it is the next thing `configureMinikubeOperatorNodes`
    does, so demanding it up front would refuse exactly the profile the
    reconfigure exists to repair. The pre-start pass therefore asks with
    ``require_pools=False`` and the pass after the reconfigure asks with the
    default.
    """
    findings: list[str] = []

    if len(nodes) != MINIKUBE_TOTAL_NODE_COUNT:
        findings.append(
            f"expected {MINIKUBE_TOTAL_NODE_COUNT} nodes but found {len(nodes)}."
        )

    if not calico_present:
        findings.append(
            f"the {MINIKUBE_CALICO_DAEMONSET_NAME} DaemonSet is absent from "
            f"{MINIKUBE_CALICO_DAEMONSET_NAMESPACE}, so NetworkPolicy is not enforced. "
            f"The profile must be started with --cni={MINIKUBE_CNI}."
        )

    for node in nodes:
        if not isKubernetesVersionSupported(node.kubelet_version):
            findings.append(
                f"node '{node.name}' kubelet reports "
                f"'{node.kubelet_version or '<unknown>'}' but native sidecars require "
                f"{MINIMUM_KUBERNETES_VERSION_TEXT} or later."
            )

    if not require_pools:
        return tuple(findings)

    # The node split of cluster shapes design section 8, in name order (the
    # order minikube names them): the first node is the control node, the rest
    # operator nodes. A control node carrying any blocking taint would keep
    # every control-plane workload off it, and an operator node missing the
    # operator taint would take control-plane system Pods it keeps alive.
    ordered = tuple(sorted(nodes, key=lambda node: node.name))
    controlNodes = ordered[:MINIKUBE_CONTROL_NODE_COUNT]
    operatorNodes = ordered[MINIKUBE_CONTROL_NODE_COUNT:]
    notControl = tuple(node.name for node in controlNodes if not isControlNode(node))
    if notControl:
        findings.append(
            f"node(s) {', '.join(notControl)} should be the control node: label "
            f"{CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE} and no NoSchedule or "
            "NoExecute taint, so no control-plane workload can be placed."
        )
    notOperator = tuple(node.name for node in operatorNodes if not isOperatorNode(node))
    if notOperator:
        findings.append(
            f"node(s) {', '.join(notOperator)} should be operator nodes: label "
            f"{OPERATOR_NODE_CLASS_LABEL_KEY}={OPERATOR_NODE_CLASS_OPERATOR} and taint "
            f"{OPERATOR_NODE_CLASS_LABEL_KEY}={OPERATOR_NODE_CLASS_OPERATOR}:"
            f"{OPERATOR_NODE_CLASS_TAINT_EFFECT}, so no operator Pod can be placed there."
        )
    if any(
        str(node.labels.get(CONTROL_POOL_LABEL_KEY, "")) == CONTROL_POOL_LABEL_VALUE
        for node in operatorNodes
    ):
        findings.append(
            f"an operator node carries {CONTROL_POOL_LABEL_KEY}={CONTROL_POOL_LABEL_VALUE}; "
            "only the first node is the control node."
        )

    return tuple(findings)


def buildMinikubeRejectionMessage(
    *,
    profile: str,
    findings: tuple[str, ...],
) -> str:
    """Render Minikube topology findings as one actionable rejection message."""
    if not findings:
        raise ValueError("a Minikube rejection message requires at least one finding.")
    body = "\n".join(f"  - {finding}" for finding in findings)
    return (
        f"existing minikube profile '{profile}' does not match the Kubernetes operator "
        f"executor topology, and this provisioner will not delete it for you. Remove it "
        f"yourself with `minikube --profile={profile} delete` (or "
        f"`lumectl clusters delete <name> --provider=local` for the cluster "
        f"`lumectl clusters list` shows) and retry:\n{body}"
    )
