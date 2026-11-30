"""One renderer for the posture of an identity namespace.

Operator Pods run in **identity namespaces**, one per Lumesof workload identity
on the cluster (operator execution design §8.1), named
`<control-namespace>-id-<hash>`. The Security Controller creates one per
identity at job admission (Security Controller design §8.3), including the
cluster's default identity; the cluster manifest builder pre-creates none of
them, because which identities a cluster will use is not known when it is
deployed. It does render one namespace of this shape: the legacy
`<control-namespace>-operators`, where Flow Server places operator Pods while no
Security Controller is configured -- the transitional bypass of design §8.3,
which the PR that removes it deletes. Every namespace of either kind carries
*exactly* the posture this module renders -- the labels of §17.2, the hardened
ServiceAccounts of §17.3, the executor RoleBinding of §17.4, and the
default-deny plus allowances of §9.3.

That is why this module exists and why it holds no `BuildContext`: it is a pure
function over an `IdentityNamespaceSpec`, callable from the manifest builder at
render time and from the Security Controller at run time. The one cluster-scoped
object those namespaces reference, `renderExecutorClusterRole`, is rendered once
by the component that owns the ServiceAccount it is bound to. A second copy of any
policy is the failure this module prevents -- an identity namespace that renders
a *subtly* different egress rule denies the address the sidecar actually dials,
and because the OpNet heartbeat is the readiness authority (§7.4) the symptom is
a job hanging at readiness with nothing naming the cause.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.resource_model import K8sResource
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)

# --- Names this module owns --------------------------------------------------
# Marks a namespace as one of the identity family. Policies and affinity terms
# select on it: the Security Controller's ingress rule admits every namespace
# carrying it, and the operator design's cross-job anti-affinity spans them.
# `lumesof.dev` is the identity design's §3 rule for every Kubernetes key we own.
#
# Read from the executor's concrete-values module rather than restated, because
# the executor's Deployment builder puts this exact selector on both affinity
# terms. A local copy could drift into a selector that matches no namespace, and
# the symptom would be the cross-job isolation invariant silently not holding
# rather than anything failing.
IDENTITY_NAMESPACE_LABEL_KEY = kubernetesIdentity.IDENTITY_NAMESPACE_LABEL_KEY
IDENTITY_NAMESPACE_LABEL_VALUE = kubernetesIdentity.IDENTITY_NAMESPACE_LABEL_VALUE
# The full service principal, which can exceed the 63-character DNS label limit
# the namespace name is bound by, so it is an annotation and not a label.
SERVICE_PRINCIPAL_ANNOTATION_KEY = "lumesof.dev/service-principal"

# --- The identity namespace name budget --------------------------------------
# `<control-namespace>-id-<key>`, where the key is 20 characters of lowercase
# base32 drawn at random by the Security Controller when it first admits a
# principal (operator execution design §8.1). The rule is *drawn*, not derived:
# nothing computes an identity's namespace from its principal, and the row in
# `tab_workload_identities` is the mapping.
#
# The three numbers live here, in the library both the Security Controller and
# the cluster deploy path already link, because they are one budget shared by
# two components: the Security Controller draws names that must fit, and the
# deploy orchestrator refuses a control namespace that would make them not fit.
# A second copy of the arithmetic in either place would let a cluster deploy
# with a control namespace whose identity namespaces the API server then
# rejects, one job at a time, long after the deploy reported success.
IDENTITY_NAMESPACE_INFIX = "-id-"
IDENTITY_NAMESPACE_KEY_LENGTH = 20
# A Kubernetes namespace is a DNS-1123 *label*, not a subdomain.
MAX_NAMESPACE_NAME_LENGTH = 63
MAX_CONTROL_NAMESPACE_LENGTH = (
    MAX_NAMESPACE_NAME_LENGTH
    - len(IDENTITY_NAMESPACE_INFIX)
    - IDENTITY_NAMESPACE_KEY_LENGTH
)

# Read from the executor's concrete-values module, because its Deployment builder
# names this account on the Pod spec. A local copy could drift into an account no
# Pod selects, and the symptom would be Pods stuck unschedulable on a missing
# ServiceAccount.
OPERATOR_SERVICE_ACCOUNT_NAME = kubernetesIdentity.OPERATOR_SERVICE_ACCOUNT_NAME
# The namespace's `default` account is hardened too, as defense in depth: it is
# what any Pod that failed to name an account would run as, and a mounted API
# token is the one thing the Pod boundary must not allow.
DEFAULT_SERVICE_ACCOUNT_NAME = "default"
EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME = "executor-control-kubernetes"
# The ServiceAccount Flow Server's Deployment runs under, in the control
# namespace. The Security Controller's token exchange maps this name in the
# control namespace to the Flow Server identity, so the manifest builder and the
# Security Controller both read it from here.
FLOW_SERVER_SERVICE_ACCOUNT_NAME = "flow-server"
# One ClusterRole, bound per identity namespace with a RoleBinding and never
# cluster-wide (§17.4). The name is unchanged from the Role it replaces.
EXECUTOR_CONTROL_OPERATOR_ROLE_NAME = "executor-control-operators"
OPERATOR_DEFAULT_DENY_NETWORK_POLICY_NAME = "lumeflow-operator-default-deny"
OPERATOR_EGRESS_NETWORK_POLICY_NAME = "lumeflow-operator-egress"
# The labels an operator Pod carries, and the labels the egress policy selects
# on. Exported so the preflight's egress probe Pod can carry the same labels
# and be covered by the same policy.
OPERATOR_POD_LABELS = {
    kubernetesIdentity.LABEL_APP_KEY: kubernetesIdentity.LABEL_APP_VALUE
}

# The control namespace assumed when nothing names one: the Security
# Controller's `--control-namespace` fallback when the downward API did not
# publish `POD_NAMESPACE`, and the namespace the SDK client library's default
# exchange target is built from. Every cluster's control namespace is
# `actgraph`: the deploy profiles and provisioners default `--namespace` to the
# same name, so the SDK's default exchange target reaches the Security
# Controller of a cluster deployed without one. Nothing here derives a rendered
# name from it; the deploy path passes its namespace explicitly. It lives in
# this module because this module is where the cluster framework's Kubernetes
# names live, and because the wheel-side copy in
# `//lumecode/actgraph/runtime/v1/identity:credentials` had nothing at all to
# be pinned against; it now has this. The binary's own copy is pinned to this
# one by `security_controller_interface_test`, which also checks it is the
# parser's actual default rather than only a matching constant.
DEFAULT_CONTROL_NAMESPACE = "actgraph"

# The Security Controller's token-exchange Service and port (§17.5 row 6,
# Security Controller design §8.3). The health port of §8.4 is separate and
# unexposed.
SECURITY_CONTROLLER_SERVICE_NAME = "security-controller"
SECURITY_CONTROLLER_API_PORT = 50076

# The projected identity token of §17.3. Every operator Pod, and Flow Server's
# own Pod, mounts exactly this volume; the kubelet rotates the file and the
# client library re-reads it on each refresh.
#
# The *values* are read from the executor's concrete-values module so there is
# one copy: an audience or path that differs between the Pod this module renders
# and the Pod the executor's Deployment builder renders is a token the Security
# Controller's exchange refuses, with nothing in either manifest naming the
# cause. The rendering *functions* stay separate on purpose -- this module emits
# plain manifest dictionaries for the materializer, while the Deployment builder
# emits `V1Volume`/`V1VolumeMount` model objects that must feed the canonical
# spec hash -- so only the constants can be shared, not the renderers.
IDENTITY_TOKEN_VOLUME_NAME = kubernetesIdentity.IDENTITY_TOKEN_VOLUME_NAME
IDENTITY_TOKEN_AUDIENCE = kubernetesIdentity.IDENTITY_TOKEN_AUDIENCE
IDENTITY_TOKEN_EXPIRATION_SECONDS = (
    kubernetesIdentity.IDENTITY_TOKEN_EXPIRATION_SECONDS
)
IDENTITY_TOKEN_FILE_NAME = kubernetesIdentity.IDENTITY_TOKEN_FILE_NAME
IDENTITY_TOKEN_MOUNT_PATH = kubernetesIdentity.IDENTITY_TOKEN_MOUNT_PATH

_KUBE_SYSTEM_NAMESPACE = "kube-system"
# Set by the API server on every namespace since Kubernetes 1.21, and the opt-in
# requires 1.29, so selecting on it needs no label of our own.
_NAMESPACE_NAME_LABEL_KEY = "kubernetes.io/metadata.name"
# Both DNS servers a Pod's query can actually land on. `kube-dns` is the
# Service's backing Pod, but where NodeLocal DNSCache is enabled -- it is on by
# default on GKE -- the per-node cache intercepts queries addressed to the
# kube-dns ClusterIP and answers them itself, and its Pods carry
# `k8s-app: node-local-dns`. A rule naming only kube-dns therefore drops every
# operator DNS query on such a cluster: the resolver address in resolv.conf
# still looks right, so the failure surfaces as a resolution timeout rather
# than as a policy denial. Minikube runs neither the cache nor a policy
# controller, so a local run cannot observe this.
_CLUSTER_DNS_POD_SELECTORS = (
    {"k8s-app": "kube-dns"},
    {"k8s-app": "node-local-dns"},
)
_CLUSTER_DNS_PORT = 53

# The Pod selectors behind each in-cluster Service an operator Pod may dial. A
# NetworkPolicy selects Pods, not Service names, so a rendered rule has to be
# expressed against the backing Pods' labels; these are the labels the
# corresponding components put on those Pods.
_OPERATOR_EGRESS_POD_SELECTOR_BY_SERVICE: dict[str, dict[str, str]] = {
    kubernetesIdentity.OPNET_CONTROLLER_SERVICE_HOST: {"app": "opnet-server"},
    kubernetesIdentity.OPNET_SUBSTRATE_NODE_SERVICE_HOST: {
        "opnet-substrate-cluster": "opnet-substrate"
    },
}
_SECURITY_CONTROLLER_POD_SELECTOR = {"app": SECURITY_CONTROLLER_SERVICE_NAME}

# Public Internet egress, narrowed. The metadata endpoint 169.254.169.254 lives
# inside the link-local range, and the Kubernetes API server's in-cluster address
# is a ClusterIP inside the Service range, so both are excluded by excluding
# private space rather than by naming an address this renderer cannot know.
#
# The excluded ranges are read from the opt-in's own module rather than
# restated. The assumption this rule rests on is that a cluster's in-cluster
# ranges are private space or GKE's managed Service range
# (`GKE_MANAGED_SERVICE_RANGE_CIDR`, `34.118.224.0/20`, where a GKE cluster that
# names no Service range gets its Service addresses): the existing-cluster
# preflights and Cluster Manager both refuse a cluster whose Pod range is not
# private or whose Service range is neither private nor GKE's managed one
# (`isInClusterServiceRange`). On a cluster using any other
# public address space in-cluster, the API server and every other in-cluster
# Service would fall inside the allowance instead of outside it.
#
# Public: the gateway's CTS egress (`ControlNamespaceNetworkPolicyComponent`) is
# the same "public Internet, never in-cluster" allowance and reads these two.
PUBLIC_EGRESS_CIDR = "0.0.0.0/0"
PUBLIC_EGRESS_EXCEPT_CIDRS = tuple(
    sorted(
        (
            *kubernetesExecutor.PRIVATE_ADDRESS_SPACE_CIDRS,
            kubernetesExecutor.LINK_LOCAL_ADDRESS_SPACE_CIDR,
            kubernetesExecutor.GKE_MANAGED_SERVICE_RANGE_CIDR,
        )
    )
)


def namespaceSelector(namespace: str) -> dict[str, object]:
    """A policy peer's namespace selector, by the API server's own name label."""
    return {"matchLabels": {_NAMESPACE_NAME_LABEL_KEY: namespace}}


def identityNamespaceSelector() -> dict[str, object]:
    """A policy peer's selector for the whole identity-namespace family."""
    return {
        "matchLabels": {IDENTITY_NAMESPACE_LABEL_KEY: IDENTITY_NAMESPACE_LABEL_VALUE}
    }


def securityControllerPodSelector() -> dict[str, object]:
    return {"matchLabels": dict(_SECURITY_CONTROLLER_POD_SELECTOR)}


def identityTokenVolume() -> dict[str, object]:
    """The projected token volume of §17.3, identical wherever it is mounted."""
    return {
        "name": IDENTITY_TOKEN_VOLUME_NAME,
        "projected": {
            "sources": [
                {
                    "serviceAccountToken": {
                        "audience": IDENTITY_TOKEN_AUDIENCE,
                        # The Kubernetes minimum. A shorter-lived token is not
                        # accepted by the API server, and a longer-lived one
                        # widens the window a leaked file is replayable in.
                        "expirationSeconds": IDENTITY_TOKEN_EXPIRATION_SECONDS,
                        "path": IDENTITY_TOKEN_FILE_NAME,
                    }
                }
            ]
        },
    }


def identityTokenVolumeMount() -> dict[str, object]:
    return {
        "name": IDENTITY_TOKEN_VOLUME_NAME,
        "mountPath": IDENTITY_TOKEN_MOUNT_PATH,
        "readOnly": True,
    }


def renderExecutorClusterRole(
    *, name: str = EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
) -> K8sResource:
    """The Executor Control ClusterRole of §17.4, rendered once per cluster.

    A ClusterRole rather than a Role only so the binding can be repeated in each
    identity namespace; it is never bound cluster-wide, and no
    `ClusterRoleBinding` for it exists anywhere. The verbs are the Role's it
    replaced, plus `create` on Secrets for the node bind token (§10.6).
    """
    return {
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "ClusterRole",
        "metadata": {"name": name},
        # Exactly the verbs the executor uses. No `update` or `patch`: the
        # executor never mutates an existing Deployment, so granting either would
        # permit the one operation the lifecycle design forbids. No `watch`:
        # every read is a read per call. No `delete` on pods: Destroy deletes the
        # Deployment and lets foreground propagation remove the Pod. No exec,
        # attach, or port-forward: those are the verbs that would make this
        # ServiceAccount a path into customer workloads.
        "rules": [
            {
                "apiGroups": ["apps"],
                "resources": ["deployments"],
                "verbs": ["create", "get", "list", "delete"],
            },
            {
                "apiGroups": [""],
                "resources": ["pods"],
                "verbs": ["get", "list"],
            },
            # The node bind-token Secret (§10.6, §17.4), and only `create`:
            # `AlreadyExists` is success, and the owning Deployment's deletion
            # removes it, so no `get`, `list`, `watch`, `update`, `patch` or
            # `delete`. `create` takes no `resourceNames`, so that the executor
            # creates only `opnet-node-bind-token-<node_id>` is a usage rule.
            {
                "apiGroups": [""],
                "resources": ["secrets"],
                "verbs": ["create"],
            },
        ],
    }


@dataclass(frozen=True)
class IdentityNamespaceSpec:
    """Everything that varies between one identity namespace and another.

    Nothing else does. Two specs that differ only in `namespace_name` and
    `service_principal` render policies that are identical after substituting the
    namespace name, which is the property that makes this one renderer rather
    than a template.
    """

    namespace_name: str
    control_namespace: str
    service_principal: str
    service_account_name: str = "operator"
    executor_cluster_role_name: str = EXECUTOR_CONTROL_OPERATOR_ROLE_NAME
    security_controller_port: int = SECURITY_CONTROLLER_API_PORT
    security_controller_service_name: str = SECURITY_CONTROLLER_SERVICE_NAME
    # Names of image pull Secrets to put on the namespace's ServiceAccounts.
    # Operator images come from the cluster's registry, and on a private one a
    # namespace without the Secret renders Pods that stay in ImagePullBackOff.
    # The Secret itself is copied into the namespace out of band.
    image_pull_secret_names: tuple[str, ...] = ()
    # Extra labels for the Namespace object, on top of the identity-namespace
    # label every identity namespace carries.
    extra_namespace_labels: dict[str, str] = field(default_factory=dict)


def renderIdentityNamespace(spec: IdentityNamespaceSpec) -> list[dict[str, object]]:
    """Every object that makes a namespace an identity namespace.

    In order: the Namespace, its ServiceAccounts, the RoleBinding that lets
    Executor Control manage Deployments inside it, and the NetworkPolicies of
    §9.3. The Executor Control ClusterRole the binding references is rendered
    once per cluster by `renderExecutorClusterRole`, not here.
    """
    resources: list[dict[str, object]] = [_renderNamespace(spec)]
    resources.extend(_renderServiceAccounts(spec))
    resources.append(_renderExecutorRoleBinding(spec))
    resources.append(_renderDefaultDenyPolicy(spec))
    resources.append(_renderEgressPolicy(spec))
    return resources


def _renderNamespace(spec: IdentityNamespaceSpec) -> dict[str, object]:
    labels: dict[str, str] = {
        **{str(key): str(value) for key, value in spec.extra_namespace_labels.items()},
        IDENTITY_NAMESPACE_LABEL_KEY: IDENTITY_NAMESPACE_LABEL_VALUE,
    }
    return {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": spec.namespace_name,
            "labels": labels,
            # The principal is the only identity-bearing field on the object.
            # Everything else about the namespace is the same for every identity.
            "annotations": {SERVICE_PRINCIPAL_ANNOTATION_KEY: spec.service_principal},
        },
    }


def _renderServiceAccounts(spec: IdentityNamespaceSpec) -> list[dict[str, object]]:
    accounts: list[dict[str, object]] = []
    for service_account_name in (
        spec.service_account_name,
        DEFAULT_SERVICE_ACCOUNT_NAME,
    ):
        account: dict[str, object] = {
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": {
                "name": service_account_name,
                "namespace": spec.namespace_name,
            },
            # An operator Pod has no reason to call the Kubernetes API, and a
            # mounted token is the ambient identity that would let it. The
            # projected identity token of §17.3 is a separate, narrowly scoped
            # credential and is unaffected by this.
            "automountServiceAccountToken": False,
        }
        if spec.image_pull_secret_names:
            account["imagePullSecrets"] = [
                {"name": name} for name in spec.image_pull_secret_names
            ]
        accounts.append(account)
    return accounts


def _renderExecutorRoleBinding(spec: IdentityNamespaceSpec) -> dict[str, object]:
    return {
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {
            "name": spec.executor_cluster_role_name,
            "namespace": spec.namespace_name,
        },
        # A RoleBinding to a ClusterRole grants the ClusterRole's rules inside
        # this namespace only. That is what keeps Executor Control's authority
        # namespace-scoped while the role itself is defined once.
        "roleRef": {
            "apiGroup": "rbac.authorization.k8s.io",
            "kind": "ClusterRole",
            "name": spec.executor_cluster_role_name,
        },
        # The subject lives in the control namespace. A RoleBinding may name a
        # ServiceAccount from another namespace, which is what scopes Executor
        # Control's authority to this namespace without moving Executor Control
        # into it.
        "subjects": [
            {
                "kind": "ServiceAccount",
                "name": EXECUTOR_CONTROL_KUBERNETES_SERVICE_ACCOUNT_NAME,
                "namespace": spec.control_namespace,
            }
        ],
    }


def _renderDefaultDenyPolicy(spec: IdentityNamespaceSpec) -> dict[str, object]:
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": OPERATOR_DEFAULT_DENY_NETWORK_POLICY_NAME,
            "namespace": spec.namespace_name,
        },
        # An empty podSelector with both policy types and no rules is
        # default-deny for the whole namespace, in both directions.
        "spec": {
            "podSelector": {},
            "policyTypes": ["Ingress", "Egress"],
        },
    }


def _renderEgressPolicy(spec: IdentityNamespaceSpec) -> dict[str, object]:
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": OPERATOR_EGRESS_NETWORK_POLICY_NAME,
            "namespace": spec.namespace_name,
        },
        "spec": {
            "podSelector": {"matchLabels": dict(OPERATOR_POD_LABELS)},
            "policyTypes": ["Egress"],
            "egress": _buildEgressRules(spec),
        },
    }


def clusterDnsEgressRule() -> dict[str, object]:
    """The egress rule that lets a Pod resolve names: both cluster DNS servers
    a query can land on, UDP and TCP 53. Shared by every egress policy, the
    operators' here and the cluster API gateway's in `components`."""
    return {
        "to": [
            {
                "namespaceSelector": namespaceSelector(_KUBE_SYSTEM_NAMESPACE),
                "podSelector": {"matchLabels": dict(selector)},
            }
            for selector in _CLUSTER_DNS_POD_SELECTORS
        ],
        "ports": [
            {"protocol": "UDP", "port": _CLUSTER_DNS_PORT},
            {"protocol": "TCP", "port": _CLUSTER_DNS_PORT},
        ],
    }


def _buildEgressRules(spec: IdentityNamespaceSpec) -> list[dict[str, object]]:
    rules: list[dict[str, object]] = [clusterDnsEgressRule()]
    # The two OpNet rows are rendered from the in-cluster Service constants,
    # never from `opnet.operator_target` as materialization resolved it. The
    # sidecar is a container inside the cluster on every provider, and the
    # launch path rewrites its OpNet targets onto these Services irrespective
    # of the configured value, including when an internal load-balancer
    # override is set. A policy rendered from the configured value would allow
    # an address no sidecar dials and deny the one every sidecar dials, and
    # because the OpNet heartbeat is the readiness authority the symptom would
    # be a job hanging at readiness with nothing naming the cause.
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
        rules.append(
            {
                "to": [
                    {
                        "namespaceSelector": namespaceSelector(spec.control_namespace),
                        "podSelector": {
                            "matchLabels": dict(
                                _OPERATOR_EGRESS_POD_SELECTOR_BY_SERVICE[service_host]
                            )
                        },
                    }
                ],
                "ports": [{"protocol": "TCP", "port": int(service_port)}],
            }
        )
    # §9.3 allowance 4, §17.5 row 6: the one destination an operator dials to
    # obtain a credential rather than to move data. A Pod peer, not the Service
    # VIP, because a policy peer selects Pods; the dialed name is qualified with
    # the control namespace by the launch path, which is a separate concern.
    rules.append(
        {
            "to": [
                {
                    "namespaceSelector": namespaceSelector(spec.control_namespace),
                    "podSelector": securityControllerPodSelector(),
                }
            ],
            "ports": [{"protocol": "TCP", "port": int(spec.security_controller_port)}],
        }
    )
    rules.append(
        {
            "to": [
                {
                    "ipBlock": {
                        "cidr": PUBLIC_EGRESS_CIDR,
                        "except": list(PUBLIC_EGRESS_EXCEPT_CIDRS),
                    }
                }
            ]
        }
    )
    return rules
