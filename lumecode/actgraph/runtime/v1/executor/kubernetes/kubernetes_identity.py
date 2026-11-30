"""Identity values, deterministic naming, and the canonical spec hash.

Every constant in this module is a value the Kubernetes operator execution
design decides in its concrete-values section. They live in one module because
two independent consumers read them -- this executor, which computes the
canonical spec hash, and the cluster manifest builder, which renders the
NetworkPolicies and RBAC that select on the same labels. If either restated them
locally the hash this executor computes could diverge from what those policies
match, so the module is exported rather than kept private.

Anything here may be revised, but it must be revised in the design document
first, not independently in a builder or a test fixture.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import re
import uuid
from typing import Any, Mapping

from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import WorkloadIdentity

# --- Operator node class ----------------------------------------------------
# The operator class of cluster shapes design §6.1/§6.3 and operator execution
# design §17.1: every operator node carries this label and the taint of the same
# key and value, and every operator Pod carries the matching nodeSelector and
# toleration, on every provider. Named here because two independent consumers
# spell it: the flow server writes it onto Pods while the provisioner (or, on a
# kubeconfig cluster, its administrator) writes it onto nodes, and a key the two
# spelled differently leaves every operator Pod Pending. The executor states no
# placement of its own: an unset scheduling identity renders no nodeSelector and
# no tolerations.
OPERATOR_NODE_CLASS_LABEL_KEY = "lumesof.dev/workload"
OPERATOR_NODE_CLASS_OPERATOR = "operator"
OPERATOR_NODE_CLASS_TAINT_EFFECT = "NoSchedule"

# --- Operator Pod labels ----------------------------------------------------
LABEL_APP_KEY = "app"
LABEL_APP_VALUE = "lumeflow-operator"
LABEL_JOB_ID_KEY = "lumeflow-job-id"
LABEL_EXECUTOR_ID_KEY = "lumeflow-executor-id"
LABEL_OPERATOR_NAME_KEY = "lumeflow-operator-name"
# The Lumesof service identity the operator resolved to: the same 20-character
# random key that is the suffix of the identity namespace the Pod runs in. The
# Security Controller drew it and holds it on the identity's row; nothing
# recomputes it. It is a *Pod* label, and it is part of the identity set a 409 is
# resolved against, so the same job and executor launched under a different
# identity is a different workload rather than an object to adopt.
LABEL_IDENTITY_KEY = "lumeflow-identity"

# --- Identity namespaces ----------------------------------------------------
# The label that marks a Namespace as one of the identity-namespace family. Both
# affinity terms select on it, because a Pod affinity term without a
# `namespaceSelector` matches only the Pod's own namespace: once operators span
# identity namespaces, a required anti-affinity term scoped to one namespace
# would never see another job's Pods and the isolation invariant would silently
# stop holding. The `lumesof.dev` prefix is the identity design's rule for every
# Kubernetes key this stack adds.
IDENTITY_NAMESPACE_LABEL_KEY = "lumesof.dev/identity-namespace"
IDENTITY_NAMESPACE_LABEL_VALUE = "true"

# --- Identity token volume --------------------------------------------------
# The projected ServiceAccount token every operator Pod carries so the operator
# can exchange it at the Security Controller for its workload credential. These
# constants live here rather than in the cluster package for the same reason the
# rest of this module does: two consumers render from them -- this executor, on
# the Pod template it hashes, and the cluster manifest builder, on Flow Server's
# own Pod -- and a drifted audience or path is a token the exchange refuses.
IDENTITY_TOKEN_VOLUME_NAME = "lumesof-identity-token"
IDENTITY_TOKEN_AUDIENCE = "security-controller"
# The Kubernetes minimum. A shorter-lived token is not accepted by the API
# server, and a longer-lived one widens the window a leaked file is replayable
# in.
IDENTITY_TOKEN_EXPIRATION_SECONDS = 600
IDENTITY_TOKEN_FILE_NAME = "token"
# Mounted read-only, and in the operator container only: the sidecar has no use
# for a workload credential and mounting it there would widen the blast radius
# of a sidecar compromise for nothing.
IDENTITY_TOKEN_MOUNT_PATH = "/var/run/lumesof/identity/"

# --- Volume and annotations -------------------------------------------------
OPNET_VOLUME_NAME = "opnet-uds"
OPNET_VOLUME_MEDIUM = "Memory"
# Deliberately small: the volume holds one socket inode, so any real consumption
# is a bug and a small limit turns it into a fast attributable failure instead of
# node memory pressure.
OPNET_VOLUME_SIZE_LIMIT = "16Mi"
OPNET_VOLUME_MOUNT_PATH = "/var/run/lumeflow/opnet"
# The operator-to-sidecar UDS. The Kubernetes design's operator-to-sidecar
# section fixes the whole target string, and the sidecar design's UDS section
# defers to it ("the path is part of the Pod contract and both containers mount
# it"), so it is built here from the mount path rather than restated as a
# literal in two places.
OPNET_SOCKET_FILE_NAME = "sidecar.sock"
OPNET_SOCKET_PATH = f"{OPNET_VOLUME_MOUNT_PATH}/{OPNET_SOCKET_FILE_NAME}"
OPNET_SOCKET_TARGET = f"unix://{OPNET_SOCKET_PATH}"
# An arbitrary high unprivileged gid. fsGroup rather than a matching uid because
# the operator image is customer-supplied and its uid is unknown.
POD_FS_GROUP = 65532
SPEC_HASH_ANNOTATION_KEY = "lumeflow-spec-hash"

# --- Node bind token (design §10.6, §17.3) ----------------------------------
# The node's OpNet bind token reaches the sidecar as a file from a per-node
# Secret, mounted read-only into the sidecar container and nowhere else. The
# Secret's *name* and the mount are part of the Deployment and so of the
# canonical spec hash; the token *value* is only in the Secret, which the hash
# never sees.
NODE_BIND_TOKEN_SECRET_NAME_PREFIX = "opnet-node-bind-token-"
NODE_BIND_TOKEN_SECRET_KEY = "token"
NODE_BIND_TOKEN_VOLUME_NAME = "opnet-node-bind-token"
# 0440: owner and group read. The Pod's `fsGroup` is what lets the sidecar,
# whatever uid its image runs as, read the file.
NODE_BIND_TOKEN_VOLUME_DEFAULT_MODE = 0o440
NODE_BIND_TOKEN_MOUNT_PATH = "/var/run/lumesof/opnet-node-bind"
NODE_BIND_TOKEN_FILE_PATH = f"{NODE_BIND_TOKEN_MOUNT_PATH}/{NODE_BIND_TOKEN_SECRET_KEY}"
# The sidecar flag that names the file (sidecar design §13, `SidecarConfig.
# nodeBindTokenPath`). Rendered by each executor backend, not by Flow Server,
# because the path is the backend's: a Secret mount here, a host file locally.
SIDECAR_FLAG_NODE_BIND_TOKEN_PATH = "--braft_opnet_sidecar_node_bind_token_path"
# A Secret name is a DNS subdomain: at most 253 characters of [a-z0-9.-].
_MAX_DNS_SUBDOMAIN_LENGTH = 253
_DNS_SUBDOMAIN_PATTERN = re.compile(r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")


def buildNodeBindTokenSecretName(nodeId: str) -> str:
    """`opnet-node-bind-token-<node_id>`, the per-node Secret of §10.6.

    The full node id, not a truncated prefix: two nodes sharing a prefix would
    otherwise share a Secret, and `AlreadyExists` on create is read as success,
    so the second node's sidecar would present the first node's token. An id
    that does not fit a DNS subdomain is refused rather than sanitized, for the
    same reason -- two sanitized ids could collide.
    """
    normalized = (nodeId or "").strip()
    if not normalized:
        raise ValueError("node id must not be empty.")
    name = f"{NODE_BIND_TOKEN_SECRET_NAME_PREFIX}{normalized}"
    if len(name) > _MAX_DNS_SUBDOMAIN_LENGTH or not _DNS_SUBDOMAIN_PATTERN.match(name):
        raise ValueError(
            f"node id {normalized!r} does not make a valid Secret name: {name!r}"
        )
    return name

# --- In-cluster OpNet Service DNS -------------------------------------------
# The sidecar is a container inside the cluster on every provider, so its OpNet
# destinations are these ClusterIP Services rather than whatever the cluster
# manifest builder's provider branch resolves for out-of-cluster consumers.
#
# They live here, with the other values two independent consumers read, for the
# same reason the label keys do: the cluster manifest builder renders the
# Services and the operator NetworkPolicy from them, and Flow Server's launch
# path resolves the workload's OpNet targets to them. If either side kept a
# local copy, a policy could allow one address while the sidecar dialed another,
# and both sides would still pass their own tests. The symptom is a job that
# hangs at readiness with nothing in Pod status naming the cause, because the
# OpNet heartbeat is the readiness authority.
#
# The two host constants are **bare Service names**, and they are deliberately
# not usable as-is: every consumer must qualify them with the control namespace
# through `qualifyInClusterServiceHost` or `buildInClusterTarget`. Operator Pods
# run in the operator namespace (§8.1, `buildOperatorNamespace`) while these
# Services live in the *control* namespace, and a bare Service name resolves
# only inside its own namespace -- from an operator Pod it is NXDOMAIN, not a
# slow lookup. That is the defect the first Minikube smoke test hit: every
# sidecar crash-looped on `OpNetController.Connect ... Domain name not found`.
#
# They stay bare here because the NetworkPolicy renderer keys its Pod selectors
# off these names, and a policy peer selects Pods by label rather than by DNS
# name, so it neither wants nor tolerates the namespace suffix.
OPNET_CONTROLLER_SERVICE_HOST = "opnet-server"
OPNET_CONTROLLER_SERVICE_PORT = 50052
OPNET_SUBSTRATE_NODE_SERVICE_HOST = "opnet-substrate-node"
OPNET_SUBSTRATE_NODE_SERVICE_PORT = 50062


# --- Pod identity -----------------------------------------------------------
# The unprivileged ServiceAccount operator Pods run as. Two consumers name it:
# the cluster manifest builder renders the account, and this executor's
# Deployment builder puts it on the Pod spec. Naming it on the Pod is what makes
# the no-ambient-identity guarantee a property of the object Lumeflow creates
# rather than of whatever the namespace's `default` account happens to say -- one
# `kubectl patch serviceaccount default` would otherwise silently restore a
# mounted API token to every operator Pod.
OPERATOR_SERVICE_ACCOUNT_NAME = "lumeflow-operator"
# Belt and braces on the Pod as well as on the account: an operator Pod has no
# reason to call the Kubernetes API, and the token is the ambient identity that
# would let it.
OPERATOR_AUTOMOUNT_SERVICE_ACCOUNT_TOKEN = False

# --- The operator namespace -------------------------------------------------
# Operator Pods do not run in the control namespace. The name is derived from
# the control namespace rather than configured, so a cluster cannot have
# manifests rendered into one namespace and Deployments created in another with
# nothing reporting it.
#
# It lives here, with the ServiceAccount it pairs with, because three
# independent consumers name it and a second literal would be one edit away from
# a Pod created where no RBAC or NetworkPolicy applies: the cluster manifest
# builder renders the namespace, this executor's Deployment builder places Pods
# in it, and Flow Server names it as the operator placement it launches into
# while no Security Controller is configured.
OPERATOR_NAMESPACE_SUFFIX = "-operators"


def buildOperatorNamespace(control_namespace: str) -> str:
    """The operator namespace for a control-plane namespace.

    A separate namespace is what makes namespace-scoped RBAC and a default-deny
    NetworkPolicy meaningful, so the name is derived rather than configurable:
    a cluster whose operator namespace did not follow from its control namespace
    could have manifests rendered into one namespace and Deployments created in
    another, and nothing would report it.
    """
    normalized = str(control_namespace).strip()
    if not normalized:
        raise ValueError("control namespace is required to derive the operator namespace.")
    return f"{normalized}{OPERATOR_NAMESPACE_SUFFIX}"

# --- Cluster-controlled configuration keys ----------------------------------
# The sidecar image, the runtime class, and both containers' resource settings
# are cluster-level settings rather than per-job inputs. Two independent
# consumers name them: the cluster manifest builder *exports* them from a
# materialized cluster, and Flow Server's launch path *reads* them at launch
# time and fails the job with FAILED_PRECONDITION when a required one is absent.
#
# They live here, not in either consumer, because a name that disagreed between
# the two would not be a degraded mode: every Kubernetes job would fail on a key
# the renderer spelled differently, and each side would still pass its own tests.
SIDECAR_IMAGE_CONFIG_KEY = "executor.kubernetes.sidecar_image"
RUNTIME_CLASS_CONFIG_KEY = "executor.kubernetes.runtime_class"
OPERATOR_CPU_REQUEST_CONFIG_KEY = "executor.kubernetes.operator_resources.cpu_request"
OPERATOR_MEMORY_REQUEST_CONFIG_KEY = (
    "executor.kubernetes.operator_resources.memory_request"
)
OPERATOR_CPU_LIMIT_CONFIG_KEY = "executor.kubernetes.operator_resources.cpu_limit"
OPERATOR_MEMORY_LIMIT_CONFIG_KEY = "executor.kubernetes.operator_resources.memory_limit"
SIDECAR_CPU_REQUEST_CONFIG_KEY = "executor.kubernetes.sidecar_resources.cpu_request"
SIDECAR_MEMORY_REQUEST_CONFIG_KEY = (
    "executor.kubernetes.sidecar_resources.memory_request"
)
SIDECAR_CPU_LIMIT_CONFIG_KEY = "executor.kubernetes.sidecar_resources.cpu_limit"
SIDECAR_MEMORY_LIMIT_CONFIG_KEY = "executor.kubernetes.sidecar_resources.memory_limit"
# The sidecar's ABSL verbosity level, as an opt-in debugging setting. Severity and
# verbosity are two different dials: `LUMESOF_LOG_LEVEL` sets the former, and the
# sidecar's dequeue-loop tracing is emitted at `ABSL_VLOG`/`LOG_DEBUG`, which no
# severity setting makes visible. Verbosity is read only from the gflags `-v`
# flag by `initLumesof`, so it has to reach the sidecar as argv rather than as an
# environment variable.
#
# It is a per-cluster flag rather than a permanent verbosity increase: absent or
# `0` appends no `-v` flag at all, which keeps the default argv byte-identical to
# what every cluster renders today. Optional like the four sidecar resource keys
# above, and for the same reason -- absence is a normal unset that the executor
# has a defined behavior for, not a missing required setting.
SIDECAR_VLOG_LEVEL_CONFIG_KEY = "executor.kubernetes.sidecar_vlog_level"
# How long one sidecar reconnect attempt to a substrate replica may take, in
# milliseconds: the cluster shape's `spec.opnet.timing.reconnectAttemptDeadline`
# (CLUSTER_SHAPES_DESIGN.md section 5). Optional: a shape without it renders no
# key, and the sidecar keeps its flag default.
SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY = (
    "executor.kubernetes.sidecar_reconnect_attempt_deadline_ms"
)
# The control namespace -- the namespace the OpNet and telemetry Services are
# rendered into. It is *not* an `executor.kubernetes.*` key because it is not
# an executor setting: the cluster manifest builder decides it for the whole
# cluster and every component is rendered into it. It is named here anyway, with
# the other keys the renderer writes and the launch path reads, for the same
# reason as the rest -- a name that disagreed between the two sides would fail
# every Kubernetes launch while both sides passed their own tests.
CONTROL_NAMESPACE_CONFIG_KEY = "cluster.control_namespace"
# Provider placement (operator execution design §14.4): two keys the deploy
# renders per provider and Flow Server copies into every operator workload.
#
# The operator node class: `operator` on every provider, whose operator nodes
# carry the class label and taint (cluster shapes design §8), which puts the
# class's selector and toleration on every operator Pod. Flow Server refuses any
# other value, and an absent one as retryable, like the anti-affinity below.
OPERATOR_NODE_CLASS_CONFIG_KEY = "executor.kubernetes.operator_node_class"
# Whether operator Pods carry the required identity anti-affinity of operator
# execution design §8.2: `true` on GKE and kubeconfig, `false` on the local
# simulation, where three shared nodes could not hold it (cluster shapes design
# §8.1). Always written, so a cluster's choice is readable back off it; an
# absent key reads as off.
IDENTITY_ANTI_AFFINITY_CONFIG_KEY = "executor.kubernetes.identity_anti_affinity"
IDENTITY_ANTI_AFFINITY_ON = "true"
IDENTITY_ANTI_AFFINITY_OFF = "false"
# The four operator resource keys are *required*: operator requests and limits
# are required cluster settings with no implicit default, because an unbounded
# operator on a fixed, non-autoscaling pool is the fastest way to make the pool
# unusable for every other job.
REQUIRED_OPERATOR_RESOURCE_CONFIG_KEYS = (
    OPERATOR_CPU_REQUEST_CONFIG_KEY,
    OPERATOR_MEMORY_REQUEST_CONFIG_KEY,
    OPERATOR_CPU_LIMIT_CONFIG_KEY,
    OPERATOR_MEMORY_LIMIT_CONFIG_KEY,
)
# The four sidecar resource keys are optional. Unset lets the executor apply the
# design's documented sidecar defaults, which are owned by the Deployment builder
# and deliberately not restated by the renderer.
OPTIONAL_SIDECAR_RESOURCE_CONFIG_KEYS = (
    SIDECAR_CPU_REQUEST_CONFIG_KEY,
    SIDECAR_MEMORY_REQUEST_CONFIG_KEY,
    SIDECAR_CPU_LIMIT_CONFIG_KEY,
    SIDECAR_MEMORY_LIMIT_CONFIG_KEY,
)


def qualifyInClusterServiceHost(*, serviceHost: str, namespace: str) -> str:
    """Qualify a bare Service name with the namespace the Service lives in.

    `<service>.<namespace>` rather than
    `<service>.<namespace>.svc.cluster.local`. Both resolve -- with `ndots:5` the
    two-label form is tried against the Pod's search list first, and
    `svc.cluster.local` is on every Pod's search list -- so the shorter form is
    preferred for two reasons: it is what the rest of this repository's
    in-cluster references look like, and the long form hard-codes the cluster
    DNS domain, which is a kubelet setting (`--cluster-domain`) and is not
    `cluster.local` on every cluster.

    The namespace is required and blank is rejected rather than defaulted. A
    silent fallback to the bare name is precisely the failure this function
    exists to remove: the bare name resolves in the Service's own namespace, so
    it would keep working in a control-namespace test and NXDOMAIN in the
    operator namespace where it actually runs.
    """
    normalizedHost = (serviceHost or "").strip()
    if not normalizedHost:
        raise ValueError("serviceHost must not be empty.")
    normalizedNamespace = (namespace or "").strip()
    if not normalizedNamespace:
        raise ValueError(
            f"a control namespace is required to qualify in-cluster Service "
            f"{normalizedHost!r}: a bare Service name does not resolve from the "
            f"operator namespace."
        )
    if normalizedHost.endswith(f".{normalizedNamespace}"):
        return normalizedHost
    return f"{normalizedHost}.{normalizedNamespace}"


def buildInClusterTarget(*, scheme: str, host: str, port: int, namespace: str) -> str:
    """Render a namespace-qualified in-cluster Service target in `parseTarget` form.

    `namespace` is the **control** namespace -- where the Service object lives --
    not the operator namespace the dialing Pod runs in. Getting those two the
    wrong way round yields a name that is just as unresolvable as the bare one.
    """
    normalizedScheme = (scheme or "").strip() or "tcp"
    qualifiedHost = qualifyInClusterServiceHost(serviceHost=host, namespace=namespace)
    return f"{normalizedScheme}://{qualifiedHost}:{port}"


# --- Scheduling topology ----------------------------------------------------
HOSTNAME_TOPOLOGY_KEY = "kubernetes.io/hostname"

# --- Deterministic naming ---------------------------------------------------
DEPLOYMENT_NAME_PREFIX = "lf-op"
ID_PREFIX_LENGTH = 8
MAX_DNS_LABEL_LENGTH = 63
MAX_LABEL_VALUE_LENGTH = 63

# Container names. These are NOT design concrete values: no NetworkPolicy, Role,
# or affinity term selects on a container name, so they are local to this builder
# and to the status mapper that reads restart counts back out by name.
OPERATOR_CONTAINER_NAME = "operator"
SIDECAR_CONTAINER_NAME = "opnet-sidecar"

# --- Sidecar health probes --------------------------------------------------
# Every value in this block is the sidecar design's Pod-contract section, which
# exists so this builder does not have to rediscover them from C++ source. The
# binary path, the three flag names, and the three probe kinds are that
# section's; the thresholds below are this builder's, because the Kubernetes
# design's native-sidecar section is "authoritative only for the topology those
# probes are attached to". Revise them in that section, not here.
SIDECAR_HEALTHCHECK_BINARY_PATH = (
    "/app/.bin/sidecar_main.runfiles/_main/lumecode/actgraph/runtime/v1/opnet/"
    "braft_opnet/sidecar/sidecar_healthcheck"
)
SIDECAR_HEALTHCHECK_TARGET_FLAG = "--braft_opnet_sidecar_healthcheck_target"
SIDECAR_HEALTHCHECK_PROBE_FLAG = "--braft_opnet_sidecar_healthcheck_probe"
SIDECAR_HEALTHCHECK_TIMEOUT_FLAG = "--braft_opnet_sidecar_healthcheck_timeout_ms"
# The flag deliberately has no default: an omitted or misspelled value on a
# startup probe would fall back to liveness, which answers SERVING from server
# start and would let the operator container start before the cold path
# finished. Every probe therefore passes its kind explicitly.
SIDECAR_PROBE_STARTUP = "startup"
SIDECAR_PROBE_READINESS = "readiness"
SIDECAR_PROBE_LIVENESS = "liveness"
_SIDECAR_PROBE_KINDS = frozenset(
    (SIDECAR_PROBE_STARTUP, SIDECAR_PROBE_READINESS, SIDECAR_PROBE_LIVENESS)
)

# The RPC deadline handed to the healthcheck binary, and the exec timeout the
# kubelet applies to the whole probe process. The kubelet's bound is the larger
# of the two so that a slow Check is reported by the binary as a non-zero exit
# rather than being killed by the kubelet, which is the difference between a
# diagnosable probe failure and an opaque one.
SIDECAR_PROBE_RPC_TIMEOUT_MS = 2000
SIDECAR_PROBE_EXEC_TIMEOUT_SECONDS = 5

# Startup: a generous budget, because the cold path does control-plane bind and
# handle resolution, each a network operation with its own bounded retries.
# 2s x 60 = up to 120s before the Pod is declared failed.
SIDECAR_STARTUP_PROBE_PERIOD_SECONDS = 2
SIDECAR_STARTUP_PROBE_FAILURE_THRESHOLD = 60
# No initial delay: the probe is the gate on operator start, so every second of
# delay is added latency on every launch. A failure costs one period.
SIDECAR_STARTUP_PROBE_INITIAL_DELAY_SECONDS = 0

# Readiness: reversible and diagnostic. It tracks upstream substrate loss, so it
# is polled often and trips quickly, and one success restores it.
SIDECAR_READINESS_PROBE_PERIOD_SECONDS = 5
SIDECAR_READINESS_PROBE_FAILURE_THRESHOLD = 3
SIDECAR_READINESS_PROBE_SUCCESS_THRESHOLD = 1

# Liveness: narrow, and it must not fire on upstream loss -- a substrate blip
# that restarted every sidecar at once would turn a recoverable outage into a
# cluster-wide crash loop. A long period and a high threshold mean only a wedged
# server trips it: 10s x 6 = ~60s unresponsive.
SIDECAR_LIVENESS_PROBE_PERIOD_SECONDS = 10
SIDECAR_LIVENESS_PROBE_FAILURE_THRESHOLD = 6

# --- Scheduling weights -----------------------------------------------------
# The API requires a weight on every preferred affinity term while the design's
# scheduling section only says "preferred". 100 is the maximum the API accepts,
# chosen so same-job co-location outranks any future preferred term that has not
# been given a weight of its own.
SAME_JOB_AFFINITY_WEIGHT = 100

_DNS_LABEL_DISALLOWED = re.compile(r"[^a-z0-9-]")
_LABEL_VALUE_DISALLOWED = re.compile(r"[^A-Za-z0-9._-]")

# Fields the API server populates. They are excluded from the canonical form so
# that the hash describes the intended object only, and so it stays stable across
# reads of the same object.
_SERVER_POPULATED_WIRE_FIELDS = frozenset(
    (
        "creationTimestamp",
        "deletionGracePeriodSeconds",
        "deletionTimestamp",
        "finalizers",
        "generation",
        "managedFields",
        "ownerReferences",
        "resourceVersion",
        "selfLink",
        "status",
        "uid",
    )
)

# Fields the API server *defaults* rather than populates as bookkeeping. Unlike
# the set above these are matched by exact path, not by name at any depth, and
# the distinction is load-bearing rather than stylistic:
#
#   - `restartPolicy` on the Pod spec is a server default, but `restartPolicy` on
#     an init container is the single field that makes the sidecar a native
#     sidecar. Dropping the name at any depth would make the hash blind to the
#     ordering guarantee the whole topology rests on.
#   - `successThreshold` is server-defaulted on the startup and liveness probes
#     but deliberately set on the readiness probe, where it is what keeps
#     readiness reversible.
#
# `[]` matches any index of a list.
_SERVER_DEFAULTED_WIRE_PATHS = frozenset(
    (
        "spec.progressDeadlineSeconds",
        "spec.revisionHistoryLimit",
        "spec.template.spec.dnsPolicy",
        # `SetDefaults_PodSpec` sets this to true, and defaulting does run on a
        # Deployment's Pod template. This builder never sets it.
        "spec.template.spec.enableServiceLinks",
        "spec.template.spec.restartPolicy",
        # The deprecated alias of `serviceAccountName`. The API server mirrors
        # the name into it on write, so a served object carries it while the
        # intended object never sets it. `serviceAccountName` itself stays in the
        # hash: which account a Pod runs as is part of what the object is.
        "spec.template.spec.serviceAccount",
        "spec.template.spec.schedulerName",
        "spec.template.spec.terminationGracePeriodSeconds",
        # `SetDefaults_Volume` fills the projected token volume's file mode in
        # with 0644 (420 decimal). This builder leaves it unset, so without the
        # drop every read of an unchanged object would hash differently from the
        # object that was submitted.
        "spec.template.spec.volumes[].projected.defaultMode",
        "spec.template.spec.containers[].imagePullPolicy",
        "spec.template.spec.containers[].terminationMessagePath",
        "spec.template.spec.containers[].terminationMessagePolicy",
        "spec.template.spec.initContainers[].imagePullPolicy",
        "spec.template.spec.initContainers[].terminationMessagePath",
        "spec.template.spec.initContainers[].terminationMessagePolicy",
        "spec.template.spec.initContainers[].startupProbe.successThreshold",
        "spec.template.spec.initContainers[].livenessProbe.successThreshold",
    )
)


def normalizeIdPrefix(rawId: str) -> str:
    """Reduce an id to a stable, DNS-label-safe prefix.

    A UUID is reduced to the leading bytes of its hex form so the prefix does not
    depend on hyphen placement. Anything else is sanitized and truncated, and an
    id with no usable leading character falls back to a digest of itself, so the
    result is always non-empty and always a pure function of the input.
    """
    candidate = (rawId or "").strip()
    if not candidate:
        raise ValueError("id must not be empty.")
    try:
        return uuid.UUID(candidate).hex[:ID_PREFIX_LENGTH]
    except ValueError:
        pass
    sanitized = _DNS_LABEL_DISALLOWED.sub("-", candidate.lower())
    sanitized = sanitized.strip("-")[:ID_PREFIX_LENGTH].strip("-")
    if sanitized and sanitized[0].isalnum():
        return sanitized
    return hashlib.sha256(candidate.encode("utf-8")).hexdigest()[:ID_PREFIX_LENGTH]


def buildDeploymentName(*, jobId: str, executorId: str) -> str:
    """Build the deterministic Deployment name of the design's naming section.

    Determinism is what makes Launch idempotent across a lost response: the
    second attempt addresses the same object rather than creating a second one.
    The full ids stay recoverable from the labels, which are not length-limited.
    """
    name = (
        f"{DEPLOYMENT_NAME_PREFIX}-"
        f"{normalizeIdPrefix(jobId)}-"
        f"{normalizeIdPrefix(executorId)}"
    )
    if len(name) > MAX_DNS_LABEL_LENGTH:
        raise ValueError(f"computed Deployment name exceeds DNS label length: {name}")
    return name


def normalizeLabelValue(rawValue: str) -> str:
    """Sanitize a value for use as a Kubernetes label value."""
    candidate = _LABEL_VALUE_DISALLOWED.sub("-", (rawValue or "").strip())
    return candidate.strip("._-")[:MAX_LABEL_VALUE_LENGTH].strip("._-")


def buildIdentityLabels(
    *,
    jobId: str,
    executorId: str,
    operatorName: str,
    identityHash: str = "",
) -> dict[str, str]:
    """Build the operator Pod identity label set.

    Job and executor ids are full ids here, unlike the truncated object name:
    that is the point of putting them in labels, so identity stays recoverable
    when the name is ambiguous.

    `identityHash` is optional and omitted when blank, for the same reason
    `operatorName` is: a workload launched before identity placement reaches this
    backend carries no service identity, and writing a label with an empty value
    would make "no identity" indistinguishable from an identity whose hash
    normalized away.
    """
    labels = {
        LABEL_APP_KEY: LABEL_APP_VALUE,
        LABEL_JOB_ID_KEY: normalizeLabelValue(jobId),
        LABEL_EXECUTOR_ID_KEY: normalizeLabelValue(executorId),
    }
    normalizedOperatorName = normalizeLabelValue(operatorName)
    if normalizedOperatorName:
        labels[LABEL_OPERATOR_NAME_KEY] = normalizedOperatorName
    normalizedIdentityHash = normalizeLabelValue(identityHash)
    if normalizedIdentityHash:
        labels[LABEL_IDENTITY_KEY] = normalizedIdentityHash
    return labels


def buildSelectorLabels(*, jobId: str, executorId: str) -> dict[str, str]:
    """The subset of the identity labels usable as a Pod selector from a row.

    Deliberately excludes `lumeflow-operator-name`. That label's value comes from
    the *workload's* runtime identity, which a status read or a teardown does not
    have -- it has only the ids on the `ExecutorMetadata` row. Selecting on a
    value the row may not agree with is how a healthy workload gets reported as
    having no Pod: the label set is rendered from the workload, the selector is
    built from the row, and one extra key that disagrees matches nothing.

    Excluding it loses no precision. `lumeflow-executor-id` is unique per
    executor, so this set already identifies exactly one executor's Pods, and it
    is a strict subset of what every Pod this builder renders carries.
    """
    return {
        LABEL_APP_KEY: LABEL_APP_VALUE,
        LABEL_JOB_ID_KEY: normalizeLabelValue(jobId),
        LABEL_EXECUTOR_ID_KEY: normalizeLabelValue(executorId),
    }


def buildSidecarHealthcheckCommand(
    *,
    probe: str,
    target: str = OPNET_SOCKET_TARGET,
    timeoutMs: int = SIDECAR_PROBE_RPC_TIMEOUT_MS,
) -> list[str]:
    """Build the exec argv for one sidecar health probe.

    A UDS cannot be reached by an HTTP or TCP probe, so all three probes are exec
    probes that run the sidecar image's own healthcheck binary. The probe kind is
    always passed explicitly: the flag has no default, and defaulting would make
    a startup probe answer from the liveness service, which reports SERVING from
    server start and would defeat the gate the startup probe exists to be.
    """
    if probe not in _SIDECAR_PROBE_KINDS:
        raise ValueError(
            f"probe must be one of {sorted(_SIDECAR_PROBE_KINDS)}, got {probe!r}."
        )
    if timeoutMs <= 0:
        raise ValueError(f"timeoutMs must be > 0, got {timeoutMs}.")
    return [
        SIDECAR_HEALTHCHECK_BINARY_PATH,
        f"{SIDECAR_HEALTHCHECK_TARGET_FLAG}={target}",
        f"{SIDECAR_HEALTHCHECK_PROBE_FLAG}={probe}",
        f"{SIDECAR_HEALTHCHECK_TIMEOUT_FLAG}={timeoutMs}",
    ]


def buildLabelSelector(labels: Mapping[str, str]) -> str:
    """Render a label map as an equality label selector, key-sorted."""
    return ",".join(f"{key}={labels[key]}" for key in sorted(labels))


def buildWorkloadIdentityLabels(identity: WorkloadIdentity) -> dict[str, str]:
    """The operator Pod identity label set for a durable workload identity."""
    return buildIdentityLabels(
        jobId=identity.jobId,
        executorId=identity.executorId,
        operatorName=identity.operatorName,
    )


def buildWorkloadLabelSelector(identity: WorkloadIdentity) -> str:
    """The Pod selector for a durable workload identity, from the ids alone.

    Not from `buildWorkloadIdentityLabels`: the operator-name label is rendered
    from the workload and a `WorkloadIdentity` may legitimately carry none, so
    including it would produce a selector that matches no Pod of a perfectly
    healthy workload. See `buildSelectorLabels`.
    """
    return buildLabelSelector(
        buildSelectorLabels(
            jobId=identity.jobId,
            executorId=identity.executorId,
        )
    )


def canonicalizeResource(resource: Any, *, path: str = "") -> Any:
    """Reduce a Kubernetes model object to a canonical, JSON-ready structure.

    Stable key ordering, no unset fields, and neither server-populated nor
    server-defaulted fields, which is what the design requires of the hashed
    form. Written against the model objects' own `attribute_map` rather than
    through an `ApiClient` so that the hash needs no HTTP client instance and
    works with no cluster in reach.

    `path` is the dotted wire path of `resource` from the root, used to match
    `_SERVER_DEFAULTED_WIRE_PATHS`. It is threaded rather than matched by name so
    that a field name meaning one thing at the Pod level and something else on a
    container is not conflated.
    """
    if resource is None:
        return None
    if isinstance(resource, bool):
        return resource
    if isinstance(resource, (str, int, float)):
        return resource
    if isinstance(resource, (datetime.datetime, datetime.date)):
        return resource.isoformat()
    if isinstance(resource, (list, tuple)):
        itemPath = f"{path}[]"
        return [canonicalizeResource(item, path=itemPath) for item in resource]
    if isinstance(resource, Mapping):
        # A plain mapping in this tree is *user* data -- labels, annotations,
        # nodeSelector, matchLabels, resource quantities -- not model attributes.
        # The drop rules deliberately do not apply here: a nodeSelector key
        # literally named `generation` or `status` is a real scheduling constraint
        # and excluding it would silently remove it from the object's identity.
        # Server-populated fields are all model attributes, so they are still
        # dropped where they actually live, in the branch below.
        canonicalMapping: dict[str, Any] = {}
        for key in sorted(resource):
            canonicalValue = canonicalizeResource(
                resource[key], path=_joinWirePath(path, str(key))
            )
            if canonicalValue is None:
                continue
            canonicalMapping[key] = canonicalValue
        return canonicalMapping
    attributeMap = getattr(resource, "attribute_map", None)
    if not isinstance(attributeMap, Mapping):
        raise TypeError(
            f"cannot canonicalize {type(resource).__name__}: not a Kubernetes model."
        )
    canonical: dict[str, Any] = {}
    for pythonName, wireName in attributeMap.items():
        if _isDroppedWireField(wireName=wireName, path=path):
            continue
        canonicalValue = canonicalizeResource(
            getattr(resource, pythonName, None),
            path=_joinWirePath(path, wireName),
        )
        if canonicalValue is None:
            continue
        canonical[wireName] = canonicalValue
    return {key: canonical[key] for key in sorted(canonical)}


def _joinWirePath(path: str, wireName: str) -> str:
    return wireName if not path else f"{path}.{wireName}"


def _isDroppedWireField(*, wireName: str, path: str) -> bool:
    """Whether this field is excluded from the canonical form.

    Two rules, deliberately different in scope: bookkeeping fields are dropped
    wherever they appear, because this builder never sets them at any depth;
    server *defaults* are dropped only at the exact path they are defaulted at.
    """
    if wireName in _SERVER_POPULATED_WIRE_FIELDS:
        return True
    return _joinWirePath(path, wireName) in _SERVER_DEFAULTED_WIRE_PATHS


def _stripSpecHashAnnotation(canonical: Any) -> Any:
    if not isinstance(canonical, dict):
        return canonical
    metadata = canonical.get("metadata")
    if not isinstance(metadata, dict):
        return canonical
    annotations = metadata.get("annotations")
    if not isinstance(annotations, dict) or SPEC_HASH_ANNOTATION_KEY not in annotations:
        return canonical
    strippedAnnotations = {
        key: value
        for key, value in annotations.items()
        if key != SPEC_HASH_ANNOTATION_KEY
    }
    strippedMetadata = dict(metadata)
    if strippedAnnotations:
        strippedMetadata["annotations"] = strippedAnnotations
    else:
        strippedMetadata.pop("annotations", None)
    stripped = dict(canonical)
    stripped["metadata"] = strippedMetadata
    return stripped


def serializeCanonically(resource: Any) -> str:
    """Render the canonical JSON form whose SHA-256 is the spec hash."""
    canonical = _stripSpecHashAnnotation(canonicalizeResource(resource))
    return json.dumps(canonical, sort_keys=True, separators=(",", ":"))


def computeCanonicalSpecHash(resource: Any) -> str:
    """Hex SHA-256 of the canonical form.

    Name equality alone is not identity: a truncated name could in principle be
    reached by two different intended specs, so the hash is what closes the gap
    and what a 409 is resolved against.
    """
    payload = serializeCanonically(resource).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def extractSpecHashAnnotation(resource: Any) -> str:
    """Read the spec-hash annotation off a resource, tolerating absence.

    A resource with no metadata, no annotations, or no such annotation yields the
    empty string rather than raising: an object missing the annotation is a real
    observation the conflict path must classify, not a programming error.
    """
    metadata = getattr(resource, "metadata", None)
    annotations = getattr(metadata, "annotations", None)
    if not isinstance(annotations, Mapping):
        return ""
    value = annotations.get(SPEC_HASH_ANNOTATION_KEY, "")
    return value if isinstance(value, str) else ""


def extractIdentityLabels(resource: Any) -> dict[str, str]:
    """Read the identity label subset off a resource, tolerating absence."""
    metadata = getattr(resource, "metadata", None)
    labels = getattr(metadata, "labels", None)
    if not isinstance(labels, Mapping):
        return {}
    identityKeys = (
        LABEL_APP_KEY,
        LABEL_JOB_ID_KEY,
        LABEL_EXECUTOR_ID_KEY,
        LABEL_OPERATOR_NAME_KEY,
        # Included so the 409 resolution covers the service identity: the same
        # job and executor relaunched under a different identity must fail
        # immutably rather than adopt the Deployment running as the old one.
        LABEL_IDENTITY_KEY,
    )
    return {key: labels[key] for key in identityKeys if key in labels}
