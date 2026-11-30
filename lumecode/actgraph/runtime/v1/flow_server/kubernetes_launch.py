"""Builds the Kubernetes launch payload and classifies its status.

There is one launch path now, and three of its properties are owned here. They
are stated as facts about the path rather than as contrasts with the CAS-backed
one, which is deleted along with the capability negotiation that used to choose
between them (executor design §14.2, §14.3):

1. **Nothing is packaged or uploaded.** The backend renders a typed workload, so
   there is no reference to resolve and no payload to upload. This module holds
   the only payload builder there is; nothing selects it.
2. **The sidecar runs inside the cluster, but not in the control namespace.**
   Its OpNet targets must therefore resolve to in-cluster Service DNS on *every*
   provider, **qualified with the control namespace**: operator Pods run in
   `<control>-operators` while the Services live in the control namespace, and a
   bare Service name resolves only inside its own namespace. See
   `resolveInClusterOpNetTarget` for why this is a correctness requirement and
   not an optimization.
3. **The retry decision differs per cause.** A Pod pending on scheduling should
   keep waiting; a Pod pending on an image pull should fail after a bound; a
   restart loop should be reported rather than retried; a terminal container
   failure should not be retried at all. `classifyKubernetesWorkloadStatus`
   turns the backend-neutral status detail into exactly one of those actions.

Identity values -- the UDS target, the container names, the label keys -- are
imported from the Kubernetes executor's identity module rather than restated
here. Restating them is how the workload Flow Server builds and the object
Executor Control renders come to disagree while both pass their own tests.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Mapping, Sequence

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes import workload_status
from lumecode.actgraph.runtime.v1.operator import init_args as operator_init_args

# --- In-cluster OpNet Service DNS -------------------------------------------
# Re-exported, not restated. The values are decided in `kubernetes_identity`
# because the cluster manifest builder renders the Services and the operator
# NetworkPolicy from the same constants; a local copy here is exactly how the
# policy and the launch path come to disagree about one address while both keep
# passing their own tests.
IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST = (
    kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST
)
IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT = (
    kubernetes_identity.OPNET_CONTROLLER_SERVICE_PORT
)
IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_HOST = (
    kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST
)
IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_PORT = (
    kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_PORT
)

# --- Cluster-controlled configuration keys ----------------------------------
# Re-exported, not restated, for the same reason the Service constants above are.
# The sidecar image, the runtime class, and both containers' resource settings are
# cluster-level settings rather than per-job inputs, so they are read from cluster
# configuration at launch time -- and *written* by the cluster manifest builder,
# which exports them from a materialized cluster. A key this module spelled
# differently from the renderer would fail every Kubernetes job with
# FAILED_PRECONDITION while both sides kept passing their own tests.
SIDECAR_IMAGE_CONFIG_KEY = kubernetes_identity.SIDECAR_IMAGE_CONFIG_KEY
RUNTIME_CLASS_CONFIG_KEY = kubernetes_identity.RUNTIME_CLASS_CONFIG_KEY
OPERATOR_CPU_REQUEST_CONFIG_KEY = kubernetes_identity.OPERATOR_CPU_REQUEST_CONFIG_KEY
OPERATOR_MEMORY_REQUEST_CONFIG_KEY = (
    kubernetes_identity.OPERATOR_MEMORY_REQUEST_CONFIG_KEY
)
OPERATOR_CPU_LIMIT_CONFIG_KEY = kubernetes_identity.OPERATOR_CPU_LIMIT_CONFIG_KEY
OPERATOR_MEMORY_LIMIT_CONFIG_KEY = kubernetes_identity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY
SIDECAR_CPU_REQUEST_CONFIG_KEY = kubernetes_identity.SIDECAR_CPU_REQUEST_CONFIG_KEY
SIDECAR_MEMORY_REQUEST_CONFIG_KEY = (
    kubernetes_identity.SIDECAR_MEMORY_REQUEST_CONFIG_KEY
)
SIDECAR_CPU_LIMIT_CONFIG_KEY = kubernetes_identity.SIDECAR_CPU_LIMIT_CONFIG_KEY
SIDECAR_MEMORY_LIMIT_CONFIG_KEY = kubernetes_identity.SIDECAR_MEMORY_LIMIT_CONFIG_KEY
SIDECAR_VLOG_LEVEL_CONFIG_KEY = kubernetes_identity.SIDECAR_VLOG_LEVEL_CONFIG_KEY
SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY = (
    kubernetes_identity.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY
)
CONTROL_NAMESPACE_CONFIG_KEY = kubernetes_identity.CONTROL_NAMESPACE_CONFIG_KEY
OPERATOR_NODE_CLASS_CONFIG_KEY = kubernetes_identity.OPERATOR_NODE_CLASS_CONFIG_KEY
IDENTITY_ANTI_AFFINITY_CONFIG_KEY = (
    kubernetes_identity.IDENTITY_ANTI_AFFINITY_CONFIG_KEY
)

# --- Sidecar flags ----------------------------------------------------------
_SIDECAR_FLAG_BIND = "--braft_opnet_sidecar_bind"
_SIDECAR_FLAG_NODE_ID = "--braft_opnet_sidecar_node_id"
_SIDECAR_FLAG_JOB_ID = "--braft_opnet_sidecar_job_id"
_SIDECAR_FLAG_NODE_CONTROL_TARGET = "--braft_opnet_sidecar_node_control_target"
_SIDECAR_FLAG_DATA_PLANE_TARGET = "--braft_opnet_sidecar_data_plane_target"
_SIDECAR_FLAG_OPNET_CONTROLLER_TARGET = "--braft_opnet_sidecar_opnet_controller_target"
_SIDECAR_FLAG_OPNET_PORTS = "--braft_opnet_sidecar_opnet_ports"
# The cluster's redelivery lease, which the sidecar checks its data-plane retry
# budget against at startup.
_SIDECAR_FLAG_DELIVERY_LEASE_MS = "--braft_opnet_sidecar_delivery_lease_ms"
# The gflags verbosity flag `initLumesof` reads. Deliberately the short `-v`
# form, because that is the name gflags registers; there is no environment
# variable equivalent, which is why this is argv at all.
_SIDECAR_FLAG_VLOG_LEVEL = "-v"
# The stream client's reconnect attempt deadline (opnet_substrate_node_stream_
# client.cc), set from the cluster shape.
_SIDECAR_FLAG_RECONNECT_ATTEMPT_DEADLINE_MS = (
    "--opnet_substrate_stream_reconnect_attempt_deadline_ms"
)
# The sidecar refuses a shorter deadline at startup
# (OpNetSubstrateNodeStreamClientRetryPolicy::kMinAttemptDeadline).
MIN_SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS = 500

# --- Operator flags ---------------------------------------------------------
# The only Lumeflow initialization argument the operator process needs: where its
# sidecar serves the operator API. It is appended to the image's own ENTRYPOINT
# as argv, never as a command override.
_OPERATOR_FLAG_SIDECAR_URI = "--sidecar-uri"

# --- Operator environment ---------------------------------------------------
# Parity with the Docker path, where the sidecar injects these two into the
# operator container before launching it. In Kubernetes the sidecar launches
# nothing, so Flow Server puts them on the container spec directly.
OPERATOR_CONNECT_MAX_ATTEMPTS_ENV = "LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS"
OPERATOR_CONNECT_BACKOFF_MS_ENV = "LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS"
# The substrate's redelivery lease, which the operator SDK renews every held
# delivery within (`lease_keeper.py`): the cluster's one value, from the
# runtime ConfigMap through Flow Server's `--operator-delivery-lease-ms`.
OPERATOR_DELIVERY_LEASE_MS_ENV = "LUMEFLOW_OPERATOR_DELIVERY_LEASE_MS"


#: The `lumeflow-identity` label value operator Pods carry while no Security
#: Controller is configured, and the ServiceAccount and namespace they run
#: under. This is the pre-workload-identity posture: one operator namespace
#: derived from the control namespace, one unprivileged ServiceAccount in it,
#: rendered by the cluster manifest builder.
#:
#: The hash slot is a literal rather than a digest of anything because there is
#: no service principal here to digest -- nothing admitted this job and nothing
#: minted an identity for it. `legacy` is a legal label value and says exactly
#: that when it shows up on a Pod, which an empty string would not: an empty
#: value would render a Pod carrying an identity label that claims nothing, and
#: the backend's placement rule refuses a partially filled placement precisely
#: so that "no identity" cannot be spelled two ways.
LEGACY_OPERATOR_IDENTITY_HASH = "legacy"


def buildLegacyIdentityPlacement(controlNamespace: str) -> tuple[str, str, str]:
    """Namespace, ServiceAccount and identity hash for an unadmitted operator.

    The placement Flow Server sends while no Security Controller is configured.
    It is the operator namespace the cluster manifest builder renders, under the
    ServiceAccount it creates there, both named through `kubernetes_identity`
    rather than restated: a Pod created in a namespace the builder did not
    render has no RBAC and no NetworkPolicy applied to it, and nothing reports
    that.

    The legacy path reads exactly one cluster configuration key,
    `cluster.control_namespace`, and reads it *optionally*. It is the only input
    a legacy placement has -- `OPERATOR_SERVICE_ACCOUNT_NAME` and
    `LEGACY_OPERATOR_IDENTITY_HASH` are constants -- and there is no default for
    it, because the operator namespace is derived from the control namespace and
    a namespace this function invented would be one nothing renders.

    Absent, this returns the empty placement rather than failing, and the
    workload states none: the deployments that do not export the key are the
    ones with no Kubernetes under them at all -- the standalone graph test
    driver, the local demo, a self-hosted local executor -- where the backend
    ignores `kubernetes_placement` wholesale (Kubernetes operator execution
    design §5, item 3) and there is no namespace for a Pod to be created in. A
    launch there must not fail over a value that has no meaning on one machine,
    which is the same reason `buildOperatorWorkload` skips
    `validateControlNamespace` when the sidecar is not in the cluster.

    Absent on a *Kubernetes* launch this is not the failure that gets reported:
    `KubernetesLaunchSettings.validateControlNamespace`, which
    `buildOperatorWorkload` runs for every in-cluster launch, already fails that
    one as retryable UNAVAILABLE before any Pod is placed. So an empty placement
    can only reach the executor from a backend that discards it.
    """
    normalized = (controlNamespace or "").strip()
    if not normalized:
        return ("", "", "")
    return (
        kubernetes_identity.buildOperatorNamespace(normalized),
        kubernetes_identity.OPERATOR_SERVICE_ACCOUNT_NAME,
        LEGACY_OPERATOR_IDENTITY_HASH,
    )


class KubernetesLaunchConfigurationError(ValueError):
    """A Kubernetes launch is missing a required cluster setting.

    Raised before any RPC. Guessing an image or a resource limit would either
    start the wrong sidecar or admit an unbounded operator onto a fixed pool, so
    the missing key is named instead.
    """


class KubernetesLaunchUnavailableError(RuntimeError):
    """A Kubernetes launch is missing a cluster setting whose absence is transient.

    Deliberately a different type from `KubernetesLaunchConfigurationError`,
    because the two map to different gRPC statuses and therefore to different
    job outcomes: a configuration error is permanent and fails the job, while
    this one is retryable and leaves the job startable.

    The distinction is not cosmetic. `executor.kubernetes.sidecar_image` and the
    operator resource keys are *authored* settings -- a cluster whose operator
    never set them will never grow them, so retrying is pointless and failing
    the job naming the key is the useful answer. `cluster.control_namespace` is
    not authored: the cluster manifest builder exports it unconditionally from
    whatever namespace the cluster was materialized into. Its absence therefore
    means the export has not reached this Flow Server yet -- a config snapshot
    from before this key existed, or a cluster mid-re-materialization -- which is
    a condition the next launch may well not see. Permanently failing every job
    submitted during that window would be the wrong call.
    """


def resolveInClusterOpNetTarget(
    configuredTarget: str,
    *,
    serviceHost: str,
    servicePort: int,
    controlNamespace: str,
) -> str:
    """Rewrite a configured OpNet target onto in-cluster Service DNS.

    The scheme is preserved -- a TLS cluster stays TLS -- and only the authority
    is replaced. Every provider publishes the namespace-qualified in-cluster
    Service as the operator target, so on a correctly configured cluster this
    re-qualifies a target that is already qualified. It stays because it pins
    the sidecar to the in-cluster Service irrespective of configuration: a
    sidecar whose dial leaves the cluster, or lands on an address inside the
    private ranges the operator NetworkPolicy excludes, is silently dropped, and
    since the OpNet heartbeat is the readiness authority the symptom is a job
    that hangs at readiness with nothing in Pod status naming the cause.

    `controlNamespace` is the namespace the OpNet **Services** live in, and the
    rendered host is qualified with it. That qualification is not a nicety: the
    Pod that dials this target runs in the *operator* namespace
    (`<control>-operators`), and a bare Service name resolves only inside its own
    namespace, so the unqualified form is NXDOMAIN from where the sidecar runs.
    The value is threaded in from cluster configuration rather than discovered
    locally. Flow Server does run in the control namespace, so it could in
    principle read the namespace off its own mounted ServiceAccount -- but that
    ties the launch path to being in-cluster with a mounted token, which is not
    true of a Flow Server run outside the cluster against a materialized one.
    Configuration is the same source the rest of the launch settings come from.
    """
    normalized = (configuredTarget or "").strip()
    if not normalized:
        raise KubernetesLaunchConfigurationError(
            "an OpNet target must be configured before a Kubernetes launch."
        )
    normalizedNamespace = (controlNamespace or "").strip()
    if not normalizedNamespace:
        raise KubernetesLaunchUnavailableError(
            f"{CONTROL_NAMESPACE_CONFIG_KEY} must be known before a Kubernetes "
            f"launch: an OpNet Service name that is not namespace-qualified does "
            f"not resolve from the operator namespace."
        )
    parsed = NetTarget.parseTarget(normalized)
    return kubernetes_identity.buildInClusterTarget(
        scheme="tls" if parsed.isTls() else "tcp",
        host=serviceHost,
        port=servicePort,
        namespace=normalizedNamespace,
    )


def requireConfiguredOpNetTarget(configuredTarget: str, *, label: str) -> str:
    """Pass a configured OpNet target through, requiring only that it exists.

    The out-of-cluster counterpart of `resolveInClusterOpNetTarget`. It
    deliberately validates and returns rather than rewriting: for a sidecar
    running beside the control plane on one machine, the configured value is
    already the only reachable address, and it is frequently a unix socket that
    no Service name could stand in for.
    """
    normalized = (configuredTarget or "").strip()
    if not normalized:
        raise KubernetesLaunchConfigurationError(
            f"the {label} OpNet target must be configured before a launch."
        )
    # Parsed for its side effect: a target this does not accept would fail inside
    # the sidecar's flag validation instead, minutes later and less legibly.
    NetTarget.parseTarget(normalized)
    return normalized


def parseSidecarVlogLevel(configuredValue: str) -> int:
    """Parse the cluster's sidecar verbosity setting into a level, or 0 for unset.

    Absent and `0` are the same answer -- no `-v` flag at all -- so that the
    default path renders exactly the argv it renders today. A malformed or
    negative value is a configuration error rather than a silent 0: a cluster
    that meant to turn tracing on and typoed the value would otherwise debug a
    silent sidecar twice.
    """
    normalized = (configuredValue or "").strip()
    if not normalized:
        return 0
    try:
        level = int(normalized)
    except ValueError as exc:
        raise KubernetesLaunchConfigurationError(
            f"{SIDECAR_VLOG_LEVEL_CONFIG_KEY} must be a non-negative integer, "
            f"got {configuredValue!r}."
        ) from exc
    if level < 0:
        raise KubernetesLaunchConfigurationError(
            f"{SIDECAR_VLOG_LEVEL_CONFIG_KEY} must be a non-negative integer, "
            f"got {configuredValue!r}."
        )
    return level


def parseSidecarReconnectAttemptDeadlineMs(configuredValue: str) -> int:
    """Parse the cluster's sidecar reconnect attempt deadline, or 0 for unset.

    Unset renders no flag, so the sidecar keeps its built-in default. A
    malformed value, or one under the sidecar's minimum, is a configuration
    error here rather than a sidecar that refuses to start in every Pod.
    """
    normalized = (configuredValue or "").strip()
    if not normalized:
        return 0
    try:
        deadlineMs = int(normalized)
    except ValueError as exc:
        raise KubernetesLaunchConfigurationError(
            f"{SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY} must be an integer "
            f"number of milliseconds, got {configuredValue!r}."
        ) from exc
    if deadlineMs < MIN_SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS:
        raise KubernetesLaunchConfigurationError(
            f"{SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY} must be at least "
            f"{MIN_SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS} ms, got {configuredValue!r}."
        )
    return deadlineMs


def parseOperatorNodeClass(configuredValue: str) -> str:
    """Parse `executor.kubernetes.operator_node_class`.

    `operator` is the one class, and every provider exports it (cluster shapes
    design section 8): every operator Pod is placed by the operator class. Any
    other value is refused rather than passed through: a class no node carries
    leaves every operator Pod Pending with nothing naming the key. Flow Server
    refuses an absent value before it gets here, as retryable
    (`KubernetesLaunchSettings.validateOperatorNodeClassPresent`).
    """
    normalized = (configuredValue or "").strip()
    if normalized == kubernetes_identity.OPERATOR_NODE_CLASS_OPERATOR:
        return normalized
    raise KubernetesLaunchConfigurationError(
        f"{OPERATOR_NODE_CLASS_CONFIG_KEY} must be "
        f"{kubernetes_identity.OPERATOR_NODE_CLASS_OPERATOR!r}; got "
        f"{configuredValue!r}."
    )


def parseIdentityAntiAffinity(configuredValue: str) -> bool:
    """Parse `executor.kubernetes.identity_anti_affinity`.

    `true` or `false`. A malformed value is refused rather than read as off,
    because off on a cluster that meant on is a node shared across identities
    with nothing reporting it. Flow Server refuses an absent value before it
    gets here (`KubernetesLaunchSettings.validateIdentityAntiAffinityPresent`),
    so only an explicit `false` turns the term off on a cluster; empty reads as
    off only for settings a caller constructs directly, with no cluster
    configuration behind them.
    """
    normalized = (configuredValue or "").strip().lower()
    if normalized == kubernetes_identity.IDENTITY_ANTI_AFFINITY_ON:
        return True
    if normalized in ("", kubernetes_identity.IDENTITY_ANTI_AFFINITY_OFF):
        return False
    raise KubernetesLaunchConfigurationError(
        f"{IDENTITY_ANTI_AFFINITY_CONFIG_KEY} must be "
        f"{kubernetes_identity.IDENTITY_ANTI_AFFINITY_ON!r} or "
        f"{kubernetes_identity.IDENTITY_ANTI_AFFINITY_OFF!r}; got "
        f"{configuredValue!r}."
    )


@dataclass(frozen=True)
class ContainerResourceSettings:
    """Requests and limits for one container, as cluster configuration."""

    cpuRequest: str = ""
    memoryRequest: str = ""
    cpuLimit: str = ""
    memoryLimit: str = ""

    def isEmpty(self) -> bool:
        return not any(
            (
                self.cpuRequest.strip(),
                self.memoryRequest.strip(),
                self.cpuLimit.strip(),
                self.memoryLimit.strip(),
            )
        )

    def toProto(self) -> executor_control_service_pb2.ContainerResources:
        return executor_control_service_pb2.ContainerResources(
            cpu_request=self.cpuRequest.strip(),
            memory_request=self.memoryRequest.strip(),
            cpu_limit=self.cpuLimit.strip(),
            memory_limit=self.memoryLimit.strip(),
        )


@dataclass(frozen=True)
class KubernetesLaunchSettings:
    """The cluster-controlled inputs to a Kubernetes operator launch.

    The sidecar image is digest-pinned and cluster-controlled rather than a
    per-job input, and operator resources are required cluster settings with no
    implicit default. Sidecar resources may be left unset, in which case the
    backend applies the design's documented defaults; forwarding an empty
    message rather than restating those defaults keeps one owner for them.

    `controlNamespace` is the namespace the cluster's OpNet Services live in. It
    is checked by `validateControlNamespace` rather than by `validate`, because
    its absence is retryable and every other missing value here is permanent --
    see `KubernetesLaunchUnavailableError`.
    """

    sidecarImage: str
    controlNamespace: str
    operatorResources: ContainerResourceSettings
    sidecarResources: ContainerResourceSettings = field(
        default_factory=ContainerResourceSettings
    )
    runtimeClass: str = ""
    #: Whether the sidecar will run *inside* the cluster, and therefore whether
    #: its OpNet targets must be rewritten onto in-cluster Service DNS.
    #:
    #: True for every real cluster, and the reason the rewrite exists at all: a
    #: sidecar in the operator namespace cannot reach a NodePort on the node IP
    #: or an internal load balancer, so the configured value is discarded and the
    #: Service name substituted.
    #:
    #: False for the local development backend, where the sidecar is a subprocess
    #: on the same machine as the OpNet controller and the substrate, and the
    #: configured targets are already the only reachable ones -- frequently unix
    #: sockets, which no Service name can stand in for. Rewriting them there
    #: would point the sidecar at a DNS name that does not resolve, and because
    #: the OpNet heartbeat is the readiness authority the symptom would be a job
    #: that hangs at readiness with nothing naming the cause.
    inClusterOpNetTargets: bool = True
    #: The raw `executor.kubernetes.sidecar_vlog_level` value, held unparsed so
    #: that a malformed one is reported by `validate` alongside every other
    #: configuration error rather than as a stray `ValueError` from the config
    #: read. `resolveSidecarVlogLevel` is the single parse.
    sidecarVlogLevel: str = ""
    #: The raw `executor.kubernetes.sidecar_reconnect_attempt_deadline_ms`,
    #: held unparsed for the same reason as `sidecarVlogLevel`.
    sidecarReconnectAttemptDeadlineMs: str = ""
    #: Provider placement (operator execution design §14.4), held raw for the
    #: same reason as `sidecarVlogLevel`: `validate` reports a malformed value
    #: with every other configuration error. The raw
    #: `executor.kubernetes.operator_node_class`, which every provider exports
    #: as `operator`.
    operatorNodeClass: str = ""
    #: The raw `executor.kubernetes.identity_anti_affinity`.
    identityAntiAffinity: str = ""

    def resolveSidecarVlogLevel(self) -> int:
        return parseSidecarVlogLevel(self.sidecarVlogLevel)

    def resolveSidecarReconnectAttemptDeadlineMs(self) -> int:
        return parseSidecarReconnectAttemptDeadlineMs(
            self.sidecarReconnectAttemptDeadlineMs
        )

    def resolveOperatorNodeClass(self) -> str:
        return parseOperatorNodeClass(self.operatorNodeClass)

    def resolveIdentityAntiAffinity(self) -> bool:
        return parseIdentityAntiAffinity(self.identityAntiAffinity)

    def validateControlNamespace(self) -> None:
        """Require the control namespace, as a *retryable* failure.

        Kept out of `validate` on purpose. `validate`'s failures are permanent
        and fail the job; this one must leave the job startable, because the key
        is exported by the cluster manifest builder rather than authored, so its
        absence means the export has not arrived yet.
        """
        if not self.controlNamespace.strip():
            raise KubernetesLaunchUnavailableError(
                f"{CONTROL_NAMESPACE_CONFIG_KEY} is not available from cluster "
                f"configuration; the sidecar's OpNet Service names cannot be "
                f"namespace-qualified and a bare name does not resolve from the "
                f"operator namespace."
            )

    def validateOperatorNodeClassPresent(self) -> None:
        """Require `operator_node_class`, as a *retryable* failure.

        Every provider's deploy exports `operator`, so on a cluster an absent
        value is a snapshot from before the key reached the config service, as
        for the control namespace; failing the job permanently over it would be
        wrong.
        """
        if not self.operatorNodeClass.strip():
            raise KubernetesLaunchUnavailableError(
                f"{OPERATOR_NODE_CLASS_CONFIG_KEY} is not available from cluster "
                f"configuration; every operator Pod is placed by the "
                f"{kubernetes_identity.OPERATOR_NODE_CLASS_OPERATOR!r} class it names."
            )

    def validateIdentityAntiAffinityPresent(self) -> None:
        """Require `identity_anti_affinity`, as a *retryable* failure.

        Every provider's deploy exports the key (`true` or `false`), so on a
        cluster its absence -- or a value the config reader could not read as a
        string -- is a snapshot from before the key existed, exactly as for the
        control namespace. Reading that as off would launch every operator
        without the identity anti-affinity until the process restarted.
        """
        if not self.identityAntiAffinity.strip():
            raise KubernetesLaunchUnavailableError(
                f"{IDENTITY_ANTI_AFFINITY_CONFIG_KEY} is not available from cluster "
                f"configuration; only an explicit "
                f"{kubernetes_identity.IDENTITY_ANTI_AFFINITY_OFF!r} turns the "
                f"identity anti-affinity off."
            )

    def validate(self) -> None:
        if not self.sidecarImage.strip():
            raise KubernetesLaunchConfigurationError(
                f"{SIDECAR_IMAGE_CONFIG_KEY} must be configured for a Kubernetes launch."
            )
        missing = [
            configKey
            for configKey, value in (
                (OPERATOR_CPU_REQUEST_CONFIG_KEY, self.operatorResources.cpuRequest),
                (OPERATOR_MEMORY_REQUEST_CONFIG_KEY, self.operatorResources.memoryRequest),
                (OPERATOR_CPU_LIMIT_CONFIG_KEY, self.operatorResources.cpuLimit),
                (OPERATOR_MEMORY_LIMIT_CONFIG_KEY, self.operatorResources.memoryLimit),
            )
            if not value.strip()
        ]
        if missing:
            raise KubernetesLaunchConfigurationError(
                "operator resources are required cluster settings with no implicit "
                f"default; missing: {', '.join(missing)}"
            )
        # Optional, so absence is fine; a *malformed* value is not. Parsed here so
        # a typo in the verbosity key is reported as a named configuration error
        # instead of quietly rendering no `-v` flag, which is indistinguishable
        # from having never set it.
        self.resolveSidecarVlogLevel()
        self.resolveSidecarReconnectAttemptDeadlineMs()
        # Absent is `validateOperatorNodeClassPresent`'s retryable refusal; a
        # value present and wrong is permanent, like every other here.
        if self.operatorNodeClass.strip():
            self.resolveOperatorNodeClass()
        self.resolveIdentityAntiAffinity()


def buildSidecarArgv(
    *,
    nodeId: str,
    sidecarJobId: str,
    opnetControllerTarget: str,
    nodeControlTarget: str,
    dataPlaneTarget: str,
    opnetPortSpecs: Sequence[str],
    socketTarget: str = kubernetes_identity.OPNET_SOCKET_TARGET,
    vlogLevel: int = 0,
    deliveryLeaseMs: int | None = None,
    reconnectAttemptDeadlineMs: int = 0,
) -> list[str]:
    """Argv for the sidecar container.

    No Docker image, name, command, or args: the sidecar supervises nothing, and
    configuring a Docker image is a startup error in it rather than a silently
    ignored field. The kubelet -- or, on the local backend, the container runtime
    -- owns the operator's lifetime.

    `socketTarget` is a parameter rather than the constant it defaults to, so a
    backend that binds the socket somewhere else can render the same argv. The
    local development backend is that caller: it rewrites only this one flag,
    onto a host path, and bind-mounts the directory back at the contract path so
    the *operator* still sees the constant. Kubernetes callers pass nothing and
    get the constant.

    `vlogLevel` is opt-in debugging verbosity. At 0 -- which is what an unset
    cluster key yields -- **no** `-v` flag is appended at all, rather than
    `-v=0`: `initLumesof` only honors the flag when gflags reports it as
    non-default, so appending `-v=0` would be a no-op that nevertheless changed
    the argv of every operator Pod in every cluster. Leaving the flag off keeps
    the default rendering byte-identical.

    `reconnectAttemptDeadlineMs` is the cluster shape's reconnect attempt
    deadline. 0 (a shape without one) appends no flag, leaving the sidecar's
    built-in default.
    """
    if int(vlogLevel) < 0:
        raise KubernetesLaunchConfigurationError(
            f"{SIDECAR_VLOG_LEVEL_CONFIG_KEY} must be a non-negative integer, "
            f"got {vlogLevel!r}."
        )
    argv = [
        f"{_SIDECAR_FLAG_BIND}={socketTarget}",
        f"{_SIDECAR_FLAG_NODE_ID}={nodeId}",
        f"{_SIDECAR_FLAG_JOB_ID}={sidecarJobId}",
        f"{_SIDECAR_FLAG_NODE_CONTROL_TARGET}={nodeControlTarget}",
        f"{_SIDECAR_FLAG_DATA_PLANE_TARGET}={dataPlaneTarget}",
        f"{_SIDECAR_FLAG_OPNET_CONTROLLER_TARGET}={opnetControllerTarget}",
        f"{_SIDECAR_FLAG_OPNET_PORTS}={';'.join(opnetPortSpecs)}",
    ]
    if deliveryLeaseMs is not None:
        argv.append(f"{_SIDECAR_FLAG_DELIVERY_LEASE_MS}={int(deliveryLeaseMs)}")
    if int(vlogLevel) > 0:
        argv.append(f"{_SIDECAR_FLAG_VLOG_LEVEL}={int(vlogLevel)}")
    if int(reconnectAttemptDeadlineMs) > 0:
        argv.append(
            f"{_SIDECAR_FLAG_RECONNECT_ATTEMPT_DEADLINE_MS}="
            f"{int(reconnectAttemptDeadlineMs)}"
        )
    return argv


def buildOperatorArgv(
    *,
    socketTarget: str = kubernetes_identity.OPNET_SOCKET_TARGET,
    initArgs: Mapping[str, str] | None = None,
) -> list[str]:
    """Argv appended to the operator image's own ENTRYPOINT.

    `args`, never `command`: the customer image's ENTRYPOINT is preserved and the
    Lumeflow initialization arguments are appended to it. Overriding `command`
    would replace whatever the image actually runs, which for an arbitrary
    operator image is unknowable.

    `initArgs` are the DAG operator's authored (and possibly submit-time
    overridden) initialization arguments, expanded into the `--key value` tokens
    `Operator.runMain` parses. They are rendered **here**, by Flow Server, and not
    handed to the sidecar to expand: the sidecar launches nothing on this path, so
    there is no later step that could expand them. They go after `--sidecar-uri`
    because argparse is last-wins and `init_args` validation reserves that flag
    precisely so an init arg cannot redirect the operator's sidecar connection.

    `socketTarget` is a parameter for symmetry with `buildSidecarArgv`, but the
    symmetry is where it ends: every backend is expected to pass the constant,
    because the whole point of the local backend's bind mount is that the
    operator's own view of the socket is identical to a Pod's. A caller that
    passed something else here would be building an operator that resolves a path
    no Pod provides.

    **Init args are emitted in sorted key order, and the sort is load-bearing
    rather than cosmetic.** `initArgs` arrives as a protobuf `map` field, whose
    Python iteration order is unspecified. This argv becomes the operator
    container's `args` in the rendered Deployment, and the Deployment is what
    `computeCanonicalSpecHash` hashes -- JSON with `sort_keys=True`, which
    canonicalizes mappings but preserves list order. An unsorted argv therefore
    lets the same DAG operator hash two different ways in two processes, or in
    one process across a restart, and §7.5's identity check would read that as a
    divergent spec: a 409 resolved against a mismatched hash is
    `KubernetesSpecConflictError`, which the design makes terminal. Sorting is
    safe because `Operator.runMain` parses these with argparse, which is
    order-insensitive across distinct flags, and map keys are distinct by
    construction. `_buildEnv` sorts the container environment for the same
    reason; this is the argv half of that rule.
    """
    argv = [f"{_OPERATOR_FLAG_SIDECAR_URI}={socketTarget}"]
    resolvedInitArgs = initArgs or {}
    for key in sorted(resolvedInitArgs):
        value = resolvedInitArgs[key]
        # Validated rather than trusted: the reserved-flag rule is what keeps an
        # authored key from shadowing `--sidecar-uri` or `--help`, and a workload
        # is the last place it can still be caught before the operator's argparse
        # sees it.
        argv.extend([operator_init_args.validateInitArgKey(key), str(value)])
    return argv


def buildSidecarEnv(
    *,
    operatorName: str,
    logLevel: str = "",
    otelServiceNameEnv: str,
    logLevelEnv: str,
    extraEnv: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Environment for the sidecar container.

    Deliberately carries no logs-file path and no Docker log-driver or fluentd
    settings. In Kubernetes the sidecar logs to stdout/stderr and the platform
    collects it; there is no Docker container for a log driver to configure, so
    reproducing the fluentd hop would add a failure mode with no benefit.

    No OTLP endpoint either, and so no control namespace to qualify one against:
    the sidecar writes its logs to stderr and the node's log agent collects them,
    which leaves no collector Service to name and no namespace boundary to cross.
    The service name is still set -- the sidecar's own JSON sink reads it for the
    `service.name` field, so dropping it would leave every sidecar line
    anonymous.
    """
    env: dict[str, str] = {}
    normalizedOperatorName = (operatorName or "").strip()
    if normalizedOperatorName:
        env[otelServiceNameEnv] = f"braft-opnet-sidecar.{normalizedOperatorName}"
    else:
        env[otelServiceNameEnv] = "braft-opnet-sidecar"
    if logLevel.strip():
        env[logLevelEnv] = logLevel.strip()
    for key, value in (extraEnv or {}).items():
        env[key] = value
    return env


def buildOperatorEnv(
    *,
    operatorConnectMaxAttempts: int,
    operatorConnectBackoffMs: int,
    deliveryLeaseMs: int,
) -> dict[str, str]:
    """Environment for the operator container.

    The two connect settings the Docker path injects, and the delivery lease
    the operator SDK renews held deliveries within. Nothing else is added
    speculatively: the operator image is customer-supplied, and an environment
    variable it does not read is indistinguishable from one it misreads.
    """
    return {
        OPERATOR_CONNECT_MAX_ATTEMPTS_ENV: str(int(operatorConnectMaxAttempts)),
        OPERATOR_CONNECT_BACKOFF_MS_ENV: str(int(operatorConnectBackoffMs)),
        OPERATOR_DELIVERY_LEASE_MS_ENV: str(int(deliveryLeaseMs)),
    }


def buildOperatorClassSchedulingIdentity() -> (
    executor_control_service_pb2.WorkloadSchedulingIdentity
):
    """The operator class's selector and toleration (cluster shapes design §6.3).

    Every operator node carries the class label and taint, so the Pod lands on
    an operator node and never on the untainted control pool. One function
    rather than two inline literals, because the selector and the toleration
    have to agree on both the key and the value: a Pod selecting a class it
    does not tolerate never schedules onto a tainted node, and a Pod tolerating
    a class it does not select is free to land anywhere.
    """
    return executor_control_service_pb2.WorkloadSchedulingIdentity(
        node_selector={
            kubernetes_identity.OPERATOR_NODE_CLASS_LABEL_KEY: (
                kubernetes_identity.OPERATOR_NODE_CLASS_OPERATOR
            ),
        },
        toleration=executor_control_service_pb2.SchedulingToleration(
            key=kubernetes_identity.OPERATOR_NODE_CLASS_LABEL_KEY,
            value=kubernetes_identity.OPERATOR_NODE_CLASS_OPERATOR,
            effect=kubernetes_identity.OPERATOR_NODE_CLASS_TAINT_EFFECT,
        ),
    )


def buildOperatorWorkload(
    *,
    jobId: str,
    executorId: str,
    nodeId: str,
    sidecarJobId: str,
    operatorName: str,
    operatorImage: str,
    loggingAppId: str,
    opnetPortSpecs: Sequence[str],
    configuredOpnetControllerTarget: str,
    configuredNodeControlTarget: str,
    configuredDataPlaneTarget: str,
    settings: KubernetesLaunchSettings,
    sidecarEnv: Mapping[str, str],
    operatorEnv: Mapping[str, str],
    identityNamespace: str,
    identityServiceAccountName: str,
    identityHash: str,
    nodeBindToken: str,
    operatorInitArgs: Mapping[str, str] | None = None,
) -> executor_control_service_pb2.OperatorWorkload:
    """Build the typed workload from the persisted operator and cluster config.

    `kubernetes_placement.scheduling_identity` is always the operator class's
    selector and toleration (cluster shapes design section 6.3): every operator
    node, on every provider, carries the class label and taint, and the executor
    states no placement of its own, so a workload with no scheduling identity
    would render a Pod schedulable onto the control nodes. No pool is rendered:
    the pool placement is retired (cluster shapes design section 9).
    `settings.identityAntiAffinity` sets `require_identity_anti_affinity`, the
    other half of provider placement.

    `job_label_key`/`job_label_value` are left unset. Those the backend derives
    from the workload's own job id, and it *rejects* a restated job label that
    disagrees with it; restating a derivable value buys nothing and adds a way
    for the two sides to disagree. The placement above is not derivable -- only
    the flow server reads the cluster's provider placement -- which is why it
    is stated and the job label is not.

    `job_id` is the **flow** job id, the same value `Create` registered, because
    the backend rejects a workload whose job id disagrees with the registered
    one. The sidecar's own `--braft_opnet_sidecar_job_id` is the OpNet controller
    id, which is a different value; conflating the two would place the Pod in the
    wrong job's affinity and isolation group.

    The three identity placement fields say where the Pod is created, what
    ServiceAccount it runs as, and what its `lumeflow-identity` label carries.
    They are enforced here exactly as the Kubernetes backend enforces them --
    all three or none of them. A workload that filled some of them is refused:
    that shape is a caller that resolved an identity and then dropped part of
    the answer, and rendering it would put the Pod in one identity's namespace
    running as another identity's ServiceAccount.

    All three is what every Kubernetes launch sends, and the Kubernetes backend
    rejects a workload without them. With a Security Controller configured they
    come from `ResolveServiceAccount`, called immediately before the Launch the
    workload is built for: every operator Pod runs as a Lumesof workload
    identity, in that identity's namespace, under its ServiceAccount, labelled
    with its hash. With none configured they are the legacy operator namespace,
    which is the transitional posture design §8.3 describes.

    None of them is the local executor backend and nothing else. There is no
    Kubernetes under it, it discards `kubernetes_placement` wholesale, and
    `cluster.control_namespace` -- the only input the legacy placement has -- is
    not exported to it. Requiring the fields there would fail every standalone
    and demo launch over a value with no meaning on one machine, which is the
    same reason `validateControlNamespace` below is skipped for those launches.

    They are keyword-only and have no defaults on purpose -- a default would let
    a caller that had resolved nothing build a workload that looks complete, and
    the backend's rejection would then surface as a launch failure rather than
    as the missing call it is.

    `nodeBindToken` is the node's OpNet bind token (Kubernetes execution design
    §10.6, substrate design §16), from the OpNet manager. It goes into the
    workload's own `node_bind_token` field and nowhere else -- never either
    container's environment or argv; the executor backend delivers it to the
    sidecar alone and renders the flag naming the file. Required and without a
    default for the reason above. It is a secret: it is never put in a log line
    or an error message, here or by the caller.
    """
    normalizedIdentityNamespace = (identityNamespace or "").strip()
    normalizedIdentityServiceAccountName = (
        identityServiceAccountName or ""
    ).strip()
    normalizedIdentityHash = (identityHash or "").strip()
    identityPlacementFields = (
        ("identityNamespace", normalizedIdentityNamespace),
        ("identityServiceAccountName", normalizedIdentityServiceAccountName),
        ("identityHash", normalizedIdentityHash),
    )
    providedIdentityFields = [
        fieldName for fieldName, value in identityPlacementFields if value
    ]
    if providedIdentityFields:
        for fieldName, value in identityPlacementFields:
            if not value:
                raise KubernetesLaunchConfigurationError(
                    f"{fieldName} must be provided: identity placement is "
                    f"all-or-none, and this workload sets "
                    f"{', '.join(providedIdentityFields)}."
                )
    settings.validate()
    if settings.inClusterOpNetTargets:
        # Separate from `validate` because it is a retryable failure rather than a
        # permanent one. Checked here as well as at the config read so the builder
        # cannot emit a bare, unresolvable Service name under any caller.
        #
        # Skipped when the sidecar is not in the cluster: there is no namespace
        # to qualify with, and requiring one would fail every local launch over a
        # value that has no meaning on a single machine.
        settings.validateControlNamespace()
    normalizedJobId = (jobId or "").strip()
    if not normalizedJobId:
        raise KubernetesLaunchConfigurationError("job_id must be provided.")
    normalizedExecutorId = (executorId or "").strip()
    if not normalizedExecutorId:
        raise KubernetesLaunchConfigurationError("executor_id must be provided.")
    normalizedOperatorImage = (operatorImage or "").strip()
    if not normalizedOperatorImage:
        raise KubernetesLaunchConfigurationError(
            "the operator image must be recorded on the persisted DAG operator."
        )
    if not (nodeBindToken or "").strip():
        raise KubernetesLaunchConfigurationError(
            "node_bind_token must be provided: the sidecar needs the node's bind "
            "token to create its OpNet bindings."
        )
    if not list(opnetPortSpecs):
        raise KubernetesLaunchConfigurationError(
            "a Kubernetes operator workload requires at least one operator port."
        )

    controlNamespace = settings.controlNamespace.strip()
    if settings.inClusterOpNetTargets:
        opnetControllerTarget = resolveInClusterOpNetTarget(
            configuredOpnetControllerTarget,
            serviceHost=IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            servicePort=IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
            controlNamespace=controlNamespace,
        )
        nodeControlTarget = resolveInClusterOpNetTarget(
            configuredNodeControlTarget,
            serviceHost=IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_HOST,
            servicePort=IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_PORT,
            controlNamespace=controlNamespace,
        )
        dataPlaneTarget = resolveInClusterOpNetTarget(
            configuredDataPlaneTarget,
            serviceHost=IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_HOST,
            servicePort=IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_PORT,
            controlNamespace=controlNamespace,
        )
    else:
        opnetControllerTarget = requireConfiguredOpNetTarget(
            configuredOpnetControllerTarget,
            label="opnet controller",
        )
        nodeControlTarget = requireConfiguredOpNetTarget(
            configuredNodeControlTarget,
            label="node control",
        )
        dataPlaneTarget = requireConfiguredOpNetTarget(
            configuredDataPlaneTarget,
            label="data plane",
        )

    return executor_control_service_pb2.OperatorWorkload(
        operator_container=executor_control_service_pb2.WorkloadContainerSpec(
            image=normalizedOperatorImage,
            argv=buildOperatorArgv(initArgs=operatorInitArgs),
            env=dict(operatorEnv),
        ),
        sidecar_container=executor_control_service_pb2.WorkloadContainerSpec(
            image=settings.sidecarImage.strip(),
            argv=buildSidecarArgv(
                nodeId=nodeId,
                sidecarJobId=sidecarJobId,
                opnetControllerTarget=opnetControllerTarget,
                nodeControlTarget=nodeControlTarget,
                dataPlaneTarget=dataPlaneTarget,
                opnetPortSpecs=opnetPortSpecs,
                vlogLevel=settings.resolveSidecarVlogLevel(),
                # The lease Flow Server hands the operator, so the sidecar
                # checks its retry budget against the same value.
                deliveryLeaseMs=(
                    int(operatorEnv[OPERATOR_DELIVERY_LEASE_MS_ENV])
                    if OPERATOR_DELIVERY_LEASE_MS_ENV in operatorEnv
                    else None
                ),
                reconnectAttemptDeadlineMs=(
                    settings.resolveSidecarReconnectAttemptDeadlineMs()
                ),
            ),
            env=dict(sidecarEnv),
        ),
        runtime_identity=executor_control_service_pb2.OperatorRuntimeIdentity(
            operator_name=operatorName,
            instance_id=nodeId,
            logging_app_id=loggingAppId,
        ),
        job_id=normalizedJobId,
        executor_id=normalizedExecutorId,
        opnet_targets=executor_control_service_pb2.OpNetTargets(
            sidecar_bind_target=kubernetes_identity.OPNET_SOCKET_TARGET,
            opnet_controller_target=opnetControllerTarget,
            node_control_target=nodeControlTarget,
            data_plane_target=dataPlaneTarget,
        ),
        kubernetes_placement=executor_control_service_pb2.KubernetesPlacement(
            operator_resources=settings.operatorResources.toProto(),
            sidecar_resources=settings.sidecarResources.toProto(),
            runtime_class=settings.runtimeClass.strip(),
            scheduling_identity=buildOperatorClassSchedulingIdentity(),
            identity_namespace=normalizedIdentityNamespace,
            identity_service_account_name=normalizedIdentityServiceAccountName,
            identity_hash=normalizedIdentityHash,
            require_identity_anti_affinity=settings.resolveIdentityAntiAffinity(),
        ),
        node_bind_token=nodeBindToken,
    )


# --- Retry taxonomy ---------------------------------------------------------
# One action per observed cause. The names are the vocabulary the readiness loop
# and the startup-failure classifier both speak, so a new cause is added here
# rather than inferred at either call site.
ACTION_READY = "ready"
ACTION_WAIT = "wait"
ACTION_RETRY = "retry"
ACTION_FAIL = "fail"

#: `source` recorded on a failure that came from the Kubernetes workload detail.
#: `_classifyStartupFailure` keys its retry decision off the reason names below,
#: so they are constants rather than inline strings.
STATUS_SOURCE = "kubernetes_workload"

REASON_SCHEDULING_PENDING = "SCHEDULING_PENDING"
#: Running, but the containers have not passed their probes yet. Distinct from
#: scheduling pendency because the design requires the two to be
#: distinguishable, and because they are different waits: one is waiting for a
#: node, the other is waiting for a process that already has one.
REASON_NOT_READY = "WORKLOAD_NOT_READY"
REASON_IMAGE_PULL_FAILURE = "IMAGE_PULL_FAILURE"
REASON_RESTART_LOOP = "RESTART_LOOP"
REASON_TERMINAL_CONTAINER_FAILURE = "TERMINAL_CONTAINER_FAILURE"
REASON_SPEC_CONFLICT = "SPEC_CONFLICT"
REASON_LOST_RESPONSE = "LOST_RESPONSE"

#: Reasons that must never be retried. A spec conflict and a refusal to recreate
#: a deleted Deployment are terminal by design; a terminal container failure and
#: an unpullable image do not become successful on a second attempt.
NON_RETRYABLE_REASONS = frozenset(
    (
        REASON_IMAGE_PULL_FAILURE,
        REASON_RESTART_LOOP,
        REASON_TERMINAL_CONTAINER_FAILURE,
        REASON_SPEC_CONFLICT,
    )
)

# `REASON_LOST_RESPONSE` is deliberately absent from the set above, because it is
# not a readiness classification at all: a lost response is retried at the RPC
# layer, before any status is observed. It appears in the launch log line and in
# the counter below so that a launch which succeeded on its second attempt is
# distinguishable from one that succeeded on its first.

#: Consecutive polls returning an image-pull failure before the launch is
#: failed. The bound is counted by the polling caller because the status detail
#: deliberately carries no phase-entry timestamp.
DEFAULT_IMAGE_PULL_POLL_BOUND = 3

#: The bound above is counted against this single key rather than against the
#: exact waiting reason, because the kubelet *alternates* between the reasons in
#: `IMAGE_PULL_FAILURE_REASONS` while it retries: `ErrImagePull` right after a
#: failed attempt, `ImagePullBackOff` while it backs off. Keying on the exact
#: string means a poll cadence that catches the alternation never accumulates
#: two identical observations, so the bound never trips and the launch waits out
#: the entire readiness deadline instead.
IMAGE_PULL_BOUND_KEY = "<image-pull>"

#: Restarts of either container before the workload is reported as looping.
#: One restart is normal -- a sidecar restart is expected and the operator
#: reconnects -- so the threshold is above one rather than at it.
DEFAULT_RESTART_LOOP_THRESHOLD = 3


@dataclass(frozen=True)
class KubernetesStatusDecision:
    """What the readiness loop should do about one observed status."""

    action: str
    reasonName: str = ""
    detail: str = ""


@dataclass
class KubernetesPollBound:
    """Counts consecutive identical phase/reason observations.

    The status detail carries no phase-entry timestamp by decision: `GetStatus`
    is a read-only poll and the caller already knows when it first saw a phase,
    so bounding an image pull is the caller's job. This is that counter, kept
    per logical instance for the life of one readiness wait.
    """

    lastKey: tuple[str, str] | None = None
    repeatCount: int = 0

    def observe(self, *, phase: str, reason: str, category: str = "") -> int:
        """Record one observation and return its consecutive run length.

        `category` collapses a family of reasons that mean the same thing into
        one key. It exists for the image-pull family, where the kubelet
        deliberately alternates reasons between attempt and backoff, so counting
        the exact string would reset the run on every alternation.
        """
        key = (phase or "", category or reason or "")
        if key == self.lastKey:
            self.repeatCount += 1
        else:
            self.lastKey = key
            self.repeatCount = 1
        return self.repeatCount


def _findImagePullReason(detail: object) -> str:
    reason = str(getattr(detail, "workload_reason", "") or "")
    if reason in workload_status.IMAGE_PULL_FAILURE_REASONS:
        return reason
    return ""


def classifyImagePullFailure(
    status: executor_control_service_pb2.GetStatusResponse,
    *,
    pollBound: KubernetesPollBound,
    imagePullPollBound: int = DEFAULT_IMAGE_PULL_POLL_BOUND,
) -> KubernetesStatusDecision | None:
    """The image-pull arm of the classification, on its own.

    Split out rather than duplicated because it is the one arm that has to run
    even when the operator's OpNet heartbeat is already present, and the caller
    that needs it in isolation must get exactly the decision the full classifier
    would have produced. `classifyKubernetesWorkloadStatus` calls this, so the
    two cannot drift.

    Why only this arm is reusable that way: an unpullable image is a statement
    about a container that has not started and cannot start, so it stays true
    whatever the operator's own transport is doing. Restart counts and terminal
    workload state are not like that -- a workload that restarted and then came
    back is described by its heartbeat, not by its history -- so those arms stay
    behind the heartbeat gate where the readiness loop has always kept them.

    Returns `None` when the status names no image-pull failure, leaving
    `pollBound` untouched so a caller that consults only this arm does not
    perturb the counter the full classifier shares.
    """
    detail = status.workload_detail if status.HasField("workload_detail") else None
    imagePullReason = _findImagePullReason(detail)
    if not imagePullReason:
        return None
    phase = str(getattr(detail, "workload_phase", "") or "")
    repeats = pollBound.observe(
        phase=phase,
        reason=imagePullReason,
        category=IMAGE_PULL_BOUND_KEY,
    )
    if repeats >= max(1, imagePullPollBound):
        return KubernetesStatusDecision(
            action=ACTION_FAIL,
            reasonName=REASON_IMAGE_PULL_FAILURE,
            detail=(
                f"reason={imagePullReason} observed on {repeats} consecutive "
                f"polls (bound={imagePullPollBound})"
            ),
        )
    return KubernetesStatusDecision(
        action=ACTION_WAIT,
        reasonName=REASON_IMAGE_PULL_FAILURE,
        detail=f"reason={imagePullReason} observed {repeats} time(s)",
    )


def classifyKubernetesWorkloadStatus(
    status: executor_control_service_pb2.GetStatusResponse,
    *,
    pollBound: KubernetesPollBound,
    imagePullPollBound: int = DEFAULT_IMAGE_PULL_POLL_BOUND,
    restartLoopThreshold: int = DEFAULT_RESTART_LOOP_THRESHOLD,
) -> KubernetesStatusDecision:
    """Map one Kubernetes status read onto exactly one action.

    Ordering matters and is not arbitrary. A *terminal* workload is checked
    first, because nothing later can improve it; an image-pull failure is checked
    before restart counts and before plain pendency, because it is the one
    Pending cause that will never resolve on its own.

    **`last_termination` alone does not mean the workload is terminal.** The
    status mapper prefers `last_state.terminated` -- the run that ended -- and
    populates the field on *every* restart, so a sidecar that crashed once and
    came back carries a non-zero exit code while its phase is still `Running`.
    Treating that as terminal would permanently fail a job for the single
    sidecar restart the design explicitly expects the operator to reconnect
    through, and it would leave the restart-count branch below reachable only
    when every restart exited zero -- which is to say, never for a real
    CrashLoopBackOff. So the termination detail is read only once the workload is
    independently known to be terminal, and a non-zero termination on a live
    workload falls through to the restart threshold, which is where "how many
    times has this happened" belongs.

    Deployment readiness is **not** returned as readiness. The caller keeps the
    OpNet heartbeat as the final authority for whether an operator instance is
    participating in the job; a running, probe-passing workload only means "keep
    waiting", never "the operator is live".
    """
    detail = status.workload_detail if status.HasField("workload_detail") else None
    phase = str(getattr(detail, "workload_phase", "") or "")
    reason = str(getattr(detail, "workload_reason", "") or "")

    workloadIsTerminal = phase == workload_status.PHASE_FAILED or status.status in (
        executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        executor_control_service_pb2.RUNTIME_STATUS_EXITED,
        executor_control_service_pb2.RUNTIME_STATUS_TERMINATED,
    )
    if workloadIsTerminal:
        terminationDetail = ""
        if detail is not None and detail.HasField("last_termination"):
            termination = detail.last_termination
            terminationDetail = (
                f" exit_code={termination.exit_code} "
                f"termination_reason={termination.reason or '<none>'} "
                f"signal={termination.signal}"
            )
        return KubernetesStatusDecision(
            action=ACTION_FAIL,
            reasonName=REASON_TERMINAL_CONTAINER_FAILURE,
            detail=(
                "status="
                f"{executor_control_service_pb2.RuntimeStatus.Name(status.status)} "
                f"phase={phase or '<none>'} reason={reason or '<none>'}"
                f"{terminationDetail}"
            ),
        )

    imagePullDecision = classifyImagePullFailure(
        status,
        pollBound=pollBound,
        imagePullPollBound=imagePullPollBound,
    )
    if imagePullDecision is not None:
        return imagePullDecision

    if detail is not None:
        operatorRestarts = int(detail.operator_restart_count)
        sidecarRestarts = int(detail.sidecar_restart_count)
        if max(operatorRestarts, sidecarRestarts) >= max(1, restartLoopThreshold):
            terminationDetail = ""
            if detail.HasField("last_termination"):
                termination = detail.last_termination
                terminationDetail = (
                    f" last_exit_code={termination.exit_code} "
                    f"last_termination_reason={termination.reason or '<none>'}"
                )
            return KubernetesStatusDecision(
                action=ACTION_FAIL,
                reasonName=REASON_RESTART_LOOP,
                detail=(
                    f"operator_restarts={operatorRestarts} "
                    f"sidecar_restarts={sidecarRestarts} "
                    f"threshold={restartLoopThreshold}"
                    f"{terminationDetail}"
                ),
            )

    if status.status == executor_control_service_pb2.RUNTIME_STATUS_PENDING:
        schedulingReason = str(getattr(detail, "scheduling_reason", "") or "")
        pollBound.observe(phase=phase, reason=reason)
        # Running-but-not-ready and pending-on-scheduling both arrive as PENDING,
        # and the design requires them to be distinguishable. The phase separates
        # them: a Pod that reached `Running` already has a node, so it is waiting
        # on its own probes, not on the scheduler.
        notReady = (
            phase == workload_status.PHASE_RUNNING
            or reason == workload_status.REASON_CONTAINERS_NOT_READY
        )
        return KubernetesStatusDecision(
            action=ACTION_WAIT,
            reasonName=REASON_NOT_READY if notReady else REASON_SCHEDULING_PENDING,
            detail=(
                f"phase={phase or '<none>'} reason={reason or '<none>'} "
                f"scheduling_reason={schedulingReason or '<none>'}"
            ),
        )

    pollBound.observe(phase=phase, reason=reason)
    return KubernetesStatusDecision(
        action=ACTION_WAIT,
        detail=f"phase={phase or '<none>'} reason={reason or '<none>'}",
    )


@dataclass
class KubernetesLaunchMetrics:
    """Counters and latencies Flow Server observes on the Kubernetes path.

    The repository has no metrics client, so this mirrors the executor-side
    counter set: in-process counters paired with structured log lines. Keeping
    them as data rather than only as log text is what lets a test assert that a
    preserved debug resource was *counted* and not merely mentioned.

    These are Flow Server's own observations. Executor Control keeps the
    authoritative counters for the things only it can see -- create latency
    measured at the API call, orphan objects at a managed name, conflicts
    resolved by a matching read -- and this set never tries to restate them.
    Orphans in particular are deliberately absent here: the only orphan-shaped
    signal Flow Server can see is a Destroy returning NOT_FOUND, and that is
    also what a benign second teardown of an already-destroyed executor returns,
    so counting it would report repeat teardowns as orphans.
    """

    #: Launch RPCs that returned a launchable status, plus their observed latency
    #: as a running aggregate rather than a sample list, because this object
    #: lives for the process lifetime.
    workloadLaunches: int = 0
    launchLatencyTotalSeconds: float = 0.0
    launchLatencyMaxSeconds: float = 0.0
    launchLatencyLastSeconds: float = 0.0
    #: Time from a successful Launch to the first status read that was no longer
    #: pending on scheduling.
    schedulingLatencyObservations: int = 0
    schedulingLatencyTotalSeconds: float = 0.0
    schedulingLatencyMaxSeconds: float = 0.0
    schedulingLatencyLastSeconds: float = 0.0
    #: Restart counts from the most recent status read.
    lastObservedOperatorRestarts: int = 0
    lastObservedSidecarRestarts: int = 0
    restartLoopsReported: int = 0
    imagePullFailures: int = 0
    #: Polls that observed an image pull still failing but within the bound.
    imagePullWaitObservations: int = 0
    schedulingPendingObservations: int = 0
    #: Polls that observed a placed workload whose containers are not ready yet.
    notReadyObservations: int = 0
    #: Launches the backend reported as failed. On this backend that is the
    #: canonical-spec conflict and the refusal to recreate a deleted Deployment,
    #: both terminal by design.
    specConflicts: int = 0
    terminalContainerFailures: int = 0
    #: Destroys that did not complete. Executor Control keeps metadata across a
    #: teardown timeout, so these are retryable rather than lost.
    destroyTimeouts: int = 0
    #: Launch RPCs whose response was lost and retried. Safe on this backend
    #: because names are deterministic, so the retry addresses the same object.
    lostResponsesRetried: int = 0
    #: Destroys the executor reported as not completed -- retained metadata
    #: after a teardown timeout, or a refusal to delete an unverified object at a
    #: managed name. Not an exception, so it has to be read off the response.
    destroyIncomplete: int = 0
    #: Jobs whose automatic teardown was skipped because debug was enabled, and
    #: the executors preserved with them.
    debugPreservedJobs: int = 0
    debugPreservedExecutors: int = 0

    def recordLaunch(self, *, latencySeconds: float) -> None:
        latency = max(0.0, float(latencySeconds))
        self.workloadLaunches += 1
        self.launchLatencyTotalSeconds += latency
        self.launchLatencyMaxSeconds = max(self.launchLatencyMaxSeconds, latency)
        self.launchLatencyLastSeconds = latency

    def getLaunchLatencyMeanSeconds(self) -> float:
        if not self.workloadLaunches:
            return 0.0
        return self.launchLatencyTotalSeconds / self.workloadLaunches

    def recordSchedulingLatency(self, *, latencySeconds: float) -> None:
        latency = max(0.0, float(latencySeconds))
        self.schedulingLatencyObservations += 1
        self.schedulingLatencyTotalSeconds += latency
        self.schedulingLatencyMaxSeconds = max(self.schedulingLatencyMaxSeconds, latency)
        self.schedulingLatencyLastSeconds = latency

    def getSchedulingLatencyMeanSeconds(self) -> float:
        if not self.schedulingLatencyObservations:
            return 0.0
        return self.schedulingLatencyTotalSeconds / self.schedulingLatencyObservations

    def recordRestartCounts(self, *, operatorRestarts: int, sidecarRestarts: int) -> None:
        self.lastObservedOperatorRestarts = int(operatorRestarts)
        self.lastObservedSidecarRestarts = int(sidecarRestarts)

    def recordDecision(self, decision: KubernetesStatusDecision) -> None:
        """Fold one classified status into the counters.

        Routed through the decision rather than through the raw status so the
        counter set cannot disagree with the action actually taken.
        """
        if decision.reasonName == REASON_SCHEDULING_PENDING:
            self.schedulingPendingObservations += 1
        elif decision.reasonName == REASON_NOT_READY:
            self.notReadyObservations += 1
        elif decision.reasonName == REASON_IMAGE_PULL_FAILURE:
            # Only when the bound actually tripped. An image pull that is still
            # being waited on is an observation, not a failure, and counting
            # every poll would report the poll cadence rather than the fault.
            self.imagePullWaitObservations += 1
            if decision.action == ACTION_FAIL:
                self.imagePullFailures += 1
        elif decision.reasonName == REASON_RESTART_LOOP:
            self.restartLoopsReported += 1
        elif decision.reasonName == REASON_TERMINAL_CONTAINER_FAILURE:
            self.terminalContainerFailures += 1

    def recordLostResponse(self) -> None:
        self.lostResponsesRetried += 1

    def recordSpecConflict(self) -> None:
        self.specConflicts += 1

    def recordDestroyTimeout(self) -> None:
        self.destroyTimeouts += 1

    def recordDestroyIncomplete(self) -> None:
        self.destroyIncomplete += 1

    def recordDebugPreservation(self, *, preservedExecutors: int) -> None:
        self.debugPreservedJobs += 1
        self.debugPreservedExecutors += int(preservedExecutors)


def summarizeSidecarTargets(workload: object) -> str:
    """One-line rendering of a workload's resolved OpNet targets, for logs."""
    targets = getattr(workload, "opnet_targets", None)
    if targets is None:
        return "<none>"
    return (
        f"bind={targets.sidecar_bind_target} "
        f"controller={targets.opnet_controller_target} "
        f"node_control={targets.node_control_target} "
        f"data_plane={targets.data_plane_target}"
    )


def iterResolvedTargets(workload: object) -> Iterable[str]:
    targets = getattr(workload, "opnet_targets", None)
    if targets is None:
        return ()
    return (
        targets.opnet_controller_target,
        targets.node_control_target,
        targets.data_plane_target,
    )
