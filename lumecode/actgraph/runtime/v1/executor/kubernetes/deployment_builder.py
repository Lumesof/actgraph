"""Builds the runtime Deployment for one operator instance.

This is the *runtime* object: what Executor Control submits to the Kubernetes API
at Launch, one per operator instance. The static cluster manifests -- namespace,
RBAC, ServiceAccount, NetworkPolicy -- are the cluster manifest builder's, not
this module's; this builder *names* the operator ServiceAccount on the Pod but
does not create it. Both read their identity values from `kubernetes_identity`,
which is why a policy that selects on `app: lumeflow-operator` and the spec hash
this builder computes cannot drift apart.

The builder renders rather than infers: every image, argv entry, environment
variable, resource setting, and target comes from the typed workload. The only
values it supplies itself are the ones the design decides centrally -- the label
set, the volumes, `fsGroup`, the ServiceAccount name and its disabled token, the
preferred same-job affinity term, the sidecar's node bind-token mount and the
flag naming it, and -- when the workload asks for it -- the required identity
anti-affinity term.

The node bind token itself never enters the Deployment. The Pod names the
per-node Secret the executor writes it into, so the canonical spec hash covers
the Secret's name and mount and nothing that changes with the token's value.

Node selection is deliberately *not* among them. The executor states no
placement of its own: a workload whose `scheduling_identity` is unset renders a
Pod with no nodeSelector and no tolerations, and the flow server is what names
the operator class or node pool a job runs on. Whether the identity
anti-affinity is rendered is likewise the workload's
(`kubernetes_placement.require_identity_anti_affinity`); only the term's shape
is this builder's.

Identity placement is the workload's, not this builder's: the Deployment goes
into the identity namespace of the Lumesof service identity the operator
resolved to, and its Pod names that identity's ServiceAccount. The executor
never creates either -- it only names the ones it was given.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping

from kubernetes.client.models.v1_affinity import V1Affinity
from kubernetes.client.models.v1_container import V1Container
from kubernetes.client.models.v1_deployment import V1Deployment
from kubernetes.client.models.v1_deployment_spec import V1DeploymentSpec
from kubernetes.client.models.v1_deployment_strategy import V1DeploymentStrategy
from kubernetes.client.models.v1_empty_dir_volume_source import V1EmptyDirVolumeSource
from kubernetes.client.models.v1_env_var import V1EnvVar
from kubernetes.client.models.v1_exec_action import V1ExecAction
from kubernetes.client.models.v1_label_selector import V1LabelSelector
from kubernetes.client.models.v1_label_selector_requirement import (
    V1LabelSelectorRequirement,
)
from kubernetes.client.models.v1_object_meta import V1ObjectMeta
from kubernetes.client.models.v1_pod_affinity import V1PodAffinity
from kubernetes.client.models.v1_pod_affinity_term import V1PodAffinityTerm
from kubernetes.client.models.v1_pod_anti_affinity import V1PodAntiAffinity
from kubernetes.client.models.v1_pod_security_context import V1PodSecurityContext
from kubernetes.client.models.v1_pod_spec import V1PodSpec
from kubernetes.client.models.v1_pod_template_spec import V1PodTemplateSpec
from kubernetes.client.models.v1_probe import V1Probe
from kubernetes.client.models.v1_projected_volume_source import (
    V1ProjectedVolumeSource,
)
from kubernetes.client.models.v1_resource_requirements import V1ResourceRequirements
from kubernetes.client.models.v1_secret_volume_source import V1SecretVolumeSource
from kubernetes.client.models.v1_service_account_token_projection import (
    V1ServiceAccountTokenProjection,
)
from kubernetes.client.models.v1_toleration import V1Toleration
from kubernetes.client.models.v1_volume import V1Volume
from kubernetes.client.models.v1_volume_mount import V1VolumeMount
from kubernetes.client.models.v1_volume_projection import V1VolumeProjection
from kubernetes.client.models.v1_weighted_pod_affinity_term import (
    V1WeightedPodAffinityTerm,
)

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity

# Sidecar resource defaults from the design's resources section. Operator
# resources have no defaults on purpose: with a fixed, non-autoscaling operator
# pool an unbounded operator is the fastest way to make the pool unusable for
# every other job, and the scheduler cannot protect a pool it has no requests
# for. Sidecar defaults exist because the sidecar is Lumeflow-owned and its
# footprint is known.
SIDECAR_DEFAULT_CPU_REQUEST = "500m"
SIDECAR_DEFAULT_MEMORY_REQUEST = "1Gi"
SIDECAR_DEFAULT_CPU_LIMIT = "2"
SIDECAR_DEFAULT_MEMORY_LIMIT = "4Gi"


# Native sidecar: an initContainers entry whose restartPolicy is Always. This is
# what gives the ordering the topology depends on -- the sidecar starts before
# any app container and is torn down after them -- rather than a plain second
# entry under containers.
NATIVE_SIDECAR_RESTART_POLICY = "Always"

_DEPLOYMENT_API_VERSION = "apps/v1"
_DEPLOYMENT_KIND = "Deployment"
# Recreate orders termination before creation on a template update, so an
# intentional respec does not briefly run two generations.
_DEPLOYMENT_STRATEGY = "Recreate"
_TOLERATION_OPERATOR_EQUAL = "Equal"


class WorkloadValidationError(ValueError):
    """The typed workload cannot be rendered into a Deployment.

    Raised before any Kubernetes API call, so a bad workload never reaches the
    cluster and never advances the reconciliation state.
    """


@dataclass(frozen=True)
class IntendedDeployment:
    """An intended Deployment plus the identity that addresses it."""

    namespace: str
    deploymentName: str
    canonicalSpecHash: str
    identityLabels: Mapping[str, str]
    deployment: V1Deployment
    # The per-node Secret the sidecar's bind-token volume names (design §10.6).
    # Its name only: the token value is never held here, so this dataclass's
    # repr, which a log line may print, cannot carry it.
    nodeBindTokenSecretName: str
    # Deliberately no `labelSelector`. A selector built from the full identity
    # label set includes the workload-derived operator name, and a caller reaching
    # for it to list Pods would reintroduce the bug where a row and a rendered
    # object disagree on that one key and the selector matches nothing. Pod
    # selection goes through `kubernetes_identity.buildSelectorLabels`, which is
    # derivable from the ids alone.


def _requireNonEmpty(value: str, *, fieldName: str) -> str:
    normalized = (value or "").strip()
    if not normalized:
        raise WorkloadValidationError(f"{fieldName} must be provided.")
    return normalized


def _validateTarget(value: str, *, fieldName: str) -> NetTarget:
    normalized = _requireNonEmpty(value, fieldName=fieldName)
    try:
        return NetTarget.parseTarget(normalized)
    except ValueError as exc:
        raise WorkloadValidationError(f"{fieldName} is not a valid target: {exc}") from exc


def _validateOptionalTarget(value: str, *, fieldName: str) -> None:
    if not (value or "").strip():
        return
    _validateTarget(value, fieldName=fieldName)


def _buildEnv(env: Mapping[str, str]) -> list[V1EnvVar] | None:
    if not env:
        return None
    return [V1EnvVar(name=key, value=env[key]) for key in sorted(env)]


def _buildResourceRequirements(
    resources: executor_control_service_pb2.ContainerResources,
) -> V1ResourceRequirements:
    return V1ResourceRequirements(
        requests={
            "cpu": resources.cpu_request,
            "memory": resources.memory_request,
        },
        limits={
            "cpu": resources.cpu_limit,
            "memory": resources.memory_limit,
        },
    )


def _requirePlacement(
    workload: executor_control_service_pb2.OperatorWorkload,
) -> executor_control_service_pb2.KubernetesPlacement:
    """Require the Kubernetes placement, rather than rendering with defaults.

    Resources, runtime class, and scheduling identity are what this backend
    places the Pod with, so an omitted placement is a caller that did not decide
    them rather than one that accepted this backend's opinion. Presence is
    tracked on a message field, so the absent case is distinguishable from a
    placement whose every field is empty, and only the first is rejected here.
    """
    if not workload.HasField("kubernetes_placement"):
        raise WorkloadValidationError(
            "kubernetes_placement must be provided; the Kubernetes backend does "
            "not render a workload with default placement."
        )
    return workload.kubernetes_placement


@dataclass(frozen=True)
class _IdentityPlacement:
    """Where a workload's service identity places its Pod."""

    namespace: str
    serviceAccountName: str
    identityHash: str


# The three `kubernetes_placement` fields that together name a service identity.
# They are validated as a set rather than individually, which is the whole point
# of listing them here.
_IDENTITY_PLACEMENT_FIELDS = (
    "identity_namespace",
    "identity_service_account_name",
    "identity_hash",
)


def _resolveIdentityPlacement(
    placement: executor_control_service_pb2.KubernetesPlacement,
) -> _IdentityPlacement:
    """Resolve identity placement. All three fields are required.

    Every operator Pod runs as a Lumesof service identity: Flow Server resolves
    one for each operator at submission, has the Security Controller admit it,
    and asks where its pods run immediately before each `Launch`. There is no
    longer a caller that does not know the answer, so there is no longer an arm
    for one.

    PR 14 of the workload identity plan left these optional and all-or-none on
    purpose -- requiring them then would have broken the running Flow Server,
    which did not populate them until the PR that resolves identities. That is
    this PR, and the unplaced arm is deleted with it. What used to render into
    the executor's configured operator namespace under `lumeflow-operator` now
    fails with `INVALID_ARGUMENT` naming the first missing field.

    Rejecting is the whole point rather than defaulting: a Pod rendered into the
    configured namespace under the default account holds no identity credential
    the Security Controller will honour, so it would start, mount a token
    nothing maps, and fail at its first exchange -- far from the mistake. A
    partial placement is refused for the older and sharper reason: it is a
    caller that resolved an identity and dropped part of the answer, and
    rendering it would put the Pod in one identity's namespace running as
    another identity's ServiceAccount.
    """
    provided = {
        fieldName: (getattr(placement, fieldName) or "").strip()
        for fieldName in _IDENTITY_PLACEMENT_FIELDS
    }
    for fieldName in _IDENTITY_PLACEMENT_FIELDS:
        if not provided[fieldName]:
            setFields = [
                name for name in _IDENTITY_PLACEMENT_FIELDS if provided[name]
            ]
            raise WorkloadValidationError(
                f"kubernetes_placement.{fieldName} must be provided; every "
                "operator Pod runs as a service identity, and this workload "
                + (
                    f"sets only {', '.join(setFields)}."
                    if setFields
                    else "carries no identity placement at all."
                )
            )
    # The hash is written verbatim as the Pod's `lumeflow-identity` label and as
    # the `NotIn` value of the identity anti-affinity, so it must already be a
    # label value. One that normalizes to nothing would drop the label; one that
    # normalizes to something else would make the label and the `NotIn` value
    # disagree with the identity's own key.
    identityHash = provided["identity_hash"]
    if kubernetes_identity.normalizeLabelValue(identityHash) != identityHash:
        raise WorkloadValidationError(
            f"kubernetes_placement.identity_hash {identityHash!r} is not a valid "
            "Kubernetes label value; it is the Pod's "
            f"{kubernetes_identity.LABEL_IDENTITY_KEY} label as given."
        )
    return _IdentityPlacement(
        namespace=provided["identity_namespace"],
        serviceAccountName=provided["identity_service_account_name"],
        identityHash=provided["identity_hash"],
    )


def _buildIdentityTokenVolume() -> V1Volume:
    """The projected identity token every operator Pod carries.

    Unconditional, and part of the canonical spec hash. The operator exchanges
    this token at the Security Controller for its workload credential, so a Pod
    without it has no way to obtain one; and rendering it only for workloads that
    carry identity placement would mean two Pod shapes for the same job, which is
    a second rendering path and a second thing to keep correct.
    """
    return V1Volume(
        name=kubernetes_identity.IDENTITY_TOKEN_VOLUME_NAME,
        projected=V1ProjectedVolumeSource(
            sources=[
                V1VolumeProjection(
                    service_account_token=V1ServiceAccountTokenProjection(
                        audience=kubernetes_identity.IDENTITY_TOKEN_AUDIENCE,
                        expiration_seconds=(
                            kubernetes_identity.IDENTITY_TOKEN_EXPIRATION_SECONDS
                        ),
                        path=kubernetes_identity.IDENTITY_TOKEN_FILE_NAME,
                    )
                )
            ]
            # `defaultMode` is deliberately unset: the API server defaults it to
            # 0644 and the canonical form drops it at that path, so setting it
            # would add nothing to the hash and one more value to keep in step.
        ),
    )


def _buildIdentityTokenVolumeMount() -> V1VolumeMount:
    """Read-only, and on the operator container only.

    The sidecar has no workload credential to obtain, so mounting the token there
    would widen what a sidecar compromise reaches for no benefit.
    """
    return V1VolumeMount(
        name=kubernetes_identity.IDENTITY_TOKEN_VOLUME_NAME,
        mount_path=kubernetes_identity.IDENTITY_TOKEN_MOUNT_PATH,
        read_only=True,
    )


def _buildNodeBindTokenVolume(secretName: str) -> V1Volume:
    """The node's bind-token Secret as a volume (design §10.6, §17.3).

    `defaultMode` is set, not left to the API server's 0644: 0440 keeps the
    file from every uid outside the Pod's `fsGroup`, and an explicit value
    round-trips, so the canonical hash of a served object equals the intended
    one without a drop rule.
    """
    return V1Volume(
        name=kubernetes_identity.NODE_BIND_TOKEN_VOLUME_NAME,
        secret=V1SecretVolumeSource(
            secret_name=secretName,
            default_mode=kubernetes_identity.NODE_BIND_TOKEN_VOLUME_DEFAULT_MODE,
        ),
    )


def _buildNodeBindTokenVolumeMount() -> V1VolumeMount:
    """Read-only, and on the sidecar container only.

    The operator container can reach the substrate node service, so the token
    is what keeps operator code from creating bindings; mounting it there would
    hand that code the one thing it must not have.
    """
    return V1VolumeMount(
        name=kubernetes_identity.NODE_BIND_TOKEN_VOLUME_NAME,
        mount_path=kubernetes_identity.NODE_BIND_TOKEN_MOUNT_PATH,
        read_only=True,
    )


def _resolveNodeBindTokenSecretName(
    workload: executor_control_service_pb2.OperatorWorkload,
) -> str:
    """Require the token and name its Secret from the node id.

    The node id is `runtime_identity.instance_id`: Flow Server registers each
    executor with its OpNet node's id there. A workload without a token is
    refused rather than rendered without the volume, because such a sidecar
    could bind nothing and the job would hang at readiness far from the cause.
    The token itself is never put in an error message.
    """
    if not (workload.node_bind_token or "").strip():
        raise WorkloadValidationError(
            "node_bind_token must be provided; the sidecar needs it to create "
            "its OpNet bindings (design §10.6)."
        )
    try:
        return kubernetes_identity.buildNodeBindTokenSecretName(
            workload.runtime_identity.instance_id
        )
    except ValueError as exc:
        raise WorkloadValidationError(
            f"runtime_identity.instance_id cannot name the node bind-token Secret: {exc}"
        ) from exc


def _buildSidecarArgs(argv: list[str]) -> list[str]:
    """The workload's sidecar argv plus the bind-token path flag.

    The flag is this backend's to render, because the path is where this
    backend mounts the Secret. A workload that already carries it is refused:
    a second spelling would be a path no volume backs, and gflags takes the last
    one.
    """
    flag = kubernetes_identity.SIDECAR_FLAG_NODE_BIND_TOKEN_PATH
    for token in argv:
        if token == flag or token.startswith(f"{flag}="):
            raise WorkloadValidationError(
                f"sidecar_container.argv must not carry {flag}; the backend "
                "renders it for the Secret it mounts."
            )
    return [*argv, f"{flag}={kubernetes_identity.NODE_BIND_TOKEN_FILE_PATH}"]


def _validateOperatorResources(
    resources: executor_control_service_pb2.ContainerResources,
) -> executor_control_service_pb2.ContainerResources:
    """Operator CPU and memory requests and limits are required settings."""
    for fieldName in ("cpu_request", "memory_request", "cpu_limit", "memory_limit"):
        if not (getattr(resources, fieldName) or "").strip():
            raise WorkloadValidationError(
                f"kubernetes_placement.operator_resources.{fieldName} must be "
                "provided; operator resources have no implicit default."
            )
    return resources


def _applySidecarResourceDefaults(
    resources: executor_control_service_pb2.ContainerResources,
) -> executor_control_service_pb2.ContainerResources:
    resolved = executor_control_service_pb2.ContainerResources()
    resolved.CopyFrom(resources)
    if not resolved.cpu_request.strip():
        resolved.cpu_request = SIDECAR_DEFAULT_CPU_REQUEST
    if not resolved.memory_request.strip():
        resolved.memory_request = SIDECAR_DEFAULT_MEMORY_REQUEST
    if not resolved.cpu_limit.strip():
        resolved.cpu_limit = SIDECAR_DEFAULT_CPU_LIMIT
    if not resolved.memory_limit.strip():
        resolved.memory_limit = SIDECAR_DEFAULT_MEMORY_LIMIT
    return resolved


def _buildVolumeMount() -> V1VolumeMount:
    return V1VolumeMount(
        name=kubernetes_identity.OPNET_VOLUME_NAME,
        mount_path=kubernetes_identity.OPNET_VOLUME_MOUNT_PATH,
    )


def _buildSidecarProbe(
    *,
    probe: str,
    target: str,
    periodSeconds: int,
    failureThreshold: int,
    initialDelaySeconds: int | None = None,
    successThreshold: int | None = None,
) -> V1Probe:
    """Build one exec probe against the sidecar's gRPC health service.

    Exec rather than HTTP or TCP because the health service is served on the
    operator UDS, which no network probe can reach, and exec rather than the
    built-in gRPC probe type for the same reason -- `grpc:` takes a port.
    """
    return V1Probe(
        _exec=V1ExecAction(
            command=kubernetes_identity.buildSidecarHealthcheckCommand(
                probe=probe, target=target
            )
        ),
        period_seconds=periodSeconds,
        failure_threshold=failureThreshold,
        # A zero is rendered as unset, not as an explicit 0. `initialDelaySeconds`
        # is `omitempty` on the wire, so a real API server returns an explicitly
        # set 0 as absent and the client parses it back as None -- the intended
        # object would then disagree with the served one and their canonical
        # hashes would differ, for a value that means exactly what its absence
        # means. A non-zero delay is meaningful and does round trip, so it stays
        # in the hash; only the no-op zero is elided.
        initial_delay_seconds=initialDelaySeconds or None,
        success_threshold=successThreshold,
        timeout_seconds=kubernetes_identity.SIDECAR_PROBE_EXEC_TIMEOUT_SECONDS,
    )


def _buildSidecarStartupProbe(*, target: str) -> V1Probe:
    """The gate: the operator container is not started until this passes.

    This is the whole reason the sidecar is a native sidecar rather than an
    ordinary container. Kubernetes ordering alone only guarantees the sidecar
    process *started*; without this probe the operator's first OpNet call races
    a socket that may not be bound yet.
    """
    return _buildSidecarProbe(
        probe=kubernetes_identity.SIDECAR_PROBE_STARTUP,
        target=target,
        periodSeconds=kubernetes_identity.SIDECAR_STARTUP_PROBE_PERIOD_SECONDS,
        failureThreshold=(
            kubernetes_identity.SIDECAR_STARTUP_PROBE_FAILURE_THRESHOLD
        ),
        initialDelaySeconds=(
            kubernetes_identity.SIDECAR_STARTUP_PROBE_INITIAL_DELAY_SECONDS
        ),
    )


def _buildSidecarReadinessProbe(*, target: str) -> V1Probe:
    return _buildSidecarProbe(
        probe=kubernetes_identity.SIDECAR_PROBE_READINESS,
        target=target,
        periodSeconds=kubernetes_identity.SIDECAR_READINESS_PROBE_PERIOD_SECONDS,
        failureThreshold=(
            kubernetes_identity.SIDECAR_READINESS_PROBE_FAILURE_THRESHOLD
        ),
        successThreshold=(
            kubernetes_identity.SIDECAR_READINESS_PROBE_SUCCESS_THRESHOLD
        ),
    )


def _buildSidecarLivenessProbe(*, target: str) -> V1Probe:
    """Narrow by design: it must not fail on upstream substrate loss.

    Upstream loss is reversible and belongs to readiness. If it failed liveness,
    a brief substrate blip would restart every sidecar in the cluster at once and
    convert a recoverable outage into a crash loop.
    """
    return _buildSidecarProbe(
        probe=kubernetes_identity.SIDECAR_PROBE_LIVENESS,
        target=target,
        periodSeconds=kubernetes_identity.SIDECAR_LIVENESS_PROBE_PERIOD_SECONDS,
        failureThreshold=(
            kubernetes_identity.SIDECAR_LIVENESS_PROBE_FAILURE_THRESHOLD
        ),
    )


def _validateSidecarBindTarget(target: str) -> None:
    """A sidecar bind target must be a UDS on the shared volume.

    Two failures, both quiet. A `tcp://` target produces no socket at all, so the
    operator -- which reaches its sidecar over a UDS only (§9.1, and §12.10 makes
    the `unix:///` form a requirement of the mode) -- has nothing to dial, and the
    `0660` chmod that makes the socket reachable never happens. A `unix:///` path
    outside the mount binds successfully but lands on an inode the operator
    container cannot see. Either way the job hangs waiting for a heartbeat with
    nothing in Pod status naming the cause, and the health probes are rendered
    against the same unusable target.
    """
    parsed = _validateTarget(target, fieldName="opnet_targets.sidecar_bind_target")
    socketPath = parsed.getPath()
    if socketPath is None:
        raise WorkloadValidationError(
            "opnet_targets.sidecar_bind_target must be a unix:/// socket target; "
            f"got {target}"
        )
    mountPath = kubernetes_identity.OPNET_VOLUME_MOUNT_PATH
    normalizedDir = os.path.normpath(os.path.dirname(socketPath))
    if normalizedDir != mountPath and not normalizedDir.startswith(f"{mountPath}/"):
        raise WorkloadValidationError(
            "opnet_targets.sidecar_bind_target must be a socket under "
            f"{mountPath}; got {socketPath}"
        )


class KubernetesDeploymentBuilder:
    """Renders a typed operator workload into an intended Deployment."""

    def __init__(self, *, namespace: str) -> None:
        normalizedNamespace = (namespace or "").strip()
        if not normalizedNamespace:
            raise ValueError("namespace must be provided.")
        self._namespace = normalizedNamespace

    def getNamespace(self) -> str:
        return self._namespace

    def buildIntendedDeployment(
        self,
        workload: executor_control_service_pb2.OperatorWorkload,
    ) -> IntendedDeployment:
        """Validate the workload and render the intended Deployment.

        The hash is computed over the object *before* its own annotation is set,
        and then written into that annotation, which is what a later 409 is
        resolved against.

        Placement is rendered, never invented. The workload's
        `kubernetes_placement.scheduling_identity` is the only source of a
        nodeSelector or a toleration, so an unset one yields a Pod with neither,
        which the scheduler is free to place anywhere the cluster allows. The
        only scheduling term this builder adds on its own is the *preferred*
        same-job affinity that packs one job's operators together. The required
        identity anti-affinity is rendered only when the workload's
        `require_identity_anti_affinity` asks for it, which the flow server
        copies from the cluster's provider placement.
        """
        jobId = _requireNonEmpty(workload.job_id, fieldName="job_id")
        executorId = _requireNonEmpty(workload.executor_id, fieldName="executor_id")
        operatorImage = _requireNonEmpty(
            workload.operator_container.image,
            fieldName="operator_container.image",
        )
        sidecarImage = _requireNonEmpty(
            workload.sidecar_container.image,
            fieldName="sidecar_container.image",
        )
        placement = _requirePlacement(workload)
        identityPlacement = _resolveIdentityPlacement(placement)
        schedulingIdentity = placement.scheduling_identity
        operatorResources = _validateOperatorResources(placement.operator_resources)
        sidecarResources = _applySidecarResourceDefaults(placement.sidecar_resources)
        _validateSidecarBindTarget(workload.opnet_targets.sidecar_bind_target)
        nodeBindTokenSecretName = _resolveNodeBindTokenSecretName(workload)
        sidecarArgs = _buildSidecarArgs(list(workload.sidecar_container.argv))
        # The probes must address the socket the sidecar actually binds, not the
        # default: a workload that binds a different filename on the shared mount
        # is valid, and probing the default would fail every time, leaving the
        # startup gate permanently shut and the operator container never started.
        # No fallback: validation above rejects an empty or non-UDS target.
        probeTarget = workload.opnet_targets.sidecar_bind_target.strip()
        for fieldName in (
            "opnet_controller_target",
            "node_control_target",
            "data_plane_target",
        ):
            _validateOptionalTarget(
                getattr(workload.opnet_targets, fieldName),
                fieldName=f"opnet_targets.{fieldName}",
            )

        deploymentName = self._buildDeploymentName(jobId=jobId, executorId=executorId)
        identityLabels = kubernetes_identity.buildIdentityLabels(
            jobId=jobId,
            executorId=executorId,
            operatorName=workload.runtime_identity.operator_name,
            identityHash=identityPlacement.identityHash,
        )
        jobLabelKey, jobLabelValue = self._resolveJobAffinityLabel(
            schedulingIdentity=schedulingIdentity,
            jobId=jobId,
            identityLabels=identityLabels,
        )

        podSpec = V1PodSpec(
            security_context=V1PodSecurityContext(
                fs_group=kubernetes_identity.POD_FS_GROUP,
            ),
            # Named on the Pod rather than left to the namespace's `default`
            # account. Both accounts are rendered with the token disabled, but a
            # namespace-level default is one `kubectl patch` from being false,
            # whereas this is a property of the object Launch creates.
            #
            # The name is the resolved service identity's account, so which
            # identity a Pod runs as is inside the canonical spec hash and a
            # relaunch under a different identity cannot adopt this object.
            service_account_name=identityPlacement.serviceAccountName,
            automount_service_account_token=(
                kubernetes_identity.OPERATOR_AUTOMOUNT_SERVICE_ACCOUNT_TOKEN
            ),
            runtime_class_name=(placement.runtime_class or "").strip() or None,
            node_selector=self._resolveNodeSelector(schedulingIdentity),
            tolerations=self._resolveTolerations(schedulingIdentity),
            affinity=self._buildAffinity(
                jobLabelKey=jobLabelKey,
                jobLabelValue=jobLabelValue,
                identityLabelValue=identityLabels[
                    kubernetes_identity.LABEL_IDENTITY_KEY
                ],
                requireIdentityAntiAffinity=bool(
                    placement.require_identity_anti_affinity
                ),
            ),
            volumes=[
                V1Volume(
                    name=kubernetes_identity.OPNET_VOLUME_NAME,
                    empty_dir=V1EmptyDirVolumeSource(
                        medium=kubernetes_identity.OPNET_VOLUME_MEDIUM,
                        size_limit=kubernetes_identity.OPNET_VOLUME_SIZE_LIMIT,
                    ),
                ),
                _buildIdentityTokenVolume(),
                _buildNodeBindTokenVolume(nodeBindTokenSecretName),
            ],
            init_containers=[
                V1Container(
                    name=kubernetes_identity.SIDECAR_CONTAINER_NAME,
                    image=sidecarImage,
                    args=sidecarArgs,
                    env=_buildEnv(dict(workload.sidecar_container.env)),
                    resources=_buildResourceRequirements(sidecarResources),
                    restart_policy=NATIVE_SIDECAR_RESTART_POLICY,
                    startup_probe=_buildSidecarStartupProbe(target=probeTarget),
                    readiness_probe=_buildSidecarReadinessProbe(target=probeTarget),
                    liveness_probe=_buildSidecarLivenessProbe(target=probeTarget),
                    # The bind token is mounted here and not on the operator.
                    volume_mounts=[
                        _buildVolumeMount(),
                        _buildNodeBindTokenVolumeMount(),
                    ],
                )
            ],
            containers=[
                V1Container(
                    name=kubernetes_identity.OPERATOR_CONTAINER_NAME,
                    image=operatorImage,
                    # args, not command: the image's own ENTRYPOINT is preserved
                    # and the Lumeflow initialization arguments are appended.
                    args=list(workload.operator_container.argv) or None,
                    env=_buildEnv(dict(workload.operator_container.env)),
                    resources=_buildResourceRequirements(operatorResources),
                    # The identity token is mounted here and not on the sidecar.
                    volume_mounts=[
                        _buildVolumeMount(),
                        _buildIdentityTokenVolumeMount(),
                    ],
                )
            ],
        )

        deployment = V1Deployment(
            api_version=_DEPLOYMENT_API_VERSION,
            kind=_DEPLOYMENT_KIND,
            metadata=V1ObjectMeta(
                name=deploymentName,
                namespace=identityPlacement.namespace,
                labels=dict(identityLabels),
            ),
            spec=V1DeploymentSpec(
                replicas=1,
                strategy=V1DeploymentStrategy(type=_DEPLOYMENT_STRATEGY),
                selector=V1LabelSelector(match_labels=dict(identityLabels)),
                template=V1PodTemplateSpec(
                    metadata=V1ObjectMeta(labels=dict(identityLabels)),
                    spec=podSpec,
                ),
            ),
        )

        canonicalSpecHash = kubernetes_identity.computeCanonicalSpecHash(deployment)
        deployment.metadata.annotations = {
            kubernetes_identity.SPEC_HASH_ANNOTATION_KEY: canonicalSpecHash,
        }
        return IntendedDeployment(
            namespace=identityPlacement.namespace,
            deploymentName=deploymentName,
            canonicalSpecHash=canonicalSpecHash,
            identityLabels=identityLabels,
            deployment=deployment,
            nodeBindTokenSecretName=nodeBindTokenSecretName,
        )

    @staticmethod
    def _buildDeploymentName(*, jobId: str, executorId: str) -> str:
        try:
            return kubernetes_identity.buildDeploymentName(
                jobId=jobId,
                executorId=executorId,
            )
        except ValueError as exc:
            raise WorkloadValidationError(str(exc)) from exc

    @staticmethod
    def _resolveJobAffinityLabel(
        *,
        schedulingIdentity: executor_control_service_pb2.WorkloadSchedulingIdentity,
        jobId: str,
        identityLabels: Mapping[str, str],
    ) -> tuple[str, str]:
        """Resolve the job label the affinity terms are expressed against.

        The workload may restate it, but it may not disagree: a divergent key or
        value would render an affinity term that matches no Pod, which silently
        removes the cross-job isolation invariant instead of failing.

        Takes the scheduling identity rather than the workload, so it reads only
        what `_requirePlacement` has already validated. Reaching back through
        `workload.kubernetes_placement` here would work today and would quietly
        bypass that check under any future caller.
        """
        expectedKey = kubernetes_identity.LABEL_JOB_ID_KEY
        expectedValue = identityLabels[expectedKey]
        requestedKey = (schedulingIdentity.job_label_key or "").strip()
        requestedValue = (schedulingIdentity.job_label_value or "").strip()
        if requestedKey and requestedKey != expectedKey:
            raise WorkloadValidationError(
                "kubernetes_placement.scheduling_identity.job_label_key must be "
                f"{expectedKey}; got {requestedKey}"
            )
        if requestedValue and requestedValue not in (expectedValue, jobId):
            raise WorkloadValidationError(
                "kubernetes_placement.scheduling_identity.job_label_value must "
                f"match the workload job id; got {requestedValue}"
            )
        return expectedKey, expectedValue

    @staticmethod
    def _resolveNodeSelector(
        schedulingIdentity: executor_control_service_pb2.WorkloadSchedulingIdentity,
    ) -> dict[str, str] | None:
        """The workload's nodeSelector, or none at all.

        Key-sorted so two workloads asking for the same placement hash the same
        way. `None` rather than `{}` when nothing is asked for: an empty map is
        a field the API server stores and a `None` is a field the object does
        not have, and only the latter keeps the canonical spec hash identical to
        what a served, unconstrained Pod reads back as.
        """
        requested = dict(schedulingIdentity.node_selector)
        if not requested:
            return None
        return {key: requested[key] for key in sorted(requested)}

    @staticmethod
    def _resolveTolerations(
        schedulingIdentity: executor_control_service_pb2.WorkloadSchedulingIdentity,
    ) -> list[V1Toleration] | None:
        """The workload's one toleration, verbatim, or none at all.

        No per-field defaults. A toleration this builder invented would be a
        claim about the cluster's taints that nothing in the workload made, and
        the failure it produces is silent in the direction that matters: a Pod
        tolerating a taint it should not is scheduled somewhere no caller asked
        for, and nothing about the Pod says why.

        An unset submessage, or one carrying no key, renders nothing. `Equal`
        with an empty key is not a wildcard -- the API rejects it -- so the
        alternative to omitting it is a term the API server refuses. Value and
        effect are copied as given; an empty one is left off the object rather
        than written as an empty string, which is what the API server would
        store it as anyway and keeps the canonical form free of a field the
        caller did not set.
        """
        if not schedulingIdentity.HasField("toleration"):
            return None
        toleration = schedulingIdentity.toleration
        key = (toleration.key or "").strip()
        if not key:
            return None
        return [
            V1Toleration(
                key=key,
                operator=_TOLERATION_OPERATOR_EQUAL,
                value=(toleration.value or "").strip() or None,
                effect=(toleration.effect or "").strip() or None,
            )
        ]

    @staticmethod
    def _buildIdentityNamespaceSelector() -> V1LabelSelector:
        """The namespace selector the affinity term carries.

        A Pod affinity term without a `namespaceSelector` matches Pods in the
        Pod's own namespace only. Once operators span identity namespaces, a
        term scoped to one namespace would never see the same job's Pods
        running under another identity, and the packing preference would
        silently stop applying. It is unconditional rather than rendered only
        for placed workloads so the term means the same thing on every Pod.
        """
        return V1LabelSelector(
            match_labels={
                kubernetes_identity.IDENTITY_NAMESPACE_LABEL_KEY: (
                    kubernetes_identity.IDENTITY_NAMESPACE_LABEL_VALUE
                )
            }
        )

    @classmethod
    def _buildIdentityAntiAffinity(cls, *, identityLabelValue: str) -> V1PodAntiAffinity:
        """The required identity anti-affinity of cluster shapes design §6.3.

        No node shared with an operator Pod whose `lumeflow-identity` differs
        from this Pod's own: only operators sharing a workload identity, and so a
        ServiceAccount, share a node (operator execution design §8.2, §10.1).
        Required, not preferred, because a preference is not a boundary. The
        `namespaceSelector` is what makes it hold across identity namespaces --
        without one the term would match only Pods in this Pod's own namespace,
        which by construction all share its identity, and so match nothing.

        `NotIn [own key]` rather than one term per other identity: the set of
        other identities is unknown when the Pod is rendered, and the selector
        has to keep excluding identities admitted after it.
        """
        return V1PodAntiAffinity(
            required_during_scheduling_ignored_during_execution=[
                V1PodAffinityTerm(
                    topology_key=kubernetes_identity.HOSTNAME_TOPOLOGY_KEY,
                    namespace_selector=cls._buildIdentityNamespaceSelector(),
                    label_selector=V1LabelSelector(
                        match_labels={
                            kubernetes_identity.LABEL_APP_KEY: (
                                kubernetes_identity.LABEL_APP_VALUE
                            ),
                        },
                        match_expressions=[
                            V1LabelSelectorRequirement(
                                key=kubernetes_identity.LABEL_IDENTITY_KEY,
                                operator="NotIn",
                                values=[identityLabelValue],
                            )
                        ],
                    ),
                )
            ]
        )

    @classmethod
    def _buildAffinity(
        cls,
        *,
        jobLabelKey: str,
        jobLabelValue: str,
        identityLabelValue: str,
        requireIdentityAntiAffinity: bool,
    ) -> V1Affinity:
        """Preferred same-job affinity, and the identity anti-affinity on request.

        The same-job term is only packing, so it never blocks scheduling: the
        operators of one job land together when a node can take them and are
        spread when it cannot.

        The required identity anti-affinity is rendered only when the workload
        asks for it. The provider decides that, not this builder: the local
        simulation's three shared nodes cannot hold it (cluster shapes design
        §8.1), and an executor-side default would be a placement rule no caller
        could see. There is still no required cross-*job* term; #6260 removed it
        because on a fixed pool it capped concurrency at the pool's node count.

        Both terms span the whole identity-namespace family; see
        `_buildIdentityNamespaceSelector` for why.
        """
        workloadSelector = {
            kubernetes_identity.LABEL_APP_KEY: kubernetes_identity.LABEL_APP_VALUE,
        }
        return V1Affinity(
            pod_anti_affinity=(
                cls._buildIdentityAntiAffinity(identityLabelValue=identityLabelValue)
                if requireIdentityAntiAffinity
                else None
            ),
            pod_affinity=V1PodAffinity(
                preferred_during_scheduling_ignored_during_execution=[
                    V1WeightedPodAffinityTerm(
                        weight=kubernetes_identity.SAME_JOB_AFFINITY_WEIGHT,
                        pod_affinity_term=V1PodAffinityTerm(
                            topology_key=kubernetes_identity.HOSTNAME_TOPOLOGY_KEY,
                            namespace_selector=cls._buildIdentityNamespaceSelector(),
                            label_selector=V1LabelSelector(
                                match_labels=dict(workloadSelector),
                                match_expressions=[
                                    V1LabelSelectorRequirement(
                                        key=jobLabelKey,
                                        operator="In",
                                        values=[jobLabelValue],
                                    )
                                ],
                            ),
                        ),
                    )
                ]
            ),
        )
