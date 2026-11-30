"""Workload fixtures shaped like the production caller's real contract.

Flow Server sends an `OperatorWorkload` whose job and executor ids are UUID
strings, whose sidecar bind target is a UDS on the shared volume, and whose
`kubernetes_placement.operator_resources` are fully specified because they are a
required cluster setting. Every fixture here uses those types, so a test that
passes cannot be passing on a shape the real caller never sends.
"""

from __future__ import annotations

import hashlib
import uuid

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity

SIDECAR_BIND_TARGET = kubernetes_identity.OPNET_SOCKET_TARGET
OPERATOR_IMAGE = "registry.example.com/operator@sha256:" + "a" * 64
SIDECAR_IMAGE = "registry.example.com/opnet-sidecar@sha256:" + "b" * 64

# Identity placement, in the shape the Security Controller answers with: the
# namespace is `<control-namespace>-id-<key>`, where the key is 20 random base32
# characters the Security Controller drew for that identity, and the
# `lumeflow-identity` label carries that same key -- so the label value and the
# namespace suffix are one string. Literals here, because that is how they
# arrive at the executor: off the wire, from a row this package never sees.
#
# `buildOperatorWorkload` sets all three by default, because that is what the
# production caller sends: Flow Server resolves a service identity per operator,
# has the Security Controller admit it, and asks `ResolveServiceAccount` where
# its pods run immediately before each `Launch`, so every workload that reaches
# the Kubernetes backend carries a namespace, a ServiceAccount, and a hash.
# They were empty by default until Flow Server populated them; the backend now
# rejects an unplaced workload, so an empty default would make every fixture
# here a shape no caller produces and no builder accepts -- the exact failure
# the fixture rule exists to prevent. `buildUnplacedWorkload` is the opt-in for
# the tests that assert that rejection.
IDENTITY_HASH = "jf6a4c2d9w4b7t8xz3qm"
IDENTITY_NAMESPACE = f"lumeflow-id-{IDENTITY_HASH}"
IDENTITY_SERVICE_ACCOUNT_NAME = "operator"

# The node id is the executor's OpNet node, a UUID string, which Flow Server
# sends as `runtime_identity.instance_id`. Derived from the executor id rather
# than drawn at random, so two builds of one executor's workload render the
# same Secret name -- and so the same spec hash -- while two executors in one
# namespace never share a Secret.
_NODE_ID_NAMESPACE = uuid.UUID("6f1a3c52-8d0b-4e57-9a1f-2b7c4d9e0f31")


def deriveNodeId(executorId: str) -> str:
    return str(uuid.uuid5(_NODE_ID_NAMESPACE, executorId))


def deriveNodeBindToken(nodeId: str) -> str:
    """A token shaped like the substrate's: opaque, per node, deterministic."""
    return hashlib.sha256(f"node-bind-token:{nodeId}".encode("utf-8")).hexdigest()


def buildOperatorResources(
    *,
    cpuRequest: str = "1",
    memoryRequest: str = "2Gi",
    cpuLimit: str = "2",
    memoryLimit: str = "4Gi",
) -> executor_control_service_pb2.ContainerResources:
    return executor_control_service_pb2.ContainerResources(
        cpu_request=cpuRequest,
        memory_request=memoryRequest,
        cpu_limit=cpuLimit,
        memory_limit=memoryLimit,
    )


def _buildSchedulingIdentity(
    *,
    nodeSelector: dict[str, str] | None,
    tolerationKey: str,
    tolerationValue: str,
    tolerationEffect: str,
    jobLabelKey: str,
    jobLabelValue: str,
) -> executor_control_service_pb2.WorkloadSchedulingIdentity:
    """Build the scheduling identity the flow server would send.

    The toleration submessage is set only when a key is asked for. Defaulting it
    the way this fixture used to would make every test send a placement no real
    caller sends: the flow server leaves `toleration` unset unless it is placing
    the job on a pool, and a fixture that always sets it cannot tell an emitted
    toleration apart from an inherited default.
    """
    identity = executor_control_service_pb2.WorkloadSchedulingIdentity(
        node_selector=dict(nodeSelector or {}),
        job_label_key=jobLabelKey,
        job_label_value=jobLabelValue,
    )
    if tolerationKey:
        identity.toleration.CopyFrom(
            executor_control_service_pb2.SchedulingToleration(
                key=tolerationKey,
                value=tolerationValue,
                effect=tolerationEffect,
            )
        )
    return identity


def buildOperatorWorkload(
    *,
    jobId: str | None = None,
    executorId: str | None = None,
    operatorName: str = "sorter",
    operatorImage: str = OPERATOR_IMAGE,
    sidecarImage: str = SIDECAR_IMAGE,
    operatorArgv: list[str] | None = None,
    operatorEnv: dict[str, str] | None = None,
    operatorResources: executor_control_service_pb2.ContainerResources | None = None,
    sidecarResources: executor_control_service_pb2.ContainerResources | None = None,
    sidecarBindTarget: str = SIDECAR_BIND_TARGET,
    runtimeClass: str = "gvisor",
    nodeSelector: dict[str, str] | None = None,
    tolerationKey: str = "",
    tolerationValue: str = "",
    tolerationEffect: str = "",
    jobLabelKey: str = "",
    jobLabelValue: str = "",
    identityNamespace: str = IDENTITY_NAMESPACE,
    identityServiceAccountName: str = IDENTITY_SERVICE_ACCOUNT_NAME,
    identityHash: str = IDENTITY_HASH,
    nodeId: str | None = None,
    nodeBindToken: str | None = None,
) -> executor_control_service_pb2.OperatorWorkload:
    resolvedJobId = jobId if jobId is not None else str(uuid.uuid4())
    resolvedExecutorId = executorId if executorId is not None else str(uuid.uuid4())
    resolvedNodeId = nodeId if nodeId is not None else deriveNodeId(resolvedExecutorId)
    resolvedNodeBindToken = (
        nodeBindToken
        if nodeBindToken is not None
        else deriveNodeBindToken(resolvedNodeId)
    )
    workload = executor_control_service_pb2.OperatorWorkload(
        operator_container=executor_control_service_pb2.WorkloadContainerSpec(
            image=operatorImage,
            argv=list(
                operatorArgv
                if operatorArgv is not None
                else ["--opnet-target", sidecarBindTarget]
            ),
            env=dict(operatorEnv or {"LUMESOF_LOG_LEVEL": "INFO"}),
        ),
        sidecar_container=executor_control_service_pb2.WorkloadContainerSpec(
            image=sidecarImage,
            argv=["--bind", sidecarBindTarget],
            env={"LUME_SIDECAR_LOG_LEVEL": "INFO"},
        ),
        runtime_identity=executor_control_service_pb2.OperatorRuntimeIdentity(
            operator_name=operatorName,
            instance_id=resolvedNodeId,
            logging_app_id=f"{operatorName}-app",
        ),
        job_id=resolvedJobId,
        executor_id=resolvedExecutorId,
        opnet_targets=executor_control_service_pb2.OpNetTargets(
            sidecar_bind_target=sidecarBindTarget,
            opnet_controller_target="tcp://opnet-server:50052",
            node_control_target="tcp://opnet-substrate-node:50062",
            data_plane_target="tcp://opnet-substrate-node:50062",
        ),
        kubernetes_placement=executor_control_service_pb2.KubernetesPlacement(
            operator_resources=(
                operatorResources
                if operatorResources is not None
                else buildOperatorResources()
            ),
            sidecar_resources=(
                sidecarResources
                if sidecarResources is not None
                else executor_control_service_pb2.ContainerResources()
            ),
            runtime_class=runtimeClass,
            scheduling_identity=_buildSchedulingIdentity(
                nodeSelector=nodeSelector,
                tolerationKey=tolerationKey,
                tolerationValue=tolerationValue,
                tolerationEffect=tolerationEffect,
                jobLabelKey=jobLabelKey,
                jobLabelValue=jobLabelValue,
            ),
            identity_namespace=identityNamespace,
            identity_service_account_name=identityServiceAccountName,
            identity_hash=identityHash,
        ),
        node_bind_token=resolvedNodeBindToken,
    )
    return workload


def buildIdentityPlacedWorkload(
    **overrides,
) -> executor_control_service_pb2.OperatorWorkload:
    """A workload whose operator resolved to a Lumesof service identity.

    The shape Flow Server sends: it calls the Security Controller before Launch,
    and the Pod goes into that identity's namespace, under its ServiceAccount,
    labelled with its hash. Now identical to `buildOperatorWorkload` -- kept as a
    name because the tests that are *about* identity placement read better
    saying so, and because renaming them at every call site would bury the one
    change that matters in this diff.
    """
    return buildOperatorWorkload(**overrides)


def buildUnplacedWorkload(
    **overrides,
) -> executor_control_service_pb2.OperatorWorkload:
    """A workload carrying no identity placement at all.

    No production caller builds one any more. It exists so the tests that assert
    the backend refuses it have something to hand the builder.
    """
    return buildOperatorWorkload(
        identityNamespace="",
        identityServiceAccountName="",
        identityHash="",
        **overrides,
    )
