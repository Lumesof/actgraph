"""The Kubernetes operator executor: Launch, GetStatus, and Destroy semantics.

Create is deliberately absent from this module. It persists a lightweight
executor record and makes no Kubernetes API call, so it needs nothing from here;
splitting allocation from reconciliation keeps the failure domains separate, and
a Create that succeeded with a Launch that never ran leaves a row and no cluster
resources, which is trivially cleanable.

The state machine this module implements rests on one write ordering: the intended
resource identity is persisted *before* the create call and the observation is
persisted *after* it. Those two writes are the only thing that separates "the
create never landed", which stays retryable, from "the object was deleted after
it existed", which is terminal. The pre-create write happens identically in both
cases, so on its own it carries no information at all.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, Sequence

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.executor_types_pb2 import JobResult
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity,
    reconcile_recovery,
    workload_status,
)
from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import (
    DestroyOutcome,
    LaunchOutcome,
    ReconcileSnapshot,
    ReconcileStateWriter,
    WorkloadIdentity,
    WorkloadStatus,
)

if TYPE_CHECKING:
    # Type-only, and deferred at runtime to `_buildDefaultBuilder` below. The
    # Deployment builder constructs real `kubernetes.client` model objects, so
    # importing it at module scope would make this module -- and therefore the
    # error types `ExecutorControlService` names in its except clauses --
    # unimportable without the Kubernetes wheel. The lifecycle dataclasses that
    # both backends share no longer live here; they are in
    # `executor/workload_lifecycle.py`, which carries no wheel at all.
    from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
        IntendedDeployment,
        KubernetesDeploymentBuilder,
    )

from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    HTTP_CONFLICT,
    PROPAGATION_FOREGROUND,
    KubernetesApi,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,  # noqa: F401  re-exported for the control service
    Secret,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_metrics import (
    KubernetesExecutorMetrics,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.reconcile_recovery import (
    RecoveryCase,
)

LOG = logging.getLogger(__name__)
structuredLogger = lumesof_logging.getLogger(__name__)

# The states a row may legitimately hold. Anything else is a corrupt row, and
# every path refuses it rather than one path guessing.
_KNOWN_RECONCILE_STATES = frozenset(
    (
        executor_control_service_pb2.RECONCILE_UNKNOWN,
        executor_control_service_pb2.RECONCILE_INTENDED,
        executor_control_service_pb2.RECONCILE_OBSERVED,
        executor_control_service_pb2.RECONCILE_DESTROYING,
    )
)

DEFAULT_DESTROY_TIMEOUT_SECONDS = 120.0
DEFAULT_DESTROY_POLL_INTERVAL_SECONDS = 0.5


def _buildDefaultBuilder(*, namespace: str) -> "KubernetesDeploymentBuilder":
    """Construct the default Deployment builder, importing it on first use.

    The import lives here rather than at module scope so that importing this
    module -- which `ExecutorControlService` does for every workload-lifecycle
    backend -- does not require the Kubernetes client wheel. Any caller that
    actually reconciles a Deployment reaches this function, so a genuinely
    missing dependency still fails loudly and at a named place.
    """
    from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (  # noqa: PLC0415
        KubernetesDeploymentBuilder,
    )

    return KubernetesDeploymentBuilder(namespace=namespace)


def _extractResourceUid(resource: Any) -> str:
    """The object's uid, or empty when absent or unreadable."""
    metadata = getattr(resource, "metadata", None)
    return str(getattr(metadata, "uid", "") or "")


class KubernetesSpecConflictError(RuntimeError):
    """An object at the deterministic name diverges from the intended workload.

    Terminal by design. The executor does not patch, does not delete and
    recreate, and does not adopt the divergent object: silently adopting it would
    mean a job runs something other than what it asked for, which is worse than a
    loud failure. This is also why no `update` or `patch` verb is granted.
    """

    def __init__(
        self,
        *,
        namespace: str,
        deploymentName: str,
        intendedSpecHash: str,
        observedSpecHash: str,
        identityMatches: bool,
    ) -> None:
        super().__init__(
            "Kubernetes Deployment conflicts with the intended workload "
            f"namespace={namespace} name={deploymentName} "
            f"intended_hash={intendedSpecHash} observed_hash={observedSpecHash} "
            f"identity_matches={identityMatches}"
        )
        self.namespace = namespace
        self.deploymentName = deploymentName
        self.intendedSpecHash = intendedSpecHash
        self.observedSpecHash = observedSpecHash
        self.identityMatches = identityMatches


class KubernetesTerminalWorkloadError(RuntimeError):
    """A managed Deployment that had been observed is gone.

    Manual deletion of a managed Deployment is treated as job failure in v1, not
    as a signal to recreate: recreating it would resurrect a workload a human or a
    controller deliberately deleted.
    """


class KubernetesReconcileStateError(RuntimeError):
    """The durable reconciliation state forbids the requested operation."""


class KubernetesExecutor(Executor):
    """Reconciles one operator instance against one Kubernetes Deployment."""

    def __init__(
        self,
        node_name: str,
        *,
        namespace: str,
        api: KubernetesApi,
        builder: "KubernetesDeploymentBuilder | None" = None,
        metrics: KubernetesExecutorMetrics | None = None,
        destroyTimeoutSeconds: float = DEFAULT_DESTROY_TIMEOUT_SECONDS,
        destroyPollIntervalSeconds: float = DEFAULT_DESTROY_POLL_INTERVAL_SECONDS,
        monotonic: Any = time.monotonic,
        async_sleep: Any = asyncio.sleep,
    ) -> None:
        super().__init__(node_name)
        normalizedNamespace = (namespace or "").strip()
        if not normalizedNamespace:
            raise ValueError("namespace must be provided.")
        if api is None:
            raise ValueError("api must be provided.")
        self._namespace = normalizedNamespace
        self._api = api
        self._builder = builder or _buildDefaultBuilder(namespace=normalizedNamespace)
        self._metrics = metrics if metrics is not None else KubernetesExecutorMetrics()
        self._destroyTimeoutSeconds = float(destroyTimeoutSeconds)
        self._destroyPollIntervalSeconds = float(destroyPollIntervalSeconds)
        self._monotonic = monotonic
        self._async_sleep = async_sleep
        # Launches are serialized per executor, so two concurrent Launch calls
        # for one executor cannot both attempt creation. Determinism of the name
        # makes the second attempt address the same object, but the lock is what
        # keeps both from racing the same create.
        self._launchLock = asyncio.Lock()

    def getNamespace(self) -> str:
        return self._namespace

    def getMetrics(self) -> KubernetesExecutorMetrics:
        return self._metrics

    def getBuilder(self) -> KubernetesDeploymentBuilder:
        return self._builder

    # ---------------------------------------------------------------- Launch

    async def async_launchWorkload(
        self,
        *,
        workload: executor_control_service_pb2.OperatorWorkload,
        snapshot: ReconcileSnapshot,
        stateWriter: ReconcileStateWriter,
    ) -> LaunchOutcome:
        """Validate the workload and idempotently create or adopt the Deployment.

        Never blocks until readiness: it returns pending or running from what it
        observed, and readiness is the caller's polling problem.
        """
        async with self._launchLock:
            # Validation happens before any API call, so a bad workload never
            # reaches the cluster and never advances the reconciliation state.
            intended = self._builder.buildIntendedDeployment(workload)

            if snapshot.reconcileState not in _KNOWN_RECONCILE_STATES:
                # `classifyRecovery` raises on an out-of-range state, so Launch
                # must not silently treat one as launchable. A corrupt row is a
                # refusal on every path, not a create on one of them.
                raise KubernetesReconcileStateError(
                    f"unknown reconcile state: {snapshot.reconcileState}"
                )

            if snapshot.reconcileState == executor_control_service_pb2.RECONCILE_DESTROYING:
                raise KubernetesReconcileStateError(
                    "executor is being destroyed; complete the Destroy before "
                    "launching again."
                )

            if snapshot.reconcileState == executor_control_service_pb2.RECONCILE_OBSERVED:
                # A Launch on an already-observed row must not resurrect an object
                # that was deleted after it existed, so the observation is
                # rechecked rather than assumed.
                existing = await self._async_tryReadDeployment(
                    namespace=intended.namespace,
                    name=intended.deploymentName,
                )
                if existing is None:
                    self._metrics.recordManagedDeploymentDisappeared()
                    self._logManagedDeploymentDisappeared(intended)
                    raise KubernetesTerminalWorkloadError(
                        "the managed Deployment was removed after it existed; "
                        "it is not recreated."
                    )
                self._requireMatchingResource(existing=existing, intended=intended)
                await stateWriter.async_recordObserved()
                await self._async_ensureNodeBindTokenSecret(
                    intended=intended,
                    owner=existing,
                    workload=workload,
                )
                return self._buildLaunchOutcome(
                    intended=intended,
                    observed=existing,
                    message="adopted the existing Deployment",
                )

            # The intended identity is made durable before the create call, so a
            # crash mid-call resolves deterministically instead of leaving a
            # Deployment nothing knows about.
            await stateWriter.async_recordIntended(
                namespace=intended.namespace,
                deploymentName=intended.deploymentName,
                canonicalSpecHash=intended.canonicalSpecHash,
            )

            startedAt = self._monotonic()
            try:
                observed = await self._api.async_createDeployment(
                    namespace=intended.namespace,
                    deployment=intended.deployment,
                )
                self._metrics.recordDeploymentCreate(
                    latencySeconds=self._monotonic() - startedAt
                )
                message = "created the Deployment"
            except KubernetesApiError as exc:
                if not exc.isConflict():
                    raise
                # A 409 is not an error by itself: it is the duplicate-Launch
                # signal, and the canonical spec hash is what resolves it.
                observed = await self._async_resolveConflict(intended=intended)
                self._metrics.recordConflictResolved()
                message = "resolved a create conflict against a matching Deployment"

            # Only now is the object known to exist. This write is what separates
            # a create that never landed from an object deleted after it existed.
            await stateWriter.async_recordObserved()
            await self._async_ensureNodeBindTokenSecret(
                intended=intended,
                owner=observed,
                workload=workload,
            )
            return self._buildLaunchOutcome(
                intended=intended,
                observed=observed,
                message=message,
            )

    async def _async_ensureNodeBindTokenSecret(
        self,
        *,
        intended: IntendedDeployment,
        owner: Any,
        workload: executor_control_service_pb2.OperatorWorkload,
    ) -> None:
        """Create the node's bind-token Secret if absent (design §7.2 step 7).

        Run on every path that ends with the Deployment present, after the
        observation is durable, so a failure here leaves a row at
        `RECONCILE_OBSERVED` whose retried Launch adopts the Deployment and
        lands here again. Owned by the Deployment through its uid, so it is
        deleted with it; `AlreadyExists` is success, because the token is
        deterministic per node and an existing Secret holds the same value.
        Until it exists the sidecar waits on its volume.

        The token's value is written into the Secret and nowhere else: not a
        log line, not an error, not the spec hash.
        """
        ownerUid = _extractResourceUid(owner)
        if not ownerUid:
            # Without a uid the owner reference would name nothing, and the
            # garbage collector would delete the Secret as an orphan.
            raise KubernetesApiError(
                status=0,
                reason="DeploymentUidMissing",
                operation="create_node_bind_token_secret",
            )
        secret = Secret(
            name=intended.nodeBindTokenSecretName,
            type="Opaque",
            data={
                kubernetes_identity.NODE_BIND_TOKEN_SECRET_KEY: base64.b64encode(
                    workload.node_bind_token.encode("utf-8")
                ).decode("ascii"),
            },
        )
        try:
            await self._api.async_createOwnedSecret(
                namespace=intended.namespace,
                secret=secret,
                ownerDeploymentName=intended.deploymentName,
                ownerDeploymentUid=ownerUid,
            )
            LOG.info(
                "KubernetesExecutor created the node bind-token Secret "
                f"namespace={intended.namespace} name={secret.name} "
                f"owner={intended.deploymentName}"
            )
        except KubernetesApiError as exc:
            if not exc.isConflict():
                raise
            LOG.info(
                "KubernetesExecutor node bind-token Secret already exists "
                f"namespace={intended.namespace} name={secret.name}"
            )

    async def _async_resolveConflict(self, *, intended: IntendedDeployment) -> Any:
        existing = await self._async_tryReadDeployment(
            namespace=intended.namespace,
            name=intended.deploymentName,
        )
        if existing is None:
            # It conflicted a moment ago and is absent now. Neither a conflict to
            # resolve nor a confirmed create, so the reconciliation state stays at
            # intended and the Launch remains retryable.
            raise KubernetesApiError(
                status=409,
                reason="ConflictedObjectVanished",
                operation="resolve_create_conflict",
            )
        self._requireMatchingResource(existing=existing, intended=intended)
        return existing

    def _requireMatchingResource(
        self,
        *,
        existing: Any,
        intended: IntendedDeployment,
    ) -> None:
        observedHash = kubernetes_identity.extractSpecHashAnnotation(existing)
        observedLabels = kubernetes_identity.extractIdentityLabels(existing)
        identityMatches = observedLabels == dict(intended.identityLabels)
        if identityMatches and observedHash == intended.canonicalSpecHash:
            return
        self._metrics.recordSpecConflict()
        if not identityMatches:
            # An object at a managed name whose identity is not ours is one this
            # executor did not create, which is the orphan definition. It is
            # counted and logged and never deleted: the executor cannot tell an
            # orphan from a resource a human deliberately preserved.
            self._metrics.recordOrphanObserved()
        structuredLogger.warning(
            "KubernetesExecutor canonical spec conflict "
            f"namespace={intended.namespace} name={intended.deploymentName} "
            f"intended_hash={intended.canonicalSpecHash} observed_hash={observedHash} "
            f"identity_matches={identityMatches}",
            event="lumeflow.executor.kubernetes.spec_conflict",
            attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
        )
        raise KubernetesSpecConflictError(
            namespace=intended.namespace,
            deploymentName=intended.deploymentName,
            intendedSpecHash=intended.canonicalSpecHash,
            observedSpecHash=observedHash,
            identityMatches=identityMatches,
        )

    def _buildLaunchOutcome(
        self,
        *,
        intended: IntendedDeployment,
        observed: Any,
        message: str,
    ) -> LaunchOutcome:
        launchStatus = (
            executor_control_service_pb2.LAUNCH_STATUS_RUNNING
            if workload_status.isDeploymentReady(observed)
            else executor_control_service_pb2.LAUNCH_STATUS_PENDING
        )
        return LaunchOutcome(
            launchStatus=launchStatus,
            namespace=intended.namespace,
            deploymentName=intended.deploymentName,
            canonicalSpecHash=intended.canonicalSpecHash,
            message=message,
        )

    # ------------------------------------------------------------- GetStatus

    async def async_getWorkloadStatus(
        self,
        *,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
    ) -> WorkloadStatus:
        """Read-only Deployment and Pod inspection.

        No side effects, safe for polling, and it never mutates or repairs cluster
        state. Repairing on read would make polling frequency a correctness input.
        """
        deploymentName = snapshot.deploymentName or self._resolveDeploymentName(identity)
        needsRead = reconcile_recovery.recoveryNeedsDeploymentRead(
            hasMetadata=True,
            reconcileState=snapshot.reconcileState,
        )
        # The configured namespace is never a fallback here either, for the same
        # reason Destroy states in `_async_destroyWorkloadLocked`: every workload
        # runs in its service identity's namespace, so `self._namespace` names no
        # Pod of this workload. Substituting it would read an empty namespace and
        # report the Deployment gone -- TERMINAL_DELETED, a permanent job failure
        # -- on a job whose Pods are running.
        #
        # Only the states that observe the object need a namespace, and every one
        # of them is a state Launch reached, which persists `intended` (namespace
        # included) before the create. So an empty namespace here is a bug in the
        # row, not a row that never launched: cases 1 through 3 of the recovery
        # ladder never read, and this raise cannot reach them.
        namespace = ""
        if needsRead:
            namespace = snapshot.namespace
            if not namespace:
                raise KubernetesReconcileStateError(
                    "the reconciliation row for executor "
                    f"{identity.executorId} is at reconcile state "
                    f"{snapshot.reconcileState} but records no namespace; a "
                    "Launch persists the namespace before it creates anything, "
                    "so this row cannot be read against the cluster"
                )
        deployment: Any | None = None
        hashMatches: bool | None = None
        if needsRead:
            deployment = await self._async_tryReadDeployment(
                namespace=namespace,
                name=deploymentName,
            )
            if deployment is not None:
                # NOTE: asymmetry with Destroy, which passes the *pure* hash
                # comparison here. This caller passes hash-AND-ownership, so a
                # stranger at the managed name classifies as SPEC_CONFLICT and is
                # reported FAILED, which is what a status read should say. Destroy
                # cannot use this predicate: it must tear down its own object even
                # when the spec has drifted, so it separates the two questions and
                # applies ownership as its own gate. Both readings collapse to the
                # same branch set; only the reason differs.
                hashMatches = self._resourceMatchesSnapshot(
                    existing=deployment,
                    identity=identity,
                    snapshot=snapshot,
                )
        case = reconcile_recovery.classifyRecovery(
            hasMetadata=True,
            reconcileState=snapshot.reconcileState,
            deploymentPresent=None if not needsRead else deployment is not None,
            hashMatches=hashMatches,
        )

        if case is RecoveryCase.RESUME_DESTROY:
            return WorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_TERMINATED,
                message="a Destroy is in progress for this executor",
            )
        if case is RecoveryCase.LAUNCHABLE:
            return WorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                message="executor is created and no launch has been attempted",
            )
        if case is RecoveryCase.RETRYABLE_CREATE:
            return WorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                message=(
                    "the intended Deployment is recorded but was never observed; "
                    "a launch retry is safe"
                ),
            )
        if case is RecoveryCase.TERMINAL_DELETED:
            self._metrics.recordManagedDeploymentDisappeared()
            self._logManagedDeploymentDisappearedByName(
                namespace=namespace,
                deploymentName=deploymentName,
            )
            return WorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                message=(
                    "the managed Deployment was removed after it existed; the job "
                    "is failed and the Deployment is not recreated"
                ),
            )
        if case is RecoveryCase.SPEC_CONFLICT:
            self._metrics.recordSpecConflict()
            observedHash = kubernetes_identity.extractSpecHashAnnotation(deployment)
            return WorkloadStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                message=(
                    "the Deployment at the managed name does not match the "
                    f"recorded identity; observed_hash={observedHash} "
                    f"recorded_hash={snapshot.canonicalSpecHash}"
                ),
            )

        pods = await self._api.async_listPods(
            namespace=namespace,
            labelSelector=kubernetes_identity.buildWorkloadLabelSelector(identity),
        )
        return workload_status.mapWorkloadStatus(
            deployment=deployment,
            pods=pods,
            metrics=self._metrics,
        )

    def _resourceMatchesSnapshot(
        self,
        *,
        existing: Any,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
    ) -> bool:
        """Decide the hash-match predicate the recovery ladder consults.

        The recorded canonical hash is the whole test, because the hash is taken
        over the object *including* its label set: an object whose annotation
        matches necessarily carries the labels we rendered, so re-comparing the
        full label set adds nothing. It would also add a coupling this path cannot
        honor -- a status read has no workload, only the ids on the row, and the
        operator name that one of the labels carries lives on the workload.

        The executor-id label is still checked, because it is derivable from the
        row alone and it is what separates an object that is not ours at all -- an
        orphan -- from one of ours that has diverged.
        """
        if not self._resourceIsOwnedByThisExecutor(
            existing=existing, identity=identity
        ):
            self._metrics.recordOrphanObserved()
            structuredLogger.warning(
                "KubernetesExecutor observed orphan at a managed name "
                f"namespace={snapshot.namespace} "
                f"name={snapshot.deploymentName} "
                f"observed_labels={kubernetes_identity.extractIdentityLabels(existing)}",
                event="lumeflow.executor.kubernetes.orphan_observed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
            return False
        return self._hashMatchesSnapshot(existing=existing, snapshot=snapshot)

    @staticmethod
    def _resourceIsOwnedByThisExecutor(
        *,
        existing: Any,
        identity: WorkloadIdentity,
    ) -> bool:
        """Whether this object was rendered by this executor, for this executor.

        Ownership, and nothing about the spec. Only this builder writes
        `lumeflow-executor-id`, and only with the id of the executor the object is
        being rendered for, so the label is sufficient and it is derivable from the
        row alone -- no workload and no recorded hash required.

        Kept separate from the spec-hash comparison because the two questions have
        different answers for Destroy: an object of ours whose spec has drifted is
        still ours to tear down, while an object that is not ours must not be
        touched no matter what its spec says (§7.8).
        """
        observedLabels = kubernetes_identity.extractIdentityLabels(existing)
        observedExecutorId = observedLabels.get(
            kubernetes_identity.LABEL_EXECUTOR_ID_KEY, ""
        )
        return observedExecutorId == kubernetes_identity.normalizeLabelValue(
            identity.executorId
        )

    @staticmethod
    def _hashMatchesSnapshot(
        *,
        existing: Any,
        snapshot: ReconcileSnapshot,
    ) -> bool:
        """Whether the object's recorded annotation equals the recorded hash.

        Pure, with no metric or log side effect, so a caller that needs the
        comparison for classification does not also emit an orphan observation.
        """
        observedHash = kubernetes_identity.extractSpecHashAnnotation(existing)
        return bool(observedHash) and observedHash == snapshot.canonicalSpecHash

    # --------------------------------------------------------------- Destroy

    async def async_destroyWorkload(
        self,
        *,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
        stateWriter: ReconcileStateWriter,
    ) -> DestroyOutcome:
        """Foreground-delete the Deployment and wait for it and its Pods to go.

        Metadata is the only record of what to clean up, so it is discarded by the
        caller only when this returns completed. On timeout or API failure the
        metadata survives and the Destroy is retryable; deleting it first would
        convert a transient API failure into a permanent orphan.

        Serialized against Launch on the same lock. The executor handle is stored
        on the metadata row, so one lock covers every lifecycle call for one
        executor, and a teardown wait deliberately holds it: a Launch must not
        race a teardown of the same executor.
        """
        async with self._launchLock:
            return await self._async_destroyWorkloadLocked(
                identity=identity,
                snapshot=snapshot,
                stateWriter=stateWriter,
            )

    async def _async_destroyWorkloadLocked(
        self,
        *,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
        stateWriter: ReconcileStateWriter,
    ) -> DestroyOutcome:
        # Re-read after the lock, never before it (operator design §7.7). The
        # snapshot this call was handed was read when the RPC arrived; if a
        # Launch held the lock, that was before the Launch persisted where it
        # put the object, so the snapshot describes a workload that no longer
        # exists in that shape. The re-read happens here, having waited.
        #
        # What it re-reads is the state writer's own record of this executor --
        # the in-process `ExecutorMetadata` every transition is persisted from
        # -- not a fresh query of the reconciliation row. That object is never
        # behind the row, because the row is written from it, and the lock this
        # method holds is process-local, so no other writer exists for a query
        # to find.
        snapshot = await stateWriter.async_readSnapshot()

        # The configured namespace is never a fallback. Every workload runs in
        # its service identity's namespace, so `self._namespace` names no Pod;
        # substituting it would read an empty namespace, find nothing, and
        # report a completed teardown while the Deployment stood -- the orphan
        # §7.8 forbids creating automatically.
        namespace = snapshot.namespace
        if not namespace:
            # Nothing was ever created. Launch persists `intended` -- namespace
            # included -- *before* the create call (§7.8), so a row with no
            # namespace is a row whose Launch never reached the API server. The
            # name is deliberately not recomputed here: a recomputed name plus a
            # guessed namespace is a delete aimed at an object this executor may
            # never have made.
            return DestroyOutcome(
                completed=True,
                message="no Kubernetes resource was ever recorded for this executor",
            )
        deploymentName = snapshot.deploymentName or self._resolveDeploymentName(identity)
        if not deploymentName:
            return DestroyOutcome(
                completed=True,
                message="no Kubernetes resource was ever recorded for this executor",
            )

        # Destroy consults the same authority Launch and GetStatus do. Deleting on
        # a recomputed name alone would foreground-delete whatever happens to sit
        # there -- including an object this executor counted as an orphan moments
        # earlier, and including a name it never created at all (§7.6 case 3).
        needsRead = reconcile_recovery.recoveryNeedsDeploymentRead(
            hasMetadata=True,
            reconcileState=snapshot.reconcileState,
        )
        deployment: Any | None = None
        hashMatches: bool | None = None
        if needsRead:
            deployment = await self._async_tryReadDeployment(
                namespace=namespace,
                name=deploymentName,
            )
            if deployment is not None:
                # NOTE: asymmetry with GetStatus, which passes hash-AND-ownership
                # here. This caller passes the *pure* hash comparison for two
                # reasons: the ownership gate below owns the orphan metric, so
                # classifying must not emit it too; and Destroy treats ADOPT and
                # SPEC_CONFLICT identically, because its own drifted object is
                # still its own object to tear down. Ownership is applied
                # separately, as a gate, rather than folded in here.
                hashMatches = self._hashMatchesSnapshot(
                    existing=deployment,
                    snapshot=snapshot,
                )
        case = reconcile_recovery.classifyRecovery(
            hasMetadata=True,
            reconcileState=snapshot.reconcileState,
            deploymentPresent=None if not needsRead else deployment is not None,
            hashMatches=hashMatches,
        )

        if case is RecoveryCase.LAUNCHABLE:
            # §7.6 case 3 says no Deployment is expected here and that an object
            # at this name is Launch's 409 path to resolve "rather than here".
            # That reasoning is about a *stranger*, and it still holds for one.
            #
            # An object carrying our own executor-id label is a different thing:
            # an UNKNOWN row alongside our own Deployment is exactly what a Launch
            # racing this Destroy produces. The snapshot was read before the lock
            # was taken, so it can say UNKNOWN while a Launch that has since
            # completed left a real Deployment behind. Returning completed here
            # makes the caller delete the row and strands that Deployment with no
            # metadata behind it -- an orphan by §7.8's own definition, which
            # §7.8 then forbids reclaiming automatically. So the cluster, not the
            # possibly-stale row, decides whether there is anything to tear down.
            raced = await self._async_tryReadDeployment(
                namespace=namespace,
                name=deploymentName,
            )
            if raced is None or not self._resourceIsOwnedByThisExecutor(
                existing=raced,
                identity=identity,
            ):
                return DestroyOutcome(
                    completed=True,
                    message=(
                        "executor was created and never launched; no Kubernetes "
                        "resource of its own exists to tear down"
                    ),
                )
            LOG.warning(
                "KubernetesExecutor destroy found its own Deployment against an "
                f"unlaunched row; a Launch raced this Destroy namespace={namespace} "
                f"name={deploymentName}"
            )
            deployment = raced

        if case in (RecoveryCase.RETRYABLE_CREATE, RecoveryCase.TERMINAL_DELETED):
            # Nothing is there. Destroy is idempotent, so an absent Deployment is
            # a completed teardown rather than a failure. The disappearance is not
            # counted again here; GetStatus owns that metric.
            return DestroyOutcome(
                completed=True,
                message="the managed Deployment is already absent",
            )

        if case is RecoveryCase.RESUME_DESTROY:
            # Case 2 matches before any read, so this row has not been read yet.
            # Foreground propagation keeps a terminating object readable, so a
            # genuine resume still finds and matches its own object.
            deployment = await self._async_tryReadDeployment(
                namespace=namespace,
                name=deploymentName,
            )

        # The ownership gate. It is deliberately ownership only, not the full
        # spec match: SPEC_CONFLICT here means our own object's spec has drifted,
        # and refusing to tear that down would leak a running Deployment forever,
        # since the metadata is retained and every retry would refuse again.
        if deployment is not None and not self._resourceIsOwnedByThisExecutor(
            existing=deployment,
            identity=identity,
        ):
            return self._buildDestroyRefusal(
                namespace=namespace,
                deploymentName=deploymentName,
                observed=deployment,
                snapshot=snapshot,
            )

        # The uid observed by the ownership gate. Passing it as a delete
        # precondition closes the window between that read and this call: without
        # it the object could be deleted and recreated in between and this call
        # would tear down the replacement. Empty when the object was already
        # absent, in which case the delete is expected to 404 anyway.
        preconditionUid = _extractResourceUid(deployment)

        # Written before the delete call, so a restart mid-Destroy resumes the
        # Destroy rather than misreading it as a launch that never landed.
        await stateWriter.async_recordDestroying()

        try:
            await self._api.async_deleteDeployment(
                namespace=namespace,
                name=deploymentName,
                propagationPolicy=PROPAGATION_FOREGROUND,
                preconditionUid=preconditionUid,
            )
        except KubernetesApiError as exc:
            if exc.status == HTTP_CONFLICT and preconditionUid:
                # The uid precondition failed: the object we verified is gone and
                # something else now holds the name. Not ours to delete, and a
                # retry would re-read and re-decide rather than repeat this.
                return self._buildDestroyRefusal(
                    namespace=namespace,
                    deploymentName=deploymentName,
                    observed=deployment,
                    snapshot=snapshot,
                )
            if not exc.isNotFound():
                # Cancel and delete paths retry, so a transient failure must leave
                # the metadata behind rather than fail permanently. A failed
                # connection has no HTTP status to quote.
                if isinstance(exc, KubernetesApiConnectionError):
                    failure = "the connection to the API server failed"
                    logFailure = "connection_failed"
                else:
                    failure = f"status {exc.status}"
                    logFailure = f"status={exc.status}"
                LOG.warning(
                    f"KubernetesExecutor destroy delete failed namespace={namespace} "
                    f"name={deploymentName} {logFailure}"
                )
                return DestroyOutcome(
                    completed=False,
                    message=f"Deployment delete failed: {failure}",
                )
            # An already-absent Deployment is success, not NOT_FOUND: a retry
            # after a successful deletion must not fail.

        return await self._async_awaitTeardown(
            namespace=namespace,
            deploymentName=deploymentName,
            labelSelector=kubernetes_identity.buildWorkloadLabelSelector(identity),
        )

    def _buildDestroyRefusal(
        self,
        *,
        namespace: str,
        deploymentName: str,
        observed: Any | None,
        snapshot: ReconcileSnapshot,
    ) -> DestroyOutcome:
        """Refuse to delete an object this executor did not create.

        §7.8 item 3: an orphan at a managed name is never deleted automatically.
        The refusal is deliberately not `completed`, so the caller retains the
        metadata -- but it is also not a transient failure, and a retry will
        refuse identically until a human resolves it. Returning success here would
        foreground-delete a stranger's Deployment and its Pods.
        """
        self._metrics.recordOrphanObserved()
        observedHash = kubernetes_identity.extractSpecHashAnnotation(observed)
        observedLabels = kubernetes_identity.extractIdentityLabels(observed)
        structuredLogger.warning(
            "KubernetesExecutor refused to destroy a resource it does not own "
            f"namespace={namespace} name={deploymentName} "
            f"observed_hash={observedHash} recorded_hash={snapshot.canonicalSpecHash} "
            f"observed_labels={observedLabels}",
            event="lumeflow.executor.kubernetes.destroy_refused_not_owned",
            attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
        )
        return DestroyOutcome(
            completed=False,
            orphanAtManagedName=True,
            message=(
                "refusing to delete the Deployment at the managed name: it does "
                f"not match the recorded identity; observed_hash={observedHash} "
                f"recorded_hash={snapshot.canonicalSpecHash}"
            ),
        )

    async def _async_awaitTeardown(
        self,
        *,
        namespace: str,
        deploymentName: str,
        labelSelector: str,
    ) -> DestroyOutcome:
        deadline = self._monotonic() + self._destroyTimeoutSeconds
        while True:
            deployment = await self._async_tryReadDeployment(
                namespace=namespace,
                name=deploymentName,
            )
            pods = await self._api.async_listPods(
                namespace=namespace,
                labelSelector=labelSelector,
            )
            if deployment is None and not pods:
                return DestroyOutcome(
                    completed=True,
                    message="Deployment and selected Pods are gone",
                )
            if self._monotonic() >= deadline:
                self._metrics.recordDestroyTimeout()
                remainingPods = len(pods)
                LOG.warning(
                    "KubernetesExecutor destroy timed out waiting for teardown "
                    f"namespace={namespace} name={deploymentName} "
                    f"deployment_present={deployment is not None} "
                    f"remaining_pods={remainingPods}"
                )
                return DestroyOutcome(
                    completed=False,
                    message=(
                        "timed out waiting for teardown "
                        f"deployment_present={deployment is not None} "
                        f"remaining_pods={remainingPods}"
                    ),
                )
            await self._async_sleep(self._destroyPollIntervalSeconds)

    # ----------------------------------------------------------------- Utils

    async def _async_tryReadDeployment(self, *, namespace: str, name: str) -> Any | None:
        try:
            return await self._api.async_readDeployment(namespace=namespace, name=name)
        except KubernetesApiError as exc:
            if exc.isNotFound():
                return None
            raise

    @staticmethod
    def _resolveDeploymentName(identity: WorkloadIdentity) -> str:
        if not identity.jobId or not identity.executorId:
            return ""
        return kubernetes_identity.buildDeploymentName(
            jobId=identity.jobId,
            executorId=identity.executorId,
        )

    def _logManagedDeploymentDisappeared(self, intended: IntendedDeployment) -> None:
        self._logManagedDeploymentDisappearedByName(
            namespace=intended.namespace,
            deploymentName=intended.deploymentName,
        )

    @staticmethod
    def _logManagedDeploymentDisappearedByName(
        *,
        namespace: str,
        deploymentName: str,
    ) -> None:
        structuredLogger.warning(
            "KubernetesExecutor managed Deployment disappeared "
            f"namespace={namespace} name={deploymentName}",
            event="lumeflow.executor.kubernetes.managed_deployment_disappeared",
            attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
        )

    # --------------------------------------- Executor base-class compatibility

    async def async_getAppStatus(self, appId: str) -> JobResult:
        """Not supported on this backend.

        The CAS-shaped `appId` surface cannot express the reconciliation snapshot
        that every Kubernetes status read needs, so the control service calls
        `async_getWorkloadStatus` instead. Raising here rather than returning a
        plausible empty `JobResult` keeps a mis-wired caller loud.
        """
        raise NotImplementedError(
            "KubernetesExecutor status is read through async_getWorkloadStatus; "
            f"appId={appId!r} has no Kubernetes meaning."
        )

    async def async_launchApp(self, *args: Any, **kwargs: Any) -> JobResult:
        """Not supported: use async_launchWorkload with the typed workload."""
        raise NotImplementedError(
            "KubernetesExecutor launches through async_launchWorkload."
        )

    async def async_killProcess(self, job_id: str) -> None:
        """Not supported: teardown is Deployment deletion, not process signalling."""
        raise NotImplementedError(
            "KubernetesExecutor teardown runs through async_destroyWorkload; "
            f"job_id={job_id!r} has no process to signal."
        )

    async def async_close(self) -> None:
        """No-op.

        The Kubernetes API client and its thread pool are owned by the controller
        and shared across every executor in the process, so closing them here
        would tear down the transport other executors are still using.
        """
        return


def summarizePods(pods: Sequence[Any]) -> str:
    """Render Pod names for logging without assuming metadata is populated."""
    names = []
    for pod in pods:
        metadata = getattr(pod, "metadata", None)
        name = getattr(metadata, "name", None)
        names.append(name if isinstance(name, str) else "<unnamed>")
    return ",".join(names)
