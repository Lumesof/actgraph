"""Lifecycle tests for the Kubernetes operator executor.

Every test runs against the failing-capable fake API rather than a mock, so the
409, 404, timeout, and malformed-object paths are actually reachable and the
ordering of reconciliation writes relative to API calls can be asserted instead
of assumed.
"""

from __future__ import annotations

import asyncio
import base64
import copy
import datetime
import logging
import unittest
import uuid

from kubernetes.client.models.v1_deployment_status import V1DeploymentStatus

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
    WorkloadValidationError,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    HTTP_CONFLICT,
    PROPAGATION_FOREGROUND,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor import (
    KubernetesExecutor,
    KubernetesReconcileStateError,
    KubernetesSpecConflictError,
    KubernetesTerminalWorkloadError,
    ReconcileSnapshot,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    NamespaceSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_metrics import (
    KubernetesExecutorMetrics,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE,
    OPERATION_CREATE_OWNED_SECRET,
    OPERATION_DELETE,
    OPERATION_LIST_PODS,
    OPERATION_READ,
    FakeKubernetesApi,
    RecordedReconcileRow,
    RecordingReconcileStateWriter,
    buildPod,
    buildRunningContainerStatus,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.workload_fixtures import (
    IDENTITY_HASH,
    IDENTITY_NAMESPACE,
    buildOperatorWorkload,
)

logging.basicConfig(level=logging.INFO)

# The executor's configured operator namespace. It no longer names any Pod:
# every workload carries identity placement, so the Deployment goes into the
# identity's namespace and this value survives only as the executor's
# construction argument -- which is exactly why the two are separate constants
# here. A builder that fell back to the configured namespace would put objects
# under `NAMESPACE`, and every assertion below would name the wrong key.
NAMESPACE = "lumeflow-operators"
DEPLOYMENT_NAMESPACE = IDENTITY_NAMESPACE
UNKNOWN = executor_control_service_pb2.RECONCILE_UNKNOWN
INTENDED = executor_control_service_pb2.RECONCILE_INTENDED
OBSERVED = executor_control_service_pb2.RECONCILE_OBSERVED
DESTROYING = executor_control_service_pb2.RECONCILE_DESTROYING


class _FakeClock:
    """A monotonic clock the destroy wait loop can be driven against."""

    def __init__(self, *, step: float = 1.0) -> None:
        self._now = 0.0
        self._step = step

    def __call__(self) -> float:
        return self._now

    async def async_sleep(self, seconds: float) -> None:
        self._now += max(seconds, self._step)


class KubernetesExecutorTestBase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.api = FakeKubernetesApi()
        # Both namespaces exist, as they do on a cluster: the Security
        # Controller creates the identity namespace before any Pod is placed in
        # it, and the fake answers 404 on a create into a namespace that is not
        # there, exactly as the API server does.
        for name in (NAMESPACE, DEPLOYMENT_NAMESPACE):
            self.api.putNamespace(NamespaceSpec(name=name))
        self.metrics = KubernetesExecutorMetrics()
        self.builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)
        self.jobId = str(uuid.uuid4())
        self.executorId = str(uuid.uuid4())
        self.clock = _FakeClock()
        self.executor = KubernetesExecutor(
            "executor-node",
            namespace=NAMESPACE,
            api=self.api,
            builder=self.builder,
            metrics=self.metrics,
            destroyTimeoutSeconds=5.0,
            destroyPollIntervalSeconds=1.0,
            monotonic=self.clock,
            async_sleep=self.clock.async_sleep,
        )
        self.workload = buildOperatorWorkload(
            jobId=self.jobId,
            executorId=self.executorId,
        )
        self.identity = WorkloadIdentity(
            jobId=self.jobId,
            executorId=self.executorId,
            operatorName="sorter",
        )
        self.expectedName = kubernetes_identity.buildDeploymentName(
            jobId=self.jobId,
            executorId=self.executorId,
        )
        self.row = RecordedReconcileRow()

    def buildWriter(self) -> RecordingReconcileStateWriter:
        """A writer over the test's one shared row.

        Production caches one `_ExecutorMetadata` per executor and every call
        for that executor mutates and reads it, so Launch's `intended` write is
        visible to a Destroy that was waiting on the lock. Giving each writer a
        private row would hide exactly the case Destroy's re-read exists for.
        """
        return RecordingReconcileStateWriter(api=self.api, row=self.row)

    def seedRow(self, snapshot: ReconcileSnapshot) -> ReconcileSnapshot:
        """Make `snapshot` the durable row, and hand it back.

        A snapshot a test hands to Destroy is what the caller read when the RPC
        arrived; the durable row is what Destroy re-reads after the lock. In
        production the two come from one `_ExecutorMetadata`, so a test that
        builds a snapshot describing a persisted workload has to persist it,
        or it is describing a row that does not exist.
        """
        self.row.reconcileState = snapshot.reconcileState
        self.row.namespace = snapshot.namespace
        self.row.deploymentName = snapshot.deploymentName
        self.row.canonicalSpecHash = snapshot.canonicalSpecHash
        return snapshot

    def observedSnapshot(self, specHash: str) -> ReconcileSnapshot:
        return self.seedRow(
            ReconcileSnapshot(
                reconcileState=OBSERVED,
                namespace=DEPLOYMENT_NAMESPACE,
                deploymentName=self.expectedName,
                canonicalSpecHash=specHash,
            )
        )


class LaunchTests(KubernetesExecutorTestBase):
    async def test_launchCreatesTheDeploymentAndReturnsPending(self) -> None:
        writer = self.buildWriter()
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=writer,
        )
        self.assertEqual(outcome.deploymentName, self.expectedName)
        self.assertEqual(outcome.namespace, DEPLOYMENT_NAMESPACE)
        self.assertRegex(outcome.canonicalSpecHash, r"^[0-9a-f]{64}$")
        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 1)
        self.assertEqual(self.metrics.deploymentCreates, 1)
        self.assertGreaterEqual(self.metrics.deploymentCreateLatencyLastSeconds, 0.0)
        self.assertEqual(
            self.metrics.getDeploymentCreateLatencyMeanSeconds(),
            self.metrics.deploymentCreateLatencyLastSeconds,
        )

    async def test_launchReturnsRunningWhenTheDeploymentIsAlreadyReady(self) -> None:
        intended = self.builder.buildIntendedDeployment(self.workload)
        served = copy.deepcopy(intended.deployment)
        served.status = V1DeploymentStatus(replicas=1, ready_replicas=1)
        # A served object always carries the uid the API server assigned; the
        # bind-token Secret's owner reference names it.
        served.metadata.uid = "uid-served"
        self.api.putDeployment(served)
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )

    async def test_hashRecomputedFromTheStoredObjectMatchesTheIntendedHash(
        self,
    ) -> None:
        """A real round trip, not a hand-built served object.

        The stored object comes back through the fake's create path, so it carries
        the metadata bookkeeping *and* the spec defaults a real API server fills
        in. The invariant is not relied on in production -- the hash is always
        compared against the recorded annotation, never recomputed from a server
        object -- but it is the only thing that would catch a future caller who
        recomputes, so it is worth actually being true.
        """
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        stored = self.api.deployments[(DEPLOYMENT_NAMESPACE, self.expectedName)]
        # The fake really did default spec fields, or this proves nothing.
        self.assertEqual(stored.spec.template.spec.restart_policy, "Always")
        self.assertEqual(stored.spec.revision_history_limit, 10)
        self.assertEqual(
            stored.spec.template.spec.containers[0].image_pull_policy, "IfNotPresent"
        )
        self.assertTrue(stored.spec.template.spec.enable_service_links)
        # And the fake really did elide the omitempty zero, so this test cannot
        # be passing because the fake echoed our own value back at us.
        self.assertIsNone(
            stored.spec.template.spec.init_containers[0]
            .startup_probe.initial_delay_seconds
        )
        self.assertEqual(
            kubernetes_identity.computeCanonicalSpecHash(stored),
            outcome.canonicalSpecHash,
        )
        # And the native-sidecar marker survived the round trip.
        self.assertEqual(
            stored.spec.template.spec.init_containers[0].restart_policy, "Always"
        )

    async def test_intendedIsPersistedBeforeTheCreateAndObservedAfterIt(self) -> None:
        """The write ordering is the whole restart-recovery argument.

        Intended must be durable before the create is attempted, and observed
        must only follow a confirmed create; the fake's call log is what makes the
        interleaving checkable rather than assumed.
        """
        writer = self.buildWriter()
        await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=writer,
        )
        self.assertEqual(writer.states(), ["intended", "observed"])
        intendedWrite = writer.writes[0][1]
        observedWrite = writer.writes[1][1]
        self.assertEqual(intendedWrite["callsBefore"], 0)
        self.assertEqual(intendedWrite["deploymentName"], self.expectedName)
        self.assertEqual(intendedWrite["namespace"], DEPLOYMENT_NAMESPACE)
        self.assertEqual(observedWrite["callsBefore"], 1)
        # The bind-token Secret follows the durable observation (§7.2 step 7).
        self.assertEqual(
            self.api.callOperations(),
            [OPERATION_CREATE, OPERATION_CREATE_OWNED_SECRET],
        )

    async def test_repeatedLaunchResolvesTheConflictWithoutASecondObject(self) -> None:
        first = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        writer = self.buildWriter()
        second = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(
                reconcileState=INTENDED,
                namespace=DEPLOYMENT_NAMESPACE,
                deploymentName=first.deploymentName,
                canonicalSpecHash=first.canonicalSpecHash,
            ),
            stateWriter=writer,
        )
        self.assertEqual(second.deploymentName, first.deploymentName)
        self.assertEqual(second.canonicalSpecHash, first.canonicalSpecHash)
        self.assertEqual(len(self.api.deployments), 1)
        self.assertEqual(self.metrics.deploymentCreateConflictsResolved, 1)
        self.assertEqual(writer.states(), ["intended", "observed"])

    async def test_conflictWithADivergentSpecHashFailsImmutably(self) -> None:
        divergent = self.builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=self.jobId,
                executorId=self.executorId,
                operatorImage="registry.example.com/operator@sha256:" + "f" * 64,
            )
        )
        self.api.putDeployment(divergent.deployment)
        writer = self.buildWriter()
        with self.assertRaises(KubernetesSpecConflictError) as ctx:
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=writer,
            )
        self.assertTrue(ctx.exception.identityMatches)
        self.assertEqual(
            ctx.exception.observedSpecHash, divergent.canonicalSpecHash
        )
        self.assertEqual(self.metrics.canonicalSpecConflicts, 1)
        # Identity matched, so this is a divergent object of ours, not an orphan.
        self.assertEqual(self.metrics.orphansObserved, 0)
        # The reconciliation state stays at intended: nothing was observed.
        self.assertEqual(writer.states(), ["intended"])
        # And the divergent object is untouched: no patch, no delete, no adopt.
        self.assertEqual(
            self.api.callOperations(), [OPERATION_CREATE, OPERATION_READ]
        )

    async def test_conflictWithDivergentIdentityIsCountedAsAnOrphan(self) -> None:
        stranger = self.builder.buildIntendedDeployment(
            buildOperatorWorkload(jobId=str(uuid.uuid4()), executorId=str(uuid.uuid4()))
        )
        stranger.deployment.metadata.name = self.expectedName
        self.api.putDeployment(stranger.deployment)
        with self.assertRaises(KubernetesSpecConflictError) as ctx:
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=self.buildWriter(),
            )
        self.assertFalse(ctx.exception.identityMatches)
        self.assertEqual(self.metrics.orphansObserved, 1)
        # Never deleted automatically.
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 0)
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)

    async def test_objectMissingTheSpecHashAnnotationIsAConflict(self) -> None:
        intended = self.builder.buildIntendedDeployment(self.workload)
        unannotated = copy.deepcopy(intended.deployment)
        unannotated.metadata.annotations = None
        self.api.putDeployment(unannotated)
        with self.assertRaises(KubernetesSpecConflictError) as ctx:
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=self.buildWriter(),
            )
        self.assertEqual(ctx.exception.observedSpecHash, "")

    async def test_conflictWhoseObjectVanishesIsNotSilentlyTreatedAsSuccess(self) -> None:
        self.api.queueApiError(OPERATION_CREATE, status=HTTP_CONFLICT)
        writer = self.buildWriter()
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=writer,
            )
        self.assertTrue(ctx.exception.isConflict())
        self.assertEqual(writer.states(), ["intended"])

    async def test_validationFailsBeforeAnyApiCallOrStateWrite(self) -> None:
        broken = buildOperatorWorkload(jobId=self.jobId, executorId=self.executorId)
        broken.kubernetes_placement.operator_resources.cpu_limit = ""
        writer = self.buildWriter()
        with self.assertRaises(WorkloadValidationError):
            await self.executor.async_launchWorkload(
                workload=broken,
                snapshot=ReconcileSnapshot(),
                stateWriter=writer,
            )
        self.assertEqual(self.api.calls, [])
        self.assertEqual(writer.writes, [])

    async def test_timeoutOnCreateLeavesTheStateAtIntendedSoRetryResolvesIt(self) -> None:
        self.api.queueTimeout(OPERATION_CREATE)
        writer = self.buildWriter()
        with self.assertRaises(KubernetesApiTimeoutError):
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=writer,
            )
        self.assertEqual(writer.states(), ["intended"])

    async def test_concurrentLaunchesAreSerializedPerExecutor(self) -> None:
        writers = [self.buildWriter() for _ in range(4)]
        results = await asyncio.gather(
            *(
                self.executor.async_launchWorkload(
                    workload=self.workload,
                    snapshot=ReconcileSnapshot(),
                    stateWriter=writer,
                )
                for writer in writers
            ),
            return_exceptions=True,
        )
        self.assertEqual(len(self.api.deployments), 1)
        names = {
            outcome.deploymentName
            for outcome in results
            if not isinstance(outcome, BaseException)
        }
        self.assertEqual(names, {self.expectedName})
        self.assertEqual(self.metrics.deploymentCreates, 1)
        self.assertEqual(self.metrics.deploymentCreateConflictsResolved, 3)

    async def test_launchWhileDestroyingIsRefused(self) -> None:
        writer = self.buildWriter()
        with self.assertRaises(KubernetesReconcileStateError):
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(
                    reconcileState=DESTROYING,
                    namespace=DEPLOYMENT_NAMESPACE,
                    deploymentName=self.expectedName,
                ),
                stateWriter=writer,
            )
        self.assertEqual(self.api.calls, [])
        self.assertEqual(writer.writes, [])

    async def test_launchAtObservedWithTheObjectGoneRefusesToRecreateIt(self) -> None:
        writer = self.buildWriter()
        with self.assertRaises(KubernetesTerminalWorkloadError):
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=self.observedSnapshot("abc"),
                stateWriter=writer,
            )
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 0)
        self.assertEqual(self.metrics.managedDeploymentsDisappeared, 1)
        self.assertEqual(writer.writes, [])

    async def test_launchAtObservedAdoptsAMatchingObject(self) -> None:
        first = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        writer = self.buildWriter()
        adopted = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=self.observedSnapshot(first.canonicalSpecHash),
            stateWriter=writer,
        )
        self.assertEqual(adopted.deploymentName, first.deploymentName)
        self.assertIn("adopted", adopted.message)
        self.assertEqual(writer.states(), ["observed"])
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 1)


class GetStatusTests(KubernetesExecutorTestBase):
    async def test_unknownStateReportsPendingWithoutReadingTheCluster(self) -> None:
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=ReconcileSnapshot(reconcileState=UNKNOWN),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertIn("no launch has been attempted", status.message)
        self.assertEqual(self.api.calls, [])

    async def test_destroyingStateReportsTerminatedWithoutReadingTheCluster(self) -> None:
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=ReconcileSnapshot(
                reconcileState=DESTROYING,
                namespace=DEPLOYMENT_NAMESPACE,
                deploymentName=self.expectedName,
            ),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_TERMINATED,
        )
        self.assertEqual(self.api.calls, [])

    async def test_aRowThatObservesTheClusterWithNoNamespaceIsRefused(self) -> None:
        """No fallback to the configured namespace on a read, either.

        The configured namespace is the control namespace; no operator Pod is
        ever in it. Falling back to it would read an empty namespace, find no
        Deployment, and classify OBSERVED-and-absent as TERMINAL_DELETED -- a
        permanent job failure reported against a job whose Pods are running.
        Launch persists the namespace before it creates anything, so a row that
        reached OBSERVED and carries none is corrupt and says so.
        """
        launchedName = self.expectedName
        await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        for state in (INTENDED, OBSERVED):
            with self.subTest(reconcileState=state):
                with self.assertRaises(KubernetesReconcileStateError) as caught:
                    await self.executor.async_getWorkloadStatus(
                        identity=self.identity,
                        snapshot=ReconcileSnapshot(
                            reconcileState=state,
                            namespace="",
                            deploymentName=launchedName,
                            canonicalSpecHash="a" * 64,
                        ),
                    )
                self.assertIn("records no namespace", str(caught.exception))
        # And nothing was read out of the executor's own namespace on the way.
        self.assertNotIn(
            NAMESPACE, [call.namespace for call in self.api.calls]
        )

    async def test_intendedWithTheObjectAbsentStaysPendingAndRetryable(self) -> None:
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=ReconcileSnapshot(
                reconcileState=INTENDED,
                namespace=DEPLOYMENT_NAMESPACE,
                deploymentName=self.expectedName,
                canonicalSpecHash="a" * 64,
            ),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertIn("retry is safe", status.message)
        self.assertEqual(self.metrics.managedDeploymentsDisappeared, 0)

    async def test_observedWithTheObjectAbsentIsFailedAndCounted(self) -> None:
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=self.observedSnapshot("a" * 64),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn("not recreated", status.message)
        self.assertEqual(self.metrics.managedDeploymentsDisappeared, 1)
        # Read-only: a status poll must never repair anything.
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 0)
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 0)

    async def test_divergentHashIsReportedAsFailedRatherThanRepaired(self) -> None:
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=self.observedSnapshot("0" * 64),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn(outcome.canonicalSpecHash, status.message)
        self.assertEqual(self.metrics.canonicalSpecConflicts, 1)
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)

    async def test_divergentIdentityAtTheManagedNameIsCountedAsAnOrphan(self) -> None:
        stranger = self.builder.buildIntendedDeployment(
            buildOperatorWorkload(jobId=str(uuid.uuid4()), executorId=str(uuid.uuid4()))
        )
        stranger.deployment.metadata.name = self.expectedName
        self.api.putDeployment(stranger.deployment)
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=self.observedSnapshot(stranger.canonicalSpecHash),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertEqual(self.metrics.orphansObserved, 1)
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 0)

    async def test_matchingObjectMapsPodStateIntoTheDetailMessage(self) -> None:
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        labels = kubernetes_identity.buildWorkloadIdentityLabels(self.identity)
        self.api.putPods(
            DEPLOYMENT_NAMESPACE,
            [
                buildPod(
                    namespace=DEPLOYMENT_NAMESPACE,
                    name="pod-1",
                    labels=labels,
                    phase="Running",
                    containerStatuses=[
                        buildRunningContainerStatus(
                            name=kubernetes_identity.OPERATOR_CONTAINER_NAME,
                            ready=True,
                            restartCount=2,
                        )
                    ],
                    initContainerStatuses=[
                        buildRunningContainerStatus(
                            name=kubernetes_identity.SIDECAR_CONTAINER_NAME,
                            ready=True,
                            restartCount=1,
                        )
                    ],
                )
            ],
        )
        status = await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )
        self.assertEqual(status.detail.operator_restart_count, 2)
        self.assertEqual(status.detail.sidecar_restart_count, 1)

    async def test_statusAdoptsTheObjectWhenTheRowCarriesNoOperatorName(self) -> None:
        """A status read has the row's ids, not the workload.

        The operator-name label comes from the workload's runtime identity, so a
        row created before any launch supplied one produces a smaller label set
        than the rendered object carries. The recorded hash is the identity test,
        and requiring an exact label-set match here would report a healthy
        workload as an orphaned conflict.
        """
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        self.api.putPods(
            DEPLOYMENT_NAMESPACE,
            [
                buildPod(
                    namespace=DEPLOYMENT_NAMESPACE,
                    name="pod-1",
                    labels=kubernetes_identity.buildWorkloadIdentityLabels(self.identity),
                    phase="Running",
                    containerStatuses=[
                        buildRunningContainerStatus(
                            name=kubernetes_identity.OPERATOR_CONTAINER_NAME,
                            ready=True,
                        )
                    ],
                    initContainerStatuses=[
                        buildRunningContainerStatus(
                            name=kubernetes_identity.SIDECAR_CONTAINER_NAME,
                            ready=True,
                        )
                    ],
                )
            ],
        )
        anonymousIdentity = WorkloadIdentity(
            jobId=self.jobId,
            executorId=self.executorId,
            operatorName="",
        )
        status = await self.executor.async_getWorkloadStatus(
            identity=anonymousIdentity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )
        self.assertEqual(self.metrics.orphansObserved, 0)
        self.assertEqual(self.metrics.canonicalSpecConflicts, 0)

    async def test_podsAreSelectedByTheIdentityLabelSelector(self) -> None:
        outcome = await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        await self.executor.async_getWorkloadStatus(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
        )
        listCalls = [
            call for call in self.api.calls if call.operation == OPERATION_LIST_PODS
        ]
        self.assertEqual(len(listCalls), 1)
        self.assertEqual(
            listCalls[0].labelSelector,
            kubernetes_identity.buildLabelSelector(
                kubernetes_identity.buildSelectorLabels(
                    jobId=self.jobId,
                    executorId=self.executorId,
                )
            ),
        )
        # The selector must stay a subset of what the rendered Pods carry, and
        # must not mention the workload-derived operator name.
        self.assertNotIn(
            kubernetes_identity.LABEL_OPERATOR_NAME_KEY, listCalls[0].labelSelector
        )

    async def test_statusFindsPodsWhenTheRowNamesAnOperatorTheObjectDoesNot(
        self,
    ) -> None:
        """The reverse direction: the row carries an operator name, the object none.

        Reachable because Launch only overwrites the row's runtime identity when
        the workload has one, so a Create that supplied an operator name plus a
        Launch whose workload omits it leaves the row saying `sorter` while the
        Deployment and its Pods carry no operator-name label at all. A selector
        built from the row would then match nothing and a healthy running
        workload would report PENDING / "no Pod yet" forever.
        """
        anonymousWorkload = buildOperatorWorkload(
            jobId=self.jobId,
            executorId=self.executorId,
            operatorName="",
        )
        outcome = await self.executor.async_launchWorkload(
            workload=anonymousWorkload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        renderedLabels = self.builder.buildIntendedDeployment(
            anonymousWorkload
        ).deployment.spec.template.metadata.labels
        self.assertNotIn(kubernetes_identity.LABEL_OPERATOR_NAME_KEY, renderedLabels)
        self.api.putPods(
            DEPLOYMENT_NAMESPACE,
            [
                buildPod(
                    namespace=DEPLOYMENT_NAMESPACE,
                    name="pod-1",
                    labels=dict(renderedLabels),
                    phase="Running",
                    containerStatuses=[
                        buildRunningContainerStatus(
                            name=kubernetes_identity.OPERATOR_CONTAINER_NAME,
                            ready=True,
                        )
                    ],
                    initContainerStatuses=[
                        buildRunningContainerStatus(
                            name=kubernetes_identity.SIDECAR_CONTAINER_NAME,
                            ready=True,
                        )
                    ],
                )
            ],
        )
        # The row still names an operator; the rendered object does not.
        namedIdentity = WorkloadIdentity(
            jobId=self.jobId,
            executorId=self.executorId,
            operatorName="sorter",
        )
        status = await self.executor.async_getWorkloadStatus(
            identity=namedIdentity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )

    async def test_transientReadFailureIsSurfacedRatherThanReportedAsAbsent(self) -> None:
        self.api.queueApiError(OPERATION_READ, status=500, reason="ServerError")
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.executor.async_getWorkloadStatus(
                identity=self.identity,
                snapshot=self.observedSnapshot("a" * 64),
            )
        self.assertEqual(ctx.exception.status, 500)
        self.assertEqual(self.metrics.managedDeploymentsDisappeared, 0)


class DestroyTests(KubernetesExecutorTestBase):
    async def _async_launch(self):
        return await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )

    async def test_destroyUsesForegroundPropagationAndWaitsForTeardown(self) -> None:
        outcome = await self._async_launch()
        self.api.putPods(
            DEPLOYMENT_NAMESPACE,
            [
                buildPod(
                    namespace=DEPLOYMENT_NAMESPACE,
                    name="pod-1",
                    labels={
                        **kubernetes_identity.buildWorkloadIdentityLabels(
                            self.identity
                        ),
                        # A real Pod carries the identity label because the
                        # Deployment template does, and the Deployment's own
                        # selector now includes it. A seeded Pod without it is
                        # not selected, so the teardown wait never sees it go.
                        kubernetes_identity.LABEL_IDENTITY_KEY: IDENTITY_HASH,
                    },
                )
            ],
        )
        writer = self.buildWriter()
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=writer,
        )
        self.assertTrue(result.completed)
        deleteCalls = [
            call for call in self.api.calls if call.operation == OPERATION_DELETE
        ]
        self.assertEqual(len(deleteCalls), 1)
        self.assertEqual(deleteCalls[0].propagationPolicy, PROPAGATION_FOREGROUND)
        self.assertEqual(self.api.deployments, {})
        self.assertEqual(self.api.pods[DEPLOYMENT_NAMESPACE], [])

    async def test_destroyingIsPersistedBeforeTheDeleteCall(self) -> None:
        outcome = await self._async_launch()
        callsBeforeDestroy = len(self.api.calls)
        writer = self.buildWriter()
        await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=writer,
        )
        self.assertEqual(writer.states(), ["destroying"])
        # The invariant is that DESTROYING is durable before the delete is
        # issued, not that nothing at all precedes it: the ownership gate reads
        # first, and a read cannot leave the cluster changed. So assert the
        # ordering against the delete, and assert that everything before the
        # write was read-only.
        writeIndex = writer.writes[0][1]["callsBefore"]
        deleteIndex = next(
            index
            for index, call in enumerate(self.api.calls)
            if call.operation == OPERATION_DELETE
        )
        # Exactly adjacent on the real path: the ownership read happens before
        # the write and the delete is the very next call after it.
        self.assertEqual(writeIndex, deleteIndex)
        self.assertNotIn(
            OPERATION_DELETE,
            [call.operation for call in self.api.calls[:writeIndex]],
        )
        self.assertNotIn(
            OPERATION_CREATE,
            [call.operation for call in self.api.calls[callsBeforeDestroy:writeIndex]],
        )

    async def test_destroyWaitsWhileTheDeploymentLingers(self) -> None:
        outcome = await self._async_launch()
        self.api.deploymentLingerReads = 2
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertGreaterEqual(self.api.operationCount(OPERATION_READ), 3)

    async def test_destroyWaitsWhilePodsLinger(self) -> None:
        outcome = await self._async_launch()
        self.api.podLingerLists = 2
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertGreaterEqual(self.api.operationCount(OPERATION_LIST_PODS), 3)

    async def test_destroyOnAnAlreadyAbsentDeploymentIsSuccess(self) -> None:
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot("a" * 64),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)

    async def test_destroyIsIdempotentAcrossRepeatedCalls(self) -> None:
        outcome = await self._async_launch()
        snapshot = self.observedSnapshot(outcome.canonicalSpecHash)
        first = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=snapshot,
            stateWriter=self.buildWriter(),
        )
        second = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=ReconcileSnapshot(
                reconcileState=DESTROYING,
                namespace=snapshot.namespace,
                deploymentName=snapshot.deploymentName,
                canonicalSpecHash=snapshot.canonicalSpecHash,
            ),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(first.completed)
        self.assertTrue(second.completed)

    async def test_deleteApiFailureIsReportedIncompleteSoMetadataSurvives(self) -> None:
        outcome = await self._async_launch()
        self.api.queueApiError(OPERATION_DELETE, status=503, reason="Unavailable")
        writer = self.buildWriter()
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=writer,
        )
        self.assertFalse(result.completed)
        self.assertIn("503", result.message)
        self.assertEqual(writer.states(), ["destroying"])
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)

    async def test_deleteConnectionFailureIsReportedIncompleteWithoutAStatus(
        self,
    ) -> None:
        """A delete whose connection failed leaves the metadata for a retry and
        names the failed connection: no HTTP status came back to quote."""
        outcome = await self._async_launch()
        self.api.queueFailure(
            OPERATION_DELETE,
            KubernetesApiConnectionError(operation=OPERATION_DELETE),
        )
        writer = self.buildWriter()
        with self.assertLogs(level="WARNING") as logs:
            result = await self.executor.async_destroyWorkload(
                identity=self.identity,
                snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
                stateWriter=writer,
            )
        self.assertFalse(result.completed)
        self.assertIn("the connection to the API server failed", result.message)
        self.assertNotIn("status", result.message)
        self.assertNotIn("status=0", "\n".join(logs.output))
        self.assertEqual(writer.states(), ["destroying"])
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)

    async def test_teardownTimeoutIsReportedIncompleteAndCounted(self) -> None:
        outcome = await self._async_launch()
        self.api.deploymentLingerReads = 1000
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        self.assertFalse(result.completed)
        self.assertIn("timed out", result.message)
        self.assertEqual(self.metrics.destroyTimeouts, 1)

    async def test_destroyWithNoRecordedResourceIsSuccess(self) -> None:
        result = await self.executor.async_destroyWorkload(
            identity=WorkloadIdentity(jobId="", executorId=""),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertEqual(self.api.calls, [])

    async def test_destroyAfterASpecConflictDoesNotDeleteTheOrphan(self) -> None:
        """The whole sequence, end to end, with no test-only shortcut.

        Launch hits 409 against a stranger at the managed name, counts it as an
        orphan and raises; the row stays at INTENDED with the name recorded. Flow
        Server then cancels the job. Destroy must not foreground-delete the object
        it just refused to adopt -- that would violate 7.8 item 3 and contradict
        the immutability KubernetesSpecConflictError documents.
        """
        stranger = self.builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=str(uuid.uuid4()), executorId=str(uuid.uuid4())
            )
        )
        stranger.deployment.metadata.name = self.expectedName
        self.api.putDeployment(stranger.deployment)
        launchWriter = self.buildWriter()
        with self.assertRaises(KubernetesSpecConflictError):
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=launchWriter,
            )
        self.assertEqual(launchWriter.states(), ["intended"])
        self.assertEqual(self.metrics.orphansObserved, 1)

        destroyWriter = self.buildWriter()
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=ReconcileSnapshot(
                reconcileState=INTENDED,
                namespace=DEPLOYMENT_NAMESPACE,
                deploymentName=self.expectedName,
                canonicalSpecHash=self.builder.buildIntendedDeployment(
                    self.workload
                ).canonicalSpecHash,
            ),
            stateWriter=destroyWriter,
        )
        self.assertFalse(result.completed)
        self.assertTrue(result.orphanAtManagedName)
        # The stranger and its Pods are untouched, and no delete was issued.
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 0)
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)
        # DESTROYING was never written: the row must not look like a teardown in
        # progress when the teardown was refused.
        self.assertEqual(destroyWriter.states(), [])

    async def test_destroyAtUnknownStateDeletesNothing(self) -> None:
        """7.6 case 3: no Deployment is expected for a created-never-launched row.

        The name is still recomputable, so a Destroy that trusted the name alone
        would delete a stranger sitting at it. Case 3 says an object there is
        resolved by Launch's 409 path "rather than here".
        """
        stranger = self.builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=str(uuid.uuid4()), executorId=str(uuid.uuid4())
            )
        )
        stranger.deployment.metadata.name = self.expectedName
        self.api.putDeployment(stranger.deployment)
        writer = self.buildWriter()
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=ReconcileSnapshot(reconcileState=UNKNOWN),
            stateWriter=writer,
        )
        # Completed: this executor has nothing of its own to tear down.
        self.assertTrue(result.completed)
        self.assertFalse(result.orphanAtManagedName)
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 0)
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)
        self.assertEqual(writer.states(), [])

    async def test_destroyRefusesAStrangerEvenWhileResumingADestroy(self) -> None:
        # Case 2 matches before any read, so the resume path needs its own gate:
        # otherwise a row left at DESTROYING is a licence to delete any object
        # that later occupies the managed name.
        stranger = self.builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=str(uuid.uuid4()), executorId=str(uuid.uuid4())
            )
        )
        stranger.deployment.metadata.name = self.expectedName
        self.api.putDeployment(stranger.deployment)
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.seedRow(
                ReconcileSnapshot(
                    reconcileState=DESTROYING,
                    namespace=DEPLOYMENT_NAMESPACE,
                    deploymentName=self.expectedName,
                    canonicalSpecHash="some-recorded-hash",
                )
            ),
            stateWriter=self.buildWriter(),
        )
        self.assertFalse(result.completed)
        self.assertTrue(result.orphanAtManagedName)
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 0)
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)

    async def test_destroyTearsDownOurOwnObjectWhoseSpecHasDrifted(self) -> None:
        """Ownership, not spec equality, is the gate.

        An object carrying our executor-id label is ours no matter what its spec
        says. Refusing to tear it down would leak a running Deployment forever:
        the metadata is retained and every retry would refuse identically.
        """
        outcome = await self._async_launch()
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=ReconcileSnapshot(
                reconcileState=OBSERVED,
                namespace=DEPLOYMENT_NAMESPACE,
                deploymentName=self.expectedName,
                canonicalSpecHash="a-hash-that-no-longer-matches",
            ),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertFalse(result.orphanAtManagedName)
        self.assertEqual(self.api.deployments, {})
        self.assertNotEqual(outcome.canonicalSpecHash, "")

    async def test_destroyPassesTheObservedUidAsADeletePrecondition(self) -> None:
        # Closes the window between the ownership read and the delete. Without it
        # the object could be replaced in between and the delete would take the
        # replacement.
        outcome = await self._async_launch()
        await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        deleteCalls = [
            call for call in self.api.calls if call.operation == OPERATION_DELETE
        ]
        self.assertEqual(len(deleteCalls), 1)
        self.assertTrue(deleteCalls[0].preconditionUid)
        self.assertNotEqual(outcome.canonicalSpecHash, "")

    async def test_destroyRefusesWhenTheObjectIsReplacedAfterTheOwnershipRead(
        self,
    ) -> None:
        """The TOCTOU the precondition exists for.

        Between the ownership read and the delete, the verified object is replaced
        by a different one at the same name. The delete must not take the
        replacement: it was never verified, and on a foreign uid it is not ours.
        """
        outcome = await self._async_launch()
        stored = self.api.deployments[(DEPLOYMENT_NAMESPACE, self.expectedName)]
        originalUid = stored.metadata.uid

        # Park the delete after the ownership read has already happened, so the
        # replacement lands squarely inside the window the precondition covers.
        deleteGate = self.api.gate(OPERATION_DELETE)
        destroyTask = asyncio.create_task(
            self.executor.async_destroyWorkload(
                identity=self.identity,
                snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
                stateWriter=self.buildWriter(),
            )
        )
        for _ in range(100):
            if self.api.operationCount(OPERATION_DELETE) == 1:
                break
            await asyncio.sleep(0)
        self.assertEqual(self.api.operationCount(OPERATION_DELETE), 1)

        # A delete-and-recreate by another actor, mid-window.
        replacement = copy.deepcopy(stored)
        replacement.metadata.uid = "uid-someone-else"
        self.api.putDeployment(replacement)
        self.assertNotEqual(replacement.metadata.uid, originalUid)
        deleteGate.set()

        result = await destroyTask
        self.assertFalse(result.completed)
        self.assertTrue(result.orphanAtManagedName)
        # The replacement survived.
        self.assertIn((DEPLOYMENT_NAMESPACE, self.expectedName), self.api.deployments)

    async def test_destroyAgainstAnInFlightLaunchLeavesNoUnrecordedDeployment(
        self,
    ) -> None:
        """The Launch/Destroy race, interleaved for real.

        Destroy's snapshot is read before Launch persists `intended`, so it says
        UNKNOWN. If Destroy trusted that row it would report completed having
        touched nothing, the caller would delete the metadata, and the in-flight
        Launch would leave a Deployment with no metadata behind it -- an orphan by
        §7.8's definition, which §7.8 then forbids reclaiming automatically.

        The Launch is parked inside the create call, so the two really overlap
        rather than being called in a suggestive order.
        """
        createGate = self.api.gate(OPERATION_CREATE)
        launchTask = asyncio.create_task(
            self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=self.buildWriter(),
            )
        )
        # Let the Launch reach the create call and block there.
        for _ in range(100):
            if self.api.operationCount(OPERATION_CREATE) == 1:
                break
            await asyncio.sleep(0)
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 1)

        # A Destroy arrives now, carrying the stale pre-launch row.
        staleSnapshot = ReconcileSnapshot(reconcileState=UNKNOWN)
        destroyTask = asyncio.create_task(
            self.executor.async_destroyWorkload(
                identity=self.identity,
                snapshot=staleSnapshot,
                stateWriter=self.buildWriter(),
            )
        )
        await asyncio.sleep(0)
        # It must not have completed yet: Launch holds the lock.
        self.assertFalse(destroyTask.done())

        createGate.set()
        launchOutcome = await launchTask
        destroyOutcome = await destroyTask

        self.assertEqual(
            launchOutcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        # The invariant: the caller may only drop the metadata when nothing of
        # ours is left in the cluster.
        self.assertTrue(destroyOutcome.completed)
        self.assertEqual(self.api.deployments, {})

    async def test_destroyOnARowThatNeverLaunchedTouchesNothing(self) -> None:
        """No namespace recorded means nothing was created. Operator design §7.8.

        Launch persists `intended` -- namespace included -- before it calls the
        API server, so a row with no namespace is a row whose Launch never
        reached one. Destroy completes with nothing to delete, and specifically
        does *not* recompute the deterministic name and probe the executor's
        configured namespace: that is a delete aimed at an object this executor
        may never have made.
        """
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertFalse(result.orphanAtManagedName)
        # Not one API call: no read of the configured namespace, no delete.
        self.assertEqual(self.api.calls, [])
        self.assertEqual(self.api.deployments, {})

    async def test_destroyDeletesInTheNamespaceItLearnsOfOnlyAfterTheLock(
        self,
    ) -> None:
        """The in-flight race, made explicit. Operator design §7.7.

        Destroy's caller read the row before Launch persisted anything, so the
        snapshot it carries is empty. Launch is parked inside the create call,
        holding the lock, having already persisted `intended` with the identity
        namespace. Destroy must re-read after the lock and delete *there* -- the
        one place the object actually is, and a place its own snapshot never
        named.
        """
        createGate = self.api.gate(OPERATION_CREATE)
        launchTask = asyncio.create_task(
            self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=self.buildWriter(),
            )
        )
        for _ in range(100):
            if self.api.operationCount(OPERATION_CREATE) == 1:
                break
            await asyncio.sleep(0)
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 1)
        # The row already names the identity namespace; the Destroy's snapshot
        # does not, and the configured namespace is a different string.
        self.assertEqual(self.row.namespace, DEPLOYMENT_NAMESPACE)
        self.assertNotEqual(DEPLOYMENT_NAMESPACE, NAMESPACE)

        emptySnapshot = ReconcileSnapshot()
        self.assertEqual(emptySnapshot.namespace, "")
        destroyTask = asyncio.create_task(
            self.executor.async_destroyWorkload(
                identity=self.identity,
                snapshot=emptySnapshot,
                stateWriter=self.buildWriter(),
            )
        )
        await asyncio.sleep(0)
        self.assertFalse(destroyTask.done())

        createGate.set()
        await launchTask
        destroyOutcome = await destroyTask

        self.assertTrue(destroyOutcome.completed)
        self.assertEqual(self.api.deployments, {})
        deleteCalls = [
            call for call in self.api.calls if call.operation == OPERATION_DELETE
        ]
        self.assertEqual(len(deleteCalls), 1)
        self.assertEqual(deleteCalls[0].namespace, DEPLOYMENT_NAMESPACE)

    async def test_destroyRecomputesTheNameWhenTheSnapshotOmitsIt(self) -> None:
        """Restart recovery must be able to tear down from the ids alone.

        The name and the label set are pure functions of the job and executor
        ids, so a row whose resource reference was never written is still
        addressable.
        """
        await self._async_launch()
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=ReconcileSnapshot(reconcileState=OBSERVED),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertEqual(self.api.deployments, {})


class NodeBindTokenTests(KubernetesExecutorTestBase):
    """Design §10.6, §7.2 step 7, §7.6 case 6: the token reaches the sidecar only.

    Driven through the real builder and executor against the failing-capable
    fake API, which stores the real `V1Deployment` the executor submitted and
    garbage-collects owned Secrets with their owner, so every assertion is made
    on what the API server would hold.
    """

    def _storedDeployment(self):
        return self.api.deployments[(DEPLOYMENT_NAMESPACE, self.expectedName)]

    def _secretKey(self) -> tuple[str, str]:
        return (
            DEPLOYMENT_NAMESPACE,
            f"opnet-node-bind-token-{self.workload.runtime_identity.instance_id}",
        )

    async def _async_launchFresh(self):
        return await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.buildWriter(),
        )

    async def test_launchCreatesTheSecretOwnedByTheDeployment(self) -> None:
        await self._async_launchFresh()
        key = self._secretKey()
        self.assertIn(key, self.api.secrets)
        secret = self.api.secrets[key]
        self.assertEqual(secret.type, "Opaque")
        self.assertEqual(set(secret.data), {"token"})
        self.assertEqual(
            base64.b64decode(secret.data["token"]).decode("utf-8"),
            self.workload.node_bind_token,
        )
        self.assertEqual(
            self.api.secretOwnerUids[key],
            self._storedDeployment().metadata.uid,
        )

    async def test_theTokenIsMountedReadOnlyOnTheSidecarOnly(self) -> None:
        await self._async_launchFresh()
        podSpec = self._storedDeployment().spec.template.spec
        volumes = {volume.name: volume for volume in podSpec.volumes}
        volume = volumes["opnet-node-bind-token"]
        self.assertEqual(volume.secret.secret_name, self._secretKey()[1])
        self.assertEqual(volume.secret.default_mode, 0o440)

        sidecar = podSpec.init_containers[0]
        self.assertEqual(sidecar.name, "opnet-sidecar")
        sidecarMounts = {mount.name: mount for mount in sidecar.volume_mounts}
        tokenMount = sidecarMounts["opnet-node-bind-token"]
        self.assertEqual(tokenMount.mount_path, "/var/run/lumesof/opnet-node-bind")
        self.assertTrue(tokenMount.read_only)
        self.assertIn(
            "--braft_opnet_sidecar_node_bind_token_path="
            "/var/run/lumesof/opnet-node-bind/token",
            sidecar.args,
        )

        operator = podSpec.containers[0]
        self.assertEqual(operator.name, "operator")
        self.assertNotIn(
            "opnet-node-bind-token",
            [mount.name for mount in operator.volume_mounts],
        )
        for mount in operator.volume_mounts:
            self.assertFalse(mount.mount_path.startswith("/var/run/lumesof/opnet-node-bind"))

        # The value is nowhere in the Pod: not in either container's argv or
        # environment, not anywhere in the object the API server holds.
        token = self.workload.node_bind_token
        for container in (sidecar, operator):
            self.assertNotIn(token, " ".join(container.args or []))
            self.assertNotIn(
                token, " ".join(env.value or "" for env in container.env or [])
            )
        self.assertNotIn(
            token, kubernetes_identity.serializeCanonically(self._storedDeployment())
        )
        self.assertNotIn(token, repr(self._storedDeployment()))

    async def test_theTokenIsNeverLogged(self) -> None:
        with self.assertLogs(level="DEBUG") as captured:
            await self._async_launchFresh()
            # And the 409 path of a second launch.
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=self.buildWriter(),
            )
        self.assertTrue(captured.records)
        for record in captured.records:
            self.assertNotIn(self.workload.node_bind_token, record.getMessage())

    async def test_restartRecoveryReusesTheExistingSecret(self) -> None:
        first = await self._async_launchFresh()
        key = self._secretKey()
        storedSecret = self.api.secrets[key]
        # A restarted Executor Control: a new executor over the same cluster,
        # adopting the Deployment its row says it observed.
        restarted = KubernetesExecutor(
            "executor-node",
            namespace=NAMESPACE,
            api=self.api,
            builder=self.builder,
            metrics=self.metrics,
        )
        outcome = await restarted.async_launchWorkload(
            workload=self.workload,
            snapshot=self.observedSnapshot(first.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        self.assertEqual(outcome.canonicalSpecHash, first.canonicalSpecHash)
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 1)
        # The second create was attempted, answered AlreadyExists, and taken as
        # success; the stored Secret is the same object.
        self.assertEqual(self.api.operationCount(OPERATION_CREATE_OWNED_SECRET), 2)
        self.assertIs(self.api.secrets[key], storedSecret)
        self.assertEqual(
            [k for k in self.api.secrets if k[1].startswith("opnet-node-bind-token-")],
            [key],
        )

    async def test_aCrashBetweenTheTwoCreatesIsRepairedByTheRetriedLaunch(self) -> None:
        """§7.6 case 6: the Deployment exists, its Secret does not."""
        self.api.queueApiError(
            OPERATION_CREATE_OWNED_SECRET, status=503, reason="ServiceUnavailable"
        )
        writer = self.buildWriter()
        with self.assertRaises(KubernetesApiError):
            await self.executor.async_launchWorkload(
                workload=self.workload,
                snapshot=ReconcileSnapshot(),
                stateWriter=writer,
            )
        self.assertNotIn(self._secretKey(), self.api.secrets)
        # The observation was already durable, so the retry adopts.
        self.assertEqual(writer.states(), ["intended", "observed"])
        intended = self.builder.buildIntendedDeployment(self.workload)
        await self.executor.async_launchWorkload(
            workload=self.workload,
            snapshot=self.observedSnapshot(intended.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        self.assertIn(self._secretKey(), self.api.secrets)
        self.assertEqual(self.api.operationCount(OPERATION_CREATE), 1)

    async def test_theSecretIsDeletedWithItsDeployment(self) -> None:
        outcome = await self._async_launchFresh()
        self.assertIn(self._secretKey(), self.api.secrets)
        result = await self.executor.async_destroyWorkload(
            identity=self.identity,
            snapshot=self.observedSnapshot(outcome.canonicalSpecHash),
            stateWriter=self.buildWriter(),
        )
        self.assertTrue(result.completed)
        self.assertNotIn(self._secretKey(), self.api.secrets)
        # No Secret verb but create was ever used.
        self.assertEqual(
            {
                call.operation
                for call in self.api.calls
                if "secret" in call.operation
            },
            {OPERATION_CREATE_OWNED_SECRET},
        )

    def test_theSpecHashDoesNotMoveWithTheTokenValue(self) -> None:
        other = executor_control_service_pb2.OperatorWorkload()
        other.CopyFrom(self.workload)
        other.node_bind_token = "a-different-token-for-the-same-node"
        self.assertEqual(
            self.builder.buildIntendedDeployment(self.workload).canonicalSpecHash,
            self.builder.buildIntendedDeployment(other).canonicalSpecHash,
        )
        # The Secret's name is in the hash: another node is another Pod.
        otherNode = executor_control_service_pb2.OperatorWorkload()
        otherNode.CopyFrom(self.workload)
        otherNode.runtime_identity.instance_id = str(uuid.uuid4())
        self.assertNotEqual(
            self.builder.buildIntendedDeployment(self.workload).canonicalSpecHash,
            self.builder.buildIntendedDeployment(otherNode).canonicalSpecHash,
        )

    async def test_aWorkloadWithoutATokenIsRefusedBeforeAnyApiCall(self) -> None:
        self.workload.node_bind_token = ""
        with self.assertRaises(WorkloadValidationError) as ctx:
            await self._async_launchFresh()
        self.assertIn("node_bind_token", str(ctx.exception))
        self.assertEqual(self.api.calls, [])

    async def test_aSidecarArgvAlreadyNamingTheTokenPathIsRefused(self) -> None:
        self.workload.sidecar_container.argv.append(
            "--braft_opnet_sidecar_node_bind_token_path=/tmp/elsewhere"
        )
        with self.assertRaises(WorkloadValidationError):
            await self._async_launchFresh()
        self.assertEqual(self.api.calls, [])


class ExecutorSurfaceTests(KubernetesExecutorTestBase):
    async def test_casShapedSurfaceIsRefusedRatherThanFakedOut(self) -> None:
        with self.assertRaises(NotImplementedError):
            await self.executor.async_getAppStatus("app-1")
        with self.assertRaises(NotImplementedError):
            await self.executor.async_launchApp("app-1")
        with self.assertRaises(NotImplementedError):
            await self.executor.async_killProcess("job-1")

    async def test_closingAnExecutorDoesNotCloseTheSharedApiClient(self) -> None:
        await self.executor.async_close()
        self.assertFalse(self.api.closed)

    def test_namespaceIsRequired(self) -> None:
        with self.assertRaises(ValueError):
            KubernetesExecutor("node", namespace="  ", api=self.api)

    def test_apiIsRequired(self) -> None:
        with self.assertRaises(ValueError):
            KubernetesExecutor("node", namespace=NAMESPACE, api=None)


if __name__ == "__main__":
    unittest.main()
