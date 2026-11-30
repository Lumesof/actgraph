"""Tests for the Kubernetes executor controller."""

from __future__ import annotations

import logging
import unittest
import uuid

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    NamespaceSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor import (
    KubernetesExecutor,
    ReconcileSnapshot,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor_controller import (
    KubernetesExecutorController,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_DELETE,
    OPERATION_LIST_PODS,
    FakeKubernetesApi,
    RecordedReconcileRow,
    RecordingReconcileStateWriter,
    buildPod,
    buildRunningContainerStatus,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.workload_fixtures import (
    buildIdentityPlacedWorkload,
)

logging.basicConfig(level=logging.INFO)

NAMESPACE = "lumeflow-operators"


class KubernetesExecutorControllerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.api = FakeKubernetesApi()
        self.controller = KubernetesExecutorController(
            namespace=NAMESPACE,
            api=self.api,
        )
        # One durable row per executor, the way the control service caches one
        # `_ExecutorMetadata` per executor. Destroy re-reads through it after
        # taking the lock, so a per-call writer with a private row would make
        # every Destroy look like a row that never launched.
        self.rowByExecutorId: dict[str, RecordedReconcileRow] = {}

    def test_executorTypeIsKubernetes(self) -> None:
        self.assertEqual(
            self.controller.getExecutorType(),
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
        )

    async def test_createExecutorMakesNoKubernetesApiCall(self) -> None:
        """Create persists a lightweight record and touches no cluster.

        A Create that succeeded with a Launch that never ran must leave a row and
        no cluster resources, which is what makes it trivially cleanable.
        """
        executor = await self.controller.async_createExecutor(
            "operator-executor",
            executor_config={"job_id": str(uuid.uuid4())},
        )
        self.assertIsInstance(executor, KubernetesExecutor)
        self.assertEqual(self.api.calls, [])

    async def test_everyExecutorSharesOneApiClientAndThereforeOnePool(self) -> None:
        first = await self.controller.async_createExecutor("executor-a")
        second = await self.controller.async_createExecutor("executor-b")
        self.assertIs(first._api, second._api)
        self.assertIs(first._api, self.api)
        self.assertIs(first.getMetrics(), second.getMetrics())

    async def test_executorsInheritTheControllerNamespace(self) -> None:
        executor = await self.controller.async_createExecutor("executor-a")
        self.assertEqual(executor.getNamespace(), NAMESPACE)
        self.assertEqual(executor.getBuilder().getNamespace(), NAMESPACE)

    async def test_unsupportedExecutorTypeInConfigIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            await self.controller.async_createExecutor(
                "executor-a",
                executor_config={"type": "vm"},
            )

    async def test_emptyExecutorNameIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            await self.controller.async_createExecutor("   ")

    def test_namespaceAndApiAreRequired(self) -> None:
        with self.assertRaises(ValueError):
            KubernetesExecutorController(namespace="  ", api=self.api)
        with self.assertRaises(ValueError):
            KubernetesExecutorController(namespace=NAMESPACE, api=None)

    async def test_closingTheControllerClosesTheApiItOwns(self) -> None:
        await self.controller.async_close()
        self.assertTrue(self.api.closed)

    async def test_closingDoesNotTouchAnApiItDoesNotOwn(self) -> None:
        borrowed = FakeKubernetesApi()
        controller = KubernetesExecutorController(
            namespace=NAMESPACE,
            api=borrowed,
            ownsApi=False,
        )
        await controller.async_close()
        self.assertFalse(borrowed.closed)


class TwoIdentityNamespacesTests(unittest.IsolatedAsyncioTestCase):
    """Two workloads under different service identities, end to end.

    This is the property the namespace split rests on and the one a
    single-namespace assumption would break silently: every Kubernetes call for a
    workload has to address the namespace that workload's identity named, and
    GetStatus and Destroy have to reach the same namespace Launch created the
    Deployment in. They derive it from the stored `ExecutorMetadata` -- the
    snapshot's namespace, which Launch persisted before the create -- rather than
    from the executor's configured namespace or from the request, so a Destroy
    still finds its object after a restart when no workload spec survives.

    Runs against the real executor, the real deployment builder and the fake API,
    with both identity namespaces registered as the API server would hold them.
    """

    ALPHA_HASH = "aaaa1111bbbb2222"
    BETA_HASH = "cccc3333dddd4444"

    def setUp(self) -> None:
        self.api = FakeKubernetesApi()
        self.alphaNamespace = f"lumeflow-id-{self.ALPHA_HASH}"
        self.betaNamespace = f"lumeflow-id-{self.BETA_HASH}"
        for name in (NAMESPACE, self.alphaNamespace, self.betaNamespace):
            self.api.putNamespace(NamespaceSpec(name=name))
        self.controller = KubernetesExecutorController(
            namespace=NAMESPACE,
            api=self.api,
        )
        # One durable row per executor, the way the control service caches one
        # `_ExecutorMetadata` per executor. Destroy re-reads through it after
        # taking the lock, so a per-call writer with a private row would make
        # every Destroy look like a row that never launched.
        self.rowByExecutorId: dict[str, RecordedReconcileRow] = {}

    async def _async_launch(self, *, identityHash: str, namespace: str, serviceAccount: str):
        jobId = str(uuid.uuid4())
        executorId = str(uuid.uuid4())
        executor = await self.controller.async_createExecutor(f"executor-{identityHash}")
        workload = buildIdentityPlacedWorkload(
            jobId=jobId,
            executorId=executorId,
            identityNamespace=namespace,
            identityServiceAccountName=serviceAccount,
            identityHash=identityHash,
        )
        writer = RecordingReconcileStateWriter(api=self.api)
        self.rowByExecutorId[executorId] = writer.row
        outcome = await executor.async_launchWorkload(
            workload=workload,
            snapshot=ReconcileSnapshot(
                reconcileState=executor_control_service_pb2.RECONCILE_UNKNOWN
            ),
            stateWriter=writer,
        )
        # The snapshot a later GetStatus or Destroy reads back, built from what
        # Launch persisted, exactly as the control service builds it from the row.
        snapshot = ReconcileSnapshot(
            reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
            namespace=outcome.namespace,
            deploymentName=outcome.deploymentName,
            canonicalSpecHash=outcome.canonicalSpecHash,
        )
        identity = WorkloadIdentity(
            jobId=jobId,
            executorId=executorId,
            operatorName=workload.runtime_identity.operator_name,
        )
        return executor, outcome, snapshot, identity

    def writerFor(self, identity) -> RecordingReconcileStateWriter:
        """A writer over the durable row this executor's Launch wrote."""
        return RecordingReconcileStateWriter(
            api=self.api, row=self.rowByExecutorId[identity.executorId]
        )

    async def test_eachWorkloadLaunchesIntoItsOwnIdentityNamespace(self) -> None:
        _, alpha, _, _ = await self._async_launch(
            identityHash=self.ALPHA_HASH,
            namespace=self.alphaNamespace,
            serviceAccount="operator",
        )
        _, beta, _, _ = await self._async_launch(
            identityHash=self.BETA_HASH,
            namespace=self.betaNamespace,
            serviceAccount="beta-operator",
        )

        self.assertEqual(alpha.namespace, self.alphaNamespace)
        self.assertEqual(beta.namespace, self.betaNamespace)
        # Neither landed in the executor's configured operator namespace.
        self.assertEqual(
            sorted(namespace for namespace, _ in self.api.deployments),
            sorted([self.alphaNamespace, self.betaNamespace]),
        )
        alphaDeployment = self.api.deployments[
            (self.alphaNamespace, alpha.deploymentName)
        ]
        betaDeployment = self.api.deployments[(self.betaNamespace, beta.deploymentName)]
        self.assertEqual(
            alphaDeployment.spec.template.spec.service_account_name, "operator"
        )
        self.assertEqual(
            betaDeployment.spec.template.spec.service_account_name, "beta-operator"
        )
        self.assertEqual(
            alphaDeployment.spec.template.metadata.labels["lumeflow-identity"],
            self.ALPHA_HASH,
        )
        self.assertEqual(
            betaDeployment.spec.template.metadata.labels["lumeflow-identity"],
            self.BETA_HASH,
        )

    async def test_getStatusReadsTheNamespaceTheDeploymentWasCreatedIn(self) -> None:
        executorAlpha, alpha, alphaSnapshot, alphaIdentity = await self._async_launch(
            identityHash=self.ALPHA_HASH,
            namespace=self.alphaNamespace,
            serviceAccount="operator",
        )
        executorBeta, beta, betaSnapshot, betaIdentity = await self._async_launch(
            identityHash=self.BETA_HASH,
            namespace=self.betaNamespace,
            serviceAccount="beta-operator",
        )
        for namespace, identity in (
            (self.alphaNamespace, alphaIdentity),
            (self.betaNamespace, betaIdentity),
        ):
            self.api.putPods(
                namespace,
                [
                    buildPod(
                        namespace=namespace,
                        name=f"{identity.executorId}-pod",
                        # The selector a status read builds from the row alone.
                        labels=kubernetes_identity.buildWorkloadIdentityLabels(
                            identity
                        ),
                        phase="Running",
                        containerStatuses=[
                            buildRunningContainerStatus(name="operator"),
                            buildRunningContainerStatus(name="opnet-sidecar"),
                        ],
                    )
                ],
            )

        for executor, snapshot, identity, namespace in (
            (executorAlpha, alphaSnapshot, alphaIdentity, self.alphaNamespace),
            (executorBeta, betaSnapshot, betaIdentity, self.betaNamespace),
        ):
            status = await executor.async_getWorkloadStatus(
                identity=identity,
                snapshot=snapshot,
            )
            self.assertNotEqual(
                status.runtimeStatus,
                executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                f"GetStatus did not find the Deployment in {namespace}",
            )

        listedNamespaces = {
            call.namespace
            for call in self.api.calls
            if call.operation == OPERATION_LIST_PODS
        }
        self.assertEqual(listedNamespaces, {self.alphaNamespace, self.betaNamespace})
        self.assertNotIn(NAMESPACE, listedNamespaces)

    async def test_destroyFindsEachWorkloadInItsOwnNamespace(self) -> None:
        """The failure this test exists for.

        A Destroy that used the executor's configured namespace would delete
        nothing and report success, leaving a running Deployment behind with the
        metadata row gone -- an orphan nothing knows how to reclaim. Asserting
        that the object is actually gone from the fake is what makes that
        distinguishable from a Destroy that merely returned completed.
        """
        executorAlpha, alpha, alphaSnapshot, alphaIdentity = await self._async_launch(
            identityHash=self.ALPHA_HASH,
            namespace=self.alphaNamespace,
            serviceAccount="operator",
        )
        executorBeta, beta, betaSnapshot, betaIdentity = await self._async_launch(
            identityHash=self.BETA_HASH,
            namespace=self.betaNamespace,
            serviceAccount="beta-operator",
        )

        outcome = await executorBeta.async_destroyWorkload(
            identity=betaIdentity,
            snapshot=betaSnapshot,
            stateWriter=self.writerFor(betaIdentity),
        )
        self.assertTrue(outcome.completed, outcome.message)
        self.assertNotIn(
            (self.betaNamespace, beta.deploymentName), self.api.deployments
        )
        # And the other identity's workload is untouched.
        self.assertIn(
            (self.alphaNamespace, alpha.deploymentName), self.api.deployments
        )

        deleted = [
            call for call in self.api.calls if call.operation == OPERATION_DELETE
        ]
        self.assertEqual([call.namespace for call in deleted], [self.betaNamespace])

        outcome = await executorAlpha.async_destroyWorkload(
            identity=alphaIdentity,
            snapshot=alphaSnapshot,
            stateWriter=self.writerFor(alphaIdentity),
        )
        self.assertTrue(outcome.completed, outcome.message)
        self.assertEqual(self.api.deployments, {})


if __name__ == "__main__":
    unittest.main()
