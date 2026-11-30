"""Tests for the Deployment and Pod status mapping."""

from __future__ import annotations

import datetime
import logging
import unittest

from kubernetes.client.models.v1_deployment import V1Deployment
from kubernetes.client.models.v1_deployment_condition import V1DeploymentCondition
from kubernetes.client.models.v1_deployment_status import V1DeploymentStatus
from kubernetes.client.models.v1_object_meta import V1ObjectMeta
from kubernetes.client.models.v1_pod import V1Pod

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity,
    workload_status,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_metrics import (
    KubernetesExecutorMetrics,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    buildBareContainerStatus,
    buildPod,
    buildRunningContainerStatus,
    buildTerminatedContainerStatus,
    buildUnschedulableCondition,
    buildWaitingContainerStatus,
)

logging.basicConfig(level=logging.INFO)

NAMESPACE = "lumeflow-operators"
OPERATOR = kubernetes_identity.OPERATOR_CONTAINER_NAME
SIDECAR = kubernetes_identity.SIDECAR_CONTAINER_NAME
LABELS = {"app": "lumeflow-operator", "lumeflow-job-id": "job-1"}


def _buildDeployment(*, readyReplicas: int = 0, conditions=None) -> V1Deployment:
    return V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=V1ObjectMeta(name="lf-op-aaaaaaaa-bbbbbbbb", namespace=NAMESPACE),
        status=V1DeploymentStatus(
            replicas=1,
            ready_replicas=readyReplicas or None,
            conditions=conditions,
        ),
    )


class NoPodTests(unittest.TestCase):
    def test_noPodIsPendingAndNamesTheReason(self) -> None:
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(
            status.detail.workload_reason, workload_status.REASON_NO_POD_OBSERVED
        )

    def test_deploymentConditionSuppliesTheSchedulingReasonWithNoPod(self) -> None:
        deployment = _buildDeployment(
            conditions=[
                V1DeploymentCondition(
                    type="ReplicaFailure",
                    status="False",
                    reason="FailedCreate",
                    message="exceeded quota",
                )
            ]
        )
        status = workload_status.mapWorkloadStatus(deployment=deployment, pods=[])
        self.assertIn("FailedCreate", status.detail.scheduling_reason)
        self.assertIn("exceeded quota", status.detail.scheduling_reason)


class PendingTests(unittest.TestCase):
    def test_unschedulablePodReportsTheSchedulingReason(self) -> None:
        metrics = KubernetesExecutorMetrics()
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Pending",
            conditions=[
                buildUnschedulableCondition(
                    message="0/2 nodes are available: 2 node(s) didn't match pod anti-affinity rules."
                )
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
            metrics=metrics,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertIn("Unschedulable", status.detail.scheduling_reason)
        self.assertIn("anti-affinity", status.detail.scheduling_reason)
        self.assertIn("pending on scheduling", status.message)
        self.assertEqual(metrics.schedulingPending, 1)

    def test_imagePullBackOffIsReportedAndCounted(self) -> None:
        metrics = KubernetesExecutorMetrics()
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Pending",
            containerStatuses=[
                buildWaitingContainerStatus(
                    name=OPERATOR,
                    reason="ImagePullBackOff",
                    message="Back-off pulling image",
                )
            ],
            initContainerStatuses=[
                buildRunningContainerStatus(name=SIDECAR, ready=True)
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
            metrics=metrics,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(status.detail.workload_reason, "ImagePullBackOff")
        self.assertEqual(status.detail.workload_phase, "Pending")
        self.assertEqual(metrics.imagePullFailures, 1)

    def test_pendingCarriesNoPhaseEntryTimestamp(self) -> None:
        """The bound on image pulling is timed by the polling caller.

        The detail message deliberately carries no phase-entry timestamp, so the
        only timestamp field must be the termination one.
        """
        detailFields = {
            field.name
            for field in (
                executor_control_service_pb2.GetStatusResponse.WorkloadStatusDetail.DESCRIPTOR.fields
            )
        }
        self.assertEqual(
            detailFields,
            {
                "operator_restart_count",
                "sidecar_restart_count",
                "workload_phase",
                "workload_reason",
                "scheduling_reason",
                "last_termination",
            },
        )


class RunningTests(unittest.TestCase):
    def test_allReadyContainersAreRunning(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Running",
            containerStatuses=[buildRunningContainerStatus(name=OPERATOR, ready=True)],
            initContainerStatuses=[
                buildRunningContainerStatus(name=SIDECAR, ready=True)
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(readyReplicas=1),
            pods=[pod],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )

    def test_runningButProbingIsPendingRatherThanRunning(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Running",
            containerStatuses=[buildRunningContainerStatus(name=OPERATOR, ready=False)],
            initContainerStatuses=[
                buildRunningContainerStatus(name=SIDECAR, ready=True)
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(
            status.detail.workload_reason,
            workload_status.REASON_CONTAINERS_NOT_READY,
        )

    def test_unreadySidecarKeepsTheWorkloadPending(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Running",
            containerStatuses=[buildRunningContainerStatus(name=OPERATOR, ready=True)],
            initContainerStatuses=[
                buildRunningContainerStatus(name=SIDECAR, ready=False)
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )


class RestartAndTerminationTests(unittest.TestCase):
    def test_restartCountsAreReadFromBothContainerLists(self) -> None:
        metrics = KubernetesExecutorMetrics()
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Running",
            containerStatuses=[
                buildRunningContainerStatus(name=OPERATOR, ready=True, restartCount=4)
            ],
            initContainerStatuses=[
                buildRunningContainerStatus(name=SIDECAR, ready=True, restartCount=2)
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(readyReplicas=1),
            pods=[pod],
            metrics=metrics,
        )
        self.assertEqual(status.detail.operator_restart_count, 4)
        self.assertEqual(status.detail.sidecar_restart_count, 2)
        self.assertEqual(metrics.lastObservedOperatorRestarts, 4)
        self.assertEqual(metrics.lastObservedSidecarRestarts, 2)

    def test_failedPodReportsExitCodeReasonSignalAndFinishTime(self) -> None:
        finishedAt = datetime.datetime(
            2026, 8, 22, 10, 30, 15, tzinfo=datetime.timezone.utc
        )
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Failed",
            reason="Error",
            containerStatuses=[
                buildTerminatedContainerStatus(
                    name=OPERATOR,
                    exitCode=137,
                    reason="OOMKilled",
                    signal=9,
                    finishedAt=finishedAt,
                )
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertTrue(status.detail.HasField("last_termination"))
        termination = status.detail.last_termination
        self.assertEqual(termination.exit_code, 137)
        self.assertEqual(termination.reason, "OOMKilled")
        self.assertEqual(termination.signal, 9)
        self.assertEqual(termination.finished_at.ToDatetime(), finishedAt.replace(tzinfo=None))
        self.assertIn("OOMKilled", status.message)

    def test_lastStateTerminationIsPreferredForARestartedContainer(self) -> None:
        finishedAt = datetime.datetime(
            2026, 8, 22, 9, 0, 0, tzinfo=datetime.timezone.utc
        )
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Running",
            containerStatuses=[
                buildTerminatedContainerStatus(
                    name=OPERATOR,
                    exitCode=1,
                    reason="Error",
                    finishedAt=finishedAt,
                    restartCount=3,
                    asLastState=True,
                )
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(status.detail.operator_restart_count, 3)
        self.assertEqual(status.detail.last_termination.exit_code, 1)

    def test_mostRecentTerminationWinsAcrossContainers(self) -> None:
        older = datetime.datetime(2026, 8, 22, 8, 0, 0, tzinfo=datetime.timezone.utc)
        newer = datetime.datetime(2026, 8, 22, 11, 0, 0, tzinfo=datetime.timezone.utc)
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Failed",
            containerStatuses=[
                buildTerminatedContainerStatus(
                    name=OPERATOR, exitCode=1, reason="Older", finishedAt=older
                )
            ],
            initContainerStatuses=[
                buildTerminatedContainerStatus(
                    name=SIDECAR, exitCode=2, reason="Newer", finishedAt=newer
                )
            ],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(status.detail.last_termination.reason, "Newer")
        self.assertEqual(status.detail.last_termination.exit_code, 2)

    def test_succeededPodMapsToExited(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE, name="pod-1", labels=LABELS, phase="Succeeded"
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_EXITED,
        )


class MalformedStateTests(unittest.TestCase):
    def test_podWithNoStatusDoesNotRaise(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            includeStatus=False,
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(status.detail.workload_phase, "")
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_UNKNOWN,
        )

    def test_containerStatusWithNeitherStateNorLastStateDoesNotRaise(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE,
            name="pod-1",
            labels=LABELS,
            phase="Pending",
            containerStatuses=[buildBareContainerStatus(OPERATOR)],
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertFalse(status.detail.HasField("last_termination"))
        self.assertEqual(status.detail.operator_restart_count, 0)

    def test_deploymentWithNoStatusIsNotReady(self) -> None:
        bare = V1Deployment(
            api_version="apps/v1",
            kind="Deployment",
            metadata=V1ObjectMeta(name="lf-op-a-b", namespace=NAMESPACE),
        )
        self.assertFalse(workload_status.isDeploymentReady(bare))

    def test_unrecognizedPhaseIsUnknownRatherThanGuessed(self) -> None:
        pod = buildPod(
            namespace=NAMESPACE, name="pod-1", labels=LABELS, phase="Sideways"
        )
        status = workload_status.mapWorkloadStatus(
            deployment=_buildDeployment(),
            pods=[pod],
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_UNKNOWN,
        )


class PodSelectionTests(unittest.TestCase):
    def test_terminatingPodLosesToALivePod(self) -> None:
        outgoing = buildPod(
            namespace=NAMESPACE,
            name="pod-old",
            labels=LABELS,
            phase="Running",
            creationTimestamp=datetime.datetime(
                2026, 8, 22, 12, 0, 0, tzinfo=datetime.timezone.utc
            ),
            deletionTimestamp=datetime.datetime(
                2026, 8, 22, 12, 30, 0, tzinfo=datetime.timezone.utc
            ),
        )
        incoming = buildPod(
            namespace=NAMESPACE,
            name="pod-new",
            labels=LABELS,
            phase="Pending",
            creationTimestamp=datetime.datetime(
                2026, 8, 22, 11, 0, 0, tzinfo=datetime.timezone.utc
            ),
        )
        selected = workload_status.selectWorkloadPod([outgoing, incoming])
        self.assertEqual(selected.metadata.name, "pod-new")

    def test_newestLivePodWins(self) -> None:
        older = buildPod(
            namespace=NAMESPACE,
            name="pod-a",
            labels=LABELS,
            creationTimestamp=datetime.datetime(
                2026, 8, 22, 10, 0, 0, tzinfo=datetime.timezone.utc
            ),
        )
        newer = buildPod(
            namespace=NAMESPACE,
            name="pod-b",
            labels=LABELS,
            creationTimestamp=datetime.datetime(
                2026, 8, 22, 12, 0, 0, tzinfo=datetime.timezone.utc
            ),
        )
        self.assertEqual(
            workload_status.selectWorkloadPod([older, newer]).metadata.name, "pod-b"
        )

    def test_selectionIsDeterministicWhenTimestampsTie(self) -> None:
        created = datetime.datetime(2026, 8, 22, 12, 0, 0, tzinfo=datetime.timezone.utc)
        first = buildPod(
            namespace=NAMESPACE,
            name="pod-b",
            labels=LABELS,
            creationTimestamp=created,
        )
        second = buildPod(
            namespace=NAMESPACE,
            name="pod-a",
            labels=LABELS,
            creationTimestamp=created,
        )
        self.assertEqual(
            workload_status.selectWorkloadPod([first, second]).metadata.name, "pod-a"
        )
        self.assertEqual(
            workload_status.selectWorkloadPod([second, first]).metadata.name, "pod-a"
        )

    def test_emptyPodListSelectsNothing(self) -> None:
        self.assertIsNone(workload_status.selectWorkloadPod([]))

    def test_podWithNoMetadataIsTolerated(self) -> None:
        bare = V1Pod(api_version="v1", kind="Pod")
        self.assertIs(workload_status.selectWorkloadPod([bare]), bare)


if __name__ == "__main__":
    unittest.main()
