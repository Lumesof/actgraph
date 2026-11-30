"""Unit tests for the local status mapper."""

from __future__ import annotations

import unittest

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import workload_status
from lumecode.actgraph.runtime.v1.executor.local import local_workload_status
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    DOCKER_ZERO_TIMESTAMP,
    ObservedContainer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_workload_status import (
    SidecarObservation,
    mapLocalWorkloadStatus,
)


def _container(**kwargs) -> ObservedContainer:
    base = {
        "containerId": "c1",
        "name": "lf-op-11111111-aaaaaaaa",
        "labels": {},
        "status": "running",
        "running": True,
    }
    base.update(kwargs)
    return ObservedContainer(**base)


class SharedVocabularyTests(unittest.TestCase):
    """The phase and reason strings must be the Kubernetes ones, character for character.

    Flow Server's retry taxonomy branches on these values. If the local backend
    invented a second vocabulary, the same condition would produce a different
    retry decision on the two backends -- which is exactly the disagreement the
    local backend exists to rule out. The Kubernetes module is imported here, in
    the test; the library itself imports nothing from that package.
    """

    def test_phasesMatch(self) -> None:
        self.assertEqual(local_workload_status.PHASE_PENDING, workload_status.PHASE_PENDING)
        self.assertEqual(local_workload_status.PHASE_RUNNING, workload_status.PHASE_RUNNING)
        self.assertEqual(
            local_workload_status.PHASE_SUCCEEDED, workload_status.PHASE_SUCCEEDED
        )
        self.assertEqual(local_workload_status.PHASE_FAILED, workload_status.PHASE_FAILED)

    def test_sharedReasonsMatch(self) -> None:
        self.assertEqual(
            local_workload_status.REASON_CONTAINERS_NOT_READY,
            workload_status.REASON_CONTAINERS_NOT_READY,
        )
        self.assertEqual(
            local_workload_status.REASON_NO_POD_OBSERVED,
            workload_status.REASON_NO_POD_OBSERVED,
        )

    def test_imagePullReasonIsOneFlowServerClassifies(self) -> None:
        self.assertIn(
            local_workload_status.REASON_IMAGE_PULL_FAILURE,
            workload_status.IMAGE_PULL_FAILURE_REASONS,
        )


class SidecarExitTests(unittest.TestCase):
    def test_sidecarExitIsFailedEvenWhileTheContainerRuns(self) -> None:
        """The sidecar is the operator's only transport.

        Reporting RUNNING because the container is up would hang the job at
        readiness with nothing naming the cause.
        """
        status = mapLocalWorkloadStatus(
            container=_container(),
            sidecar=SidecarObservation(alive=False, exitCode=2, logTail="bad flag"),
            hasObservedContainer=True,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn("exit_code=2", status.message)
        self.assertIn("bad flag", status.message)
        self.assertEqual(
            status.detail.workload_reason,
            local_workload_status.REASON_SIDECAR_EXITED,
        )

    def test_sidecarExitDuringDestroyIsNotAFailure(self) -> None:
        status = mapLocalWorkloadStatus(
            container=_container(status="exited", running=False, exitCode=0),
            sidecar=SidecarObservation(alive=False, exitCode=0),
            hasObservedContainer=True,
            destroyRequested=True,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_EXITED,
        )

    def test_unknownSidecarStateIsNotTreatedAsDead(self) -> None:
        """An Executor Control that restarted cannot poll a sidecar it did not spawn.

        Guessing "dead" would report every healthy job as failed after a restart.
        """
        status = mapLocalWorkloadStatus(
            container=_container(),
            sidecar=SidecarObservation(),
            hasObservedContainer=True,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )


class ContainerAbsenceTests(unittest.TestCase):
    def test_absenceBeforeCreateIsPending(self) -> None:
        status = mapLocalWorkloadStatus(
            container=None,
            sidecar=SidecarObservation(alive=True),
            hasObservedContainer=False,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(
            status.detail.workload_reason,
            local_workload_status.REASON_NO_POD_OBSERVED,
        )

    def test_absenceAfterCreateIsFailedAndNotRecreated(self) -> None:
        status = mapLocalWorkloadStatus(
            container=None,
            sidecar=SidecarObservation(alive=True),
            hasObservedContainer=True,
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertEqual(
            status.detail.workload_reason,
            local_workload_status.REASON_CONTAINER_REMOVED,
        )
        self.assertIn("not recreated", status.message)


class ContainerStateTests(unittest.TestCase):
    def _map(self, container):
        return mapLocalWorkloadStatus(
            container=container,
            sidecar=SidecarObservation(alive=True),
            hasObservedContainer=True,
        )

    def test_createdIsPending(self) -> None:
        status = self._map(_container(status="created", running=False))
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(
            status.detail.workload_reason,
            local_workload_status.REASON_CONTAINERS_NOT_READY,
        )

    def test_runningIsRunning(self) -> None:
        status = self._map(_container())
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )
        self.assertEqual(status.detail.workload_phase, local_workload_status.PHASE_RUNNING)

    def test_cleanExitIsExited(self) -> None:
        status = self._map(
            _container(status="exited", running=False, exitCode=0, finishedAt="2026-01-02T03:04:05.123456789Z")
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_EXITED,
        )
        self.assertEqual(status.detail.last_termination.exit_code, 0)
        self.assertEqual(
            status.detail.last_termination.reason,
            local_workload_status.REASON_COMPLETED,
        )
        self.assertTrue(status.detail.last_termination.HasField("finished_at"))

    def test_nonZeroExitIsFailed(self) -> None:
        status = self._map(_container(status="exited", running=False, exitCode=7))
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertEqual(status.detail.last_termination.exit_code, 7)

    def test_oomKilledIsReportedAsSuch(self) -> None:
        status = self._map(
            _container(status="exited", running=False, exitCode=137, oomKilled=True)
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertEqual(
            status.detail.last_termination.reason,
            local_workload_status.REASON_OOM_KILLED,
        )

    def test_restartCountIsCarried(self) -> None:
        status = self._map(_container(restartCount=4))
        self.assertEqual(status.detail.operator_restart_count, 4)

    def test_sidecarRestartCountIsAlwaysZero(self) -> None:
        """Zero is a true statement here, and stating it beats leaving it unset.

        This backend never restarts the sidecar, so the value is known. An unset
        field reads as "not observed", which is a different and wrong claim.
        """
        status = self._map(_container(restartCount=4))
        self.assertEqual(status.detail.sidecar_restart_count, 0)

    def test_schedulingReasonIsNeverPopulated(self) -> None:
        """There is no scheduler. Any value would be a fabrication.

        And not a harmless one: a scheduling reason routes Flow Server into
        REASON_SCHEDULING_PENDING, where it waits for a placement that will never
        happen.
        """
        for container in (
            _container(),
            _container(status="created", running=False),
            _container(status="exited", running=False, exitCode=1),
        ):
            status = self._map(container)
            self.assertEqual(status.detail.scheduling_reason, "")

    def test_unrecognizedStateIsUnknown(self) -> None:
        status = self._map(_container(status="teleporting", running=False))
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_UNKNOWN,
        )


class ImagePullFailureTests(unittest.TestCase):
    def test_imagePullFailureIsPendingSoFlowServerBoundsIt(self) -> None:
        """PENDING, not FAILED.

        Flow Server only classifies an image-pull reason while the workload is
        non-terminal; reporting FAILED collapses it into a generic terminal
        container failure and loses the cause.
        """
        status = mapLocalWorkloadStatus(
            container=None,
            sidecar=SidecarObservation(alive=False, exitCode=0),
            hasObservedContainer=False,
            failureReason=local_workload_status.REASON_IMAGE_PULL_FAILURE,
            failureMessage="failed to pull op:1",
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(status.detail.workload_reason, "ErrImagePull")
        self.assertEqual(status.message, "failed to pull op:1")


class TimestampTests(unittest.TestCase):
    def test_dockerZeroTimestampIsTreatedAsUnset(self) -> None:
        self.assertIsNone(
            local_workload_status.parseDockerTimestamp(DOCKER_ZERO_TIMESTAMP)
        )

    def test_nanosecondPrecisionIsTruncatedNotRejected(self) -> None:
        parsed = local_workload_status.parseDockerTimestamp(
            "2026-01-02T03:04:05.123456789Z"
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed.microsecond, 123456)

    def test_terminationTimeIsUnsetForTheZeroValue(self) -> None:
        status = mapLocalWorkloadStatus(
            container=_container(
                status="exited",
                running=False,
                exitCode=1,
                finishedAt=DOCKER_ZERO_TIMESTAMP,
            ),
            sidecar=SidecarObservation(alive=True),
            hasObservedContainer=True,
        )
        self.assertFalse(status.detail.last_termination.HasField("finished_at"))


class SignalDerivationTests(unittest.TestCase):
    def test_exitCodeAboveOneTwentyEightDecodesToASignal(self) -> None:
        self.assertEqual(local_workload_status.deriveSignalFromExitCode(139), 11)

    def test_ordinaryExitCodeDecodesToNoSignal(self) -> None:
        self.assertEqual(local_workload_status.deriveSignalFromExitCode(1), 0)
        self.assertEqual(local_workload_status.deriveSignalFromExitCode(128), 0)


if __name__ == "__main__":
    unittest.main()
