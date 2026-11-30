"""Unit tests for the local executor's decisions that need no subprocess.

Everything here is reachable before a sidecar is spawned: validation, the
reconcile-state gates, ownership, and the refusals. The paths that do spawn one
are in `local_executor_sidecar_test.py`, against a real subprocess, because a
test that stubs the spawn cannot prove the gate it exists to prove.
"""

from __future__ import annotations

import os
import tempfile
import unittest

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.docker_cli_reclaim import (
    CliResult,
    DockerCliReclaimer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    LocalExecutor,
    LocalReconcileStateError,
    LocalSpecConflictError,
    LocalTerminalWorkloadError,
    ReconcileSnapshot,
    WorkloadIdentity,
    summarizeContainer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor_controller import (
    LocalExecutorController,
    LocalSidecarBinaryNotFoundError,
    requireSidecarBinaryPath,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
    LocalWorkloadValidationError,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
    RecordingStateWriter,
)

_JOB_ID = local_workload_fixtures.DEFAULT_JOB_ID
_EXECUTOR_ID = local_workload_fixtures.DEFAULT_EXECUTOR_ID


def _buildIdentity() -> WorkloadIdentity:
    return WorkloadIdentity(
        jobId=_JOB_ID,
        executorId=_EXECUTOR_ID,
        operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
    )


class _ExecutorTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.instanceRoot = tempfile.mkdtemp(prefix="local-executor-unit-")
        self.api = FakeDockerApi()
        self.writer = RecordingStateWriter(calls=self.api.calls)
        # `/bin/true` stands in for the sidecar binary. Nothing in this file
        # reaches the spawn, and the controller -- not the executor -- is what
        # validates the path.
        self.executor = LocalExecutor(
            "local-node",
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        self.containerName = local_launch_spec.buildContainerName(
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )


class LaunchValidationTests(_ExecutorTestCase):
    async def test_invalidWorkloadNeverTouchesDockerOrTheStateWriter(self) -> None:
        """Validation is before every side effect, so nothing needs undoing."""
        with self.assertRaises(LocalWorkloadValidationError):
            await self.executor.async_launchWorkload(
                workload=local_workload_fixtures.buildWorkload(
                    sidecarArgv=local_workload_fixtures.buildSidecarArgv(opnetPorts="")
                ),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        self.assertEqual(self.api.calls, [])
        self.assertIsNone(self.writer.intended)
        self.assertFalse(os.path.exists(os.path.join(self.instanceRoot, "11111111-aaaaaaaa")))

    async def test_destroyingStateRefusesLaunch(self) -> None:
        with self.assertRaises(LocalReconcileStateError):
            await self.executor.async_launchWorkload(
                workload=local_workload_fixtures.buildWorkload(),
                snapshot=ReconcileSnapshot(
                    reconcileState=executor_control_service_pb2.RECONCILE_DESTROYING
                ),
                stateWriter=self.writer,
            )
        self.assertEqual(self.api.calls, [])

    async def test_unknownReconcileStateRefusesLaunch(self) -> None:
        with self.assertRaises(LocalReconcileStateError):
            await self.executor.async_launchWorkload(
                workload=local_workload_fixtures.buildWorkload(),
                snapshot=ReconcileSnapshot(reconcileState=987),
                stateWriter=self.writer,
            )
        self.assertEqual(self.api.calls, [])


class LaunchAdoptionTests(_ExecutorTestCase):
    def _putOwnContainer(self, *, specHash: str) -> None:
        self.api.putForeignContainer(
            name=self.containerName,
            labels={
                local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
                local_launch_spec.LABEL_JOB_ID_KEY: _JOB_ID,
                local_launch_spec.LABEL_EXECUTOR_ID_KEY: _EXECUTOR_ID,
                local_launch_spec.LABEL_SPEC_HASH_KEY: specHash,
            },
        )

    def _intendedHash(self) -> str:
        return local_launch_spec.buildIntendedLocalWorkload(
            local_workload_fixtures.buildWorkload(),
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            socketGroupId=str(os.getgid()),
        ).canonicalSpecHash

    async def test_observedRowWithAMatchingContainerAdoptsWithoutCreating(self) -> None:
        self._putOwnContainer(specHash=self._intendedHash())
        outcome = await self.executor.async_launchWorkload(
            workload=local_workload_fixtures.buildWorkload(),
            snapshot=ReconcileSnapshot(
                reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
                namespace=local_launch_spec.LOCAL_NAMESPACE,
                deploymentName=self.containerName,
            ),
            stateWriter=self.writer,
        )
        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )
        self.assertIn("adopted", outcome.message)
        self.assertNotIn("create_container", self.api.getOperations())
        self.assertEqual(self.writer.observedCount, 1)

    async def test_observedRowWithAMissingContainerIsTerminal(self) -> None:
        """`docker rm` on a managed container fails the job; it is not recreated.

        Recreating would resurrect a workload a human deliberately removed.
        """
        with self.assertRaises(LocalTerminalWorkloadError):
            await self.executor.async_launchWorkload(
                workload=local_workload_fixtures.buildWorkload(),
                snapshot=ReconcileSnapshot(
                    reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
                    deploymentName=self.containerName,
                ),
                stateWriter=self.writer,
            )
        self.assertNotIn("create_container", self.api.getOperations())

    async def test_observedRowWithADriftedHashFailsRatherThanAdopting(self) -> None:
        self._putOwnContainer(specHash="not-the-intended-hash")
        with self.assertRaises(LocalSpecConflictError):
            await self.executor.async_launchWorkload(
                workload=local_workload_fixtures.buildWorkload(),
                snapshot=ReconcileSnapshot(
                    reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
                    deploymentName=self.containerName,
                ),
                stateWriter=self.writer,
            )

    async def test_strangerAtTheManagedNameFailsLaunchAndIsNotDeleted(self) -> None:
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
        )
        with self.assertRaises(LocalSpecConflictError):
            await self.executor.async_launchWorkload(
                workload=local_workload_fixtures.buildWorkload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        self.assertNotIn("remove_container", self.api.getOperations())
        self.assertIn(self.containerName, self.api.containersByName)


class DestroyTests(_ExecutorTestCase):
    async def test_destroyWithNoRecordedResourceCompletes(self) -> None:
        outcome = await self.executor.async_destroyWorkload(
            identity=WorkloadIdentity(jobId="", executorId=""),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        self.assertTrue(outcome.completed)
        self.assertEqual(self.writer.destroyingCount, 0)

    async def test_destroyOfAnAbsentContainerIsIdempotentSuccess(self) -> None:
        outcome = await self.executor.async_destroyWorkload(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertTrue(outcome.completed)
        self.assertEqual(self.writer.destroyingCount, 1)
        self.assertNotIn("stop_container", self.api.getOperations())

    async def test_destroyRefusesAContainerItDoesNotOwnAndLeavesItAlone(self) -> None:
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
        )
        outcome = await self.executor.async_destroyWorkload(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertFalse(outcome.completed)
        self.assertTrue(outcome.orphanAtManagedName)
        self.assertIn(self.containerName, self.api.containersByName)
        # The refusal happens before the state write, so a Destroy that will
        # refuse identically on every retry does not move the row.
        self.assertEqual(self.writer.destroyingCount, 0)

    async def test_destroyReapsItsOwnContainerEvenWithADriftedHash(self) -> None:
        """Ownership only, deliberately not the spec hash.

        Refusing our own drifted container would leak it forever: the metadata is
        retained, and every retry would refuse again.
        """
        self.api.putForeignContainer(
            name=self.containerName,
            labels={
                local_launch_spec.LABEL_EXECUTOR_ID_KEY: _EXECUTOR_ID,
                local_launch_spec.LABEL_SPEC_HASH_KEY: "a-completely-different-hash",
            },
        )
        outcome = await self.executor.async_destroyWorkload(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(
                deploymentName=self.containerName,
                canonicalSpecHash="the-recorded-hash",
            ),
            stateWriter=self.writer,
        )
        self.assertTrue(outcome.completed)
        self.assertNotIn(self.containerName, self.api.containersByName)

    async def test_recordDestroyingPrecedesEveryDeletion(self) -> None:
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: _EXECUTOR_ID},
        )
        await self.executor.async_destroyWorkload(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        operations = self.api.getOperations()
        self.assertLess(
            operations.index("record_destroying"),
            operations.index("stop_container"),
        )
        self.assertLess(
            operations.index("stop_container"),
            operations.index("remove_container"),
        )

    async def test_containerStopUsesAGracePeriodLongerThanDockersDefault(self) -> None:
        """Docker's default is 10s. The operator has to finish in-flight acks."""
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: _EXECUTOR_ID},
        )
        await self.executor.async_destroyWorkload(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        stopDetail = next(
            detail for operation, detail in self.api.calls if operation == "stop_container"
        )
        self.assertIn("timeout=20.0", stopDetail)


class StatusTests(_ExecutorTestCase):
    async def test_statusRefusesToReportOnAContainerItDoesNotOwn(self) -> None:
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
        )
        status = await self.executor.async_getWorkloadStatus(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn("not owned", status.message)

    async def test_statusBeforeAnyLaunchIsPending(self) -> None:
        status = await self.executor.async_getWorkloadStatus(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )

    async def test_observedRowWithNoContainerIsFailedAfterARestart(self) -> None:
        """A fresh executor object still knows the container existed once.

        `RECONCILE_OBSERVED` on the row is the only evidence available after an
        Executor Control restart, and it is what separates "never created" from
        "somebody removed it".
        """
        status = await self.executor.async_getWorkloadStatus(
            identity=_buildIdentity(),
            snapshot=ReconcileSnapshot(
                reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
                deploymentName=self.containerName,
            ),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )


class ExecutorAbcSurfaceTests(_ExecutorTestCase):
    """The CAS-shaped surface raises rather than returning something plausible.

    A mis-wired caller that received an empty `JobResult` would report a healthy
    job as unknown forever; one that receives `NotImplementedError` is fixed the
    same day.
    """

    async def test_getAppStatusRaises(self) -> None:
        with self.assertRaises(NotImplementedError):
            await self.executor.async_getAppStatus("app")

    async def test_launchAppRaises(self) -> None:
        with self.assertRaises(NotImplementedError):
            await self.executor.async_launchApp("app")

    async def test_killProcessRaises(self) -> None:
        with self.assertRaises(NotImplementedError):
            await self.executor.async_killProcess("job")


class HelperTests(_ExecutorTestCase):
    def test_summarizeContainerToleratesAbsence(self) -> None:
        self.assertEqual(summarizeContainer(None), "<none>")

    def test_logTailReadsTheEndOfALargeFile(self) -> None:
        logPath = os.path.join(self.instanceRoot, "sidecar.log")
        with open(logPath, "w", encoding="utf-8") as logFile:
            logFile.write("x" * 10000 + "TAILMARKER")
        tail = LocalExecutor._readLogTail(logPath, maxBytes=64)
        self.assertTrue(tail.endswith("TAILMARKER"))
        self.assertLessEqual(len(tail), 64)

    def test_logTailOfAMissingFileIsEmpty(self) -> None:
        self.assertEqual(LocalExecutor._readLogTail("/nonexistent/sidecar.log"), "")


class ControllerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.instanceRoot = tempfile.mkdtemp(prefix="local-controller-unit-")
        self.api = FakeDockerApi()

    def test_missingSidecarBinaryIsRefusedAtConstructionNamingTheLabel(self) -> None:
        """Loudly, here, rather than as a bare FileNotFoundError inside Launch.

        The path is executor configuration -- `sidecar_container.image` is
        meaningless on a machine that runs the sidecar as a subprocess -- so the
        only useful time to check it is when the harness is being built.
        """
        with self.assertRaises(LocalSidecarBinaryNotFoundError) as caught:
            LocalExecutorController(
                sidecarBinaryPath="/nonexistent/sidecar_main",
                api=self.api,
            )
        self.assertIn(
            "//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:sidecar_main",
            str(caught.exception),
        )

    def test_emptySidecarBinaryPathIsRefused(self) -> None:
        with self.assertRaises(LocalSidecarBinaryNotFoundError):
            LocalExecutorController(sidecarBinaryPath="", api=self.api)

    def test_nonExecutableSidecarBinaryIsRefused(self) -> None:
        """A partially built tree leaves a readable, non-executable file behind.

        Left unchecked it surfaces at `Popen` time as a bare `PermissionError`.
        """
        stubPath = os.path.join(self.instanceRoot, "sidecar_main")
        with open(stubPath, "w", encoding="utf-8") as stub:
            stub.write("not a binary")
        os.chmod(stubPath, 0o644)
        with self.assertRaises(LocalSidecarBinaryNotFoundError) as caught:
            LocalExecutorController(sidecarBinaryPath=stubPath, api=self.api)
        self.assertIn("not executable", str(caught.exception))

    def test_requireSidecarBinaryPathAcceptsAnExecutable(self) -> None:
        self.assertEqual(requireSidecarBinaryPath("/bin/true"), "/bin/true")

    def test_controllerReportsTheHonestExecutorType(self) -> None:
        """LOCAL_EXECUTOR, never KUBERNETES_EXECUTOR.

        The type reaches `GetStatusResponse`, every structured log line, and the
        `ExecutorMetadata` row in CRDB. A local run claiming to be a Kubernetes
        executor makes all three lie, and the person debugging a "Kubernetes
        executor with no Pods" pays for it. The shared *contract* is
        expressed by the service mapping both types onto one workload dispatch
        branch, not by the type.
        """
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        self.assertEqual(
            controller.getExecutorType(),
            executor_control_service_pb2.LOCAL_EXECUTOR,
        )

    async def test_createExecutorRequiresAJobId(self) -> None:
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        with self.assertRaises(ValueError):
            await controller.async_createExecutor(name="node", executor_config={})

    async def test_createExecutorTrimsTheNameAndPassesConfigurationThrough(self) -> None:
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        executor = await controller.async_createExecutor(
            name="  node-local  ",
            executor_config={"job_id": "job-1"},
        )
        self.assertIsInstance(executor, LocalExecutor)
        self.assertEqual(executor.node_name, "node-local")
        self.assertEqual(executor.getSidecarBinaryPath(), "/bin/true")
        self.assertEqual(executor.getInstanceRoot(), self.instanceRoot)

    async def test_createExecutorRejectsAnUnknownType(self) -> None:
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        with self.assertRaises(ValueError):
            await controller.async_createExecutor(
                name="node",
                executor_config={"type": "unsupported", "job_id": "job-1"},
            )

    async def test_anInjectedApiWithNoReclaimerGivesEveryExecutorNone(self) -> None:
        """An injected api is a test double; the CLI reclaimer is not.

        A `DockerCliReclaimer` talks to whatever daemon `DOCKER_HOST` names. If
        the controller paired one with an injected fake api, a sweep would issue
        `docker rm` against real containers on behalf of a backend that never
        created any -- which is the cross-invocation deletion the design
        forbids, arrived at from the other direction.
        """
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        self.assertIsNone(controller.getReclaimApi())
        executor = await controller.async_createExecutor(
            name="node",
            executor_config={"job_id": "job-1"},
        )
        self.assertIsNone(executor.getReclaimApi())

    async def test_anInjectedReclaimerReachesEveryExecutorItCreates(self) -> None:
        """The thread from the controller to the launch path.

        `LocalExecutor` no longer sniffs the reclaim half off `api` -- an
        `isinstance` against a `runtime_checkable` protocol matches method names
        and never signatures -- so the only way it can have one is if the
        controller hands it over. A real `DockerCliReclaimer`, with a runner
        that would record any command, so nothing here can touch a daemon.
        """
        commands: list[tuple[str, ...]] = []

        def recordCommand(*, argv, timeoutSeconds):
            commands.append(tuple(str(item) for item in argv))
            return CliResult(argv=tuple(argv), exitCode=0, stdout="", stderr="")

        reclaimer = DockerCliReclaimer(
            dockerBinaryPath="/usr/bin/docker",
            runCommand=recordCommand,
        )
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            reclaimApi=reclaimer,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        self.assertIs(controller.getReclaimApi(), reclaimer)
        executor = await controller.async_createExecutor(
            name="node",
            executor_config={"job_id": "job-1"},
        )
        self.assertIs(executor.getReclaimApi(), reclaimer)
        self.assertEqual(commands, [])

    async def test_closeReleasesTheSharedDockerClient(self) -> None:
        controller = LocalExecutorController(
            sidecarBinaryPath="/bin/true",
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        await controller.async_close()
        self.assertTrue(self.api.closed)


if __name__ == "__main__":
    unittest.main()
