"""Real sidecar subprocess, fake Docker.

The sidecar here is `fake_sidecar_main`, not the C++ binary, and that is
deliberate: what is under test is the *executor's* startup gate, its write
ordering, and its teardown ordering, none of which care which implementation
answers the health check -- and all of which need a sidecar that can be told to
be slow, to die, to never finish, and to ignore SIGTERM. The C++ sidecar can be
made to do none of those on demand.

Docker is faked, and the fake records every call into the same list the state
writer records into, so the orderings this backend's correctness rests on are
*asserted* rather than assumed:

* `recordIntended` before anything exists,
* `recordObserved` only after the container is started,
* `recordDestroying` before any deletion,
* the container torn down before the sidecar.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import tempfile
import unittest

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    CLOSE_CONTAINER_STOP_GRACE_SECONDS,
    RETAINED_CONTAINER_EXIT_NOT_CLEAN,
    RETAINED_CONTAINER_OOM_KILLED,
    RETAINED_DIRECTORY_NOT_CREATED_HERE,
    RETAINED_LAUNCH_FAILURE,
    RETAINED_NO_CONTAINER_OBSERVED,
    RETAINED_OPERATOR_LOG_CAPTURE_FAILED,
    RETAINED_OPERATOR_LOG_NOT_EMPTY,
    RETAINED_OPERATOR_LOG_STILL_STREAMING,
    RETAINED_SIDECAR_LOG_NOT_EMPTY,
    RETAINED_UNEXPECTED_DIRECTORY_CONTENT,
    LocalExecutor,
    LocalSidecarStartupError,
    ReconcileSnapshot,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor_controller import (
    LocalExecutorController,
)
from lumecode.actgraph.runtime.v1.executor.local.local_workload_status import (
    REASON_CONTAINER_REMOVED,
    REASON_IMAGE_PULL_FAILURE,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import fake_docker_api
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
    RecordingStateWriter,
)

_FAKE_SIDECAR_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
    "lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
)

_JOB_ID = local_workload_fixtures.DEFAULT_JOB_ID
_EXECUTOR_ID = local_workload_fixtures.DEFAULT_EXECUTOR_ID
_OPERATOR_IMAGE = local_workload_fixtures.DEFAULT_OPERATOR_IMAGE

#: The stdlib logger the executor's structured logger writes through.
_EXECUTOR_LOGGER = "lumecode.actgraph.runtime.v1.executor.local.local_executor"

#: A second operator for the controller-level tests. The ids differ in their
#: first eight characters because both the container name and the instance
#: directory are built from truncated ids -- two that collided there would be
#: one container sharing one socket, and a test of "every executor's container"
#: would be a test of one.
_OTHER_JOB_ID = "99999999-2222-3333-4444-555555555555"
_OTHER_EXECUTOR_ID = "88888888-bbbb-cccc-dddd-eeeeeeeeeeee"


def _resolveFakeSidecarPath() -> str:
    runfiles = Runfiles.Create()
    candidates: list[str] = []
    for runfilePath in _FAKE_SIDECAR_RUNFILES_PATHS:
        if runfiles is not None:
            resolved = runfiles.Rlocation(runfilePath) or ""
            if resolved:
                candidates.append(resolved)
        candidates.append(runfilePath)
    for candidate in candidates:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    raise RuntimeError(f"fake_sidecar_main not found; checked={candidates}")


def _identity() -> WorkloadIdentity:
    return WorkloadIdentity(
        jobId=_JOB_ID,
        executorId=_EXECUTOR_ID,
        operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
    )


class _OperationRecordingLocalExecutor(LocalExecutor):
    """A `LocalExecutor` that logs its sidecar stop into the Docker call log.

    Not a stand-in for the executor: it overrides one method, records the step
    once the real one has run, and delegates everything. The override exists
    because the ordering the design rests on -- container down, *then* sidecar --
    spans a Docker call and a subprocess signal, and only one of those two lands
    in the fake's sequence on its own. Without this, the ordering assertion could
    be satisfied by either order, which is how it came to be written as one that
    could not fail.
    """

    def __init__(self, *args, recorder: FakeDockerApi, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._recorder = recorder

    async def _async_stopSidecar(self, *, intended, reason: str) -> None:
        await super()._async_stopSidecar(intended=intended, reason=reason)
        self._recorder.recordSidecarStop(reason)


class _SidecarTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.sidecarPath = _resolveFakeSidecarPath()
        # Under /tmp rather than TEST_TMPDIR: the same reason production uses
        # /tmp -- the path has to be one a Docker daemon outside the sandbox can
        # resolve -- and it keeps the socket path short enough for AF_UNIX.
        self.instanceRoot = tempfile.mkdtemp(prefix="lf-local-sc-", dir="/tmp")
        self.api = FakeDockerApi(availableImages={_OPERATOR_IMAGE})
        self.writer = RecordingStateWriter(calls=self.api.calls)
        self.containerName = local_launch_spec.buildContainerName(
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )
        self.executor: LocalExecutor | None = None

    def tearDown(self) -> None:
        shutil.rmtree(self.instanceRoot, ignore_errors=True)

    async def asyncTearDown(self) -> None:
        if self.executor is not None:
            await self.executor.async_close()

    def _buildExecutor(
        self,
        *,
        sidecarArgs: list[str] | None = None,
        readyTimeoutSeconds: float = 20.0,
    ) -> LocalExecutor:
        self.executor = _OperationRecordingLocalExecutor(
            "local-node",
            recorder=self.api,
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            sidecarReadyTimeoutSeconds=readyTimeoutSeconds,
            sidecarReadyPollSeconds=0.02,
        )
        self._extraSidecarArgs = list(sidecarArgs or ())
        return self.executor

    def _workload(self, **kwargs):
        argv = local_workload_fixtures.buildSidecarArgv()
        argv.extend(getattr(self, "_extraSidecarArgs", ()))
        kwargs.setdefault("sidecarArgv", argv)
        return local_workload_fixtures.buildWorkload(**kwargs)


class LaunchTests(_SidecarTestCase):
    async def test_launchStartsTheSidecarAndTheContainer(self) -> None:
        executor = self._buildExecutor()
        outcome = await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )
        self.assertEqual(outcome.namespace, local_launch_spec.LOCAL_NAMESPACE)
        self.assertEqual(outcome.deploymentName, self.containerName)
        self.assertIn(self.containerName, self.api.containersByName)

    async def test_instanceDirectoryIsModeSevenFiveZero(self) -> None:
        """`0750`, not `mkdtemp`'s `0700`.

        A `0660` socket is unreachable if the directory holding it cannot be
        traversed by the group added to the operator container.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        mode = os.stat(intended.instanceDir).st_mode & 0o777
        self.assertEqual(mode, 0o750)

    async def test_instanceDirectoryHoldsTheFiveFiles(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        self.assertTrue(os.path.exists(intended.hostSocketPath))
        self.assertTrue(os.path.exists(intended.getSidecarLogPath()))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self.assertTrue(os.path.exists(intended.getSidecarPidPath()))

    async def test_theSidecarPidFileNamesTheLiveSidecarProcess(self) -> None:
        """Written for a human with `gdb -p`, and never read back.

        The pid is otherwise only in this process's memory and in whatever the
        sidecar happened to flush to its log, so a wedged run costs a grep. The
        assertion is against the *live subprocess's* pid rather than against
        anything the executor also reports, so a file holding a plausible-looking
        integer -- 0, or the harness's own pid -- fails.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        with open(intended.getSidecarPidPath(), encoding="utf-8") as pidFile:
            recorded = pidFile.read().strip()
        livePid = executor._sidecar.process.pid
        self.assertEqual(recorded, str(livePid))
        self.assertNotEqual(livePid, os.getpid())

    async def test_socketIsCreatedWithModeSixSixZero(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        mode = os.stat(intended.hostSocketPath).st_mode & 0o777
        self.assertEqual(mode, 0o660)

    async def test_containerJoinsTheSocketsOwningGroupAndKeepsItsOwnUser(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        socketGid = os.stat(intended.hostSocketPath).st_gid
        self.assertEqual(list(intended.operatorRunSpec.groupAdd), [str(socketGid)])

    async def test_writeOrderingIsIntendedThenCreateThenObserved(self) -> None:
        """The whole recovery argument is this ordering.

        `recordIntended` before the create is what makes a crash mid-launch
        resolvable; `recordObserved` after it is the only thing separating "the
        create never landed", which stays retryable, from "the container was
        removed after it existed", which is terminal.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        operations = self.api.getOperations()
        self.assertLess(
            operations.index("record_intended"),
            operations.index("create_container"),
        )
        self.assertLess(
            operations.index("create_container"),
            operations.index("record_observed"),
        )
        self.assertLess(
            operations.index("start_container"),
            operations.index("record_observed"),
        )

    async def test_imageIsPulledBeforeTheContainerIsCreated(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        operations = self.api.getOperations()
        self.assertLess(
            operations.index("pull_image"),
            operations.index("create_container"),
        )

    async def test_theLogStreamIsAttachedAfterTheContainerIsStarted(self) -> None:
        """Attaching before start captures nothing.

        The daemon has no stream to hand out for a container still in `created`,
        so a follow attached in the create/start window returns immediately
        having read zero bytes and `operator.log` stays empty forever. Attaching
        after start loses nothing: the json-file driver retains the whole output
        and a late follow replays it from the first byte.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        operations = self.api.getOperations()
        self.assertLess(
            operations.index("create_container"),
            operations.index("start_container"),
        )
        self.assertLess(
            operations.index("start_container"),
            operations.index("stream_container_logs"),
        )

    async def test_aFailedLogAttachIsLoggedAndDoesNotFailTheLaunch(self) -> None:
        """Capture is best effort; silence about a failed capture is not.

        An attach that did not happen leaves an empty `operator.log`, which the
        debugging docs read as "the image's entrypoint failed". The launch still
        succeeds, but the failure has to appear in the log rather than being
        swallowed by a blanket suppression.
        """
        executor = self._buildExecutor()
        self.api.failNext(
            "stream_container_logs",
            fake_docker_api.buildFailure(
                phase="stream_logs",
                message="Cannot connect to the Docker daemon",
            ),
        )
        with self.assertLogs(
            "lumecode.actgraph.runtime.v1.executor.local.local_executor",
            level="WARNING",
        ) as captured:
            outcome = await executor.async_launchWorkload(
                workload=self._workload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )
        self.assertTrue(
            any("log follower" in line for line in captured.output),
            msg=f"no attach-failure warning was logged: {captured.output}",
        )

    async def test_noHostGatewayAliasUnderTheDefaultConfig(self) -> None:
        """The default is cluster parity, asserted on the spec that reaches Docker.

        `local_launch_spec_test` pins the rendering; this pins that the executor
        actually launches with it, so a default flipped in the executor rather
        than in the renderer is still caught.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        created = self.api.containersByName[self.containerName]
        self.assertEqual(dict(created.spec.extraHosts), {})

    async def test_operatorLogPathIsInsideTheInstanceDirectory(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        self.assertEqual(
            set(self.api.logStreamsByContainerId.values()),
            {intended.getOperatorLogPath()},
        )


class ColdPathGateTests(_SidecarTestCase):
    async def test_launchWaitsForStartupHealthNotForTheSocketFile(self) -> None:
        """The socket appears at bind; Startup stays NOT_SERVING until the cold
        path completes. Gating on the file would manufacture, locally, the race a
        kubelet startup probe removes -- and would find it intermittently.

        Asserted by making the cold path measurably slow and checking that the
        container was not created until after it finished.
        """
        executor = self._buildExecutor(sidecarArgs=["--cold-path-delay-ms=1500"])
        startedAt = asyncio.get_running_loop().time()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        elapsed = asyncio.get_running_loop().time() - startedAt
        self.assertGreaterEqual(elapsed, 1.4)
        self.assertIn("create_container", self.api.getOperations())

    async def test_aSidecarThatDiesOnItsFlagsFailsFastWithItsLogTail(self) -> None:
        """Milliseconds, not the readiness deadline, and with the reason attached."""
        executor = self._buildExecutor(
            sidecarArgs=["--exit-immediately-code=3"],
            readyTimeoutSeconds=30.0,
        )
        startedAt = asyncio.get_running_loop().time()
        with self.assertRaises(LocalSidecarStartupError) as caught:
            await executor.async_launchWorkload(
                workload=self._workload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        elapsed = asyncio.get_running_loop().time() - startedAt
        self.assertLess(elapsed, 15.0)
        self.assertIn("exit_code=3", str(caught.exception))
        self.assertIn("exiting immediately", str(caught.exception))
        self.assertNotIn("create_container", self.api.getOperations())

    async def test_aSidecarThatNeverReportsReadyTimesOut(self) -> None:
        executor = self._buildExecutor(
            sidecarArgs=["--never-ready"],
            readyTimeoutSeconds=1.5,
        )
        with self.assertRaises(LocalSidecarStartupError) as caught:
            await executor.async_launchWorkload(
                workload=self._workload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        self.assertIn("lumeflow.opnet.sidecar.Startup", str(caught.exception))
        self.assertNotIn("create_container", self.api.getOperations())

    async def test_aFailedStartupTearsTheSidecarDownBeforeReturning(self) -> None:
        executor = self._buildExecutor(
            sidecarArgs=["--never-ready"],
            readyTimeoutSeconds=1.0,
        )
        with self.assertRaises(LocalSidecarStartupError):
            await executor.async_launchWorkload(
                workload=self._workload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        self.assertIsNone(executor._sidecar)


class ImagePullFailureTests(_SidecarTestCase):
    async def test_pullFailureIsAttributableAndTearsTheSidecarDown(self) -> None:
        executor = self._buildExecutor()
        outcome = await executor.async_launchWorkload(
            workload=self._workload(operatorImage="registry.example/missing:1"),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        # PENDING so Flow Server bounds the pull across consecutive polls and
        # then fails the job naming the image, exactly as it does on a cluster.
        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        self.assertIn("registry.example/missing:1", outcome.message)
        self.assertNotIn("create_container", self.api.getOperations())
        self.assertIsNone(executor._sidecar)

    async def test_statusAfterAPullFailureReportsErrImagePull(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(operatorImage="registry.example/missing:1"),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        status = await executor.async_getWorkloadStatus(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_PENDING,
        )
        self.assertEqual(status.detail.workload_reason, REASON_IMAGE_PULL_FAILURE)


class StatusAfterLaunchTests(_SidecarTestCase):
    async def test_runningWorkloadIsRunning(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        status = await executor.async_getWorkloadStatus(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
        )

    async def test_aRemovedContainerAfterLaunchIsFailedNotRecreated(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        self.api.removeContainerByName(self.containerName)
        status = await executor.async_getWorkloadStatus(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn("not recreated", status.message)

    async def test_aDeadSidecarIsFailedEvenWhileTheContainerRuns(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        executor._sidecar.process.kill()
        executor._sidecar.process.wait(timeout=10)
        status = await executor.async_getWorkloadStatus(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
        )
        self.assertEqual(
            status.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertIn("no transport", status.message)


class TeardownOrderingTests(_SidecarTestCase):
    async def test_theContainerIsTornDownBeforeTheSidecar(self) -> None:
        """Not a preference.

        The sidecar's SIGTERM handler stops the delivery pumps, `nackAll`s every
        consumer handle and drains -- a sequence that assumes the operator has
        stopped producing, which native-sidecar ordering guarantees in a Pod.
        Reversing it cuts acks off mid-flight, and messages that should nack
        cleanly instead wait out the substrate visibility timeout.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        self.assertIsNone(sidecarProcess.poll())

        outcome = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertTrue(outcome.completed)
        # One sequence, containing the state write, both Docker calls and the
        # sidecar stop, so the claim is about their interleaving. Reversing the
        # teardown moves `stop_sidecar` ahead of `stop_container` and the last
        # two assertions go red.
        operations = self.api.getOperations()
        self.assertIn("stop_sidecar", operations)
        self.assertLess(
            operations.index("record_destroying"),
            operations.index("stop_container"),
        )
        self.assertLess(
            operations.index("stop_container"),
            operations.index("remove_container"),
        )
        self.assertLess(
            operations.index("remove_container"),
            operations.index("stop_sidecar"),
        )
        self.assertIsNotNone(sidecarProcess.poll())
        self.assertIsNone(executor._sidecar)

    async def test_aRefusedDestroyStillTearsDownTheSidecar(self) -> None:
        """The refusal is about the container, and only about the container.

        A stranger at the managed name is never deleted, and the refusal is
        terminal: every retry re-reads the same container and refuses again. The
        sidecar is this executor's own process, has nothing left to serve --
        container names are unique, so this executor's own operator container
        does not exist -- and would otherwise stay alive for the life of Executor
        Control.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        self.assertIsNone(sidecarProcess.poll())
        # Somebody else's container now occupies the managed name.
        self.api.removeContainerByName(self.containerName)
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
        )

        outcome = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )

        self.assertFalse(outcome.completed)
        self.assertTrue(outcome.orphanAtManagedName)
        # The stranger is untouched.
        self.assertIn(self.containerName, self.api.containersByName)
        self.assertNotIn("remove_container", self.api.getOperations())
        # The sidecar is not.
        self.assertIn("stop_sidecar", self.api.getOperations())
        self.assertIsNotNone(sidecarProcess.poll())
        self.assertIsNone(executor._sidecar)

    async def test_sidecarReceivesSigtermAndExitsCleanly(self) -> None:
        """SIGTERM, never SIGKILL: the handler is what runs the ordered shutdown."""
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        sidecarProcess = executor._sidecar.process
        await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertEqual(sidecarProcess.poll(), 0)
        with open(intended.getSidecarLogPath(), encoding="utf-8") as logFile:
            self.assertIn("shutdown complete", logFile.read())

    async def test_aSidecarThatIgnoresSigtermIsEscalatedToSigkill(self) -> None:
        executor = self._buildExecutor(
            sidecarArgs=[
                "--ignore-sigterm",
                "--braft_opnet_sidecar_shutdown_grace_ms=500",
            ]
        )
        await executor.async_launchWorkload(
            workload=self._workload(
                sidecarArgv=local_workload_fixtures.buildSidecarArgv(
                    shutdownGraceMs=500
                )
                + ["--ignore-sigterm"],
            ),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        # SIGKILL surfaces as a negative return code.
        self.assertIsNotNone(sidecarProcess.poll())
        self.assertLess(sidecarProcess.poll(), 0)

    async def test_destroyIsIdempotent(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        first = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        second = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertTrue(first.completed)
        self.assertTrue(second.completed)

    async def test_socketIsRemovedAfterTeardown(self) -> None:
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertFalse(os.path.exists(intended.hostSocketPath))
        # The logs stay: they are why the directory exists.
        self.assertTrue(os.path.exists(intended.getSidecarLogPath()))


class NodeBindTokenTests(_SidecarTestCase):
    """Design §5, §10.6: a `0400` host file the sidecar reads and the operator
    container never sees.

    Real filesystem and a real sidecar subprocess that opens the file at startup
    the way `sidecar_main` does; the fake Docker records the operator
    container's real run spec, which is what the daemon would mount.
    """

    async def _async_launch(self, executor: LocalExecutor, **workloadKwargs):
        workload = self._workload(**workloadKwargs)
        await executor.async_launchWorkload(
            workload=workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        return workload, executor.getIntendedWorkload()

    async def test_theTokenIsAZeroFourHundredFileTheSidecarReads(self) -> None:
        executor = self._buildExecutor()
        workload, intended = await self._async_launch(executor)
        self.assertEqual(os.stat(intended.nodeBindTokenPath).st_mode & 0o777, 0o400)
        self.assertEqual(os.stat(intended.nodeBindTokenDir).st_mode & 0o777, 0o700)
        self.assertEqual(os.stat(intended.nodeBindTokenPath).st_uid, os.getuid())
        with open(intended.nodeBindTokenPath, encoding="utf-8") as tokenFile:
            self.assertEqual(tokenFile.read(), workload.node_bind_token)
        # The sidecar process itself opened it, through the flag it was given.
        with open(intended.getSidecarLogPath(), encoding="utf-8") as sidecarLog:
            sidecarOutput = sidecarLog.read()
        expected = hashlib.sha256(workload.node_bind_token.encode("utf-8")).hexdigest()
        self.assertIn(f"read node bind token sha256={expected}", sidecarOutput)
        self.assertNotIn(workload.node_bind_token, sidecarOutput)

    async def test_theOperatorContainerMountsNothingThatHoldsTheToken(self) -> None:
        executor = self._buildExecutor()
        workload, intended = await self._async_launch(executor)
        spec = self.api.containersByName[self.containerName].spec
        tokenPath = os.path.realpath(intended.nodeBindTokenPath)
        self.assertTrue(spec.binds)
        for hostPath in spec.binds:
            mounted = os.path.realpath(hostPath)
            self.assertFalse(
                tokenPath.startswith(f"{mounted}/"),
                f"{hostPath} is bind-mounted into the operator and holds the token",
            )
            # And nothing reachable through the mount is the token file.
            for root, _dirs, files in os.walk(mounted):
                for name in files:
                    self.assertNotEqual(
                        os.path.realpath(os.path.join(root, name)), tokenPath
                    )
        token = workload.node_bind_token
        self.assertNotIn(token, " ".join(spec.command))
        self.assertNotIn(token, " ".join(spec.env.values()))
        self.assertNotIn(token, " ".join(spec.labels.values()))
        with open(intended.getInstanceFilePath(), encoding="utf-8") as record:
            self.assertNotIn(token, record.read())

    async def test_destroyRemovesTheTokenAndItsDirectory(self) -> None:
        executor = self._buildExecutor()
        _workload, intended = await self._async_launch(executor)
        result = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertTrue(result.completed)
        self.assertFalse(os.path.exists(intended.nodeBindTokenPath))
        self.assertFalse(os.path.exists(intended.nodeBindTokenDir))

    async def test_aFailedStartupRemovesTheToken(self) -> None:
        executor = self._buildExecutor(
            sidecarArgs=["--never-ready"],
            readyTimeoutSeconds=1.0,
        )
        with self.assertRaises(LocalSidecarStartupError):
            await executor.async_launchWorkload(
                workload=self._workload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        intended = executor.getIntendedWorkload()
        self.assertFalse(os.path.exists(intended.nodeBindTokenPath))
        self.assertFalse(os.path.exists(intended.nodeBindTokenDir))

    async def test_aDestroyFromAProcessThatLaunchedNothingRemovesTheToken(self) -> None:
        """A restarted Executor Control destroys what an earlier process wrote.

        The second executor never launched, so it holds no rendered workload;
        the token's location is derived from the ids, as the first executor
        derived it.
        """
        first = self._buildExecutor()
        _workload, intended = await self._async_launch(first)
        self.assertTrue(os.path.exists(intended.nodeBindTokenPath))
        # The first process dies without tearing anything down: forget its
        # sidecar handle so its close below leaves the token where it is.
        orphanedSidecar = first._sidecar
        first._sidecar = None
        first._intended = None
        self.addCleanup(orphanedSidecar.process.kill)

        second = self._buildExecutor()
        self.assertIsNone(second.getIntendedWorkload())
        result = await second.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )
        self.assertTrue(result.completed)
        self.assertFalse(os.path.exists(intended.nodeBindTokenPath))
        self.assertFalse(os.path.exists(intended.nodeBindTokenDir))

    async def test_aStaleTokenFromAnEarlierRunIsReplaced(self) -> None:
        executor = self._buildExecutor()
        intended = local_launch_spec.buildIntendedLocalWorkload(
            self._workload(),
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        os.makedirs(intended.nodeBindTokenDir, mode=0o700)
        with open(intended.nodeBindTokenPath, "w", encoding="utf-8") as stale:
            stale.write("stale-token")
        os.chmod(intended.nodeBindTokenPath, 0o400)
        workload, _ = await self._async_launch(executor)
        with open(intended.nodeBindTokenPath, encoding="utf-8") as tokenFile:
            self.assertEqual(tokenFile.read(), workload.node_bind_token)


class InstanceDirectoryReclamationTests(_SidecarTestCase):
    """When a completed Destroy removes its instance directory, and when not.

    Every test here runs the sidecar with `--quiet`, except the one that needs a
    real non-empty log. That is not a convenience: the chatty default writes
    "serving socket=..." into `sidecar.log` before the launch returns, so with it
    the non-empty-log guard holds in *every* case and every assertion below
    would pass with the removal deleted entirely. `--quiet` is also the faithful
    mode -- the real sidecar exports over OTLP and leaves `sidecar.log` empty on
    a healthy run, which is what the debugging cheatsheet documents and what
    makes "both logs empty" mean "nothing went wrong" rather than "nothing was
    captured".

    The retention cases all assert two things: the directory and its evidence
    survived, *and* which guard kept it. Only the second separates them. The
    filesystem outcome of every retention is identical -- the directory is still
    there -- so a suite that asserted only survival would stay green with any
    one guard deleted, since the guard after it retains too.
    """

    def _quietWorkload(self, **kwargs):
        argv = local_workload_fixtures.buildSidecarArgv()
        argv.append("--quiet")
        kwargs.setdefault("sidecarArgv", argv)
        return local_workload_fixtures.buildWorkload(**kwargs)

    async def _launchQuiet(self, **workloadKwargs):
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._quietWorkload(**workloadKwargs),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        return executor, executor.getIntendedWorkload()

    async def _async_destroyCapturingLogs(self, executor):
        with self.assertLogs(_EXECUTOR_LOGGER, level="INFO") as captured:
            outcome = await executor.async_destroyWorkload(
                identity=_identity(),
                snapshot=ReconcileSnapshot(deploymentName=self.containerName),
                stateWriter=self.writer,
            )
        return outcome, captured.output

    def _assertRetainedFor(self, output: list[str], reason: str) -> None:
        self.assertTrue(
            any(f"reason={reason}" in line for line in output),
            msg=f"no retention line naming {reason!r}: {output}",
        )

    async def test_aCompletedDestroyWithEmptyLogsRemovesTheInstanceDirectory(
        self,
    ) -> None:
        """The only shape this policy still reclaims: both log files empty.

        It used to be the normal outcome of a healthy run, because
        `Operator.runMain` configured no logging. It no longer is -- runMain
        writes JSON on the container's stdout now, and the following test pins
        what that does to this guard. What survives is the operand: an operator
        that genuinely wrote nothing, together with a quiet sidecar, is the one
        case where a delete is still safe, and the mechanism has to work for it
        or the policy reclaims nothing at all.
        """
        executor, intended = await self._launchQuiet()
        instanceDir = intended.instanceDir
        self.assertTrue(os.path.isdir(instanceDir))
        self.assertEqual(os.path.getsize(intended.getSidecarLogPath()), 0)

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertFalse(
            os.path.exists(instanceDir),
            msg=f"the instance directory survived a clean Destroy: {output}",
        )

    async def test_aNonEmptySidecarLogRetainsTheInstanceDirectory(self) -> None:
        """The sidecar's dying words are the only account of why it died."""
        executor, intended = await self._launchQuiet()
        evidence = "terminate called after throwing 'braft::UnreachableNode'\n"
        with open(intended.getSidecarLogPath(), "a", encoding="utf-8") as logFile:
            logFile.write(evidence)

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        with open(intended.getSidecarLogPath(), encoding="utf-8") as logFile:
            self.assertIn("braft::UnreachableNode", logFile.read())
        self._assertRetainedFor(output, RETAINED_SIDECAR_LOG_NOT_EMPTY)

    async def test_aNonEmptyOperatorLogRetainsTheInstanceDirectory(self) -> None:
        """The operator's stack trace, likewise.

        `operator.log` is written by the log follower, which this fake daemon
        does not run, so the bytes are put there directly -- the file the
        follower would have produced, with the content that makes it evidence.
        """
        executor, intended = await self._launchQuiet()
        with open(intended.getOperatorLogPath(), "w", encoding="utf-8") as logFile:
            logFile.write("Traceback (most recent call last):\n  ValueError\n")

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        with open(intended.getOperatorLogPath(), encoding="utf-8") as logFile:
            self.assertIn("Traceback", logFile.read())
        self._assertRetainedFor(output, RETAINED_OPERATOR_LOG_NOT_EMPTY)

    async def test_aRunMainOperatorsOwnLifecycleRecordRetainsTheInstanceDirectory(
        self,
    ) -> None:
        """A healthy operator's routine output is now enough to keep the directory.

        Not a crash and not a stack trace: one ordinary lifecycle record in the
        shape `Operator.runMain` configures, which every operator that calls it
        writes on a run where nothing goes wrong. The four
        `scatter_gather_smoketest` operators are exactly those callers, so the run
        this policy used to reclaim in full now keeps every directory.

        Pinned as a test rather than left to the docstring because the
        temptation on rediscovering it is to loosen the size check, and the
        guard is the entire safety argument for deleting anything at all. A
        change that makes this test fail is a change that has taught an
        automatic deleter to call some operator output "not evidence".
        """
        executor, intended = await self._launchQuiet()
        lifecycleRecord = json.dumps(
            {
                "timestamp": "2026-08-31T00:00:01.000000+00:00",
                "severity": "INFO",
                "logger": "lumecode.actgraph.runtime.v1.operator.operator",
                "message": "Operator publish stream established",
                "service.name": "lumeflow-operator.EntrypointOperator",
                "service.instance.id": (
                    "lumeflow-operator.EntrypointOperator:scatter-gather-0:1"
                ),
            },
            separators=(",", ":"),
        )
        with open(intended.getOperatorLogPath(), "w", encoding="utf-8") as logFile:
            logFile.write(f"{lifecycleRecord}\n")

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(
            os.path.isdir(intended.instanceDir),
            msg=f"a runMain operator's own log must keep the directory: {output}",
        )
        self._assertRetainedFor(output, RETAINED_OPERATOR_LOG_NOT_EMPTY)

    async def test_aRecordedLaunchFailureRetainsTheInstanceDirectory(self) -> None:
        """An image that would not pull, torn down afterwards.

        The sidecar is the chatty one here on purpose: a pull failure means the
        sidecar really did start and really did log, so `sidecar.log` is genuine
        evidence rather than a file the test wrote. The reason token is what
        pins the *launch-failure* guard specifically -- with it removed the
        directory still survives, on the no-container guard, and only the token
        changes.
        """
        executor = self._buildExecutor()
        outcome = await executor.async_launchWorkload(
            workload=self._workload(operatorImage="registry.example/missing:1"),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        self.assertIn("registry.example/missing:1", outcome.message)
        intended = executor.getIntendedWorkload()
        self.assertGreater(os.path.getsize(intended.getSidecarLogPath()), 0)

        destroyOutcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(destroyOutcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getSidecarLogPath()))
        self.assertGreater(os.path.getsize(intended.getSidecarLogPath()), 0)
        self._assertRetainedFor(output, RETAINED_LAUNCH_FAILURE)

    async def test_aContainerThatExitedNonZeroRetainsTheInstanceDirectory(self) -> None:
        """The operator crashed. Empty logs do not make that uninteresting.

        `instance.json` is the evidence that has to survive: it is what names
        the container, the image and both argv for whoever reads the exit code
        out of the collector.
        """
        executor, intended = await self._launchQuiet()
        self.api.setContainerState(
            self.containerName,
            status="exited",
            running=False,
            exitCode=1,
        )

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self.assertGreater(os.path.getsize(intended.getInstanceFilePath()), 0)
        self._assertRetainedFor(output, RETAINED_CONTAINER_EXIT_NOT_CLEAN)

    async def test_anOomKilledContainerRetainsTheInstanceDirectory(self) -> None:
        """OOM is judged on its own flag, never on the exit code beside it.

        A cgroup kill reports `OOMKilled` with exit code 137, and 137 is also
        what an ordinary SIGKILL reports. Reading the code would answer "killed"
        for both; the flag is the only thing that says which.
        """
        executor, intended = await self._launchQuiet()
        self.api.setContainerState(
            self.containerName,
            status="exited",
            running=False,
            exitCode=137,
            oomKilled=True,
        )

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self._assertRetainedFor(output, RETAINED_CONTAINER_OOM_KILLED)

    async def test_anAdoptedContainerRetainsTheDirectorySomebodyElseBuilt(
        self,
    ) -> None:
        """A second executor adopting a live container owns none of its files.

        This is the restarted-Executor-Control shape, built with two real
        executors over one Docker fake: the first launches and creates the
        directory, the second finds the container already at the managed name
        and adopts it, returning before `_prepareInstanceDirectory` ever runs.
        The adopter therefore has an `instanceDir` path it can render but a
        directory it did not write, whose two empty logs are the *first* run's
        account of itself. Deleting on the strength of them would be this
        package's one forbidden move -- taking a decision from cross-run state.
        """
        firstExecutor, intended = await self._launchQuiet()
        self.assertTrue(os.path.isdir(intended.instanceDir))

        adopter = LocalExecutor(
            "local-node-adopter",
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            sidecarReadyPollSeconds=0.02,
        )
        try:
            outcome = await adopter.async_launchWorkload(
                workload=self._quietWorkload(),
                snapshot=ReconcileSnapshot(
                    reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
                    namespace=local_launch_spec.LOCAL_NAMESPACE,
                    deploymentName=self.containerName,
                ),
                stateWriter=self.writer,
            )
            self.assertIn("adopted", outcome.message)
            self.assertEqual(
                adopter.getIntendedWorkload().instanceDir,
                intended.instanceDir,
            )

            with self.assertLogs(_EXECUTOR_LOGGER, level="INFO") as captured:
                destroyOutcome = await adopter.async_destroyWorkload(
                    identity=_identity(),
                    snapshot=ReconcileSnapshot(deploymentName=self.containerName),
                    stateWriter=self.writer,
                )
        finally:
            await adopter.async_close()

        self.assertTrue(destroyOutcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self.assertTrue(os.path.exists(intended.getSidecarLogPath()))
        self._assertRetainedFor(captured.output, RETAINED_DIRECTORY_NOT_CREATED_HERE)
        self.assertEqual(os.path.getsize(intended.getSidecarLogPath()), 0)
        # Stated so the reason above cannot be mistaken for the empty-log guard
        # doing the work: both logs are empty, and the directory survives anyway.
        self.assertFalse(os.path.exists(intended.getOperatorLogPath()))
        await firstExecutor.async_close()

    async def test_aContainerRemovedBehindTheExecutorRetainsTheDirectory(self) -> None:
        """`docker rm` by a human is an event, not a tidy shutdown.

        Destroy still completes -- "already gone" is success, which is what
        makes it idempotent -- but there is no exit code to judge and no
        knowing what happened to the operator, so the directory stays.
        """
        executor, intended = await self._launchQuiet()
        self.api.removeContainerByName(self.containerName)

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self._assertRetainedFor(output, RETAINED_NO_CONTAINER_OBSERVED)

    async def test_aFailedOperatorLogAttachRetainsTheInstanceDirectory(self) -> None:
        """Missing because nothing attached is not missing because nothing ran.

        `_async_attachOperatorLogs` absorbs a Docker failure so a capture
        problem cannot fail a launch that otherwise worked, and its docstring
        says the resulting empty file must never be read as evidence about the
        image. This reclamation is the reader with the power to act on that
        inference: without the recorded flag it sees no `operator.log`, calls it
        zero bytes, and deletes the directory -- `instance.json` included -- for
        a run whose operator output was never captured at all.
        """
        executor = self._buildExecutor()
        self.api.failNext(
            "stream_container_logs",
            fake_docker_api.buildFailure(
                phase="stream_logs",
                message="Cannot connect to the Docker daemon",
            ),
        )
        with self.assertLogs(_EXECUTOR_LOGGER, level="WARNING"):
            await executor.async_launchWorkload(
                workload=self._quietWorkload(),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )
        intended = executor.getIntendedWorkload()
        # The precondition that makes this test about the capture flag and not
        # about anything else: nothing on disk distinguishes it from a healthy
        # silent run.
        self.assertEqual(os.path.getsize(intended.getSidecarLogPath()), 0)
        self.assertFalse(os.path.exists(intended.getOperatorLogPath()))

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self._assertRetainedFor(output, RETAINED_OPERATOR_LOG_CAPTURE_FAILED)

    async def test_anUndrainedLogFollowerRetainsTheInstanceDirectory(self) -> None:
        """A file something is still writing has no final size to read.

        The real adapter's follower is a thread that outlives the attach and is
        ended by the container's removal, not by it -- so between
        `removeContainer` and the last byte there is a window in which
        `operator.log` measures zero while the operator's dying words are still
        in flight. Zero is the size that permits a delete, so a drain that did
        not finish has to keep the directory rather than measure through it.
        """
        executor, intended = await self._launchQuiet()
        containerId = self.api.containersByName[self.containerName].containerId
        self.api.undrainedLogStreams.add(containerId)

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(outcome.completed)
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self._assertRetainedFor(output, RETAINED_OPERATOR_LOG_STILL_STREAMING)

    async def test_theLogFollowerIsDrainedAfterTheContainerIsRemoved(self) -> None:
        """Ordering, not merely occurrence.

        Draining before the removal would wait on a follower whose container is
        still running and still producing, which is the container's whole
        lifetime; the drain only terminates because the removal closed the
        stream. And it has to happen before the size is read, which is why it is
        the last Docker call of the Destroy.
        """
        executor, _intended = await self._launchQuiet()

        await self._async_destroyCapturingLogs(executor)

        operations = self.api.getOperations()
        self.assertIn("drain_container_logs", operations)
        self.assertLess(
            operations.index("remove_container"),
            operations.index("drain_container_logs"),
        )
        self.assertEqual(operations[-1], "drain_container_logs")

    async def test_aCleanupThatRaisesStillReportsACompletedDestroy(self) -> None:
        """The container is gone by then; nothing after may say otherwise.

        The cleanup's body cannot raise as written -- every path is a guarded
        return or a suppressed `unlink` -- but nothing enforces that, and the
        next guard added to it could. A Destroy that removed the container and
        terminated the sidecar, then reported failure, sends the caller back to
        retry a teardown that has already happened.
        """

        class _RaisingCleanupExecutor(_OperationRecordingLocalExecutor):
            def _removeInstanceDirectoryAfterDestroy(self, **kwargs) -> None:
                raise RuntimeError("a future guard dereferenced something absent")

        executor = _RaisingCleanupExecutor(
            "local-node",
            recorder=self.api,
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            sidecarReadyPollSeconds=0.02,
        )
        self.executor = executor
        await executor.async_launchWorkload(
            workload=self._quietWorkload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(
            outcome.completed,
            msg=f"a raising cleanup failed the Destroy: {outcome.message}",
        )
        # Asserted against the fake's own container map, not against the
        # outcome's message: the claim is that the teardown really happened and
        # only the cleanup did not.
        self.assertNotIn(self.containerName, self.api.containersByName)
        self.assertTrue(
            any("cleanup raised" in line for line in output),
            msg=f"the raising cleanup was not reported: {output}",
        )

    async def test_anUnexpectedFileKeepsTheDirectoryAndDoesNotFailTheDestroy(
        self,
    ) -> None:
        """`rmdir` refusing is the policy working, not a bug to route around.

        The cleanup unlinks the names it wrote and then `rmdir`s. It never walks
        the directory and never uses `shutil.rmtree`, so a file it does not know
        about -- a core dump, a profile, something a developer dropped in --
        stops the removal and survives it. And a cleanup that cannot finish must
        never turn a successful Destroy into a failed one.
        """
        executor, intended = await self._launchQuiet()
        strayPath = os.path.join(intended.instanceDir, "core.31337")
        with open(strayPath, "w", encoding="utf-8") as strayFile:
            strayFile.write("ELF-ish core dump nobody here knows about\n")

        outcome, output = await self._async_destroyCapturingLogs(executor)

        self.assertTrue(
            outcome.completed,
            msg=f"a failed cleanup failed the Destroy: {outcome.message}",
        )
        self.assertTrue(os.path.isdir(intended.instanceDir))
        self.assertTrue(os.path.exists(strayPath))
        with open(strayPath, encoding="utf-8") as strayFile:
            self.assertIn("nobody here knows about", strayFile.read())
        self._assertRetainedFor(output, RETAINED_UNEXPECTED_DIRECTORY_CONTENT)


class ExecutorCloseTests(_SidecarTestCase):
    """`async_close` is the teardown for a harness that never reached Destroy.

    A bazel timeout, a second Ctrl-C, a driver that raised before it cancelled
    its jobs: in every one of them Destroy does not run and this does. It owns
    both resources, in the same order the other three teardown paths use.
    """

    async def test_closeTerminatesAnOwnedSidecar(self) -> None:
        """Otherwise every harness run leaks a sidecar process."""
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        await executor.async_close()
        self.assertIsNotNone(sidecarProcess.poll())

    async def test_closeNeverRemovesTheInstanceDirectory(self) -> None:
        """A close is an interrupted run, and its directory is the account of it.

        The sidecar is `--quiet` and no container fails, so this close ends in
        exactly the state a *Destroy* would delete for: both logs zero bytes,
        the container gone, no launch failure recorded. The directory must still
        be there afterwards. Anything weaker -- a chatty sidecar, a container
        left behind -- would pass with the cleanup wired into `async_close`,
        because the empty-log guard would be doing the work instead of the path.
        """
        executor = self._buildExecutor()
        argv = local_workload_fixtures.buildSidecarArgv()
        argv.append("--quiet")
        await executor.async_launchWorkload(
            workload=local_workload_fixtures.buildWorkload(sidecarArgv=argv),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = executor.getIntendedWorkload()
        self.assertEqual(os.path.getsize(intended.getSidecarLogPath()), 0)
        self.assertFalse(os.path.exists(intended.getOperatorLogPath()))

        await executor.async_close()

        self.assertNotIn(self.containerName, self.api.containersByName)
        self.assertTrue(
            os.path.isdir(intended.instanceDir),
            msg="a close deleted the instance directory of an interrupted run",
        )
        self.assertTrue(os.path.exists(intended.getInstanceFilePath()))
        self.assertTrue(os.path.exists(intended.getSidecarLogPath()))

    async def test_closeRemovesTheOperatorContainer(self) -> None:
        """The half that was missing.

        Before this, close stopped the sidecar and nothing else, so an
        interrupted harness left the operator container running with no job left
        to poll it and nothing that would ever remove it but the crash sweep --
        which only runs when the process was signalled, not when a driver simply
        returned.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        self.assertIn(self.containerName, self.api.containersByName)

        await executor.async_close()

        self.assertNotIn(self.containerName, self.api.containersByName)
        operations = self.api.getOperations()
        self.assertIn("stop_container", operations)
        self.assertIn("remove_container", operations)

    async def test_closeStopsTheContainerWithTheCloseGraceNotDestroys(self) -> None:
        """Two seconds, not twenty.

        Destroy's 20s buys the operator time to finish in-flight acks against a
        substrate that is staying up. A close is the whole process going down,
        so there is nothing for a drained ack to reach -- and 20s per operator,
        at the moment a developer has pressed Ctrl-C, is how a shutdown comes to
        take a minute.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )

        await executor.async_close()

        stopDetails = [
            detail
            for operation, detail in self.api.calls
            if operation == "stop_container"
        ]
        self.assertEqual(len(stopDetails), 1)
        self.assertIn(f"timeout={CLOSE_CONTAINER_STOP_GRACE_SECONDS}", stopDetails[0])
        self.assertNotEqual(
            CLOSE_CONTAINER_STOP_GRACE_SECONDS,
            executor._containerStopGraceSeconds,
        )

    async def test_closeTearsTheContainerDownBeforeTheSidecar(self) -> None:
        """The same order as Destroy, the rollback and the crash sweep.

        Not for Destroy's reason -- nothing is left to drain to once the sidecar,
        the OpNet node it heartbeats to and the harness are all going away
        together -- but because four teardown paths that agree are one thing to
        remember, and the one that disagreed is the one that shipped a leak.

        The executor here is `_OperationRecordingLocalExecutor`, so the
        subprocess signal lands in the same sequence as the Docker calls;
        without it the assertion is satisfied by either order.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        self.assertIsNone(sidecarProcess.poll())

        await executor.async_close()

        operations = self.api.getOperations()
        self.assertIn("stop_sidecar", operations)
        self.assertLess(
            operations.index("stop_container"),
            operations.index("remove_container"),
        )
        self.assertLess(
            operations.index("remove_container"),
            operations.index("stop_sidecar"),
        )
        self.assertIsNotNone(sidecarProcess.poll())
        self.assertIsNone(executor._sidecar)

    async def test_aCloseWhoseContainerRemovalFailsStillStopsTheSidecar(self) -> None:
        """The sidecar stop is in a `finally`, and this is why.

        The container step is three awaits against a daemon, and a daemon that
        has stopped answering is an entirely ordinary reason for a harness to be
        getting closed in the first place. A close that ran the sidecar stop only
        on the container step's success would skip it on the likeliest close
        there is, leaking the process for the life of the harness.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        self.api.failNext(
            "remove_container",
            fake_docker_api.buildFailure(
                phase="remove_container",
                message="Cannot connect to the Docker daemon",
            ),
        )

        await executor.async_close()

        # The container really did survive, so this is not a test of a failure
        # that was absorbed into nothing.
        self.assertIn(self.containerName, self.api.containersByName)
        self.assertIn("stop_sidecar", self.api.getOperations())
        self.assertIsNotNone(sidecarProcess.poll())

    async def test_closeNeverRemovesAContainerItDoesNotOwn(self) -> None:
        """The same ownership gate as Destroy and the rollback, same label.

        The executor cannot tell an orphan from something a human deliberately
        put at the managed name, so it removes neither. The sidecar is still its
        own and is still stopped: container names are unique, so a stranger at
        the name proves this executor's own container does not exist and the
        sidecar has nothing left to serve.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        sidecarProcess = executor._sidecar.process
        self.api.removeContainerByName(self.containerName)
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
        )

        await executor.async_close()

        self.assertIn(self.containerName, self.api.containersByName)
        self.assertNotIn("remove_container", self.api.getOperations())
        self.assertNotIn("stop_container", self.api.getOperations())
        self.assertIn("stop_sidecar", self.api.getOperations())
        self.assertIsNotNone(sidecarProcess.poll())

    async def test_closeWritesNoReconcileStateSoTheJobStillReadsFailed(self) -> None:
        """A close is not a Destroy, and the durable row is what says so.

        `async_close` takes no `ReconcileStateWriter` and must never acquire
        one. The row left at `RECONCILE_OBSERVED` with no container is exactly
        what `mapLocalWorkloadStatus` turns into FAILED/`ContainerRemoved`, and
        FAILED is the correct reading of "the harness was killed": the job never
        finished. A close that tidied the row to DESTROYING would report it as a
        clean teardown.

        Asserted twice, because the two readers differ. This process still has
        `_hasObservedContainer`; a restarted Executor Control has only the row,
        which is the reader the claim is actually about -- so the second half
        asks a *fresh* executor that never launched anything.

        **The two status reads are what carry this test.** The writer counts
        below cannot go red: `LocalExecutor` never stores a
        `ReconcileStateWriter` -- it appears only as a parameter of the three
        lifecycle methods -- so a method that takes none has nothing to write
        through, and the assertion is true by construction. They are kept as a
        guardrail against a future signature change that hands `async_close` a
        writer, which is exactly the change this test's name forbids, and they
        are labelled here so nobody reads them as the assertion the name
        promises.
        """
        executor = self._buildExecutor()
        await executor.async_launchWorkload(
            workload=self._workload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        observedWritesAfterLaunch = self.writer.observedCount

        await executor.async_close()

        # Guardrail, not the claim -- see the docstring. Red only if
        # `async_close` ever acquires a writer.
        self.assertEqual(self.writer.destroyingCount, 0)
        self.assertEqual(self.writer.observedCount, observedWritesAfterLaunch)

        rowAfterAnInterruptedHarness = ReconcileSnapshot(
            reconcileState=executor_control_service_pb2.RECONCILE_OBSERVED,
            namespace=local_launch_spec.LOCAL_NAMESPACE,
            deploymentName=self.containerName,
        )
        sameProcess = await executor.async_getWorkloadStatus(
            identity=_identity(),
            snapshot=rowAfterAnInterruptedHarness,
        )
        self.assertEqual(
            sameProcess.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertEqual(sameProcess.detail.workload_reason, REASON_CONTAINER_REMOVED)

        restartedExecutorControl = LocalExecutor(
            "local-node",
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        afterRestart = await restartedExecutorControl.async_getWorkloadStatus(
            identity=_identity(),
            snapshot=rowAfterAnInterruptedHarness,
        )
        self.assertEqual(
            afterRestart.runtimeStatus,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
        )
        self.assertEqual(afterRestart.detail.workload_reason, REASON_CONTAINER_REMOVED)


class _WedgedCloseExecutor(LocalExecutor):
    """A real `LocalExecutor` whose close raises. Nothing else is changed."""

    async def async_close(self) -> None:
        raise RuntimeError("this executor's close is wedged")


class _GatedCloseExecutor(LocalExecutor):
    """A real `LocalExecutor` whose close is observable in time.

    The `waiter` blocks until the `setter` releases the gate, and records which
    of the two happened. Run concurrently the waiter resumes; run in a
    sequential loop it can only time out, because the setter has not started.
    A real subclass rather than a stub: the controller reads `node_name` off
    whatever it is closing, and the executors it closes are these.
    """

    #: Long enough that a loaded machine does not report a sequential close, and
    #: short enough that the sequential case fails rather than hangs.
    GATE_TIMEOUT_SECONDS = 5.0

    def __init__(
        self,
        *args,
        gate: asyncio.Event,
        role: str,
        observed: list[str],
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._gate = gate
        self._role = role
        self._observed = observed

    async def async_close(self) -> None:
        if self._role == "setter":
            self._observed.append("setter-closed")
            self._gate.set()
            return
        self._observed.append("waiter-entered")
        try:
            await asyncio.wait_for(
                self._gate.wait(),
                timeout=self.GATE_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            self._observed.append("waiter-timed-out")
            return
        self._observed.append("waiter-resumed")


class ControllerCloseTests(_SidecarTestCase):
    """`LocalExecutorController.async_close`: every executor, then the client."""

    def _buildController(self) -> LocalExecutorController:
        return LocalExecutorController(
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            sidecarReadyTimeoutSeconds=20.0,
        )

    async def _async_launchThrough(
        self,
        controller: LocalExecutorController,
        *,
        name: str,
        jobId: str,
        executorId: str,
    ) -> str:
        """Create an executor through the controller and launch on it.

        Through `async_createExecutor` rather than by hand, because the thing
        under test is what the controller closes, and an executor the controller
        never registered proves nothing about that.
        """
        executor = await controller.async_createExecutor(
            name=name,
            executor_config={"job_id": jobId},
        )
        await executor.async_launchWorkload(
            workload=local_workload_fixtures.buildWorkload(
                jobId=jobId,
                executorId=executorId,
            ),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        return local_launch_spec.buildContainerName(
            jobId=jobId,
            executorId=executorId,
        )

    async def test_closeRemovesEveryExecutorsContainer(self) -> None:
        controller = self._buildController()
        firstName = await self._async_launchThrough(
            controller,
            name="node-a",
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )
        secondName = await self._async_launchThrough(
            controller,
            name="node-b",
            jobId=_OTHER_JOB_ID,
            executorId=_OTHER_EXECUTOR_ID,
        )
        self.assertNotEqual(firstName, secondName)
        self.assertIn(firstName, self.api.containersByName)
        self.assertIn(secondName, self.api.containersByName)

        await controller.async_close()

        self.assertEqual(self.api.containersByName, {})

    async def test_theSharedDockerClientIsClosedLast(self) -> None:
        """The client outlives every teardown that has to use it.

        Releasing it first would make every container removal fail against a
        closed adapter, which is the leak this whole change is about, arrived at
        from the other direction.
        """
        controller = self._buildController()
        await self._async_launchThrough(
            controller,
            name="node-a",
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )

        await controller.async_close()

        operations = self.api.getOperations()
        self.assertEqual(operations.count("close"), 1)
        self.assertEqual(operations[-1], "close")
        self.assertTrue(self.api.closed)

    async def test_oneWedgedExecutorStrandsNeitherTheOthersNorTheClient(self) -> None:
        """Best effort and independent, per executor.

        The wedged one is registered first, so a teardown that let its failure
        escape would never reach the second at all.
        """
        controller = self._buildController()
        wedged = _WedgedCloseExecutor(
            "node-wedged",
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
        )
        # Registered directly: `async_createExecutor` builds a `LocalExecutor`
        # by name, and what is under test is the close loop rather than the
        # construction.
        controller._executorsByName["node-wedged"] = wedged
        healthyName = await self._async_launchThrough(
            controller,
            name="node-healthy",
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )
        self.assertEqual(
            list(controller._executorsByName),
            ["node-wedged", "node-healthy"],
        )

        await controller.async_close()

        self.assertNotIn(healthyName, self.api.containersByName)
        self.assertTrue(self.api.closed)

    async def test_executorsAreClosedConcurrently(self) -> None:
        """Sequential closing costs one grace window per operator, serialized.

        A DAG's worth of operators at `CLOSE_CONTAINER_STOP_GRACE_SECONDS` each
        is a shutdown a developer waits through after pressing Ctrl-C. The bound
        that matters is on concurrent work against the daemon, and
        `DockerClientAdapter._inFlight` already provides it, so the controller
        adds no second limit of its own.

        The proof is a gate the first close can only get through if the second
        has already started. Under a sequential loop the waiter can only time
        out.
        """
        controller = self._buildController()
        gate = asyncio.Event()
        observed: list[str] = []
        for role, name in (("waiter", "node-a"), ("setter", "node-b")):
            controller._executorsByName[name] = _GatedCloseExecutor(
                name,
                gate=gate,
                role=role,
                observed=observed,
                sidecarBinaryPath=self.sidecarPath,
                api=self.api,
                config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            )

        await controller.async_close()

        self.assertIn("waiter-resumed", observed)
        self.assertNotIn("waiter-timed-out", observed)
        self.assertIn("setter-closed", observed)
        self.assertTrue(self.api.closed)


if __name__ == "__main__":
    unittest.main()
