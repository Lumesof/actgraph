"""Requires a real Docker daemon. `bazel test --test_tag_filters=docker`.

There is exactly one claim no fake can make, and it is the claim the whole
permission model rests on:

    a socket created `0660` inside a `0750` directory, bind-mounted into a
    container that runs as an unknown non-root uid and was given the socket's
    owning group with `docker run --group-add`, is connectable from inside that
    container.

Every part of that sentence is a real system behaviour -- Linux group
membership, Docker's supplementary-group handling, bind-mount ownership
semantics -- and a fake that "verified" it would be verifying its own
assumptions. It is also the exact analogue of the Pod's `fsGroup`, so getting it
wrong locally means an image that works in one place and fails in the other,
which is what this whole backend exists to prevent.

The operator image is `busybox`, chosen because it is small, has a shell, and --
critically -- declares no `USER`, so the container runs as an *arbitrary* uid
from the socket's point of view. The container's job is to `test -w` the socket,
which is precisely the permission the operator's gRPC connect needs.

The busybox is the pinned `busybox:1.36` loaded from
`//lumecode/actgraph/runtime/v1/test_utils:test_busybox_load` and served from a
throwaway local registry, because the executor pulls every operator image before
it creates the container: nothing is pulled from Docker Hub.

Marked `manual`: it needs a daemon and a machine whose Docker shares the host's
group namespace.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import time
import unittest

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.local import local_cleanup
from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.docker_cli_reclaim import (
    DockerCliReclaimer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor_controller import (
    LocalExecutorController,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_api import ObservedContainer
from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (
    DockerClientAdapter,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    LocalExecutor,
    ReconcileSnapshot,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.test_utils.test_registry import (
    TEST_BUSYBOX_IMAGE,
    loadTestBusyboxImage,
    removeTestRegistry,
    startTestRegistry,
)
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    RecordingStateWriter,
)

_FAKE_SIDECAR_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
    "lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
)

#: Small, has a shell, and declares no USER -- so the container's uid is decided
#: by the daemon rather than by the image, which is the case that matters. Set by
#: `setUpModule` to the pinned busybox's reference in this run's local registry.
_PROBE_IMAGE = ""
_REGISTRY_LABEL = "lumesof.local_executor_docker_integration_test_registry=true"
_REGISTRY_CONTAINER_ID = ""
# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0

_JOB_ID = local_workload_fixtures.DEFAULT_JOB_ID
_EXECUTOR_ID = local_workload_fixtures.DEFAULT_EXECUTOR_ID


def setUpModule() -> None:
    global _PROBE_IMAGE, _REGISTRY_CONTAINER_ID
    loadTestBusyboxImage()
    registry = startTestRegistry(labels=[_REGISTRY_LABEL])
    _REGISTRY_CONTAINER_ID = registry.containerId
    try:
        pushRef = f"{registry.endpoint}/{TEST_BUSYBOX_IMAGE}"
        subprocess.run(
            ["docker", "tag", TEST_BUSYBOX_IMAGE, pushRef],
            check=True,
            capture_output=True,
            text=True,
            timeout=240.0,
        )
        subprocess.run(
            ["docker", "push", pushRef],
            check=True,
            capture_output=True,
            text=True,
            timeout=_IMAGE_TRANSFER_TIMEOUT_SECONDS,
        )
    except BaseException:
        tearDownModule()
        raise
    _PROBE_IMAGE = pushRef


def tearDownModule() -> None:
    global _REGISTRY_CONTAINER_ID
    removeTestRegistry(_REGISTRY_CONTAINER_ID)
    _REGISTRY_CONTAINER_ID = ""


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


class LocalExecutorDockerIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sidecarPath = _resolveFakeSidecarPath()
        self.instanceRoot = tempfile.mkdtemp(prefix="lf-local-docker-", dir="/tmp")
        self.api = DockerClientAdapter.buildFromEnvironment()
        self.writer = RecordingStateWriter(calls=[])
        self.containerName = local_launch_spec.buildContainerName(
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )
        self.executor = LocalExecutor(
            "local-node",
            sidecarBinaryPath=self.sidecarPath,
            api=self.api,
            # The integration test exercises the *default* permission model:
            # group-add against a 0660 socket, and no host-gateway alias.
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            sidecarReadyTimeoutSeconds=30.0,
        )

    async def asyncTearDown(self) -> None:
        try:
            await self.executor.async_destroyWorkload(
                identity=WorkloadIdentity(jobId=_JOB_ID, executorId=_EXECUTOR_ID),
                snapshot=ReconcileSnapshot(deploymentName=self.containerName),
                stateWriter=self.writer,
            )
        finally:
            await self.executor.async_close()
            await self.api.async_close()
            shutil.rmtree(self.instanceRoot, ignore_errors=True)

    def _buildProbeWorkload(self):
        """A workload whose "operator" tests writability of the sidecar socket.

        `test -w` is the permission the operator's connect actually needs, and it
        is checked in a loop so the container stays alive long enough to be
        inspected before it exits with the answer.
        """
        return local_workload_fixtures.buildWorkload(
            operatorImage=_PROBE_IMAGE,
            operatorArgv=[
                "sh",
                "-c",
                (
                    "set -e; "
                    "echo uid=$(id -u) gid=$(id -g) groups=$(id -G); "
                    "ls -ln /var/run/lumeflow/opnet; "
                    "test -w /var/run/lumeflow/opnet/sidecar.sock "
                    "&& echo SOCKET_WRITABLE "
                    "|| { echo SOCKET_NOT_WRITABLE; exit 12; }; "
                    "sleep 30"
                ),
            ],
            operatorEnv={},
        )

    async def test_containerWithAddedGroupCanReachTheZeroSixSixZeroSocket(self) -> None:
        outcome = await self.executor.async_launchWorkload(
            workload=self._buildProbeWorkload(),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        self.assertIn(
            outcome.launchStatus,
            (
                executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
                executor_control_service_pb2.LAUNCH_STATUS_PENDING,
            ),
        )
        intended = self.executor.getIntendedWorkload()

        self.assertEqual(os.stat(intended.instanceDir).st_mode & 0o777, 0o750)
        self.assertEqual(os.stat(intended.hostSocketPath).st_mode & 0o777, 0o660)
        socketGid = os.stat(intended.hostSocketPath).st_gid
        self.assertEqual(list(intended.operatorRunSpec.groupAdd), [str(socketGid)])

        logs = self._waitForOperatorLog(
            intended.getOperatorLogPath(),
            marker="SOCKET_",
        )
        self.assertIn("SOCKET_WRITABLE", logs)
        self.assertNotIn("SOCKET_NOT_WRITABLE", logs)
        # And the uid really was not forced: `--user` is never passed, so the
        # container is running as whatever the image and daemon decided.
        self.assertIn("uid=", logs)

    async def test_operatorContainerIsNotAutoRemovedOnExit(self) -> None:
        """The exit code has to survive the exit, or status cannot be mapped."""
        workload = local_workload_fixtures.buildWorkload(
            operatorImage=_PROBE_IMAGE,
            operatorArgv=["sh", "-c", "exit 7"],
            operatorEnv={},
        )
        await self.executor.async_launchWorkload(
            workload=workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        observed = self._waitForContainerExit(self.containerName)
        self.assertEqual(observed.exitCode, 7)

    async def test_aLiveFollowerIsNotDrainedAndAFinishedOneLeavesEveryByte(
        self,
    ) -> None:
        """The guarantee the instance-directory reclamation reads a size on.

        The follower is a thread inside the adapter that outlives the attach and
        is ended by the container going away, not by the attach returning. So
        `remove_container` closing the stream is not the same instant as the
        last byte reaching the file, and anything that measures the file in
        between measures short. Destroy drains before it measures; this is that
        drain, against a real daemon and a real thread.

        Both halves are asserted, and the first is the one that can fail. While
        the container is alive and producing, `container.logs(follow=True)` does
        not return, so the join *must* time out -- an implementation that
        reported success without joining is caught here deterministically rather
        than on whatever the host's timing happens to be. The second half is the
        end-to-end property: after the removal, a drain that succeeds means the
        whole stream is on disk, marker and all, not merely that the file is
        non-empty.
        """
        lineCount = 200
        workload = local_workload_fixtures.buildWorkload(
            operatorImage=_PROBE_IMAGE,
            operatorArgv=[
                "sh",
                "-c",
                f"i=0; while [ $i -lt {lineCount} ]; do echo tick-$i; "
                "i=$((i+1)); sleep 0.05; done; echo LAST_GASP",
            ],
            operatorEnv={},
        )
        await self.executor.async_launchWorkload(
            workload=workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )
        intended = self.executor.getIntendedWorkload()
        observed = await self.api.async_findContainerByName(name=self.containerName)
        self.assertIsNotNone(observed)

        # The container is running and still producing, so its follower cannot
        # have finished. Anything but False here is a drain that did not wait.
        self.assertFalse(
            await self.api.async_drainContainerLogs(
                containerId=observed.containerId,
                timeoutSeconds=0.2,
            ),
            "a follower attached to a live, producing container reported drained",
        )
        # And a failed drain keeps the follower registered, so the caller that
        # can afford a longer bound is not told "nothing is writing" next time.
        self.assertIn(
            observed.containerId,
            self.api._logStreamThreadsByContainerId,
        )

        self._waitForContainerExit(self.containerName)
        # Removed through the adapter, exactly as Destroy does it, because the
        # removal is what ends the follower's stream.
        await self.api.async_removeContainer(containerId=observed.containerId)

        self.assertTrue(
            await self.api.async_drainContainerLogs(
                containerId=observed.containerId,
                timeoutSeconds=30.0,
            ),
            "the log follower did not finish inside its bound",
        )
        with open(intended.getOperatorLogPath(), encoding="utf-8") as logFile:
            contents = logFile.read()
        self.assertIn("LAST_GASP", contents)
        self.assertEqual(contents.count("tick-"), lineCount)
        self.assertNotIn(
            observed.containerId,
            self.api._logStreamThreadsByContainerId,
        )
        # Draining what is no longer registered is the honest `True`.
        self.assertTrue(
            await self.api.async_drainContainerLogs(
                containerId=observed.containerId,
                timeoutSeconds=1.0,
            )
        )

    @staticmethod
    def _waitForOperatorLog(logPath: str, *, marker: str, timeout: float = 60.0) -> str:
        deadline = time.monotonic() + timeout
        contents = ""
        while True:
            try:
                with open(logPath, encoding="utf-8", errors="replace") as logFile:
                    contents = logFile.read()
            except OSError:
                contents = ""
            if marker in contents:
                return contents
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"operator log never contained {marker!r}; contents={contents!r}"
                )
            time.sleep(0.25)

    @staticmethod
    def _waitForContainerExit(name: str, *, timeout: float = 60.0) -> ObservedContainer:
        """Poll `docker inspect` directly rather than through the adapter.

        The adapter is what the rest of this test exercises; reading the exit
        code back through it would make the assertion circular. The CLI is an
        independent observer of the same daemon.
        """
        deadline = time.monotonic() + timeout
        while True:
            completed = subprocess.run(
                ["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", name],
                capture_output=True,
                text=True,
                check=False,
            )
            if completed.returncode == 0 and completed.stdout.split():
                status, _, exitCode = completed.stdout.strip().partition(" ")
                if status == "exited":
                    return ObservedContainer(
                        containerId="",
                        name=name,
                        status=status,
                        running=False,
                        exitCode=int(exitCode or 0),
                    )
            if time.monotonic() >= deadline:
                raise AssertionError(f"container {name} never exited")
            time.sleep(0.25)


class LocalControllerReclaimWiringTests(unittest.IsolatedAsyncioTestCase):
    """The production resolution path, against the daemon it resolves for.

    `LocalExecutorController._requireApi` builds the `DockerClientAdapter` and,
    on the same branch, the `DockerCliReclaimer`. That branch is the one every
    real run takes -- `standalone_graph_test_driver` passes no `api` -- and it
    is the branch that was doing nothing before this change: the adapter
    implements the async `DockerApi` only, so `LocalExecutor` was handed no
    blocking half, registered nothing, and installed no SIGTERM hook.

    This needs a daemon because forcing the branch means letting
    `docker.from_env()` connect to one.
    """

    async def asyncSetUp(self) -> None:
        self.controller = LocalExecutorController(
            sidecarBinaryPath=_resolveFakeSidecarPath(),
            config=LocalExecutorConfig(instanceRoot=tempfile.mkdtemp(prefix="lf-ctl-")),
        )

    async def asyncTearDown(self) -> None:
        await self.controller.async_close()

    async def test_theLazilyBuiltAdapterAlsoBringsACrashReclaimer(self) -> None:
        self.assertIsNone(
            self.controller.getReclaimApi(),
            msg="nothing may be resolved before the api is first needed",
        )
        executor = await self.controller.async_createExecutor(
            name="local-node",
            executor_config={"job_id": _JOB_ID},
        )
        reclaimer = self.controller.getReclaimApi()
        self.assertIsInstance(reclaimer, DockerCliReclaimer)
        self.assertIs(executor.getReclaimApi(), reclaimer)
        self.assertTrue(os.path.isabs(reclaimer.getDockerBinaryPath()))

    async def test_theResolvedReclaimerAnswersAgainstTheRealDaemon(self) -> None:
        """Resolved is not the same as working.

        The reclaimer could hold a path to something that is not Docker, or to
        a Docker pointed at a daemon this process cannot reach, and every
        identity assertion above would still pass. Asking it a real question --
        for this run's token, which nothing carries yet -- is what distinguishes
        the two.
        """
        await self.controller.async_createExecutor(
            name="local-node",
            executor_config={"job_id": _JOB_ID},
        )
        reclaimer = self.controller.getReclaimApi()
        self.assertEqual(
            reclaimer.listOwnedContainers(runToken=local_cleanup.PROCESS_RUN_TOKEN),
            [],
        )


if __name__ == "__main__":
    unittest.main()
