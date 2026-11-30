"""The wiring between the launch path and the crash registry.

Three claims live here, and none of them is observable from either side alone.

1. **The container a launch creates carries this run's token**, and the sweep's
   own discovery filter finds it by that token. Two modules each mentioning
   `LABEL_MANAGED_BY_KEY` is not the same as a label a filter matches: the
   renderer takes the token as an argument and defaults it to empty, so the
   entire coupling is one keyword at one call site in `LocalExecutor`. Removing
   it leaves every pure test of the renderer green and every container invisible
   to the sweep. The test that catches it renders through the real renderer, with
   the real process token, and then goes looking for the result the way
   `reclaimAllBlocking` does -- with the registry entry deliberately dropped
   first, because a create that landed and a registration that did not is exactly
   the window discovery exists for.

2. **The registration happens before the create, not after.** A create that
   times out may still have landed -- `DockerApiTimeoutError` says so itself --
   so a registration written after a successful create is the one the failure
   skips. The assertion is therefore about *order*: the fake records what the
   registry held at the instant each Docker call was made.

3. **A create or start that raises rolls back.** Before this wiring those two
   lines were the only steps on the launch path with no teardown, so a raise from
   either left a container on the daemon and a sidecar running, with nothing but
   Destroy -- which this launch never reached -- able to remove either.

The sidecar is `fake_sidecar_main`: a real subprocess with a real pid, because a
registry entry that records a pid it cannot signal is the failure the pid is
there to prevent. Docker is faked, and the fake implements the blocking half of
the reclaim protocol for real -- it removes containers from the same dictionary
its async half serves -- so "was it reclaimed" is answered by state rather than
by a recorded intention.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import signal
import tempfile
import unittest

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.local import local_cleanup
from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    ContainerRunSpec,
    DockerApiTimeoutError,
    buildLabelFilterTerms,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_cli_reclaim import (
    CliResult,
    DockerCliReclaimer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    FAILED_LAUNCH_CONTAINER_STOP_GRACE_SECONDS,
    LocalExecutor,
    LocalSidecarStartupError,
    ReconcileSnapshot,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    IntendedLocalWorkload,
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
    RecordingStateWriter,
    buildFailure,
)

_FAKE_SIDECAR_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
    "lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
)

_JOB_ID = local_workload_fixtures.DEFAULT_JOB_ID
_EXECUTOR_ID = local_workload_fixtures.DEFAULT_EXECUTOR_ID
_OPERATOR_IMAGE = local_workload_fixtures.DEFAULT_OPERATOR_IMAGE

#: Ids for a container belonging to *another* run of this backend. They differ
#: from the defaults in their first eight characters, because the container name
#: is built from truncated ids and two containers that collided on the name would
#: be one container.
_OTHER_JOB_ID = "99999999-2222-3333-4444-555555555555"
_OTHER_EXECUTOR_ID = "88888888-bbbb-cccc-dddd-eeeeeeeeeeee"
_OTHER_RUN_TOKEN = "31337-0123456789ab"

#: Distinguishes "the caller did not say" from "the caller said `None`". `None`
#: is a meaningful value for `reclaimApi` -- it is how a backend that cannot
#: reclaim is expressed -- so it cannot double as the default.
_UNSET = object()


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


class _ReclaimingFakeDockerApi(FakeDockerApi):
    """`FakeDockerApi` plus a real `BlockingReclaimApi`, recording the registry.

    The blocking half is an implementation and not a mock: `listOwnedContainers`
    turns a run token into the `lumeflow-managed-by` filter and matches it
    against the same container dictionary the async half serves, and
    `stopAndRemoveContainer` really removes from it. That is the backend's job
    in the design -- `local_cleanup` deliberately knows the token and not the
    label -- so a fake that answered from a list handed to it would be standing
    in for the one thing under test.

    `registryAt` is what makes the ordering assertable. Every Docker call
    snapshots what the crash registry held at the moment it was made, so
    "registered before the create" is a fact about a sequence rather than about
    the end state, which is identical either way.
    """

    def __init__(self, *, availableImages: set[str] | None = None) -> None:
        super().__init__(availableImages=availableImages)
        self.registryAt: dict[str, list[list[tuple[str, int]]]] = {}
        self.listedRunTokens: list[str] = []
        self.blockingStopCalls: list[tuple[str, float, bool]] = []
        #: Set by a test to be raised *after* the container is created, which is
        #: the shape a create that timed out but landed actually has. A fake that
        #: raised instead of creating would exercise the easy half of the
        #: rollback only.
        self.landThenFailCreate: BaseException | None = None
        #: Runs at the top of `async_createContainer`, before anything is
        #: created. This is how a *concurrent* actor is expressed: it can take
        #: the managed name and raise the conflict the daemon would, which is
        #: the only honest way to produce a stranger the rollback then meets.
        self.beforeCreateContainer = None

    # ----------------------------------------------------------- async half

    def _record(self, operation: str, detail: str = "") -> None:
        self.registryAt.setdefault(operation, []).append(_snapshotRegistry())
        super()._record(operation, detail)

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        hook = self.beforeCreateContainer
        if hook is not None:
            self.beforeCreateContainer = None
            hook()
        containerId = await super().async_createContainer(spec=spec)
        failure = self.landThenFailCreate
        if failure is not None:
            self.landThenFailCreate = None
            raise failure
        return containerId

    # -------------------------------------------------- BlockingReclaimApi

    def listOwnedContainers(self, *, runToken: str) -> list[str]:
        self.listedRunTokens.append(runToken)
        labels = {local_launch_spec.LABEL_MANAGED_BY_KEY: runToken}
        # The same guard the real listing applies, so this fake cannot answer a
        # question the daemon path would refuse.
        buildLabelFilterTerms(labels)
        return [
            name
            for name, container in self.containersByName.items()
            if all(
                container.spec.labels.get(key) == value
                for key, value in labels.items()
            )
        ]

    def stopAndRemoveContainer(
        self,
        *,
        containerName: str,
        graceSeconds: float,
        force: bool,
    ) -> None:
        self.blockingStopCalls.append((containerName, graceSeconds, force))
        self.containersByName.pop(containerName, None)


class _RegistryProbingLocalExecutor(LocalExecutor):
    """Records the registry at the moment the startup-health wait begins.

    The health wait is the longest window in a launch -- up to the whole
    readiness timeout -- and it sits between the sidecar's `Popen` and the first
    Docker call. Without a probe inside it, a registration moved from the `Popen`
    site to just before the create would be invisible: every Docker call would
    still see the entry, and the sidecar would still be unreclaimable for the
    entire wait.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.registryAtHealthWait: list[tuple[str, int]] | None = None

    async def _async_awaitSidecarStartupHealth(
        self,
        intended: IntendedLocalWorkload,
    ) -> None:
        self.registryAtHealthWait = _snapshotRegistry()
        await super()._async_awaitSidecarStartupHealth(intended)


def _snapshotRegistry() -> list[tuple[str, int]]:
    return [
        (instance.containerName, int(instance.sidecarPid))
        for instance in local_cleanup.snapshotReclaimableInstances()
    ]


def _identity() -> WorkloadIdentity:
    return WorkloadIdentity(
        jobId=_JOB_ID,
        executorId=_EXECUTOR_ID,
        operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
    )


def _isAlive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


class _ReclaimWiringTestCase(unittest.IsolatedAsyncioTestCase):
    """Restores the process's signal disposition and empties the registry.

    Registration installs SIGTERM and SIGHUP handlers by design. Leaving them
    installed would change how every other test in this binary behaves when
    bazel times it out, and leaving entries in the registry would let one test's
    container be reclaimed by another test's sweep.
    """

    def setUp(self) -> None:
        self.sidecarPath = _resolveFakeSidecarPath()
        # Under /tmp rather than TEST_TMPDIR, for the same reason production
        # uses it: the path has to be one a Docker daemon outside the sandbox
        # can resolve, and AF_UNIX has a short limit on it.
        self.instanceRoot = tempfile.mkdtemp(prefix="lf-local-rw-", dir="/tmp")
        self.api = _ReclaimingFakeDockerApi(availableImages={_OPERATOR_IMAGE})
        self.writer = RecordingStateWriter(calls=self.api.calls)
        self.containerName = local_launch_spec.buildContainerName(
            jobId=_JOB_ID,
            executorId=_EXECUTOR_ID,
        )
        self.executor: LocalExecutor | None = None
        self._savedHandlers = {
            signal.SIGTERM: signal.getsignal(signal.SIGTERM),
            signal.SIGHUP: signal.getsignal(signal.SIGHUP),
            signal.SIGALRM: signal.getsignal(signal.SIGALRM),
        }
        self._savedHooksInstalled = local_cleanup._hooksInstalled
        self._savedApis = list(local_cleanup._reclaimApis)
        self._savedBudget = local_cleanup._budgetSeconds
        self._savedGrace = local_cleanup._containerGraceSeconds

    async def asyncTearDown(self) -> None:
        if self.executor is not None:
            await self.executor.async_close()

    def tearDown(self) -> None:
        for instance in local_cleanup.snapshotReclaimableInstances():
            local_cleanup.deregisterReclaimableInstance(
                executorId=instance.executorId,
                containerName=instance.containerName,
            )
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=self._savedBudget,
            containerGraceSeconds=self._savedGrace,
        )
        local_cleanup._hooksInstalled = self._savedHooksInstalled
        local_cleanup._reclaimApis[:] = self._savedApis
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        for signalNumber, handler in self._savedHandlers.items():
            signal.signal(signalNumber, handler)
        shutil.rmtree(self.instanceRoot, ignore_errors=True)

    def _buildExecutor(
        self,
        *,
        api: FakeDockerApi | None = None,
        reclaimApi: object = _UNSET,
        readyTimeoutSeconds: float = 20.0,
        executorClass: type[LocalExecutor] = LocalExecutor,
    ) -> LocalExecutor:
        """Builds the executor, defaulting the reclaim half to the fake docker.

        `reclaimApi` is injected rather than sniffed off `api`. An earlier
        version of `LocalExecutor` asked `isinstance(api, BlockingReclaimApi)`,
        which -- `runtime_checkable` matching method *names* and never
        signatures -- would have accepted any `DockerApi` that happened to grow
        a `listOwnedContainers`, and then failed as an `AttributeError` inside a
        signal handler. The sentinel is what lets a test ask for `None`
        explicitly and mean it.
        """
        resolvedApi = api if api is not None else self.api
        resolvedReclaimApi = resolvedApi if reclaimApi is _UNSET else reclaimApi
        self.executor = executorClass(
            "local-node",
            sidecarBinaryPath=self.sidecarPath,
            api=resolvedApi,
            reclaimApi=resolvedReclaimApi,
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            sidecarReadyTimeoutSeconds=readyTimeoutSeconds,
            sidecarReadyPollSeconds=0.02,
        )
        return self.executor

    def _workload(self, **kwargs):
        return local_workload_fixtures.buildWorkload(**kwargs)

    async def _async_launch(self, executor: LocalExecutor, **kwargs):
        return await executor.async_launchWorkload(
            workload=self._workload(**kwargs),
            snapshot=ReconcileSnapshot(),
            stateWriter=self.writer,
        )

    def _plantAnotherRunsContainer(self) -> str:
        """A container of *this backend*, from a different run of it.

        Not an unrelated postgres: the point is that everything about it matches
        except the run token, so a filter that lost the token still finds it.
        """
        name = local_launch_spec.buildContainerName(
            jobId=_OTHER_JOB_ID,
            executorId=_OTHER_EXECUTOR_ID,
        )
        self.api.putForeignContainer(
            name=name,
            labels=local_launch_spec.buildIdentityLabels(
                jobId=_OTHER_JOB_ID,
                executorId=_OTHER_EXECUTOR_ID,
                operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
                managedByToken=_OTHER_RUN_TOKEN,
            ),
        )
        return name


class RunTokenLabelTests(_ReclaimWiringTestCase):
    async def test_theLaunchedContainerCarriesThisRunsToken(self) -> None:
        """The label is written, with the *process* token, by the launch path.

        `buildIntendedLocalWorkload` defaults `managedByToken` to empty and stays
        pure, so this value can only have come from the executor supplying it.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)

        container = self.api.containersByName[self.containerName]
        self.assertEqual(
            container.spec.labels.get(local_launch_spec.LABEL_MANAGED_BY_KEY),
            local_cleanup.PROCESS_RUN_TOKEN,
        )

    async def test_theSweepFindsTheLaunchedContainerByItsRunToken(self) -> None:
        """End to end: real renderer, real token, the sweep's own filter.

        The registry entry is dropped before the sweep on purpose. That is the
        window the label exists for -- a create that landed and a registration
        that did not -- and it is the only arrangement in which the *label* is
        what does the finding rather than the entry. With the entry present the
        container would be reclaimed either way, and the assertion would hold
        with no label written at all.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        otherRunsContainer = self._plantAnotherRunsContainer()
        local_cleanup.deregisterReclaimableInstance(
            executorId=_EXECUTOR_ID,
            containerName=self.containerName,
        )
        self.assertEqual(local_cleanup.countReclaimableInstances(), 0)

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=lambda message: None)

        self.assertEqual(unreclaimed, [])
        self.assertEqual(self.api.listedRunTokens, [local_cleanup.PROCESS_RUN_TOKEN])
        self.assertEqual(
            [name for name, _grace, _force in self.api.blockingStopCalls],
            [self.containerName],
        )
        self.assertNotIn(self.containerName, self.api.containersByName)
        # And nothing else. A filter that stopped matching on the token would
        # find this one too, which is a concurrently running stack's live
        # operator on a shared daemon.
        self.assertIn(otherRunsContainer, self.api.containersByName)

    async def test_theTokenIsNotPartOfTheCanonicalSpecHash(self) -> None:
        """A relaunch in another process must still adopt this container.

        `_requireMatchingContainer` compares the intended hash with the label on
        the container, and the token differs in every interpreter. If it reached
        the hash, the *second* process to launch an unchanged workload would
        report a spec conflict -- and would report it about the one thing that is
        allowed to differ.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        intended = executor.getIntendedWorkload()

        rendered = local_launch_spec.buildIntendedLocalWorkload(
            self._workload(),
            config=LocalExecutorConfig(instanceRoot=self.instanceRoot),
            socketGroupId=str(os.getgid()),
            managedByToken=_OTHER_RUN_TOKEN,
        )
        self.assertEqual(rendered.canonicalSpecHash, intended.canonicalSpecHash)


class RegistrationOrderingTests(_ReclaimWiringTestCase):
    async def test_theInstanceIsRegisteredBeforeTheContainerIsCreated(self) -> None:
        """Before, not after. `DockerApiTimeoutError` is the whole argument.

        A create that times out may have landed, so a registration written after
        a create that returned is precisely the one the failure skips -- and the
        container it would have named is then unreachable by name, by registry
        and by anything else. The assertion is on what the registry held at the
        instant the create was issued, because the end state is identical either
        way.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)

        registryAtCreate = self.api.registryAt["create_container"]
        self.assertEqual(len(registryAtCreate), 1)
        self.assertEqual(
            [name for name, _pid in registryAtCreate[0]],
            [self.containerName],
        )

    async def test_theSidecarPidIsRegisteredBeforeTheStartupHealthWait(self) -> None:
        """The pid is registered the moment it exists, not when Launch returns.

        Between `Popen` and the health check reporting SERVING there is a live
        sidecar and a wait that runs for as long as the readiness timeout allows.
        A registration deferred past it leaves that entire window with a process
        nothing can find.
        """
        executor = self._buildExecutor(executorClass=_RegistryProbingLocalExecutor)
        await self._async_launch(executor)

        self.assertEqual(
            executor.registryAtHealthWait,
            [(self.containerName, executor.getSidecarProcessId())],
        )
        self.assertGreater(executor.getSidecarProcessId(), 0)

    async def test_theRegisteredPidIsTheLiveSidecarAndTheDirIsItsLogs(self) -> None:
        """The entry has to be actionable, not merely present.

        A recorded pid that is not the sidecar's signals a stranger, and an
        instance directory that is not this instance's names the wrong logs in
        the one diagnostic a reader would act on.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        intended = executor.getIntendedWorkload()

        instances = local_cleanup.snapshotReclaimableInstances()
        self.assertEqual(len(instances), 1)
        instance = instances[0]
        self.assertEqual(instance.containerName, intended.containerName)
        self.assertEqual(instance.executorId, _EXECUTOR_ID)
        self.assertEqual(instance.instanceDir, intended.instanceDir)
        self.assertEqual(instance.sidecarPid, executor.getSidecarProcessId())
        self.assertTrue(_isAlive(instance.sidecarPid))
        self.assertIs(instance.reclaimApi, self.api)

    async def test_theCrashSweepRemovesTheNodeBindTokenWithTheSidecar(self) -> None:
        """Design §10.6: the token must not outlive the sidecar on a crash.

        The sweep is what runs on SIGTERM, atexit and a bazel timeout, none of
        which reach `_async_stopSidecar`. Real sidecar subprocess, real file.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        intended = executor.getIntendedWorkload()
        [instance] = local_cleanup.snapshotReclaimableInstances()
        self.assertEqual(instance.nodeBindTokenPath, intended.nodeBindTokenPath)
        self.assertTrue(os.path.exists(intended.nodeBindTokenPath))
        sidecarPid = executor.getSidecarProcessId()

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=lambda message: None)

        self.assertEqual(unreclaimed, [])
        self.assertFalse(_isAlive(sidecarPid))
        self.assertFalse(os.path.exists(intended.nodeBindTokenPath))
        self.assertFalse(os.path.exists(intended.nodeBindTokenDir))

    async def test_anExecutorWithNoReclaimApiRegistersNothing(self) -> None:
        """A backend that cannot reclaim must promise nothing.

        The sweep's calls run on the calling thread from a signal handler, so a
        backend that only implements the async `DockerApi` cannot serve them.
        Registering it anyway would put an `AttributeError` inside the crash
        path, where the only diagnostic is a stderr write from a dying process,
        and would have the registry promising a reclamation that cannot happen.

        `reclaimApi=None` is now how that is said. It used to be inferred from
        `api` with an `isinstance` against a `runtime_checkable` protocol, which
        matches method names and never signatures -- so the inference could
        answer "yes" for an object that could not actually serve a sweep.
        """
        plainApi = FakeDockerApi(availableImages={_OPERATOR_IMAGE})
        self.writer = RecordingStateWriter(calls=plainApi.calls)
        executor = self._buildExecutor(api=plainApi, reclaimApi=None)

        await self._async_launch(executor)

        self.assertIsNone(executor.getReclaimApi())
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])
        self.assertNotIn(plainApi, local_cleanup.snapshotReclaimApis())

    async def test_aLaunchWithADockerCliReclaimerRegistersIt(self) -> None:
        """The thing that was inert. This is the whole point of PR 2.3b.

        Before it, `DockerClientAdapter` implemented `DockerApi` and nothing
        else, so every real-daemon run registered nothing and installed no
        hooks: a harness killed by a bazel timeout left its operator container
        on the daemon forever. The reclaimer here is the real production class
        -- not a stand-in -- constructed with a recording runner so that the
        registration can be asserted without a daemon.

        The assertion is on the *registry*, not on a getter, because the
        registry is what `reclaimAllBlocking` reads. A reclaimer the executor
        holds but never registers reclaims exactly as much as no reclaimer at
        all.
        """
        commands: list[tuple[str, ...]] = []

        def recordCommand(*, argv, timeoutSeconds):
            commands.append(tuple(str(item) for item in argv))
            return CliResult(argv=tuple(argv), exitCode=0, stdout="", stderr="")

        reclaimer = DockerCliReclaimer(
            dockerBinaryPath="/usr/bin/docker",
            runCommand=recordCommand,
        )
        executor = self._buildExecutor(reclaimApi=reclaimer)

        await self._async_launch(executor)

        instances = local_cleanup.snapshotReclaimableInstances()
        self.assertEqual(len(instances), 1)
        self.assertIs(instances[0].reclaimApi, reclaimer)
        self.assertIn(reclaimer, local_cleanup.snapshotReclaimApis())
        self.assertTrue(local_cleanup._hooksInstalled)
        # And it is reachable as the sweep reaches it: the discovery half asks
        # every registered backend for this run's token, and the reclaimer
        # answers by shelling out. Nothing but a launch puts it in that list.
        self.assertEqual(commands, [])
        local_cleanup._discoverUnregisteredInstances(
            instances=instances,
            emit=lambda message: None,
        )
        self.assertEqual(
            commands,
            [
                (
                    "/usr/bin/docker",
                    "ps",
                    "-a",
                    "--filter",
                    f"label={local_launch_spec.LABEL_MANAGED_BY_KEY}="
                    f"{local_cleanup.PROCESS_RUN_TOKEN}",
                    "--format",
                    "{{.Names}}",
                )
            ],
        )


class LaunchRollbackTests(_ReclaimWiringTestCase):
    async def test_aCreateThatTimedOutButLandedIsRolledBackByName(self) -> None:
        """The create raised and the container exists. Both are true at once.

        This is what `DockerApiTimeoutError`'s docstring describes: the call may
        have landed. There is no container id to work from -- the create never
        returned one -- so the rollback has to resolve the deterministic name,
        which is the step that separates this path from the ordinary one.
        """
        self.api.landThenFailCreate = DockerApiTimeoutError(
            operation="create_container",
            timeoutSeconds=1.0,
        )
        executor = self._buildExecutor()

        with self.assertRaises(DockerApiTimeoutError):
            await self._async_launch(executor)

        self.assertNotIn(self.containerName, self.api.containersByName)
        self.assertIn("find_container_by_name", self.api.getOperations())
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])
        self.assertEqual(executor.getSidecarProcessId(), 0)

    async def test_aCreateThatRaisedWithoutLandingStillStopsTheSidecar(self) -> None:
        """No container, but a running sidecar -- which is still a leak.

        The sidecar is this process's child and outlives a failed Launch by
        default. Nothing else on this path would have stopped it: Destroy is
        reached through `CancelJob`, and a Launch that raised never recorded the
        observation a Destroy needs.
        """
        self.api.failNext(
            "create_container",
            buildFailure(phase="create_container", message="daemon is unreachable"),
        )
        executor = self._buildExecutor()

        with self.assertRaises(Exception):
            await self._async_launch(executor)

        # Read off the registry snapshot taken at the create, because the
        # executor forgets its `_SidecarProcess` when it stops one and
        # `getSidecarProcessId` answers 0 afterwards -- which is indistinguishable
        # from a sidecar that was never started.
        pidAtCreate = self.api.registryAt["create_container"][0][0][1]
        self.assertGreater(pidAtCreate, 0)
        self.assertFalse(_isAlive(pidAtCreate))
        self.assertNotIn(self.containerName, self.api.containersByName)
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_aStartThatRaisedRemovesTheContainerItCreated(self) -> None:
        """The other half of the gap: created, never started, never removed.

        The stop precedes the remove, and it uses the short grace rather than
        Destroy's twenty seconds: this container never reached a state where an
        operator could hold in-flight acks, so there is nothing to drain.
        """
        self.api.failNext(
            "start_container",
            buildFailure(phase="start_container", message="daemon is unreachable"),
        )
        executor = self._buildExecutor()

        with self.assertRaises(Exception):
            await self._async_launch(executor)

        self.assertNotIn(self.containerName, self.api.containersByName)
        operations = self.api.getOperations()
        self.assertLess(
            operations.index("stop_container"),
            operations.index("remove_container"),
        )
        stopDetails = [
            detail
            for operation, detail in self.api.calls
            if operation == "stop_container"
        ]
        self.assertEqual(len(stopDetails), 1)
        self.assertIn(
            f"timeout={FAILED_LAUNCH_CONTAINER_STOP_GRACE_SECONDS}",
            stopDetails[0],
        )
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_theRollbackNeverRemovesAContainerItDoesNotOwn(self) -> None:
        """A stranger at the managed name is refused, exactly as on Destroy.

        The executor cannot tell an orphan from something a human deliberately
        put there, so it removes neither. The entry is dropped all the same:
        container names are unique, so a stranger at the name proves our own
        container does not exist, and an entry left behind would point the crash
        sweep -- which stops and removes by *name* -- at the container this
        branch just refused to delete.
        """
        def takeTheNameAndConflict() -> None:
            # Planted at the instant of the create rather than before it: a
            # stranger already present when Launch starts is caught by the
            # name-conflict check long before any container is created, so a
            # test that planted one there would never reach the rollback at all.
            self.api.putForeignContainer(
                name=self.containerName,
                labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
            )
            raise buildFailure(
                phase="create_container",
                message=(
                    f'Conflict. The container name "/{self.containerName}" is '
                    'already in use by container "deadbeef".'
                ),
            )

        self.api.beforeCreateContainer = takeTheNameAndConflict
        executor = self._buildExecutor()

        with self.assertRaises(Exception):
            await self._async_launch(executor)

        self.assertIn(self.containerName, self.api.containersByName)
        self.assertNotIn("remove_container", self.api.getOperations())
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_aCancelledLaunchRollsBackToo(self) -> None:
        """`CancelledError` is a `BaseException`, and it is not exotic here.

        A Launch is cancelled by a client that hung up, by a deadline, and by
        Ctrl-C during a slow create. An `except Exception` would let every one of
        those leave a created container and a running sidecar behind -- and they
        are the paths where nothing else is going to collect them either, because
        the caller that would have retried is the thing that went away.

        Raised from the Docker call rather than by cancelling the task, and the
        difference is worth stating: this pins the exception *class* the handler
        catches, which is the part that is a decision. A genuinely cancelled task
        also interrupts the rollback's own awaits, so the rollback is best-effort
        there -- it gets as far as the next suspension point, logs, and lets the
        cancellation through.
        """
        self.api.failNext("start_container", asyncio.CancelledError())
        executor = self._buildExecutor()

        with self.assertRaises(asyncio.CancelledError):
            await self._async_launch(executor)

        self.assertNotIn(self.containerName, self.api.containersByName)
        self.assertIn("remove_container", self.api.getOperations())
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_aRollbackThatFailsKeepsTheEntryAndTheOriginalError(self) -> None:
        """A rollback that cannot finish must not eat the diagnosis, and must
        not abandon the sidecar.

        Three claims. The exception the caller sees is the one that failed the
        launch, not a secondary Docker error about the cleanup -- that
        substitution is how a launch failure comes to be reported as something
        nobody can trace back to the launch. The registry entry stays, because
        the container really is still there and the crash sweep is now the only
        thing that will remove it.

        And the sidecar is stopped anyway. This is not a corner: the container
        step is three awaits against a daemon, and the failure that produces
        this whole path -- a create that timed out -- means that daemon is slow,
        which fails the find and the remove just as readily. A container step
        that jumped past the sidecar stop would leak a process on the single
        most likely rollback there is, and the leak is invisible to every other
        assertion here.
        """
        self.api.failNext(
            "start_container",
            buildFailure(phase="start_container", message="daemon is unreachable"),
        )
        self.api.failNext(
            "remove_container",
            DockerApiTimeoutError(operation="remove_container", timeoutSeconds=1.0),
        )
        executor = self._buildExecutor()

        with self.assertRaises(Exception) as caught:
            await self._async_launch(executor)

        self.assertNotIsInstance(caught.exception, DockerApiTimeoutError)
        self.assertIn(self.containerName, self.api.containersByName)
        self.assertEqual(
            [name for name, _pid in _snapshotRegistry()],
            [self.containerName],
        )
        # The pid is read off the registry snapshot taken at the create, because
        # the entry survives this rollback and `getSidecarProcessId` answers 0
        # once the executor has let go of the process either way.
        pidAtCreate = self.api.registryAt["create_container"][0][0][1]
        self.assertGreater(pidAtCreate, 0)
        self.assertFalse(_isAlive(pidAtCreate))

    async def test_aFailedStartupHealthDeregistersTheInstance(self) -> None:
        """Nothing was created and the sidecar is stopped, so nothing remains.

        The entry is dropped here and not earlier: this is the first point at
        which both halves of the instance are known to be gone.
        """
        executor = self._buildExecutor(readyTimeoutSeconds=0.2)

        with self.assertRaises(LocalSidecarStartupError):
            await executor.async_launchWorkload(
                workload=self._workload(
                    sidecarArgv=[
                        *local_workload_fixtures.buildSidecarArgv(),
                        "--never-ready",
                    ]
                ),
                snapshot=ReconcileSnapshot(),
                stateWriter=self.writer,
            )

        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_anImagePullFailureDeregistersTheInstance(self) -> None:
        executor = self._buildExecutor()

        outcome = await self._async_launch(
            executor,
            operatorImage="registry.example/operators/missing:1",
        )

        self.assertEqual(
            outcome.launchStatus,
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
        )
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])


class DestroyDeregistrationTests(_ReclaimWiringTestCase):
    async def test_aCompletedDestroyDropsTheEntry(self) -> None:
        executor = self._buildExecutor()
        await self._async_launch(executor)
        self.assertEqual(local_cleanup.countReclaimableInstances(), 1)

        outcome = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )

        self.assertTrue(outcome.completed)
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_aDestroyThatCouldNotRemoveTheContainerKeepsTheEntry(self) -> None:
        """The entry is the net under a Destroy that did not finish.

        Dropping it on a teardown that reported `completed=False` would remove
        the last record of a container that is still running, and the retry that
        was supposed to follow is not guaranteed to happen: the process may be
        being torn down, which is the case this registry exists for.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        self.api.failNext(
            "stop_container",
            DockerApiTimeoutError(operation="stop_container", timeoutSeconds=1.0),
        )

        outcome = await executor.async_destroyWorkload(
            identity=_identity(),
            snapshot=ReconcileSnapshot(deploymentName=self.containerName),
            stateWriter=self.writer,
        )

        self.assertFalse(outcome.completed)
        self.assertEqual(
            [name for name, _pid in _snapshotRegistry()],
            [self.containerName],
        )

    async def test_aDestroyRefusedForOwnershipDropsTheEntry(self) -> None:
        """Refusing to delete a stranger and leaving the sweep pointed at it
        are not the same decision.

        The refusal is terminal -- every retry re-reads the same foreign
        container -- and the crash sweep removes by name, with no ownership
        gate of its own. An entry kept here would reach by SIGTERM the container
        the gate just protected.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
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
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])
        self.assertIn(self.containerName, self.api.containersByName)


class CloseDeregistrationTests(_ReclaimWiringTestCase):
    """`async_close` against the registry, on the same rule as every other path.

    The entry is dropped only once nothing is left for the crash sweep to
    reclaim by that name -- which is what `_deregisterFromCrashReclaim`'s
    docstring promises and what the three call sites before this one already do.
    """

    async def test_aCloseThatRemovedTheContainerDropsTheEntry(self) -> None:
        executor = self._buildExecutor()
        await self._async_launch(executor)
        self.assertEqual(local_cleanup.countReclaimableInstances(), 1)

        await executor.async_close()

        self.assertNotIn(self.containerName, self.api.containersByName)
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])

    async def test_aCloseThatCouldNotRemoveTheContainerKeepsTheEntry(self) -> None:
        """The entry is the last record of a container that is still running.

        Nothing retries a close: the process is on its way out, which is the
        case this registry exists for. Dropping the entry here would leave the
        sweep with nothing to reclaim and the container on the daemon forever.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        self.api.failNext(
            "stop_container",
            DockerApiTimeoutError(operation="stop_container", timeoutSeconds=1.0),
        )

        await executor.async_close()

        self.assertIn(self.containerName, self.api.containersByName)
        self.assertEqual(
            [name for name, _pid in _snapshotRegistry()],
            [self.containerName],
        )

    async def test_aCloseRefusedForOwnershipDropsTheEntry(self) -> None:
        """The decision PR 2.3 made for Destroy, for the same reason.

        Refusing to delete a stranger and leaving the sweep pointed at it are
        not the same decision. The sweep stops and removes by *name* and has no
        ownership gate of its own, so an entry kept here would reach by SIGTERM
        the container the gate just protected. Container names are unique, so
        the stranger also proves our own container does not exist: there is
        nothing the entry could still describe.
        """
        executor = self._buildExecutor()
        await self._async_launch(executor)
        self.api.removeContainerByName(self.containerName)
        self.api.putForeignContainer(
            name=self.containerName,
            labels={local_launch_spec.LABEL_EXECUTOR_ID_KEY: "somebody-else"},
        )

        await executor.async_close()

        self.assertIn(self.containerName, self.api.containersByName)
        self.assertNotIn("remove_container", self.api.getOperations())
        self.assertEqual(local_cleanup.snapshotReclaimableInstances(), [])


if __name__ == "__main__":
    unittest.main()
