"""What `local_cleanup` does when the process it lives in is being killed.

Two layers, because the subject splits cleanly in two and only one half is
reachable in-process:

`ReclaimBlockingTests` drives `reclaimAllBlocking` directly. It can assert what
the sweep *does* -- which containers it stops, which it reports as unreclaimed,
which run token it asks the backend about, that it never touches an instance
directory -- and it can do that deterministically because no signal is involved.

`CrashCleanupHarnessTests` runs `crash_cleanup_harness_main` as a real
subprocess and kills it. That is the only way to observe the parts that matter
most: that a SIGTERM handler runs at all, that the process still exits with
`-SIGTERM` afterwards rather than with a zero that would make a timed-out
harness look like a passing one, that a second signal abandons the sweep instead
of restarting it, and that `atexit` reclaims when no signal is sent. A test that
signalled its own interpreter would report nothing at all, so the evidence is
the child's exit status plus the JSONL the fake Docker API `fsync`ed before the
child died.

The load-bearing trick is `start_new_session=True` on the harness. The sidecar is
the harness's child and would ordinarily share its process group, so a SIGTERM
sent to the group would reach the sidecar directly -- which is precisely the
accident that makes the sidecar survive a bazel timeout today, and which would
make every sidecar assertion here pass with no cleanup code present at all. With
its own session, `os.kill(harnessPid, SIGTERM)` reaches the harness and nothing
else, so a dead sidecar is evidence that the sweep killed it.

There is deliberately no SIGKILL case. Nothing runs on SIGKILL -- no handler, no
`atexit`, no `finally` -- so there is no behaviour to assert and any test that
claimed otherwise would be asserting against the operating system. The leak on
that path is real and this module does not close it.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor.local import local_cleanup
from lumecode.actgraph.runtime.v1.executor.local.local_cleanup import (
    ReclaimableInstance,
)
from lumecode.actgraph.runtime.v1.executor.local.tests.crash_cleanup_harness_main import (
    OP_LIST_OWNED_CONTAINERS,
    OP_STOP_AND_REMOVE_COMPLETED,
    OP_STOP_AND_REMOVE_REQUESTED,
)

_HARNESS_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/executor/local/crash_cleanup_harness_main",
    "lumecode/actgraph/runtime/v1/executor/local/crash_cleanup_harness_main",
)
_FAKE_SIDECAR_RUNFILES_PATHS = (
    "_main/lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
    "lumecode/actgraph/runtime/v1/executor/local/fake_sidecar_main",
)

_READY_TIMEOUT_SECONDS = 90.0
_EXIT_TIMEOUT_SECONDS = 60.0
_POLL_SECONDS = 0.05


def _resolveRunfile(candidatePaths: tuple[str, ...]) -> str:
    runfiles = Runfiles.Create()
    candidates: list[str] = []
    for runfilePath in candidatePaths:
        if runfiles is not None:
            resolved = runfiles.Rlocation(runfilePath) or ""
            if resolved:
                candidates.append(resolved)
        candidates.append(runfilePath)
    for candidate in candidates:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    raise RuntimeError(f"runfile not found; checked={candidates}")


def _removeTree(path: str) -> None:
    shutil.rmtree(path, ignore_errors=True)


def _processIsAlive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


class _RecordingReclaimApi:
    """A real `BlockingReclaimApi`, not a mock.

    It keeps the container names it holds and removes them on a successful stop,
    so "was it reclaimed" is answered by the fake's own state rather than by an
    attribute a `MagicMock` invented. `failureByName` is how a container that
    cannot be reclaimed is produced, which is the only way the unreclaimed-name
    return value can be shown to carry anything.

    `gracefulFailureByName` is the same idea for the failure the forced retry
    exists to recover: a daemon that refuses to stop a container politely but
    kills it without complaint. It is keyed on `force` rather than on "the first
    call" on purpose -- a fake that failed the first call whatever it was asked
    would also "recover" from a forced attempt being repeated verbatim, which is
    the behaviour the retry is supposed *not* to have.

    `stallSeconds` makes a call consume wall clock before it fails, which is the
    only way to reach the branch where the failing attempt itself spent the
    budget the retry would have needed.
    """

    def __init__(
        self,
        *,
        containerNames: tuple[str, ...] = (),
        ownedForRunToken: tuple[str, ...] = (),
    ) -> None:
        self.containerNames = set(containerNames)
        self.ownedForRunToken = list(ownedForRunToken)
        self.failureByName: dict[str, BaseException] = {}
        self.gracefulFailureByName: dict[str, BaseException] = {}
        self.stallSeconds = 0.0
        self.stopCalls: list[tuple[str, float, bool]] = []
        self.listedRunTokens: list[str] = []

    def listOwnedContainers(self, *, runToken: str) -> list[str]:
        self.listedRunTokens.append(runToken)
        return list(self.ownedForRunToken)

    def stopAndRemoveContainer(
        self,
        *,
        containerName: str,
        graceSeconds: float,
        force: bool,
    ) -> None:
        self.stopCalls.append((containerName, graceSeconds, force))
        if self.stallSeconds > 0.0:
            time.sleep(self.stallSeconds)
        failure = self.failureByName.get(containerName)
        if failure is None and not force:
            failure = self.gracefulFailureByName.get(containerName)
        if failure is not None:
            raise failure
        self.containerNames.discard(containerName)


class _CleanupStateTestCase(unittest.TestCase):
    """Restores the process's signal disposition and the registry.

    `registerReclaimableInstance` installs a SIGTERM and SIGHUP handler by
    design, and leaving those installed would change how *other* tests in this
    binary behave when bazel times it out.
    """

    def setUp(self) -> None:
        self._savedHandlers = {
            signal.SIGTERM: signal.getsignal(signal.SIGTERM),
            signal.SIGHUP: signal.getsignal(signal.SIGHUP),
            signal.SIGALRM: signal.getsignal(signal.SIGALRM),
        }
        self._savedHooksInstalled = local_cleanup._hooksInstalled
        self._savedBudget = local_cleanup._budgetSeconds
        self._savedGrace = local_cleanup._containerGraceSeconds
        self._savedApis = list(local_cleanup._reclaimApis)
        self.emitted: list[str] = []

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

    def _emit(self, message: str) -> None:
        self.emitted.append(message)


class ProcessRunTokenTests(_CleanupStateTestCase):
    def test_runTokenCarriesMoreThanThePid(self) -> None:
        """A pid-only token would let a later invocation match a dead run.

        Pids recycle. The whole per-run guarantee rests on the token being
        unique across invocations, so the uuid half is asserted rather than
        assumed -- with only the pid, a reclaim scoped by token would eventually
        select a container belonging to somebody else's live run.
        """
        token = local_cleanup.getProcessRunToken()
        pidPart, _, uniquePart = token.partition("-")
        self.assertEqual(pidPart, str(os.getpid()))
        self.assertEqual(len(uniquePart), 12)
        self.assertNotEqual(uniquePart, "")
        self.assertRegex(uniquePart, r"^[0-9a-f]{12}$")


class ReclaimBlockingTests(_CleanupStateTestCase):
    def _register(
        self,
        *,
        api: _RecordingReclaimApi,
        containerName: str,
        instanceDir: str = "",
        sidecarPid: int = 0,
    ) -> None:
        local_cleanup.registerReclaimableInstance(
            ReclaimableInstance(
                containerName=containerName,
                executorId="exec-1",
                instanceDir=instanceDir,
                reclaimApi=api,
                sidecarPid=sidecarPid,
            )
        )

    def test_reclaimStopsAndRemovesEveryRegisteredContainer(self) -> None:
        api = _RecordingReclaimApi(containerNames=("lf-op-a", "lf-op-b"))
        self._register(api=api, containerName="lf-op-a")
        self._register(api=api, containerName="lf-op-b")

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, [])
        self.assertEqual(api.containerNames, set())
        self.assertEqual(
            [name for name, _grace, _force in api.stopCalls],
            ["lf-op-a", "lf-op-b"],
        )

    def test_reclaimReturnsTheContainersItCouldNotReclaim(self) -> None:
        """The leak is enumerated, not counted.

        A name can be grepped out of a log, matched against a `docker ps` and
        cleaned up by hand. A count tells the reader only that they have a
        problem somewhere.
        """
        api = _RecordingReclaimApi(containerNames=("lf-op-a", "lf-op-b"))
        # A failure now costs two calls, not one: the graceful attempt is
        # retried forced, and this fake refuses both. What is asserted below is
        # unchanged by that -- the container is still leaked, and still named.
        api.failureByName["lf-op-b"] = RuntimeError("daemon is not listening")
        self._register(api=api, containerName="lf-op-a")
        self._register(api=api, containerName="lf-op-b")

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, ["lf-op-b"])
        self.assertEqual(api.containerNames, {"lf-op-b"})
        self.assertTrue(
            any("lf-op-b" in message for message in self.emitted),
            f"the unreclaimed container was not named; emitted={self.emitted}",
        )

    def test_reclaimAsksTheBackendOnlyAboutThisProcessRunToken(self) -> None:
        """The per-run constraint, at the one place it could be violated.

        `flow_job_lifecycle_test` documents why a global sweep is forbidden:
        stacked CI jobs share a Docker daemon, so deleting everything that looks
        like ours deletes somebody's live run. Discovery is therefore scoped by
        this interpreter's token and nothing else.
        """
        api = _RecordingReclaimApi(
            containerNames=("lf-op-a", "lf-op-orphan"),
            ownedForRunToken=("lf-op-orphan",),
        )
        self._register(api=api, containerName="lf-op-a")

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, [])
        self.assertEqual(
            api.listedRunTokens,
            [local_cleanup.getProcessRunToken()],
        )
        # A container the backend attributed to *this* run is reclaimed even
        # though its registration never landed.
        self.assertEqual(api.containerNames, set())

    def test_reclaimNeverRemovesTheInstanceDirectory(self) -> None:
        """The logs are the only account of what a crashed run was doing."""
        instanceDir = tempfile.mkdtemp(prefix="lf-cleanup-unit-", dir="/tmp")
        self.addCleanup(lambda: _removeTree(instanceDir))
        logPath = os.path.join(instanceDir, "sidecar.log")
        with open(logPath, "w", encoding="utf-8") as logFile:
            logFile.write("the evidence\n")
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a", instanceDir=instanceDir)

        local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertTrue(os.path.isdir(instanceDir))
        with open(logPath, encoding="utf-8") as logFile:
            self.assertEqual(logFile.read(), "the evidence\n")

    def test_reclaimDeregistersWhatItReclaimed(self) -> None:
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a")
        self.assertEqual(local_cleanup.countReclaimableInstances(), 1)

        local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(local_cleanup.countReclaimableInstances(), 0)

    def test_aGracefulStopGetsTheConfiguredGraceAndIsNotForced(self) -> None:
        """The arithmetic at the top of `_reclaimContainerBlocking`.

        With the whole budget ahead of it the sweep asks politely: `force` off,
        and the grace is the configured per-container one rather than whatever
        was left over. Unasserted, the entire grace/force computation collapses
        to `force = True; grace = 0.0` with nothing noticing -- and that
        collapse is a behaviour change, not a simplification: it turns every
        crash-path teardown into `docker kill`.
        """
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=30.0,
            containerGraceSeconds=2.0,
        )
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a")

        local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(api.stopCalls, [("lf-op-a", 2.0, False)])

    def test_theGraceIsClampedByWhatIsLeftAfterTheForceReserve(self) -> None:
        """The clamp, at a budget where it actually bites.

        2.5s of budget against a 2.0s reserve leaves 0.5s to spend, so a 2.0s
        grace is cut to 0.5s. Without the clamp the sweep would hand Docker a
        grace longer than the time it has, which is how a stop that was supposed
        to be polite ends up neither polite nor finished.
        """
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=2.5,
            containerGraceSeconds=2.0,
        )
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a")

        local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(len(api.stopCalls), 1)
        name, grace, force = api.stopCalls[0]
        self.assertEqual(name, "lf-op-a")
        self.assertFalse(force)
        self.assertAlmostEqual(grace, 0.5, delta=0.05)

    def test_insideTheForceReserveTheContainerIsKilledOutright(self) -> None:
        """Below the reserve, asking politely is the worst of both.

        The grace would be spent and the container would survive it, so the
        escalation to `force=True, graceSeconds=0` is what makes the last
        containers in a sweep reclaimable at all.
        """
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=1.0,
            containerGraceSeconds=2.0,
        )
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a")

        local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(api.stopCalls, [("lf-op-a", 0.0, True)])

    def test_aFailedGracefulStopIsRetriedWithForce(self) -> None:
        """The recoverable failure, which without a retry leaks forever.

        A daemon that refuses to stop a container politely -- a removal already
        in progress, a stop that raced something else -- will usually still kill
        it. Nothing else in this module would ever ask: the caller deregisters
        the instance whatever this returns and the sweep makes one pass, and
        even where the process survives the signal, the `atexit` sweep that
        follows starts with a fresh budget and takes the same graceful branch
        to the same refusal. One graceful failure was one permanent leak.

        The forced shape of the retry is asserted, not just that a second call
        happened: a retry that asked politely again would be refused for the
        same reason the first attempt was, and would spend the grace twice to
        learn it.
        """
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=30.0,
            containerGraceSeconds=2.0,
        )
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        # The message deliberately does not contain the container name. With it
        # in there, `{firstFailure!r}` supplies the name to the emitted line for
        # free and the assertion below that the line names the container passes
        # whether or not the emit interpolates it -- which is how that
        # assertion first shipped, and it could not fail.
        api.gracefulFailureByName["lf-op-a"] = RuntimeError(
            "removal already in progress"
        )
        self._register(api=api, containerName="lf-op-a")

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, [])
        self.assertEqual(api.containerNames, set())
        self.assertEqual(
            api.stopCalls,
            [("lf-op-a", 2.0, False), ("lf-op-a", 0.0, True)],
        )
        # Cardinality, not wording. Nothing else pins how many lines two
        # attempts produce, and a reader of a stderr dump from a dying process
        # should not have to work out whether a second line superseded a first.
        # Counted over everything emitted, so a line cannot escape by phrasing
        # itself like the sweep's closing summary; there is no summary in this
        # run, because nothing was left unreclaimed.
        self.assertEqual(
            len(self.emitted),
            1,
            f"two attempts must not produce two lines; emitted={self.emitted}",
        )
        self.assertIn("lf-op-a", self.emitted[0])

    def test_aContainerThatSurvivesTheForcedRetryIsCountedOnce(self) -> None:
        """Two failed attempts are still one leaked container.

        The retry must not double-count: `unreclaimed` is the list a reader
        greps and hand-cleans, and a name appearing twice tells them to look for
        two containers.

        `lf-op-b` is here to hold the contract the retry could plausibly break:
        one container's failure -- now one container's *two* failures -- must
        never abort the sweep.
        """
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=30.0,
            containerGraceSeconds=2.0,
        )
        api = _RecordingReclaimApi(containerNames=("lf-op-a", "lf-op-b"))
        api.failureByName["lf-op-a"] = RuntimeError("permission denied")
        self._register(api=api, containerName="lf-op-a")
        self._register(api=api, containerName="lf-op-b")

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, ["lf-op-a"])
        self.assertEqual(api.containerNames, {"lf-op-a"})
        # The premise: it really was retried, and the retry really was forced.
        self.assertEqual(
            [force for name, _grace, force in api.stopCalls if name == "lf-op-a"],
            [False, True],
        )
        # `(logs:` is structural rather than a phrase: it is the instance
        # directory every per-container diagnostic carries and the summary
        # cannot, so a second per-container line cannot dodge this filter by
        # borrowing the summary's wording. The total is asserted as well, so a
        # line that dodged both filters still has nowhere to hide: one
        # per-container line plus the sweep's one closing summary.
        perContainer = [message for message in self.emitted if "(logs:" in message]
        self.assertEqual(
            len(perContainer),
            1,
            f"one container must produce one line; emitted={self.emitted}",
        )
        self.assertEqual(
            len(self.emitted),
            2,
            f"a per-container line plus one summary, and nothing else; "
            f"emitted={self.emitted}",
        )

    def test_anAlreadyForcedStopIsNotRetried(self) -> None:
        """Below the reserve the first attempt is the forced one.

        Retrying it repeats the identical request and spends a second round trip
        on the answer the daemon has just given -- out of a budget that, by
        definition of being below the force reserve, has almost nothing left.
        The single call is the assertion: a retry here would be invisible in the
        return value, since the container is leaked either way.
        """
        local_cleanup.configureCrashReclaimForTests(
            budgetSeconds=1.0,
            containerGraceSeconds=2.0,
        )
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        api.failureByName["lf-op-a"] = RuntimeError("daemon is not listening")
        self._register(api=api, containerName="lf-op-a")

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, ["lf-op-a"])
        self.assertEqual(api.stopCalls, [("lf-op-a", 0.0, True)])

    def test_noForcedRetryWhenTheGracefulAttemptExhaustedTheBudget(self) -> None:
        """The failure that spent the budget it would have been retried with.

        This is the wedged-daemon shape: the graceful call does not fail fast,
        it fails *late*, having consumed the wall clock. A retry gated on the
        remaining budget as it stood *before* the call would start a forced
        attempt with a budget that no longer exists -- and the sweep still has
        other containers and every sidecar to reach. It is also the module's
        only filter on exception type: a timeout cannot be named here without
        importing a backend, but a timeout that consumed the whole budget can be
        recognised by what it cost.

        `CRASH_FORCE_RESERVE_SECONDS` is patched down rather than waited out,
        and the reason is runtime, not safety. The production 2.0s reserve means
        a graceful first attempt only happens with more than 2s of budget left,
        so exhausting that budget inside the attempt would take about 2.3s of
        wall clock per run; the patched constant does the same arithmetic in
        0.7s. It buys no head-room under the budget-plus-one-second watchdog --
        that margin is roughly 0.8s either way, since the watchdog scales with
        the budget too -- so the protection against the watchdog's `os._exit`
        taking the whole test binary down is the stall being sized well inside
        it, not the patch.
        """
        with mock.patch.object(local_cleanup, "CRASH_FORCE_RESERVE_SECONDS", 0.1):
            local_cleanup.configureCrashReclaimForTests(
                budgetSeconds=0.5,
                containerGraceSeconds=0.1,
            )
            api = _RecordingReclaimApi(containerNames=("lf-op-a",))
            api.failureByName["lf-op-a"] = RuntimeError("daemon did not answer")
            # Longer than the whole budget, so the deadline is past however
            # promptly the sweep reached this container. The 0.2s of slack is
            # this test's tolerance for setup latency on a shared machine: the
            # target is tagged `local` and not `exclusive`, so it competes for
            # the box. Slipping past it fails an assertion legibly rather than
            # tripping the watchdog, which would need 0.8s of slip.
            api.stallSeconds = 0.7
            self._register(api=api, containerName="lf-op-a")

            unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, ["lf-op-a"])
        self.assertEqual(
            len(api.stopCalls),
            1,
            f"a retry was started with no budget for it; calls={api.stopCalls}",
        )
        # The premise: this was the graceful branch, so a retry was on the table.
        self.assertFalse(api.stopCalls[0][2])
        perContainer = [message for message in self.emitted if "(logs:" in message]
        self.assertEqual(len(perContainer), 1, f"emitted={self.emitted}")
        self.assertEqual(
            len(self.emitted),
            2,
            f"a per-container line plus one summary, and nothing else; "
            f"emitted={self.emitted}",
        )

    def test_discoveryRunsWhenTheRegistryIsEmpty(self) -> None:
        """The create-landed-but-registration-did-not window, in its real shape.

        With one instance in flight there is no surviving registry entry to
        reach the backend through, so a discovery that derived its backends from
        the registry would close nothing in the case it was written for.
        """
        api = _RecordingReclaimApi(
            containerNames=("lf-op-orphan",),
            ownedForRunToken=("lf-op-orphan",),
        )
        self._register(api=api, containerName="lf-op-a")
        local_cleanup.deregisterReclaimableInstance(
            executorId="exec-1",
            containerName="lf-op-a",
        )
        self.assertEqual(local_cleanup.countReclaimableInstances(), 0)

        unreclaimed = local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertEqual(unreclaimed, [])
        self.assertEqual(api.listedRunTokens, [local_cleanup.getProcessRunToken()])
        self.assertEqual(api.containerNames, set())

    def test_theWatchdogGivesSigalrmBack(self) -> None:
        """The sweep must not keep a signal it borrowed.

        Irrelevant on the crash path, where the process dies moments later, but
        the `atexit` path runs inside a live process that is exiting normally --
        and a SIGALRM handler silently replaced there stays replaced. Leaving it
        would contradict this module's own reason for not installing handlers at
        import time.
        """

        def sentinelHandler(signalNumber, frame):  # pragma: no cover - never called
            raise AssertionError("the sentinel alarm should not fire")

        signal.signal(signal.SIGALRM, sentinelHandler)
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a")

        local_cleanup.reclaimAllBlocking(emit=self._emit)

        self.assertIs(signal.getsignal(signal.SIGALRM), sentinelHandler)

    def test_aLivePidThatIsNotOurChildIsReportedAsExited(self) -> None:
        """The pid classification, at the boundary that decides who gets killed.

        `_observeSidecar` calls `Popen.poll()` on every reconcile tick, which
        reaps an exited sidecar and hands its pid number back to the kernel --
        and nothing deregisters the entry when a sidecar dies on its own, so a
        registry entry outliving its pid is the ordinary case rather than an
        exotic one. `os.kill(pid, 0)` cannot tell the reissued pid from the
        original; `waitpid` can, because `ChildProcessError` means "not ours".

        Both directions are asserted. A guard that answered "exited" for
        everything would be safe and useless: it would never terminate a real
        sidecar either.
        """
        ourChild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        self.addCleanup(ourChild.wait)
        self.addCleanup(ourChild.kill)

        self.assertFalse(
            local_cleanup._processHasExited(ourChild.pid),
            "a live child of ours must still be reclaimable",
        )
        self.assertTrue(
            local_cleanup._processHasExited(os.getppid()),
            "a live process that is not our child must never be signalled",
        )

    def test_theSweepNeverSignalsAPidThatIsNotOurChild(self) -> None:
        """The same claim one level up, at the sweep.

        `os.kill` is wrapped rather than mocked away: the wrapper delegates to
        the real syscall for every pid except the stranger, so the test observes
        real behaviour and merely refuses to deliver the one signal that would
        hit a process it does not own -- this test's own parent, which on CI is
        the bazel test runner.
        """
        strangerPid = os.getppid()
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a", sidecarPid=strangerPid)

        signalled = self._reclaimRecordingSignals(strangerPid=strangerPid)

        self.assertEqual(signalled, [])
        self.assertEqual(api.containerNames, set())

    def test_theBestEffortSignalAlsoSkipsAPidThatIsNotOurChild(self) -> None:
        """The deadline-exceeded branch takes the same guard.

        Being out of budget is not a licence to skip the ownership check, and
        this is the branch where skipping it is tempting: there is no time left
        for a wait, so the code is one bare `os.kill` away from correct-looking.
        A zero budget puts every instance through it.
        """
        local_cleanup.configureCrashReclaimForTests(budgetSeconds=0.0)
        strangerPid = os.getppid()
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a", sidecarPid=strangerPid)

        signalled = self._reclaimRecordingSignals(strangerPid=strangerPid)

        self.assertEqual(signalled, [])
        # The premise: this really was the deadline-exceeded branch.
        self.assertEqual(api.stopCalls, [])

    def _reclaimRecordingSignals(self, *, strangerPid: int) -> list[tuple[int, int]]:
        signalled: list[tuple[int, int]] = []
        realKill = os.kill

        def recordingKill(pid: int, signalNumber: int) -> None:
            if pid == strangerPid:
                signalled.append((pid, signalNumber))
                return
            realKill(pid, signalNumber)

        with mock.patch.object(os, "kill", recordingKill):
            local_cleanup.reclaimAllBlocking(emit=self._emit)
        return signalled

    def test_registrationInstallsTheSignalHandlers(self) -> None:
        """`signal.signal`, not `loop.add_signal_handler`.

        A loop-bound handler exists only while a loop is running, which in
        `IsolatedAsyncioTestCase` means only inside a test method -- not during
        the `setUpClass` that pulls images and starts a registry, which is the
        longest window a timeout can land in.
        """
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        local_cleanup._hooksInstalled = False
        api = _RecordingReclaimApi(containerNames=("lf-op-a",))
        self._register(api=api, containerName="lf-op-a")

        self.assertIs(
            signal.getsignal(signal.SIGTERM),
            local_cleanup._handleReclaimSignal,
        )
        self.assertIs(
            signal.getsignal(signal.SIGHUP),
            local_cleanup._handleReclaimSignal,
        )


class CrashCleanupHarnessTests(unittest.TestCase):
    """Signal-path behaviour, observed from outside a process that is killed."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.harnessPath = _resolveRunfile(_HARNESS_RUNFILES_PATHS)
        cls.sidecarPath = _resolveRunfile(_FAKE_SIDECAR_RUNFILES_PATHS)

    def setUp(self) -> None:
        # `/tmp` and never `TEST_TMPDIR`, for the same reason the backend itself
        # anchors there: the socket path has to stay short enough for AF_UNIX.
        self.workDir = tempfile.mkdtemp(prefix="lf-crash-", dir="/tmp")
        self.instanceRoot = os.path.join(self.workDir, "instances")
        os.makedirs(self.instanceRoot, exist_ok=True)
        self.recordPath = os.path.join(self.workDir, "docker_calls.jsonl")
        self.rendezvousPath = os.path.join(self.workDir, "rendezvous.jsonl")
        self.stdoutPath = os.path.join(self.workDir, "harness.out")
        self.stderrPath = os.path.join(self.workDir, "harness.err")
        self.process: subprocess.Popen | None = None
        self.sidecarPids: list[int] = []

    def tearDown(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=_EXIT_TIMEOUT_SECONDS)
        # A failed assertion must not leave sidecars behind: this suite exists
        # because leaked processes are the problem.
        for pid in self.sidecarPids:
            if _processIsAlive(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
        _removeTree(self.workDir)

    # ------------------------------------------------------------- harness

    def _startHarness(self, *extraArgs: str) -> dict:
        argv = [
            self.harnessPath,
            "--sidecar-binary",
            self.sidecarPath,
            "--instance-root",
            self.instanceRoot,
            "--record-path",
            self.recordPath,
            "--rendezvous-path",
            self.rendezvousPath,
            *extraArgs,
        ]
        with open(self.stdoutPath, "wb") as outFile, open(
            self.stderrPath, "wb"
        ) as errFile:
            self.process = subprocess.Popen(
                argv,
                stdout=outFile,
                stderr=errFile,
                # The whole point. Without its own session the sidecar shares
                # the harness's process group, a group-directed SIGTERM reaches
                # the sidecar directly, and every sidecar assertion below would
                # pass with no cleanup code in the process at all.
                start_new_session=True,
            )
        rendezvous = self._awaitRendezvous()
        self.sidecarPids = [
            int(instance["sidecarPid"]) for instance in rendezvous["instances"]
        ]
        return rendezvous

    def _awaitRendezvous(self) -> dict:
        deadline = time.monotonic() + _READY_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            exitCode = self.process.poll()
            if os.path.exists(self.rendezvousPath):
                with open(self.rendezvousPath, encoding="utf-8") as handle:
                    body = handle.read().strip()
                if body:
                    return json.loads(body.splitlines()[0])
            if exitCode is not None:
                raise AssertionError(
                    f"the harness exited before announcing readiness "
                    f"code={exitCode} stderr={self._readStderr()!r}"
                )
            time.sleep(_POLL_SECONDS)
        raise AssertionError(
            f"the harness never announced readiness stderr={self._readStderr()!r}"
        )

    def _readStderr(self) -> str:
        try:
            with open(self.stderrPath, encoding="utf-8", errors="replace") as handle:
                return handle.read()
        except OSError:
            return ""

    def _readRecords(self) -> list[dict]:
        records: list[dict] = []
        try:
            with open(self.recordPath, encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        records.append(json.loads(line))
        except FileNotFoundError:
            return []
        return records

    def _recordsFor(self, operation: str) -> list[dict]:
        return [
            record
            for record in self._readRecords()
            if record.get("op") == operation
        ]

    def _recordedNames(self, operation: str) -> list[str]:
        return [
            record["detail"]
            for record in self._readRecords()
            if record.get("op") == operation
        ]

    def _awaitExit(self) -> int:
        return self.process.wait(timeout=_EXIT_TIMEOUT_SECONDS)

    def _awaitSidecarsGone(self, pids: list[int], *, timeoutSeconds: float) -> None:
        deadline = time.monotonic() + timeoutSeconds
        while time.monotonic() < deadline:
            if not any(_processIsAlive(pid) for pid in pids):
                return
            time.sleep(_POLL_SECONDS)
        alive = [pid for pid in pids if _processIsAlive(pid)]
        raise AssertionError(
            f"sidecar processes outlived the reclaim pids={alive} "
            f"stderr={self._readStderr()!r}"
        )

    def _awaitRecord(self, operation: str, *, timeoutSeconds: float) -> None:
        deadline = time.monotonic() + timeoutSeconds
        while time.monotonic() < deadline:
            if self._recordedNames(operation):
                return
            time.sleep(0.01)
        raise AssertionError(
            f"no {operation} record appeared stderr={self._readStderr()!r}"
        )

    # --------------------------------------------------------------- cases

    def test_sigtermReclaimsTheContainerAndTheSidecar(self) -> None:
        """The bazel-timeout case, which today leaks a container every time."""
        rendezvous = self._startHarness()
        containerName = rendezvous["instances"][0]["containerName"]
        sidecarPid = rendezvous["instances"][0]["sidecarPid"]
        self.assertTrue(_processIsAlive(sidecarPid))

        os.kill(self.process.pid, signal.SIGTERM)
        self._awaitExit()

        self.assertIn(containerName, self._recordedNames(OP_STOP_AND_REMOVE_COMPLETED))
        self._awaitSidecarsGone([sidecarPid], timeoutSeconds=10.0)

    def test_noCrashPathRemovesTheInstanceDirectory(self) -> None:
        """The signal handler and `atexit` reclaim containers, never directories.

        `ReclaimableInstance` carries `instanceDir` so a crash diagnostic can
        name it; a sweep that deleted it would delete the thing the diagnostic
        points at. Only a *completed Destroy* reclaims a directory, and this run
        never reaches one -- the process is killed where it stands.

        `--quiet-sidecar` is what makes the assertion able to fail. The chatty
        sidecar writes to `sidecar.log` before the launch returns, and a
        non-empty log is itself a reason to keep a directory, so with the
        default this would stay green even with the removal wired into the
        sweep. Quiet leaves both logs at zero bytes -- the one state in which a
        removal is permitted anywhere in this package -- so what is under test
        is the *path* and not the guard.
        """
        rendezvous = self._startHarness("--quiet-sidecar")
        instanceDir = rendezvous["instances"][0]["instanceDir"]
        sidecarPid = rendezvous["instances"][0]["sidecarPid"]
        sidecarLog = os.path.join(instanceDir, "sidecar.log")
        instanceFile = os.path.join(instanceDir, "instance.json")
        self.assertTrue(os.path.isdir(instanceDir))
        self.assertEqual(os.path.getsize(sidecarLog), 0)
        self.assertFalse(os.path.exists(os.path.join(instanceDir, "operator.log")))

        os.kill(self.process.pid, signal.SIGTERM)
        self._awaitExit()
        self._awaitSidecarsGone([sidecarPid], timeoutSeconds=10.0)

        self.assertTrue(
            os.path.isdir(instanceDir),
            msg="a crash sweep deleted the instance directory it exists to name",
        )
        self.assertTrue(os.path.exists(instanceFile))
        self.assertTrue(os.path.exists(sidecarLog))

    def test_sigtermStillExitsWithTheSignalStatus(self) -> None:
        """A harness that was timed out must not look like one that passed.

        The sweep re-raises through the previously saved disposition -- here
        `SIG_DFL` -- so the exit status is `-SIGTERM` and bazel still calls the
        run a timeout. Swallowing the signal would turn every timeout into a
        green test that leaked nothing, which is worse than the leak.
        """
        self._startHarness()

        os.kill(self.process.pid, signal.SIGTERM)
        returnCode = self._awaitExit()

        self.assertEqual(returnCode, -signal.SIGTERM)

    def test_exitViaSysExitReclaimsWithNoSignalSent(self) -> None:
        """`atexit` is not redundant with the signal handler.

        No signal is delivered in this run at all. The reclaim happens because
        `atexit` ran, which is the same path that covers a second Ctrl-C
        aborting a slow `finally` -- a case SIGTERM's default disposition can
        never reach, since it terminates the interpreter without running
        `atexit` at all.
        """
        rendezvous = self._startHarness("--exit-via-sys-exit")
        containerName = rendezvous["instances"][0]["containerName"]
        sidecarPid = rendezvous["instances"][0]["sidecarPid"]

        returnCode = self._awaitExit()

        self.assertEqual(returnCode, 0)
        self.assertIn(containerName, self._recordedNames(OP_STOP_AND_REMOVE_COMPLETED))
        self._awaitSidecarsGone([sidecarPid], timeoutSeconds=10.0)

    def test_secondSigtermAbandonsTheReclaimRatherThanRestartingIt(self) -> None:
        """The same semantics a second Ctrl-C already has.

        Restarting would reset the budget, so an impatient operator's second
        signal would *extend* the shutdown -- and a third would extend it again.
        """
        self._startHarness("--instances=3", "--slow-stop-ms=800")

        os.kill(self.process.pid, signal.SIGTERM)
        # Wait for the sweep to be demonstrably underway rather than sleeping a
        # guessed interval; a second signal that arrived before the first
        # handler ran would test the first-signal path twice.
        self._awaitRecord(OP_STOP_AND_REMOVE_REQUESTED, timeoutSeconds=20.0)
        os.kill(self.process.pid, signal.SIGTERM)
        returnCode = self._awaitExit()

        self.assertEqual(returnCode, -signal.SIGTERM)
        completed = self._recordedNames(OP_STOP_AND_REMOVE_COMPLETED)
        self.assertLess(
            len(completed),
            3,
            f"the abandoned sweep reclaimed everything anyway completed={completed}",
        )
        self.assertIn("abandoning cleanup", self._readStderr())

    def test_reclaimNeverExceedsItsBudget(self) -> None:
        """Three slow containers and a one-second budget.

        Five containers at 500ms each would take 2.5s, which is past the
        watchdog at budget + 1s. The sweep therefore has to stop starting new work at the
        deadline and report the rest: a run that exits `-SIGTERM` is one where
        the budget arithmetic bounded it, and a run that exits `128 + SIGTERM`
        is one where the watchdog had to.
        """
        self._startHarness(
            "--instances=5",
            "--slow-stop-ms=500",
            "--reclaim-budget-seconds=1",
        )

        signalledAt = time.monotonic()
        os.kill(self.process.pid, signal.SIGTERM)
        returnCode = self._awaitExit()
        elapsed = time.monotonic() - signalledAt

        # No wall-clock threshold. The watchdog already caps the sweep at
        # budget + 1s, so any threshold below that cap grades scheduler noise
        # rather than this module -- measured healthy runs sit at 1.12-1.22s
        # against a 2.0s cap, and a threshold in between fails for neither
        # reason. The exit status is the invariant: `-SIGTERM` means the sweep
        # bounded itself, `128 + SIGTERM` means the watchdog had to.
        self.assertEqual(
            returnCode,
            -signal.SIGTERM,
            f"the watchdog had to fire; the budget did not bound the sweep "
            f"elapsed={elapsed:.2f}s stderr={self._readStderr()!r}",
        )

    def test_unreclaimedContainersAreNamedNotCounted(self) -> None:
        """Every container is accounted for: reclaimed, or named as leaked.

        The two sets have to partition the launched containers. A message that
        said "2 of 3 reclaimed" would satisfy a count assertion while leaving
        the reader with no way to find the third.
        """
        rendezvous = self._startHarness(
            "--instances=5",
            "--slow-stop-ms=500",
            "--reclaim-budget-seconds=1",
        )
        launched = {
            instance["containerName"] for instance in rendezvous["instances"]
        }

        os.kill(self.process.pid, signal.SIGTERM)
        self._awaitExit()

        reclaimed = set(self._recordedNames(OP_STOP_AND_REMOVE_COMPLETED))
        named = self._parseUnreclaimedNames(self._readStderr())
        self.assertTrue(named, f"nothing was named; stderr={self._readStderr()!r}")
        self.assertEqual(reclaimed & named, set())
        self.assertEqual(reclaimed | named, launched)

    @staticmethod
    def _parseUnreclaimedNames(stderrText: str) -> set[str]:
        marker = "could not reclaim"
        for line in stderrText.splitlines():
            if marker not in line:
                continue
            _head, _sep, tail = line.partition("container(s): ")
            if tail:
                return {name for name in tail.strip().split(",") if name}
        return set()

    def test_sidecarsPastTheDeadlineAreStillSignalled(self) -> None:
        """Being out of budget stops the blocking work, not the free work.

        The containers the deadline skipped are reported as leaked, and that is
        the honest answer for a Docker round trip. Their sidecars are a `kill`
        syscall, and nothing else will ever reap them once this process is gone:
        they are the harness's own children, in the harness's own session, so no
        SIGHUP reaches them when it dies. Without this they survive the sweep --
        which is what a bazel timeout leaks today.
        """
        rendezvous = self._startHarness(
            "--instances=5",
            "--slow-stop-ms=500",
            "--reclaim-budget-seconds=1",
        )
        allPids = [int(item["sidecarPid"]) for item in rendezvous["instances"]]

        os.kill(self.process.pid, signal.SIGTERM)
        self._awaitExit()

        # The premise: the deadline really did stop the sweep partway, so some
        # of these sidecars belong to containers it never reached.
        self.assertTrue(
            self._parseUnreclaimedNames(self._readStderr()),
            f"the deadline never fired; stderr={self._readStderr()!r}",
        )
        self._awaitSidecarsGone(allPids, timeoutSeconds=10.0)
        # And it did not slander any of them on the way out. The reap wait is
        # clamped by the deadline, which is already past whenever a SIGKILL is
        # sent, so without a floor the sweep reports "survived SIGKILL" about a
        # process it had given the kernel no time to reap.
        self.assertNotIn("survived SIGKILL", self._readStderr())

    def test_aGracefulStopReachesDockerWithTheConfiguredGrace(self) -> None:
        """The grace/force arithmetic, end to end on the signal path.

        Every other subprocess case runs with a one-second budget, which is
        below the force reserve, so the polite branch is never taken even by
        accident. Here the budget is wide, the grace is set explicitly, and the
        values the backend was actually called with are read back off disk.
        """
        rendezvous = self._startHarness(
            "--reclaim-budget-seconds=8",
            "--container-grace-seconds=3",
        )
        containerName = rendezvous["instances"][0]["containerName"]

        os.kill(self.process.pid, signal.SIGTERM)
        self._awaitExit()

        requests = self._recordsFor(OP_STOP_AND_REMOVE_REQUESTED)
        self.assertEqual([record["detail"] for record in requests], [containerName])
        self.assertEqual(requests[0]["grace_seconds"], 3.0)
        self.assertIs(requests[0]["force"], False)

    def test_theBackendIsAskedOnlyAboutThisRunsToken(self) -> None:
        """The cross-invocation guard, asserted against a real process's token.

        The harness reports the token it computed; the recorded discovery call
        has to carry that exact value. Anything else -- a label glob, a pid, a
        constant -- is how a stacked CI job's live operator gets deleted.
        """
        rendezvous = self._startHarness()

        os.kill(self.process.pid, signal.SIGTERM)
        self._awaitExit()

        self.assertEqual(
            self._recordedNames(OP_LIST_OWNED_CONTAINERS),
            [rendezvous["runToken"]],
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
    unittest.main()
