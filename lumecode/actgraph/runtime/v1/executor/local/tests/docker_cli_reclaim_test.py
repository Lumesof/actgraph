"""`DockerCliReclaimer` against a recording runner, plus the real kill path.

The runner is injected rather than monkeypatched, so nothing here reaches
`subprocess` except the one case that is *about* `subprocess`: a child that
overruns its timeout has to actually die, and no fake can demonstrate that.

The fake runner answers with canned exit codes and stderr. That would be
circular on its own -- a test proving the reclaimer treats
`"No such container"` as success, against a fake that was told to say
`"No such container"`, proves only that the two agree. What removes the
circularity is `docker_cli_reclaim_docker_test.py`, which runs the same commands
against a real daemon and asserts the exit code and the stderr this file hands
the fake. Every canned response below is one the daemon was observed to give.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import sys
import unittest

from lumecode.actgraph.runtime.v1.executor.local import local_cleanup
from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.docker_cli_reclaim import (
    DEFAULT_LIST_TIMEOUT_SECONDS,
    DEFAULT_REMOVE_TIMEOUT_SECONDS,
    STOP_TIMEOUT_MARGIN_SECONDS,
    CliResult,
    DockerCliError,
    DockerCliReclaimer,
    DockerCliTimeoutError,
    DockerCliUnavailableError,
    SubprocessCliRunner,
    buildChildEnvironment,
)

_RUN_TOKEN = "4242-0123456789ab"
_CONTAINER = "lumeflow-op-11111111-22222222"
#: The exact string a Docker 29 daemon returns, captured from the real-daemon
#: test rather than invented here.
_NO_SUCH_CONTAINER_STDERR = (
    f"Error response from daemon: No such container: {_CONTAINER}\n"
)
_DOCKER_PATH = "/usr/bin/docker-for-this-test"


class _RecordingRunner:
    """Records every invocation and replies from a scripted queue.

    Not a `Mock`. A `Mock` answers every attribute, so a call this reclaimer
    should never have made would be recorded as a success and the test would
    pass anyway.

    Two modes, and the difference is load-bearing:

    * `_RecordingRunner()` -- no script. Every call succeeds. For the tests
      whose subject is the argv or the timeout, where the reply is irrelevant.
    * `_RecordingRunner([...])` -- scripted, and **strict**. Exactly those
      replies, in order; a call beyond the end raises. That is what makes "and
      it did not go on to run the remove" a fact the runner enforces rather
      than a `len(calls)` assertion someone can delete.
    """

    def __init__(self, replies: list[CliResult] | None = None) -> None:
        self.calls: list[tuple[tuple[str, ...], float]] = []
        self._strict = replies is not None
        self._replies = list(replies or [])

    def __call__(self, *, argv, timeoutSeconds: float) -> CliResult:
        renderedArgv = tuple(str(item) for item in argv)
        self.calls.append((renderedArgv, float(timeoutSeconds)))
        if not self._replies:
            if self._strict:
                raise AssertionError(
                    "the reclaimer ran a command the script did not allow for: "
                    f"{' '.join(renderedArgv)}"
                )
            return CliResult(argv=renderedArgv, exitCode=0, stdout="", stderr="")
        reply = self._replies.pop(0)
        return CliResult(
            argv=renderedArgv,
            exitCode=reply.exitCode,
            stdout=reply.stdout,
            stderr=reply.stderr,
        )

    def argvs(self) -> list[tuple[str, ...]]:
        return [argv for argv, _ in self.calls]


def _reply(*, exitCode: int = 0, stdout: str = "", stderr: str = "") -> CliResult:
    return CliResult(argv=(), exitCode=exitCode, stdout=stdout, stderr=stderr)


def _buildReclaimer(runner: _RecordingRunner, **kwargs) -> DockerCliReclaimer:
    return DockerCliReclaimer(
        dockerBinaryPath=_DOCKER_PATH,
        runCommand=runner,
        **kwargs,
    )


@contextlib.contextmanager
def _environmentVariable(name: str, value: str):
    """Set one variable for the body and restore whatever was there before."""
    saved = os.environ.get(name)
    os.environ[name] = value
    try:
        yield
    finally:
        if saved is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = saved


@contextlib.contextmanager
def _emptyPath():
    """A PATH on which `shutil.which("docker")` finds nothing.

    The machine running this test may well have Docker installed, and the claim
    under test is about the machine that does not.
    """
    savedPath = os.environ.get("PATH")
    os.environ["PATH"] = ""
    try:
        yield
    finally:
        if savedPath is None:
            os.environ.pop("PATH", None)
        else:
            os.environ["PATH"] = savedPath


class ConstructionTests(unittest.TestCase):
    def test_missingDockerBinaryIsRefusedAtConstruction(self) -> None:
        """Not at signal time, which is where it would otherwise surface.

        A `FileNotFoundError` from `Popen` inside a signal handler has nowhere
        useful to go: the diagnostic is an `os.write` from a dying process and
        the registry has already promised the reclamation.
        """
        with _emptyPath():
            with self.assertRaises(DockerCliUnavailableError) as caught:
                DockerCliReclaimer(runCommand=_RecordingRunner())
        self.assertIn("docker", str(caught.exception))

    def test_buildIfAvailableReturnsNoneWhenThereIsNoDockerCli(self) -> None:
        """The gate. `None` is what makes `LocalExecutor` register nothing."""
        with _emptyPath():
            self.assertIsNone(DockerCliReclaimer.buildIfAvailable())

    def test_buildIfAvailableResolvesAnAbsolutePathWhenDockerIsPresent(self) -> None:
        """Eagerly, at construction: a PATH lookup at signal time is filesystem
        work done in the worst possible place."""
        dockerPath = shutil.which("docker")
        if not dockerPath:
            self.skipTest("no docker CLI on PATH")
        reclaimer = DockerCliReclaimer.buildIfAvailable()
        self.assertIsNotNone(reclaimer)
        self.assertEqual(reclaimer.getDockerBinaryPath(), dockerPath)
        self.assertTrue(os.path.isabs(reclaimer.getDockerBinaryPath()))

    def test_theResolvedBinaryPathIsStoredAndUsedInEveryArgv(self) -> None:
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(runner)
        self.assertEqual(reclaimer.getDockerBinaryPath(), _DOCKER_PATH)
        reclaimer.listOwnedContainers(runToken=_RUN_TOKEN)
        self.assertEqual(runner.argvs()[0][0], _DOCKER_PATH)


class ListOwnedContainersTests(unittest.TestCase):
    def test_listArgvFiltersOnTheManagedByLabelAndIncludesAllContainers(self) -> None:
        """`-a` is the load-bearing flag.

        A stopped-but-not-removed container is exactly what needs reclaiming --
        `auto_remove=False` is why this backend has the problem at all -- and
        the default `docker ps` hides it.
        """
        runner = _RecordingRunner([_reply(stdout=f"{_CONTAINER}\n")])
        reclaimer = _buildReclaimer(runner)
        names = reclaimer.listOwnedContainers(runToken=_RUN_TOKEN)
        self.assertEqual(names, [_CONTAINER])
        self.assertEqual(
            runner.argvs(),
            [
                (
                    _DOCKER_PATH,
                    "ps",
                    "-a",
                    "--filter",
                    f"label={local_launch_spec.LABEL_MANAGED_BY_KEY}={_RUN_TOKEN}",
                    "--format",
                    "{{.Names}}",
                )
            ],
        )

    def test_blankRunTokenIsRefusedBeforeAnyCommandRuns(self) -> None:
        """A blank token must never become a listing.

        `--filter label=key=` is not the scoped question it looks like. Measured
        against Docker 29.7.2 it matches only containers carrying an *empty*
        `lumeflow-managed-by` value -- a set this backend never creates, since
        `buildIdentityLabels` omits the label rather than writing a blank one.
        The listing would come back empty and the sweep would conclude this run
        owns nothing, which is a wrong answer wearing the shape of a right one.

        Both spellings are refused, and refused *before* the subprocess, so
        there is nothing for a daemon to answer. `"   "` is refused by
        `buildLabelFilterTerms`, which strips a value before testing it for
        emptiness -- and it matters that the refusal happens there rather than
        being left to the CLI, because the CLI would not have failed loudly:
        its `--filter` parser trims the whole `key=value` term, so a whitespace
        token would have gone out as the blank form and come back with the
        confidently-empty answer described above.
        """
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(runner)
        for badToken in ("", "   "):
            with self.subTest(runToken=badToken):
                with self.assertRaises(ValueError):
                    reclaimer.listOwnedContainers(runToken=badToken)
        self.assertEqual(runner.calls, [])

    def test_listParsesOneNamePerLineAndDropsBlanks(self) -> None:
        runner = _RecordingRunner(
            [_reply(stdout="alpha\n\n  beta  \n\n")],
        )
        reclaimer = _buildReclaimer(runner)
        self.assertEqual(
            reclaimer.listOwnedContainers(runToken=_RUN_TOKEN),
            ["alpha", "beta"],
        )

    def test_listTakesThePrimaryNameOfACommaJoinedRow(self) -> None:
        """`{{.Names}}` renders link aliases comma-joined, primary first.

        Handing the whole row to `docker rm` would fail on every sweep that met
        one, and a container name can never contain a comma, so the split is
        exact rather than a guess.
        """
        runner = _RecordingRunner([_reply(stdout="primary,alias-one\n")])
        reclaimer = _buildReclaimer(runner)
        self.assertEqual(
            reclaimer.listOwnedContainers(runToken=_RUN_TOKEN),
            ["primary"],
        )

    def test_listRaisesWhenTheCliFails(self) -> None:
        """The sweep tolerates a raise and carries on with what it registered.

        What it must not do is treat a failed listing as "this run owns
        nothing", which would silently disable the discovery half.
        """
        runner = _RecordingRunner(
            [_reply(exitCode=1, stderr="Cannot connect to the Docker daemon\n")],
        )
        reclaimer = _buildReclaimer(runner)
        with self.assertRaises(DockerCliError) as caught:
            reclaimer.listOwnedContainers(runToken=_RUN_TOKEN)
        self.assertEqual(caught.exception.exitCode, 1)
        self.assertIn("Cannot connect", caught.exception.stderr)

    def test_listCarriesItsOwnTimeout(self) -> None:
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(runner, listTimeoutSeconds=1.5)
        reclaimer.listOwnedContainers(runToken=_RUN_TOKEN)
        self.assertEqual(runner.calls[0][1], 1.5)


class StopAndRemoveTests(unittest.TestCase):
    def test_forceRemovesWithoutStoppingFirst(self) -> None:
        """One round trip, not two.

        Force is asked for only when the caller has decided there is no time
        left to wait, and a `stop` with no time to wait spends the grace and
        leaves the container behind.
        """
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(runner)
        reclaimer.stopAndRemoveContainer(
            containerName=_CONTAINER,
            graceSeconds=2.0,
            force=True,
        )
        self.assertEqual(
            runner.argvs(),
            [(_DOCKER_PATH, "rm", "-f", _CONTAINER)],
        )

    def test_gracefulStopsThenRemovesInThatOrder(self) -> None:
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(runner)
        reclaimer.stopAndRemoveContainer(
            containerName=_CONTAINER,
            graceSeconds=2.0,
            force=False,
        )
        self.assertEqual(
            runner.argvs(),
            [
                (_DOCKER_PATH, "stop", "-t", "2", _CONTAINER),
                (_DOCKER_PATH, "rm", _CONTAINER),
            ],
        )

    def test_stopTimeoutIsTheGracePlusItsMargin(self) -> None:
        """The daemon spends the grace; the margin is the round trip around it.

        Sized against the ten-second crash budget, not against the adapter's
        six hundred: a `stop` that has not answered by then means the daemon is
        not answering, and the sweep's remaining seconds belong to the other
        containers.
        """
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(
            runner,
            removeTimeoutSeconds=3.0,
            stopTimeoutMarginSeconds=2.0,
        )
        reclaimer.stopAndRemoveContainer(
            containerName=_CONTAINER,
            graceSeconds=2.0,
            force=False,
        )
        self.assertEqual([timeout for _, timeout in runner.calls], [4.0, 3.0])

    def test_graceRendersAsWholeTruncatedSeconds(self) -> None:
        """`docker stop -t` takes an int, and rounding up borrows time.

        The caller computed the grace as what remains of the budget after the
        force reserve; handing the daemon 3 seconds when the sweep had 2.9 is
        borrowing from the SIGKILL.
        """
        for grace, expected in ((2.9, "2"), (0.4, "0"), (-1.0, "0")):
            with self.subTest(grace=grace):
                runner = _RecordingRunner()
                reclaimer = _buildReclaimer(runner)
                reclaimer.stopAndRemoveContainer(
                    containerName=_CONTAINER,
                    graceSeconds=grace,
                    force=False,
                )
                self.assertEqual(runner.argvs()[0][3], expected)

    def test_absentContainerOnStopIsSuccessAndSkipsTheRemove(self) -> None:
        """Idempotence against a `Destroy` that got there first.

        The stderr is the one Docker 29 actually produces; see the module
        docstring for why that matters.
        """
        runner = _RecordingRunner(
            [_reply(exitCode=1, stderr=_NO_SUCH_CONTAINER_STDERR)],
        )
        reclaimer = _buildReclaimer(runner)
        reclaimer.stopAndRemoveContainer(
            containerName=_CONTAINER,
            graceSeconds=2.0,
            force=False,
        )
        self.assertEqual(
            runner.argvs(),
            [(_DOCKER_PATH, "stop", "-t", "2", _CONTAINER)],
        )

    def test_absentContainerOnRemoveIsSuccess(self) -> None:
        """The window where the container exits and is reaped between the two."""
        runner = _RecordingRunner(
            [
                _reply(exitCode=0, stdout=f"{_CONTAINER}\n"),
                _reply(exitCode=1, stderr=_NO_SUCH_CONTAINER_STDERR),
            ],
        )
        reclaimer = _buildReclaimer(runner)
        reclaimer.stopAndRemoveContainer(
            containerName=_CONTAINER,
            graceSeconds=2.0,
            force=False,
        )
        self.assertEqual(len(runner.calls), 2)

    def test_absentContainerOnForcedRemoveIsSuccess(self) -> None:
        runner = _RecordingRunner(
            [_reply(exitCode=1, stderr=_NO_SUCH_CONTAINER_STDERR)],
        )
        reclaimer = _buildReclaimer(runner)
        reclaimer.stopAndRemoveContainer(
            containerName=_CONTAINER,
            graceSeconds=0.0,
            force=True,
        )
        self.assertEqual(runner.argvs(), [(_DOCKER_PATH, "rm", "-f", _CONTAINER)])

    def test_stopFailingForAnyOtherReasonRaisesAndDoesNotRemove(self) -> None:
        """And does not silently escalate to `rm -f`.

        Force is the caller's decision, taken from a budget this object cannot
        see. Escalating here would turn a graceful teardown into a kill at the
        one moment the caller had judged there was time to avoid one.
        """
        runner = _RecordingRunner(
            [_reply(exitCode=1, stderr="Error response from daemon: permission denied\n")],
        )
        reclaimer = _buildReclaimer(runner)
        with self.assertRaises(DockerCliError):
            reclaimer.stopAndRemoveContainer(
                containerName=_CONTAINER,
                graceSeconds=2.0,
                force=False,
            )
        self.assertEqual(len(runner.calls), 1)

    def test_removeFailingForAnyOtherReasonRaises(self) -> None:
        runner = _RecordingRunner(
            [
                _reply(exitCode=0),
                _reply(
                    exitCode=1,
                    stderr="Error response from daemon: removal already in progress\n",
                ),
            ],
        )
        reclaimer = _buildReclaimer(runner)
        with self.assertRaises(DockerCliError):
            reclaimer.stopAndRemoveContainer(
                containerName=_CONTAINER,
                graceSeconds=2.0,
                force=False,
            )

    def test_blankContainerNameIsRefusedBeforeAnyCommandRuns(self) -> None:
        runner = _RecordingRunner()
        reclaimer = _buildReclaimer(runner)
        with self.assertRaises(ValueError):
            reclaimer.stopAndRemoveContainer(
                containerName="  ",
                graceSeconds=2.0,
                force=True,
            )
        self.assertEqual(runner.calls, [])


class TimeoutSizingTests(unittest.TestCase):
    """The defaults, against the budget that is this PR's entire rationale.

    Every other timeout test injects its own values, so all three defaults could
    be set to the adapter's 600 seconds -- the exact number this module exists
    to refuse -- and the whole suite would stay green. These assertions are what
    make the sizing a fact rather than a comment.
    """

    def test_everyDefaultTimeoutIsSmallerThanTheWholeCrashBudget(self) -> None:
        """A single call that can outlast the sweep defeats the sweep.

        The budget is ten seconds against bazel's fifteen-second
        SIGTERM-to-SIGKILL window. One `docker` invocation allowed to run longer
        than the entire budget means the SIGKILL lands mid-call and nothing
        after it in the sweep runs at all.
        """
        budget = local_cleanup.CRASH_RECLAIM_BUDGET_SECONDS
        for name, value in (
            ("DEFAULT_LIST_TIMEOUT_SECONDS", DEFAULT_LIST_TIMEOUT_SECONDS),
            ("DEFAULT_REMOVE_TIMEOUT_SECONDS", DEFAULT_REMOVE_TIMEOUT_SECONDS),
            ("STOP_TIMEOUT_MARGIN_SECONDS", STOP_TIMEOUT_MARGIN_SECONDS),
        ):
            with self.subTest(constant=name):
                self.assertGreater(value, 0.0)
                self.assertLess(value, budget)

    def test_discoveryPlusOneGracefulReclaimFitsInTheBudget(self) -> None:
        """The worst case the sweep can actually reach, in one arithmetic line.

        `reclaimAllBlocking` lists once and then, per container, runs a `stop`
        bounded by the grace plus the margin followed by a `rm`. If those three
        do not fit inside the budget then even the single-container case -- the
        ordinary shape of a local run -- is guaranteed to be cut short.

        Sized against `local_cleanup`'s constants rather than against literals,
        so shrinking the budget over there fails here instead of silently
        turning these into overruns.
        """
        worstOneContainer = (
            local_cleanup.CRASH_CONTAINER_STOP_GRACE_SECONDS
            + STOP_TIMEOUT_MARGIN_SECONDS
            + DEFAULT_REMOVE_TIMEOUT_SECONDS
        )
        self.assertLessEqual(
            DEFAULT_LIST_TIMEOUT_SECONDS + worstOneContainer,
            local_cleanup.CRASH_RECLAIM_BUDGET_SECONDS,
        )


class SubprocessRunnerTests(unittest.TestCase):
    """The one thing no fake can say: an overrunning child really dies."""

    def test_runnerReturnsExitCodeStdoutAndStderr(self) -> None:
        runner = SubprocessCliRunner()
        result = runner(
            argv=[
                sys.executable,
                "-c",
                "import sys; sys.stdout.write('out'); sys.stderr.write('err');"
                " sys.exit(3)",
            ],
            timeoutSeconds=30.0,
        )
        self.assertEqual(result.exitCode, 3)
        self.assertEqual(result.stdout, "out")
        self.assertEqual(result.stderr, "err")

    def test_aChildThatOverrunsItsTimeoutIsKilledAndReaped(self) -> None:
        """Killed, not left.

        A `docker stop` abandoned behind a killed harness would be a new leak
        invented by the leak fixer. The child ignores SIGTERM so that only a
        SIGKILL can end it, and the pid is checked after the call because
        "raised a timeout" and "cleaned up the child" are different claims.
        """
        runner = SubprocessCliRunner()
        with self.assertRaises(DockerCliTimeoutError) as caught:
            runner(
                argv=[
                    sys.executable,
                    "-c",
                    "import signal, time;"
                    " signal.signal(signal.SIGTERM, signal.SIG_IGN);"
                    " time.sleep(120)",
                ],
                timeoutSeconds=0.3,
            )
        self.assertIn("was killed", str(caught.exception))
        pid = runner.lastProcessId
        self.assertGreater(pid, 0)
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_theChildStaysInThisProcessGroup(self) -> None:
        """`start_new_session` is deliberately not passed.

        The children stay in our group so that bazel's group SIGKILL at the end
        of the grace window reaches them too if the sweep is still running. This
        is the same argument `_async_startSidecar` makes at its own `Popen`.
        """
        runner = SubprocessCliRunner()
        result = runner(
            argv=[sys.executable, "-c", "import os; print(os.getpgrp())"],
            timeoutSeconds=30.0,
        )
        self.assertEqual(result.stdout.strip(), str(os.getpgrp()))

    def test_theChildInheritsDockerHost(self) -> None:
        """Which is how `DOCKER_HOST` reaches the CLI.

        No forwarding code exists for it, and none should: the CLI reads the
        variable natively, and it is one of the three the SDK's
        `kwargs_from_env` reads too, so on this variable the two paths agree by
        construction.
        """
        with _environmentVariable("DOCKER_HOST", "tcp://198.51.100.7:2375"):
            result = SubprocessCliRunner()(
                argv=[
                    sys.executable,
                    "-c",
                    "import os; print(os.environ.get('DOCKER_HOST', '<unset>'))",
                ],
                timeoutSeconds=30.0,
            )
        self.assertEqual(result.stdout.strip(), "tcp://198.51.100.7:2375")

    def test_theChildDoesNotInheritDockerContext(self) -> None:
        """The one variable that must not reach the CLI, and it is not tidiness.

        `docker.from_env()` -- which is how the adapter that *created* the
        containers built its client -- does not read `DOCKER_CONTEXT` at all. A
        CLI that did would address a different daemon: `stop` and `rm` would
        come back `No such container`, `_containerIsAbsent` would read that as
        success, and the sweep would report every container reclaimed while all
        of them were still running on the daemon that actually has them.

        Removing it makes the CLI resolve the way the SDK does. Asserted on the
        real child's environment rather than on `buildChildEnvironment`'s return
        value, because the claim is about what `Popen` was handed.
        """
        with _environmentVariable("DOCKER_CONTEXT", "some-other-daemon"):
            result = SubprocessCliRunner()(
                argv=[
                    sys.executable,
                    "-c",
                    "import os; print(os.environ.get('DOCKER_CONTEXT', '<unset>'))",
                ],
                timeoutSeconds=30.0,
            )
            self.assertEqual(
                os.environ.get("DOCKER_CONTEXT"),
                "some-other-daemon",
                msg="this process's own environment must not be mutated",
            )
        self.assertEqual(result.stdout.strip(), "<unset>")

    def test_buildChildEnvironmentDropsOnlyDockerContext(self) -> None:
        """Everything else survives -- credentials, TLS, PATH, the lot."""
        base = {
            "DOCKER_CONTEXT": "some-other-daemon",
            "DOCKER_HOST": "tcp://198.51.100.7:2375",
            "DOCKER_TLS_VERIFY": "1",
            "DOCKER_CERT_PATH": "/certs",
            "PATH": "/usr/bin",
        }
        self.assertEqual(
            buildChildEnvironment(base),
            {
                "DOCKER_HOST": "tcp://198.51.100.7:2375",
                "DOCKER_TLS_VERIFY": "1",
                "DOCKER_CERT_PATH": "/certs",
                "PATH": "/usr/bin",
            },
        )


if __name__ == "__main__":
    unittest.main()
