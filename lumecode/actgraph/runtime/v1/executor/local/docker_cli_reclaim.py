"""The crash sweep's Docker backend: the `docker` CLI, shelled out to.

`local_cleanup.BlockingReclaimApi` needs *synchronous* Docker calls, because a
signal handler runs between bytecodes in the main thread and has no running event
loop to schedule a coroutine on. `DockerClientAdapter` implements only the async
`DockerApi`, so before this module a run over a real daemon registered nothing
and installed no hooks -- every container a crashed harness had created was left
on the daemon forever.

Why a subprocess and not a synchronous half of the adapter
----------------------------------------------------------
This was the decision, and it is not a stylistic one:

* The adapter holds **one** `docker.from_env(timeout=600)` client driven by a
  four-thread pool. It is `requests`-backed, so it also holds a bounded
  connection pool, and its 600-second timeout is sized for a cold pull of a
  multi-gigabyte operator image.
* The crash budget is `CRASH_RECLAIM_BUDGET_SECONDS` -- ten seconds, total, for
  every container.
* The scenario that produces a sweep is usually a wedged or slow daemon, which
  is precisely the scenario in which all four pool threads are parked on
  in-flight calls *holding those connections*. A sweep sharing that client would
  block waiting for a free connection for up to 600 seconds, inside a process
  bazel is going to SIGKILL in 15. It would stall at exactly the moment it is
  needed.

A subprocess shares no Python-level state with the wedged path: no client, no
connection pool, no lock, no thread. It gets its own connection to the daemon and
its own timeout, and if it overruns it is killed rather than waited on.

On running `subprocess` from a signal handler
---------------------------------------------
This is legitimate, and the reason is worth stating once rather than hedging.
Python does not run signal handlers in the C signal-delivery context: the C
handler sets a flag, and the interpreter calls the Python handler later, from the
main thread, at an ordinary bytecode boundary. So the C-level async-signal-safety
rules -- the ones that forbid `malloc` in a handler -- do not apply to what this
module does; a Python handler is ordinary Python code running with the main
thread's stack beneath it. CPython's own `_posixsubprocess.fork_exec` calls only
async-signal-safe functions between the fork and the exec, so the child side is
safe as well.

What is *not* eliminated is the one hazard the whole crash path already lives
with: the interrupted frame may hold a lock this code would need. That is why
this module takes no lock of its own -- and why it emits nothing. There is no
logger here and no `LOG` at module scope: a `logging` call from a handler that
interrupted `logging` deadlocks against a lock the same thread already holds.
Failures are *raised*, and `local_cleanup` writes the one diagnostic through
`writeStderrDiagnostic`, which is an `os.write(2, ...)`. See that function's
docstring for why that is the only safe emitter on this path.

Everything the daemon is asked to do is bounded
-----------------------------------------------
`shutil.which` runs **once, at construction**, and the absolute path is stored.
Two reasons, both load-bearing: a machine with no `docker` on PATH must make the
gate answer "this backend cannot reclaim" *before* anything promises reclamation,
rather than surfacing as a `FileNotFoundError` raised inside a signal handler;
and a PATH lookup at signal time is filesystem work done in the worst possible
place. Every `subprocess` call then carries its own timeout, sized against the
ten-second crash budget rather than against the adapter's six hundred.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from typing import Callable, Mapping, Sequence

from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    buildLabelFilterTerms,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LABEL_MANAGED_BY_KEY,
)

#: The CLI this backend shells out to. Resolved through `shutil.which` at
#: construction; never invoked by bare name, so nothing on the signal path
#: depends on `PATH` still being what it was.
DOCKER_BINARY_NAME = "docker"

#: `docker ps` is a single cheap round trip to the daemon. Three seconds is
#: generous for a healthy one and short enough that a wedged one still leaves
#: most of `CRASH_RECLAIM_BUDGET_SECONDS` for the containers themselves --
#: discovery runs before any of them are touched, so every second spent here is
#: a second not spent removing anything.
DEFAULT_LIST_TIMEOUT_SECONDS = 3.0

#: Added to the caller's `graceSeconds` to size the `docker stop` timeout. The
#: grace is time the *daemon* spends waiting for the container; this margin is
#: the round trip around it. It is not a second grace period: exceeding
#: `graceSeconds + this` means the daemon is not answering, and the right
#: response is to kill the child and report the container unreclaimed.
STOP_TIMEOUT_MARGIN_SECONDS = 2.0

#: `docker rm` on a stopped container is a metadata delete; `docker rm -f` on a
#: running one is a SIGKILL and a wait for the kernel to reap it. Three seconds
#: covers both against a responsive daemon.
DEFAULT_REMOVE_TIMEOUT_SECONDS = 3.0

#: Docker's stop timeout flag takes whole seconds. `-t` rather than `--timeout`
#: or `--time`: `--time` is deprecated as of Docker 29 and `--timeout` did not
#: always exist, while the `-t` short form has been accepted by every version
#: that has the flag at all.
_STOP_TIMEOUT_FLAG = "-t"

#: What the daemon says when the container is not there. Matched
#: case-insensitively against stderr, alongside a non-zero exit code, and it is
#: the *only* stderr this module interprets -- see `_containerIsAbsent`.
#:
#: `docker rm -f` of an absent container exits 0 and says nothing at all, so this
#: marker is reached only by the graceful path's `stop` and `rm`. Both spellings
#: the CLI has used ("Error response from daemon: No such container: x" from the
#: daemon, "Error: No such container: x" from the client) contain it.
_NO_SUCH_CONTAINER_MARKER = "no such container"


class DockerCliUnavailableError(RuntimeError):
    """There is no `docker` executable on `PATH`.

    Raised by `DockerCliReclaimer.__init__`, so that a constructed reclaimer
    always has a resolved absolute path and can never fail this way later. The
    gate for callers that would rather ask than catch is
    `DockerCliReclaimer.buildIfAvailable`, which returns `None` instead -- and
    `None` is what `LocalExecutor` wants, because a backend that cannot reclaim
    must register nothing rather than promise a reclamation it cannot perform.
    """


class DockerCliError(RuntimeError):
    """A `docker` invocation failed.

    Carries the argv, exit code and stderr structurally rather than only in the
    message, because the sweep's diagnostic is a single `os.write` to a dying
    process's stderr and there is no second chance to ask.
    """

    def __init__(
        self,
        *,
        argv: Sequence[str],
        exitCode: int,
        stderr: str,
        message: str = "",
    ) -> None:
        self.argv = list(argv)
        self.exitCode = int(exitCode)
        self.stderr = stderr
        summary = message or (
            f"`{' '.join(self.argv)}` exited {self.exitCode}: {stderr.strip()!r}"
        )
        super().__init__(summary)


class DockerCliTimeoutError(DockerCliError):
    """A `docker` invocation overran its timeout and its child was killed.

    A distinct type because it is the failure the per-call timeouts exist to
    produce: it means the daemon is not answering, not that the operation was
    refused. Either way the container is reported unreclaimed, but only one of
    the two is worth looking at the daemon over.
    """


@dataclass(frozen=True)
class CliResult:
    """One finished `docker` invocation."""

    argv: tuple[str, ...]
    exitCode: int
    stdout: str
    stderr: str


def buildChildEnvironment(
    baseEnvironment: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """This process's environment, minus `DOCKER_CONTEXT`.

    The one variable that has to go, and the reason is a silent data-loss bug
    rather than tidiness.

    The reclaimer's job is to talk to the daemon **the adapter created the
    containers on** -- which is not necessarily the daemon the user's shell
    prefers. Those two are chosen by different rules:

    * The SDK's `kwargs_from_env`, which is what `docker.from_env()` calls,
      reads `DOCKER_HOST`, `DOCKER_CERT_PATH` and `DOCKER_TLS_VERIFY`. It does
      **not** read `DOCKER_CONTEXT`; with one set to a name that does not even
      exist it still connects to the default socket.
    * The CLI reads `DOCKER_CONTEXT` first, and a context can point anywhere --
      rootless, colima, a remote host. With `DOCKER_CONTEXT=made-up` the CLI
      refuses to start at all: `unable to resolve docker endpoint`.

    So on any machine with a context set, the adapter creates containers on
    daemon A while an inherited-environment CLI would address daemon B. The
    failure is not loud. `docker stop`/`docker rm` against the wrong daemon
    answer `No such container`, `_containerIsAbsent` reads that as success, and
    the sweep reports every container reclaimed while all of them are still
    running on daemon A -- the precise outcome `local_cleanup`'s module
    docstring says this design exists to prevent.

    Removing the variable makes the CLI resolve exactly the way the SDK does:
    `DOCKER_HOST` when it is set, the default socket otherwise. If a context
    points somewhere else, the SDK ignored it when creating, so the reclaimer
    ignores it when removing.

    Translating the SDK's own `base_url` into a `--host` argument was the other
    option and is worse: `docker.from_env()` reports `http+docker://localhost`
    for a plain unix socket, which is not a host string the CLI accepts, and
    every transport the SDK supports would need its own special case.
    """
    environment = dict(os.environ if baseEnvironment is None else baseEnvironment)
    environment.pop("DOCKER_CONTEXT", None)
    return environment


class SubprocessCliRunner:
    """Runs one `docker` command, and kills it if it overruns.

    `subprocess.Popen` plus `communicate(timeout=...)` rather than
    `subprocess.run`, for one reason: the pid. `run` does kill an overrunning
    child, but it does not expose which one, and "a timed-out child is killed,
    not left" is a claim a test has to be able to check rather than take on
    faith from the standard library. `lastProcessId` is that seam, and it is
    also the only thing a stderr diagnostic could name if a kill ever failed.

    `start_new_session` is deliberately **not** passed. The children stay in this
    process's group on purpose, so that bazel's group SIGKILL at the end of the
    grace window reaches them too if the sweep is still running. Leaving a
    detached `docker stop` behind a killed harness would be a new leak invented
    by the leak fixer. This is the same argument `_async_startSidecar` makes at
    its own `Popen`; the two sites agree.

    The environment is inherited with **one** variable removed; see
    `buildChildEnvironment`.
    """

    def __init__(self) -> None:
        #: The pid of the most recent child, or 0 before the first call.
        self.lastProcessId = 0

    def __call__(self, *, argv: Sequence[str], timeoutSeconds: float) -> CliResult:
        renderedArgv = tuple(str(item) for item in argv)
        process = subprocess.Popen(  # noqa: S603 - argv is built here, never a shell
            renderedArgv,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            env=buildChildEnvironment(),
        )
        self.lastProcessId = int(process.pid)
        try:
            stdoutBytes, stderrBytes = process.communicate(timeout=timeoutSeconds)
        except subprocess.TimeoutExpired:
            process.kill()
            # Reaps it. Without this the killed child stays a zombie for the
            # life of the interpreter, which on this path is short but is
            # exactly long enough for a second sweep to see it.
            process.communicate()
            raise DockerCliTimeoutError(
                argv=renderedArgv,
                exitCode=-1,
                stderr="",
                message=(
                    f"`{' '.join(renderedArgv)}` did not finish within "
                    f"{timeoutSeconds:.1f}s; the child was killed"
                ),
            ) from None
        return CliResult(
            argv=renderedArgv,
            exitCode=int(process.returncode),
            stdout=_decode(stdoutBytes),
            stderr=_decode(stderrBytes),
        )


def _decode(raw: bytes | None) -> str:
    return (raw or b"").decode("utf-8", errors="replace")


def _containerIsAbsent(result: CliResult) -> bool:
    """True when this invocation failed only because the container is gone.

    Absence is success on both `stop` and `rm`: the sweep is idempotent against
    a `Destroy` that got there first, and against a second sweep. The exit code
    alone cannot say so -- `docker stop` and `docker rm` both exit 1 for every
    failure -- so the stderr text is read as well. This is the only place in the
    module that interprets Docker's prose, and the real-daemon test pins the
    string it matches.
    """
    if result.exitCode == 0:
        return False
    return _NO_SUCH_CONTAINER_MARKER in result.stderr.lower()


class DockerCliReclaimer:
    """`local_cleanup.BlockingReclaimApi` over the `docker` CLI.

    Constructed eagerly with a resolved absolute binary path; see the module
    docstring for why the resolution is not deferred to the signal path, and
    `DockerCliUnavailableError` for what happens when there is nothing to
    resolve.

    Holds no daemon connection, no thread and no lock. Every method is one or
    two `subprocess` calls and is safe to invoke from a signal handler, from
    `atexit`, or from an ordinary test.
    """

    def __init__(
        self,
        *,
        dockerBinaryPath: str = "",
        runCommand: Callable[..., CliResult] | None = None,
        listTimeoutSeconds: float = DEFAULT_LIST_TIMEOUT_SECONDS,
        removeTimeoutSeconds: float = DEFAULT_REMOVE_TIMEOUT_SECONDS,
        stopTimeoutMarginSeconds: float = STOP_TIMEOUT_MARGIN_SECONDS,
    ) -> None:
        """Resolve `docker` now, so nothing has to resolve it later.

        Args:
            dockerBinaryPath: An explicit path, for a test or an unusual
                install. Empty means `shutil.which(DOCKER_BINARY_NAME)`.
            runCommand: The command runner, injected so a unit test can pin
                argv without a daemon. Defaults to `SubprocessCliRunner`.

        Raises:
            DockerCliUnavailableError: when no `docker` executable is found.
        """
        resolved = (dockerBinaryPath or "").strip()
        if not resolved:
            resolved = shutil.which(DOCKER_BINARY_NAME) or ""
        if not resolved:
            raise DockerCliUnavailableError(
                f"no `{DOCKER_BINARY_NAME}` executable was found on PATH, so the "
                "local backend cannot reclaim containers on a crash. Install the "
                "Docker CLI, or accept that a harness killed mid-run will leave "
                "its operator containers on the daemon."
            )
        self._dockerBinaryPath = resolved
        self._runCommand = runCommand if runCommand is not None else SubprocessCliRunner()
        self._listTimeoutSeconds = float(listTimeoutSeconds)
        self._removeTimeoutSeconds = float(removeTimeoutSeconds)
        self._stopTimeoutMarginSeconds = float(stopTimeoutMarginSeconds)

    @classmethod
    def buildIfAvailable(
        cls,
        *,
        dockerBinaryPath: str = "",
        runCommand: Callable[..., CliResult] | None = None,
    ) -> "DockerCliReclaimer | None":
        """The reclaimer, or `None` when this machine has no `docker` CLI.

        The gate. `LocalExecutorController` calls this rather than the
        constructor because a missing CLI is a legitimate state of a machine --
        a daemon reachable only over `DOCKER_HOST` with no client installed is
        unusual but not broken -- and the honest response is to register
        nothing, not to fail the harness at startup over a crash that has not
        happened.
        """
        try:
            return cls(dockerBinaryPath=dockerBinaryPath, runCommand=runCommand)
        except DockerCliUnavailableError:
            return None

    def getDockerBinaryPath(self) -> str:
        return self._dockerBinaryPath

    # ------------------------------------------------ BlockingReclaimApi

    def listOwnedContainers(self, *, runToken: str) -> list[str]:
        """Container names carrying `runToken` in `lumeflow-managed-by`.

        `-a` is not optional. A stopped-but-not-removed container is exactly
        what needs reclaiming -- `auto_remove=False` is why the backend has this
        problem at all -- and the default `docker ps` shows only running ones,
        so without `-a` the sweep would list nothing in the most common case.

        The filter terms come from `buildLabelFilterTerms`, the same renderer
        the async listing uses, which is what makes the blank-token refusal a
        property of the operation rather than of one backend's spelling of it.

        A blank token would render `--filter label=lumeflow-managed-by=`. On the
        daemon this was measured against (29.7.2) that matches only containers
        whose `lumeflow-managed-by` value is the *empty string* -- of which this
        backend creates none, because `buildIdentityLabels` omits the label
        entirely rather than writing a blank value. So the listing would come
        back empty and the sweep would silently conclude this run owns nothing,
        having asked a question it could not answer. That is the failure being
        refused here: not an over-broad listing, but a confidently empty one.

        Raises:
            ValueError: when `runToken` is blank or is only whitespace.
            DockerCliError: when the CLI fails or does not answer in time. The
                sweep tolerates this; it logs the backend and carries on with
                the instances it has registered.
        """
        # Stripped before the guard sees it, which is belt-and-braces rather
        # than the load-bearing step: `buildLabelFilterTerms` strips and refuses
        # a whitespace-only value itself, so `"   "` reaches the same refusal as
        # `""` with or without this call. It stays because this is the spelling
        # that must reach the daemon, and one more reader of `runToken` should
        # not have to go and check that the renderer normalizes.
        #
        # Worth being exact about *whose* trimming is in play here, because the
        # two paths differ. The `docker` CLI runs `TrimSpace` over the whole
        # `key=value` term before it builds the request, so at this call site
        # `label=lumeflow-managed-by=   ` would collapse to the blank form --
        # and `label=lumeflow-managed-by= TOKEN ` finds nothing at all, since
        # the trim takes the term's outer whitespace and leaves the value's.
        # The daemon behind the SDK does not trim; it matches byte for byte.
        # Neither behaviour is relied on: the renderer's refusal is what makes
        # a blank token an error instead of a listing, on both paths.
        normalizedToken = (runToken or "").strip()
        filterTerms = buildLabelFilterTerms({LABEL_MANAGED_BY_KEY: normalizedToken})
        argv = [self._dockerBinaryPath, "ps", "-a"]
        for term in filterTerms:
            argv.extend(("--filter", f"label={term}"))
        argv.extend(("--format", "{{.Names}}"))
        result = self._runCommand(argv=argv, timeoutSeconds=self._listTimeoutSeconds)
        if result.exitCode != 0:
            raise DockerCliError(
                argv=result.argv,
                exitCode=result.exitCode,
                stderr=result.stderr,
            )
        return _parseContainerNames(result.stdout)

    def stopAndRemoveContainer(
        self,
        *,
        containerName: str,
        graceSeconds: float,
        force: bool,
    ) -> None:
        """Stop the container and remove it, blocking until both are done.

        `force=True` is `docker rm -f` and nothing else: one round trip, a
        SIGKILL, and the removal. There is deliberately no `stop` in front of
        it, because the caller only asks for force when it has decided there is
        no time left to wait -- and a stop with no time to wait spends the grace
        and leaves the container behind, which is the worst of both.

        Otherwise it is `docker stop -t <grace>` followed by `docker rm`.

        An absent container is success on both commands; see
        `_containerIsAbsent`. A `stop` that fails for any *other* reason raises
        without attempting the removal, and does not quietly escalate to
        `rm -f`: force is the caller's decision, made from a budget this object
        cannot see, and taking it away here would turn a graceful teardown into
        a kill at a moment the caller had judged there was time to avoid one.
        The sweep enumerates the container it could not reclaim, which is what
        makes the leak greppable.

        Raises:
            ValueError: when `containerName` is blank.
            DockerCliError: when the CLI fails for any reason but absence.
        """
        normalizedName = (containerName or "").strip()
        if not normalizedName:
            raise ValueError("containerName must be provided.")
        if force:
            self._runRemove(containerName=normalizedName, force=True)
            return
        stopResult = self._runCommand(
            argv=[
                self._dockerBinaryPath,
                "stop",
                _STOP_TIMEOUT_FLAG,
                str(_renderStopTimeout(graceSeconds)),
                normalizedName,
            ],
            timeoutSeconds=max(float(graceSeconds), 0.0)
            + self._stopTimeoutMarginSeconds,
        )
        if stopResult.exitCode != 0:
            if _containerIsAbsent(stopResult):
                # Already gone. There is nothing left to remove, and asking
                # would only produce the same answer one round trip later --
                # round trips being the thing the budget is spent on.
                return
            raise DockerCliError(
                argv=stopResult.argv,
                exitCode=stopResult.exitCode,
                stderr=stopResult.stderr,
            )
        self._runRemove(containerName=normalizedName, force=False)

    def _runRemove(self, *, containerName: str, force: bool) -> None:
        argv = [self._dockerBinaryPath, "rm"]
        if force:
            argv.append("-f")
        argv.append(containerName)
        result = self._runCommand(
            argv=argv,
            timeoutSeconds=self._removeTimeoutSeconds,
        )
        if result.exitCode == 0 or _containerIsAbsent(result):
            return
        raise DockerCliError(
            argv=result.argv,
            exitCode=result.exitCode,
            stderr=result.stderr,
        )


def _renderStopTimeout(graceSeconds: float) -> int:
    """`docker stop -t` takes whole seconds; the crash grace is a float.

    Truncated rather than rounded, and floored at zero. The caller computed the
    grace as "what is left of the budget after the force reserve", so rounding
    *up* would hand the daemon time the sweep does not have; a stop that
    overruns is a container the SIGKILL arrives on top of.
    """
    return max(0, int(float(graceSeconds)))


def _parseContainerNames(stdout: str) -> list[str]:
    """One name per line, blank lines dropped.

    A container with link aliases renders `{{.Names}}` as a comma-joined list
    with the primary name first. Nothing this backend creates has aliases, but
    a name is never allowed to contain a comma, so taking the first field is
    exact rather than a guess -- and handing `docker rm` a string with a comma
    in it would fail on every sweep that met one.
    """
    names: list[str] = []
    for line in stdout.splitlines():
        candidate = line.strip().split(",")[0].strip()
        if candidate:
            names.append(candidate)
    return names
