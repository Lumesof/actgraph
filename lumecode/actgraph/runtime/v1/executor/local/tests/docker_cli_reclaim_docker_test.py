"""`DockerCliReclaimer` against a real Docker daemon. `--test_tag_filters=docker`.

Four claims live here, and no fake can make any of them, because each one is a
statement about what the `docker` CLI and the daemon actually do:

1. **`-a` is required.** A container that has exited but not been removed is the
   whole reason this backend leaks, and the default `docker ps` does not show
   it. A fake that returned it either way would prove nothing about the flag.
2. **The label filter is scoped to one run token.** A container of this same
   backend, from a different run, must not appear. This is the deletion the
   whole design forbids, and the only honest way to demonstrate it is to put a
   second, genuinely-labelled container on the daemon and watch it not be
   returned.
3. **An absent container is success.** Both spellings -- graceful and forced --
   have to be idempotent against a `Destroy` that got there first.
4. **The exact stderr the unit tests hand their fake is the stderr the daemon
   produces.** `docker_cli_reclaim_test.py` scripts a runner with
   `"Error response from daemon: No such container: ..."` and exit code 1; if
   the daemon ever said something else, every one of those tests would still
   pass while the sweep treated a real absent container as a hard failure. The
   assertion at the bottom of this file is what stops that.

Marked `manual`: it needs a daemon and a network to pull busybox from. Every
container it creates carries `_OWNER_LABEL` and is force-removed in a cleanup
registered before it is created, so a failure mid-test still leaves the daemon
as it was found.
"""

from __future__ import annotations

import os
import subprocess
import unittest
import uuid

from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import ciSlotLabelArgs
from lumecode.actgraph.runtime.v1.executor.local.docker_cli_reclaim import (
    CliResult,
    DockerCliReclaimer,
    _containerIsAbsent,
    _STOP_TIMEOUT_FLAG,
)

#: Small, always available, and it runs a shell -- the container only has to
#: exist and stay up long enough to be stopped.
_PROBE_IMAGE = "busybox:1.36"

#: On every container this file creates, so a stray one is greppable and a human
#: can tell it from an operator container at a glance.
_OWNER_LABEL = "lumeflow-docker-cli-reclaim-test"

_MANAGED_BY = local_launch_spec.LABEL_MANAGED_BY_KEY

# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0


def _runDocker(
    *args: str, timeoutSeconds: float = 120.0
) -> subprocess.CompletedProcess:
    """The test's own hand on the CLI, separate from the object under test.

    Deliberately not `DockerCliReclaimer`: a test that both acted and verified
    through the same object would be asking it to confirm its own report.
    """
    return subprocess.run(  # noqa: S603 - argv is built here, never a shell
        ["docker", *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        stdin=subprocess.DEVNULL,
        timeout=timeoutSeconds,
        check=False,
    )


class DockerCliReclaimerDaemonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        version = _runDocker("version", "--format", "{{.Server.Version}}")
        if version.returncode != 0:
            raise unittest.SkipTest(
                f"no reachable Docker daemon: {version.stderr.decode(errors='replace')}"
            )
        pull = _runDocker(
            "pull", _PROBE_IMAGE, timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS
        )
        if pull.returncode != 0:
            raise unittest.SkipTest(
                f"could not pull {_PROBE_IMAGE}: "
                f"{pull.stderr.decode(errors='replace')}"
            )

    def setUp(self) -> None:
        self.runToken = f"pr23b-{uuid.uuid4().hex[:12]}"
        self.otherRunToken = f"pr23b-other-{uuid.uuid4().hex[:12]}"
        self.reclaimer = DockerCliReclaimer()

    def _uniqueName(self, suffix: str) -> str:
        return f"lf-cli-reclaim-{uuid.uuid4().hex[:10]}-{suffix}"

    def _createContainer(self, *, runToken: str, suffix: str, start: bool) -> str:
        """Create (and optionally start) a labelled busybox, cleaned up always.

        The cleanup is registered *before* the create, so a create that lands and
        then fails its own assertion still gets removed.
        """
        name = self._uniqueName(suffix)
        self.addCleanup(lambda: _runDocker("rm", "-f", "-v", name))
        result = _runDocker(
            "create",
            "--name",
            name,
            "--label",
            f"{_MANAGED_BY}={runToken}",
            "--label",
            f"app={_OWNER_LABEL}",
            *ciSlotLabelArgs(),
            _PROBE_IMAGE,
            "sh",
            "-c",
            "sleep 600",
        )
        self.assertEqual(
            result.returncode,
            0,
            msg=result.stderr.decode(errors="replace"),
        )
        if start:
            started = _runDocker("start", name)
            self.assertEqual(
                started.returncode,
                0,
                msg=started.stderr.decode(errors="replace"),
            )
        return name

    def _containerExists(self, name: str) -> bool:
        result = _runDocker(
            "ps",
            "-a",
            "--filter",
            f"name=^{name}$",
            "--format",
            "{{.Names}}",
        )
        self.assertEqual(result.returncode, 0)
        return name in result.stdout.decode(errors="replace").split()

    # ------------------------------------------------------------- listing

    def test_listOwnedContainersReturnsThisRunsContainerAndNotAnothers(self) -> None:
        """Scoped by the run token, against a real container of another run.

        Not an unrelated postgres: everything about the second container matches
        except the token, so a filter that lost the token would return it -- and
        that return is how a stacked CI job's live operator gets deleted.
        """
        mine = self._createContainer(runToken=self.runToken, suffix="mine", start=True)
        theirs = self._createContainer(
            runToken=self.otherRunToken,
            suffix="theirs",
            start=True,
        )
        listed = self.reclaimer.listOwnedContainers(runToken=self.runToken)
        self.assertIn(mine, listed)
        self.assertNotIn(theirs, listed)
        # And symmetrically, so that "returns nothing at all" cannot pass.
        self.assertEqual(
            self.reclaimer.listOwnedContainers(runToken=self.otherRunToken),
            [theirs],
        )

    def test_listOwnedContainersIncludesAContainerThatHasExited(self) -> None:
        """The `-a` claim, and the reason the sweep exists.

        `auto_remove=False` means a crashed operator leaves an `Exited (1)`
        container on the daemon. Without `-a` the sweep enumerates nothing and
        the leak it was written to fix is invisible to it.
        """
        stopped = self._createContainer(
            runToken=self.runToken,
            suffix="exited",
            start=True,
        )
        forced = _runDocker("kill", stopped)
        self.assertEqual(
            forced.returncode,
            0,
            msg=forced.stderr.decode(errors="replace"),
        )
        running = _runDocker(
            "ps",
            "--filter",
            f"label={_MANAGED_BY}={self.runToken}",
            "--format",
            "{{.Names}}",
        )
        self.assertNotIn(
            stopped,
            running.stdout.decode(errors="replace").split(),
            msg="the container must be stopped for this test to mean anything",
        )
        self.assertEqual(
            self.reclaimer.listOwnedContainers(runToken=self.runToken),
            [stopped],
        )

    def test_listOwnedContainersReturnsNothingForATokenNoContainerCarries(self) -> None:
        self._createContainer(runToken=self.runToken, suffix="mine", start=False)
        self.assertEqual(
            self.reclaimer.listOwnedContainers(runToken=f"absent-{uuid.uuid4().hex}"),
            [],
        )

    # -------------------------------------------------------- stop + remove

    def test_gracefulStopAndRemoveRemovesARunningContainer(self) -> None:
        name = self._createContainer(
            runToken=self.runToken,
            suffix="graceful",
            start=True,
        )
        self.reclaimer.stopAndRemoveContainer(
            containerName=name,
            graceSeconds=2.0,
            force=False,
        )
        self.assertFalse(self._containerExists(name))
        self.assertEqual(self.reclaimer.listOwnedContainers(runToken=self.runToken), [])

    def test_forcedStopAndRemoveRemovesARunningContainer(self) -> None:
        """`docker rm -f`, no stop in front of it, on a container that is up."""
        name = self._createContainer(runToken=self.runToken, suffix="forced", start=True)
        self.reclaimer.stopAndRemoveContainer(
            containerName=name,
            graceSeconds=0.0,
            force=True,
        )
        self.assertFalse(self._containerExists(name))

    def test_gracefulStopAndRemoveRemovesAnAlreadyExitedContainer(self) -> None:
        name = self._createContainer(runToken=self.runToken, suffix="created", start=False)
        self.reclaimer.stopAndRemoveContainer(
            containerName=name,
            graceSeconds=2.0,
            force=False,
        )
        self.assertFalse(self._containerExists(name))

    def test_removingAnAlreadyRemovedContainerSucceeds(self) -> None:
        """Idempotent against a `Destroy` that got there first, and against a
        second sweep. Both spellings, because they take different code paths --
        forced exits 0 with no message, graceful exits 1 and has to be read."""
        name = self._uniqueName("absent")
        for force in (True, False):
            with self.subTest(force=force):
                self.reclaimer.stopAndRemoveContainer(
                    containerName=name,
                    graceSeconds=2.0,
                    force=force,
                )

    # ------------------------------------------------------- the CLI contract

    def test_theAbsentContainerCliContractIsTheOneTheFakeIsScriptedWith(self) -> None:
        """Pins the strings `docker_cli_reclaim_test.py` hands its fake runner.

        Without this the unit tests are circular: they prove the reclaimer reads
        a message the test itself invented. If a future Docker changes the
        wording, this test fails and the fake is updated -- rather than the
        sweep silently starting to treat every already-removed container as a
        hard failure.
        """
        absentName = self._uniqueName("never-created")

        stop = _runDocker("stop", "-t", "0", absentName)
        stopStderr = stop.stderr.decode(errors="replace")
        self.assertNotEqual(stop.returncode, 0)
        self.assertTrue(
            _containerIsAbsent(
                CliResult(
                    argv=(),
                    exitCode=stop.returncode,
                    stdout="",
                    stderr=stopStderr,
                )
            ),
            msg=f"`docker stop` of an absent container said {stopStderr!r}",
        )

        remove = _runDocker("rm", absentName)
        removeStderr = remove.stderr.decode(errors="replace")
        self.assertNotEqual(remove.returncode, 0)
        self.assertTrue(
            _containerIsAbsent(
                CliResult(
                    argv=(),
                    exitCode=remove.returncode,
                    stdout="",
                    stderr=removeStderr,
                )
            ),
            msg=f"`docker rm` of an absent container said {removeStderr!r}",
        )

        # The forced spelling is the odd one: it exits 0 and says nothing, so
        # the absence marker is never reached. Recorded here because a future
        # Docker that started failing this would break `force=True` idempotence
        # and nothing else would notice.
        forced = _runDocker("rm", "-f", absentName)
        self.assertEqual(
            forced.returncode,
            0,
            msg=forced.stderr.decode(errors="replace"),
        )

    def test_aStrayDockerContextDoesNotSendTheSweepToAnotherDaemon(self) -> None:
        """The B1 bug, against the daemon that would have hidden it.

        `docker.from_env()` ignores `DOCKER_CONTEXT`, so the adapter creates
        containers on the default daemon regardless of it. A CLI that honoured
        the variable would address something else -- and `stop`/`rm` there
        answer `No such container`, which `_containerIsAbsent` reads as
        *success*. The sweep would report the container reclaimed while it kept
        running.

        The context name below does not exist, which makes the assertion sharp:
        a CLI that inherited it cannot connect at all, so `listOwnedContainers`
        would raise rather than quietly return the wrong set.
        """
        mine = self._createContainer(runToken=self.runToken, suffix="ctx", start=True)
        savedContext = os.environ.get("DOCKER_CONTEXT")
        os.environ["DOCKER_CONTEXT"] = "lumeflow-no-such-context"
        try:
            # The bare CLI really is broken by it -- otherwise this test would
            # pass for the wrong reason on a machine that ignores contexts.
            broken = _runDocker("ps", "-a", "--format", "{{.Names}}")
            self.assertNotEqual(
                broken.returncode,
                0,
                msg="a nonexistent DOCKER_CONTEXT must break the plain CLI, or "
                "this test proves nothing",
            )
            self.assertEqual(
                self.reclaimer.listOwnedContainers(runToken=self.runToken),
                [mine],
            )
            self.reclaimer.stopAndRemoveContainer(
                containerName=mine,
                graceSeconds=1.0,
                force=False,
            )
        finally:
            if savedContext is None:
                os.environ.pop("DOCKER_CONTEXT", None)
            else:
                os.environ["DOCKER_CONTEXT"] = savedContext
        # Really gone from the real daemon -- not "absent" on some other one.
        self.assertFalse(self._containerExists(mine))

    def test_theStopTimeoutFlagThisModuleUsesIsNotDeprecated(self) -> None:
        """`-t`, and not the `--time` this CLI deprecates.

        The constant is read from the module rather than restated, so the claim
        is about the flag the reclaimer actually sends. A deprecation warning on
        stderr is harmless today; a removed flag would make every graceful
        reclaim fail, and the failure would only appear on a crash path where
        nobody is watching.
        """
        name = self._createContainer(runToken=self.runToken, suffix="flag", start=True)
        result = _runDocker("stop", _STOP_TIMEOUT_FLAG, "1", name)
        # Both streams. The CLI writes its deprecation notice to *stdout*, next
        # to the container name it echoes -- checking stderr alone made this
        # assertion unfalsifiable, which a mutation to `--time` is what
        # revealed.
        combined = (
            result.stdout.decode(errors="replace")
            + result.stderr.decode(errors="replace")
        )
        self.assertEqual(result.returncode, 0, msg=combined)
        self.assertNotIn("deprecated", combined.lower())


if __name__ == "__main__":
    unittest.main()
