"""A real process that can be killed, so the crash path can be asserted on.

Nothing about `local_cleanup` that matters is reachable from an ordinary unit
test. Its subject is what happens when the interpreter is *terminated*: whether
a SIGTERM handler runs before the process dies, whether the process still exits
with a signal-shaped status afterwards, whether a second signal abandons rather
than restarts, and whether `atexit` covers the case no signal is delivered in.
An in-process test can call `reclaimAllBlocking` directly -- and one does -- but
it cannot observe any of that, because a test that kills its own interpreter
reports nothing.

So this binary is the subject. It launches `--instances` real operator instances
through the real `LocalExecutor`, over a Docker fake that writes every call it
receives to a file, registers each instance with `local_cleanup`, announces
itself on a rendezvous file, and then blocks forever. The parent test signals
it, waits for it to die, and reads the file: the *reclaim sequence is still on
disk after the child is gone*, which is the only way to find out what a dead
process did.

Two flags exist to make specific claims testable and nothing else:

* `--slow-stop-ms` makes each container reclamation take real time, which is
  what lets a budget be exceeded on purpose and lets a second signal arrive
  mid-sweep.
* `--exit-via-sys-exit` returns normally instead of blocking, with no signal
  ever sent, which is how the `atexit` hook is shown to be load-bearing on its
  own rather than redundant with the signal handler.

The sidecar is `fake_sidecar_main`, a real subprocess with a real pid. Docker is
faked because what is under test is this process's own death, not the daemon's
behaviour, and because a test that leaves containers behind when it fails is a
poor vehicle for a change about not leaving containers behind.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sys
import time
from typing import Sequence

from lumecode.actgraph.runtime.v1.executor.local import local_cleanup
from lumecode.actgraph.runtime.v1.executor.local.local_cleanup import (
    ReclaimableInstance,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    LocalExecutor,
    ReconcileSnapshot,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
    RecordingStateWriter,
)

#: Recorded operation names the parent test parses out of the JSONL file. Spelled
#: here, imported by the test, so a rename cannot make an assertion silently stop
#: matching anything -- which is how an assertion that cannot fail is born.
OP_STOP_AND_REMOVE_REQUESTED = "stop_and_remove_container"
OP_STOP_AND_REMOVE_COMPLETED = "stop_and_remove_container_done"
OP_LIST_OWNED_CONTAINERS = "list_owned_containers"

_EXECUTOR_ID = local_workload_fixtures.DEFAULT_EXECUTOR_ID


def _appendJsonLine(path: str, entry: dict) -> None:
    """Append one JSONL record with raw syscalls, then `fsync`.

    `os.open`/`os.write` rather than the `io` module, because this is called
    from inside a signal handler. `io` takes Python-level locks, and a handler
    that interrupted a thread holding one would deadlock against itself -- the
    same hazard `local_cleanup.writeStderrDiagnostic` exists to avoid. The
    `fsync` is what makes the record survive a process that is about to be
    killed: the parent reads this file only after the child is dead, and a
    buffered write would simply be gone.
    """
    line = (json.dumps(entry, sort_keys=True) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


class RecordingFileDockerApi(FakeDockerApi):
    """`FakeDockerApi` plus `BlockingReclaimApi`, recording to a file.

    The base fake records into an in-memory list, which is exactly useless here:
    the process holding that list is the one being killed. Every call is
    therefore also appended to `recordPath` and `fsync`ed, so the parent can
    reconstruct what the reclaim did *after the child is dead*.

    The blocking half is a real implementation of `BlockingReclaimApi`, not a
    mock: it removes the container from the same dictionary the async half
    serves, so "was it reclaimed" is answered by the fake's own state and not by
    a recorded intention.
    """

    def __init__(
        self,
        *,
        recordPath: str,
        slowStopMs: int = 0,
        runTokenContainerNames: Sequence[str] = (),
    ) -> None:
        super().__init__()
        self._recordPath = recordPath
        self._slowStopMs = int(slowStopMs)
        self._runTokenContainerNames = list(runTokenContainerNames)

    # ----------------------------------------------------------- async half

    def _record(self, operation: str, detail: str = "") -> None:
        _appendJsonLine(self._recordPath, {"op": operation, "detail": detail})
        super()._record(operation, detail)

    # -------------------------------------------------- BlockingReclaimApi

    def listOwnedContainers(self, *, runToken: str) -> list[str]:
        _appendJsonLine(
            self._recordPath,
            {"op": OP_LIST_OWNED_CONTAINERS, "detail": runToken},
        )
        # Empty unless a test asks for names. The production renderer does write
        # the run token now, but this fake's containers live in a dictionary and
        # not on a daemon, and what these tests are about is the registry: the
        # discovery path has its own tests, and a harness that answered from its
        # container map would make every sweep here reclaim twice over.
        return list(self._runTokenContainerNames)

    def stopAndRemoveContainer(
        self,
        *,
        containerName: str,
        graceSeconds: float,
        force: bool,
    ) -> None:
        # Recorded on entry, before the sleep. A sweep that is abandoned partway
        # has to be distinguishable from one that never started, and only an
        # entry record can show a stop that began and did not finish.
        _appendJsonLine(
            self._recordPath,
            {
                "op": OP_STOP_AND_REMOVE_REQUESTED,
                "detail": containerName,
                "grace_seconds": graceSeconds,
                "force": force,
            },
        )
        if self._slowStopMs > 0:
            # Deliberately not skipped when `force` is set. The point of the
            # flag is to make the *sweep* overrun its budget so the deadline
            # check is what has to bound it; a fake that got faster exactly when
            # the code under test decided to hurry would be grading its own work.
            time.sleep(self._slowStopMs / 1000.0)
        existed = self.containersByName.pop(containerName, None) is not None
        _appendJsonLine(
            self._recordPath,
            {
                "op": OP_STOP_AND_REMOVE_COMPLETED,
                "detail": containerName,
                "existed": existed,
            },
        )


def parseArgs(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--sidecar-binary", required=True)
    parser.add_argument("--instance-root", required=True)
    parser.add_argument("--record-path", required=True)
    parser.add_argument("--rendezvous-path", required=True)
    parser.add_argument("--instances", type=int, default=1)
    parser.add_argument("--slow-stop-ms", type=int, default=0)
    parser.add_argument("--reclaim-budget-seconds", type=float, default=None)
    parser.add_argument("--container-grace-seconds", type=float, default=None)
    parser.add_argument("--exit-via-sys-exit", action="store_true")
    #: Run the sidecars with `--quiet`, so `sidecar.log` stays zero bytes.
    #: The instance-directory cleanup removes a directory only when both logs
    #: are empty, so a crash test that wants to prove *no crash path removes
    #: anything* has to be able to produce the one state in which a removal is
    #: even permitted. With the chatty default the directory survives whatever
    #: the crash path does, and the assertion could not fail.
    parser.add_argument("--quiet-sidecar", action="store_true")
    return parser.parse_args(argv)


def _buildWorkload(index: int, *, quietSidecar: bool = False):
    """One workload per instance, with ids that differ in their first 8 bytes.

    The container name and the instance directory are both built from truncated
    ids, so ids that differ only in a later position would collide on both and
    the harness would be launching one instance N times.
    """
    sidecarArgv = local_workload_fixtures.buildSidecarArgv()
    if quietSidecar:
        sidecarArgv.append("--quiet")
    return local_workload_fixtures.buildWorkload(
        jobId=f"{index:08d}-2222-3333-4444-555555555555",
        executorId=_EXECUTOR_ID,
        sidecarArgv=sidecarArgv,
    )


async def async_launchInstances(args: argparse.Namespace, api: RecordingFileDockerApi):
    """Launch every instance and register it for reclamation.

    `LocalExecutor` now registers each instance itself, at the moment the
    sidecar's pid exists. The explicit registration below is kept and is
    deliberately redundant: the registry is keyed by (executor id, container
    name), so this writes the same entry the launch already wrote, and these
    tests keep stating the entry they are about rather than inheriting it. A
    launch path that stopped registering would leave every assertion here
    passing, which is why `local_executor_reclaim_wiring_test` -- and not this
    harness -- is what holds the production wiring in place.
    """
    announcements = []
    for index in range(max(int(args.instances), 1)):
        executor = LocalExecutor(
            f"local-node-{index}",
            sidecarBinaryPath=args.sidecar_binary,
            api=api,
            # The fake implements both halves, and the production caller now
            # passes the reclaim half explicitly rather than sniffing it off
            # `api`. Omitting it here would leave the launch registering
            # nothing, which would quietly make the docstring below false.
            reclaimApi=api,
            config=LocalExecutorConfig(instanceRoot=args.instance_root),
            sidecarReadyTimeoutSeconds=30.0,
            sidecarReadyPollSeconds=0.02,
        )
        await executor.async_launchWorkload(
            workload=_buildWorkload(index, quietSidecar=bool(args.quiet_sidecar)),
            snapshot=ReconcileSnapshot(),
            stateWriter=RecordingStateWriter(calls=api.calls),
        )
        intended = executor.getIntendedWorkload()
        sidecarPid = executor.getSidecarProcessId()
        local_cleanup.registerReclaimableInstance(
            ReclaimableInstance(
                containerName=intended.containerName,
                executorId=intended.executorId,
                instanceDir=intended.instanceDir,
                reclaimApi=api,
                sidecarPid=sidecarPid,
            )
        )
        announcements.append(
            {
                "containerName": intended.containerName,
                "sidecarPid": sidecarPid,
                "instanceDir": intended.instanceDir,
            }
        )
    return announcements


def main() -> int:
    args = parseArgs(sys.argv[1:])
    local_cleanup.configureCrashReclaimForTests(
        budgetSeconds=args.reclaim_budget_seconds,
        containerGraceSeconds=args.container_grace_seconds,
    )
    api = RecordingFileDockerApi(
        recordPath=args.record_path,
        slowStopMs=args.slow_stop_ms,
    )
    announcements = asyncio.run(async_launchInstances(args, api))

    # The rendezvous is written and flushed *before* the process blocks. The
    # parent polls for it rather than sleeping a guessed interval, because a
    # signal that arrives before the sidecars are up would test nothing and
    # would do it intermittently.
    _appendJsonLine(
        args.rendezvous_path,
        {
            "ready": True,
            "pid": os.getpid(),
            "runToken": local_cleanup.getProcessRunToken(),
            "instances": announcements,
        },
    )

    if args.exit_via_sys_exit:
        # No signal is sent in this mode. Whatever cleanup happens, happens
        # because `atexit` ran.
        sys.exit(0)

    # `signal.pause` and not a sleep loop: the handler under test is installed
    # with `signal.signal`, and this is the plainest possible main thread for it
    # to interrupt. It never returns in practice -- the handler re-raises and the
    # process dies -- but the loop covers a signal we do not handle.
    while True:
        signal.pause()


if __name__ == "__main__":
    sys.exit(main())
