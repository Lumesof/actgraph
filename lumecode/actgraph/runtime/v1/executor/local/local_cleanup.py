"""Crash-path reclamation for the local backend's containers and sidecars.

The local backend launches the braft sidecar as a native subprocess and the
operator as a Docker container created with `auto_remove=False`. That flag is
deliberate -- a container that removes itself on exit destroys the exit code, the
OOM flag and `last_termination` at the instant they become interesting, and makes
"the operator exited" indistinguishable from "someone ran `docker rm`" -- so the
daemon keeps the container until something removes it. Today the only thing that
ever does is `async_destroyWorkload`, reached only through `CancelJob` -> Destroy.

Every other way a harness ends leaks:

* **A bazel test timeout** sends SIGTERM to the process group and SIGKILLs 15
  seconds later. Python installs no SIGTERM handler, so the default disposition
  terminates the interpreter immediately: no `finally`, no `atexit`, no Destroy.
  The *sidecar* survives this by accident -- `_async_startSidecar` does not pass
  `start_new_session`, so the sidecar shares the process group and receives the
  same SIGTERM, which its C++ handler acts on. The container shares nothing with
  a process group and is left `Exited (1)` on the daemon forever.
* **A second Ctrl-C** during a slow teardown aborts the `finally` that was
  running the first one.
* **SIGKILL** runs nothing at all, here or anywhere, and no module can change
  that.

This module is the net. It is a registry of resources *this process created*,
plus two lifetime hooks that sweep them.

Per-run only, structurally
--------------------------
Every reclaim target is a resource whose creation this process observed: an
entry another invocation could match does not exist here, because entries are
in-memory and the run token below is unique per interpreter. That constraint is
not caution, it is a bug that has already been paid for once --
`flow_server/tests/flow_job_lifecycle_test.py` explains at its `setUpClass` why
it refuses a label-scoped global sweep:

    Registry containers use unique names and Docker-assigned ports. Do not
    remove every registry carrying the shared test label here: stacked CI jobs
    run concurrently against the same Docker daemon, so global cleanup can
    delete another invocation's live registry.

The same daemon, the same labels and the same names are in play for operator
containers, so a sweep that reasoned "these look like ours" would delete a
concurrently running stack's live operator. `BlockingReclaimApi.listOwnedContainers`
is scoped by `PROCESS_RUN_TOKEN` for exactly this reason, and the uuid half of
that token is load-bearing: pids recycle, and a pid-only token would let a later
invocation match a dead run's container -- the cross-invocation deletion this
rule forbids, arriving by the back door.

What this module deliberately does not do
-----------------------------------------
It never touches an instance directory. A crashed run is precisely the run whose
`sidecar.log` and `operator.log` are the only evidence of what happened, and a
cleanup that deletes them converts a diagnosable failure into an anecdote. The
directory path is carried on the registry entry only so a diagnostic can name
where the logs are.

Nothing registers with this module yet. The hooks are installed on the first
registration and never at import: a library that installed a SIGTERM handler at
import time would install one in every process that merely imports it,
including the published SDK wheel's import path, where there is nothing to
reclaim and a stolen handler is a behaviour change.

Imports are stdlib only. This package is reachable from `//lumesof:actgraph_lib`
through `standalone_graph_test_driver_lib`, and a `requirements` attribute on a
library propagates transitively into the published wheel's `Requires-Dist`. In
particular this module never imports `docker_client_adapter`.
"""

from __future__ import annotations

import atexit
import logging
import os
import signal
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Callable, Protocol, Sequence, runtime_checkable

LOG = logging.getLogger(__name__)

#: Identifies *this interpreter's* run, and nothing else. The uuid half is not
#: decoration: pids recycle within a CI machine's lifetime, so a pid-only token
#: would let a later invocation's sweep match a dead run's container. Computed
#: once, at import, so every resource created by this process carries one value.
PROCESS_RUN_TOKEN = f"{os.getpid()}-{uuid.uuid4().hex[:12]}"

# The container *label* that carries this token is deliberately not named here.
# It is `local_launch_spec.LABEL_MANAGED_BY_KEY`, next to the other five label
# keys, because one label vocabulary in two modules is two vocabularies waiting
# to disagree -- and this module could not import that one anyway: it renders
# nothing, and it holds to the stdlib-only rule above so that no import taken on
# a signal path can deadlock on a lock the interrupted frame already owns.
#
# Nothing here needs the key. The sweep asks a backend for `PROCESS_RUN_TOKEN`;
# turning a token into a label filter is the backend's job, and the backend is
# already the thing that renders labels.

#: The whole sweep, against bazel's 15-second SIGTERM-to-SIGKILL window (the
#: default; nothing in this repository overrides
#: `--local_termination_grace_seconds`). Ten leaves room for the interpreter to
#: get to the handler and for the watchdog below to fire before the SIGKILL does.
CRASH_RECLAIM_BUDGET_SECONDS = 10.0

#: Per-container stop grace, down from the 20s `DEFAULT_CONTAINER_STOP_GRACE_SECONDS`
#: that Destroy uses. That 20s exists so the operator can finish in-flight acks
#: *before the sidecar goes away*. On this path the sidecar is going away in the
#: same sweep and the whole substrate with it, so there are no acks worth
#: finishing -- and 20s x N exceeds the window outright, which guarantees the
#: SIGKILL lands mid-sweep and the *later* containers get nothing at all. A short
#: grace that reclaims all N beats a long grace that reclaims zero.
CRASH_CONTAINER_STOP_GRACE_SECONDS = 2.0

#: Once this little of the budget remains, containers are killed outright
#: (`force=True, graceSeconds=0`) rather than asked politely. Removing a
#: container is the point; a graceful stop that does not finish leaves the
#: container behind, which is the failure this module exists to prevent.
CRASH_FORCE_RESERVE_SECONDS = 2.0

#: How long a sidecar is given to act on SIGTERM before SIGKILL. Much shorter
#: than `_async_stopSidecar`'s `shutdownGraceMs + 5s`, for the same reason the
#: container grace is shorter: an ordered drain is pointless when the process
#: doing the draining is about to be killed by the kernel anyway.
CRASH_SIDECAR_TERM_WAIT_SECONDS = 1.0

#: Added to the budget to size the SIGALRM watchdog. The answer to "what if the
#: budget is not enough" is that we never find out.
_WATCHDOG_SLACK_SECONDS = 1.0

_POLL_SECONDS = 0.02
#: Minimum time given to `waitpid` after a SIGKILL, regardless of the deadline.
#: Delivery is immediate but reaping is not instantaneous, and the deadline is
#: usually already past at this point.
_SIGKILL_REAP_FLOOR_SECONDS = 0.05
#: The smallest `setitimer` delay that still means "armed". Zero cancels.
_SMALLEST_ITIMER_SECONDS = 0.000001

#: SIGINT is deliberately absent. Python already installs a SIGINT handler, and
#: replacing it would break the `KeyboardInterrupt` unwind that is currently the
#: only reason Ctrl-C runs `finally` at all. `atexit` is the correct net there.
_RECLAIM_SIGNAL_NAMES = ("SIGTERM", "SIGHUP")


@runtime_checkable
class BlockingReclaimApi(Protocol):
    """Synchronous container reclamation, deliberately not part of `DockerApi`.

    Separate from `DockerApi` rather than two more methods on it, for two
    reasons that both matter:

    1. **These run on the calling thread, outside the event loop.** A signal
       handler runs between bytecodes in the main thread; there is no running
       loop to schedule a coroutine on, and the adapter's thread pool may be the
       very thing that is wedged. `asyncio.run` from a handler that interrupted
       a running loop raises. So the crash path needs blocking calls or nothing.
    2. **`DockerApi` would become ambiguous.** Every fake of it would have to
       grow a synchronous Docker as well as an asynchronous one, and the
       protocol would no longer say "these are the async operations this backend
       performs".

    An implementation of this protocol is expected to be the same object that
    implements `DockerApi`, but nothing here requires that.
    """

    def listOwnedContainers(self, *, runToken: str) -> Sequence[str]:
        """Container names the backend can attribute to `runToken`, and no
        others.

        The `runToken` argument is not advisory. Returning a container this
        process did not create is how a stacked CI job's live operator gets
        deleted; see the module docstring. An implementation that cannot answer
        the question -- because the daemon is unreachable, say -- returns an
        empty sequence or raises; the sweep tolerates both.
        """
        ...

    def stopAndRemoveContainer(
        self,
        *,
        containerName: str,
        graceSeconds: float,
        force: bool,
    ) -> None:
        """Stop the container and remove it, blocking until both are done.

        `force=True` means "do not wait": kill the container and remove it even
        if it is running. An absent container is success, so the sweep is
        idempotent against a Destroy that got there first.
        """
        ...


@dataclass(frozen=True)
class ReclaimableInstance:
    """One operator instance this process created, and how to reclaim it.

    `instanceDir` is carried for diagnostics only. Nothing in this module
    deletes it: the logs inside are the only account of what a crashed run was
    doing, and a sweep that removed them would be destroying the evidence at
    exactly the moment it becomes valuable.
    """

    containerName: str
    executorId: str
    instanceDir: str
    reclaimApi: BlockingReclaimApi
    #: 0 when this instance has no sidecar subprocess of ours to signal -- an
    #: adopted container, or an entry synthesized from `listOwnedContainers`.
    sidecarPid: int = 0
    #: The node bind token file this instance's sidecar was given, or empty.
    #: Unlike `instanceDir` it *is* deleted by the sweep, together with its
    #: directory: a secret is no evidence, and it must not outlive the sidecar
    #: it was written for (operator execution design §10.6).
    nodeBindTokenPath: str = ""


_registryLock = threading.Lock()
_registry: dict[tuple[str, str], ReclaimableInstance] = {}
#: Every backend this process has ever registered an instance against, held by
#: identity and never removed. Separate from `_registry` on purpose: discovery
#: has to be able to ask "what does this run own" when the registry is *empty*,
#: which is exactly the create-landed-but-registration-did-not case, and in the
#: single-instance shape -- the common one -- that case leaves no entry to reach
#: the backend through. An api object costs nothing to keep for the life of a
#: process that is already holding its connection.
_reclaimApis: list[BlockingReclaimApi] = []
#: The effective budget and grace. Mutable, because the two constants above are
#: sized against bazel's 15-second window and a test that has to *prove* the
#: bound holds cannot afford to wait it out. Read at call time rather than bound
#: as a default argument, so a change here reaches the signal handler -- which
#: calls `reclaimAllBlocking` with no arguments at all.
_budgetSeconds = CRASH_RECLAIM_BUDGET_SECONDS
_containerGraceSeconds = CRASH_CONTAINER_STOP_GRACE_SECONDS
_hooksInstalled = False
_previousSignalHandlers: dict[int, object] = {}
#: True between entering a signal-triggered reclaim and finishing it. A second
#: reclaim signal arriving while this is set means "stop trying", not "start
#: again" -- the same semantics Ctrl-C already has.
_reclaimInProgress = False
#: Exit status the watchdog uses if the sweep overruns. Set by the signal path
#: so a timed-out harness still exits with a signal-shaped status.
_watchdogExitSignalNumber = int(getattr(signal, "SIGALRM", 14))
#: What SIGALRM looked like before the watchdog borrowed it, so it can be given
#: back. See `_disarmWatchdog`.
_watchdogPreviousHandler: object = None
_watchdogPreviousItimer: tuple[float, float] = (0.0, 0.0)
_watchdogArmedAt = 0.0


# ------------------------------------------------------------------ emitters


def writeStderrDiagnostic(message: str) -> None:
    """`os.write(2, ...)`, because this is called from a signal handler.

    Never `logging`. A signal handler runs in the main thread at an arbitrary
    bytecode boundary, which includes "inside `logging`, holding the module
    lock". A `LOG.warning` from there deadlocks against a lock the same thread
    already owns and is not re-entrant on, and that deadlock is bounded by
    nothing except the SIGALRM watchdog below. `os.write` takes no Python-level
    lock.
    """
    try:
        os.write(2, (message + "\n").encode("utf-8", errors="replace"))
    except OSError:
        # A closed stderr is not worth failing a crash sweep over.
        pass


def logDiagnostic(message: str) -> None:
    """The `atexit`-path emitter: ordinary structured-ish logging.

    Safe there and only there. `atexit` callbacks run on the normal interpreter
    path with no handler frame beneath them, so `logging` is reentrant-safe and
    the message reaches whatever the process configured.
    """
    LOG.warning(message)


# ------------------------------------------------------------------ registry


def getProcessRunToken() -> str:
    return PROCESS_RUN_TOKEN


def configureCrashReclaimForTests(
    *,
    budgetSeconds: float | None = None,
    containerGraceSeconds: float | None = None,
) -> None:
    """Resize the sweep's budget and per-container grace. **Tests only.**

    The name carries the restriction because nothing else can: this is a public
    unguarded mutator of process-global state, in a library that is linked into
    production binaries. The defaults are sized against bazel's
    SIGTERM-to-SIGKILL window, which is the only sizing that is ever right in a
    deployed process; a production caller that shrinks the budget is choosing to
    leak containers, and one that grows it past 15s is choosing to be SIGKILLed
    mid-sweep.

    It exists because a test that has to demonstrate the budget is *enforced*
    cannot afford to wait out ten real seconds to do it.
    """
    global _budgetSeconds, _containerGraceSeconds
    if budgetSeconds is not None:
        _budgetSeconds = max(float(budgetSeconds), 0.0)
    if containerGraceSeconds is not None:
        _containerGraceSeconds = max(float(containerGraceSeconds), 0.0)


def registerReclaimableInstance(instance: ReclaimableInstance) -> None:
    """Record an instance and, on the first call, install the lifetime hooks.

    Installation is here rather than at import because importing a module must
    not change a process's signal disposition. The first registration is the
    first moment there is anything to reclaim, which makes it the first moment
    the hooks earn their side effect.
    """
    if not instance.containerName:
        raise ValueError("ReclaimableInstance.containerName must be provided.")
    if instance.reclaimApi is None:
        raise ValueError("ReclaimableInstance.reclaimApi must be provided.")
    with _registryLock:
        _registry[(instance.executorId, instance.containerName)] = instance
        if not any(instance.reclaimApi is known for known in _reclaimApis):
            _reclaimApis.append(instance.reclaimApi)
        _installLifetimeHooksLocked()


def deregisterReclaimableInstance(*, executorId: str, containerName: str) -> None:
    """Forget an instance that was reclaimed the ordinary way.

    Idempotent: a Destroy that races the sweep, or two Destroys, both leave the
    registry in the same state.
    """
    with _registryLock:
        _registry.pop((executorId, containerName), None)


def snapshotReclaimableInstances() -> list[ReclaimableInstance]:
    """The registry's current contents, in registration order.

    A copy, so a sweep iterating it cannot trip over a concurrent Launch, and so
    the caller never holds the lock while blocking on Docker.
    """
    with _registryLock:
        return list(_registry.values())


def snapshotReclaimApis() -> list[BlockingReclaimApi]:
    with _registryLock:
        return list(_reclaimApis)


def countReclaimableInstances() -> int:
    with _registryLock:
        return len(_registry)


# -------------------------------------------------------------------- sweep


def reclaimAllBlocking(
    *,
    emit: Callable[[str], None] = writeStderrDiagnostic,
) -> list[str]:
    """Reclaim everything registered, within `budgetSeconds`.

    Returns the container names it could **not** reclaim. A leak that is
    enumerated can be grepped for, attributed and cleaned up by hand; a leak
    that is counted, or silent, is discovered weeks later as a machine that has
    run out of disk.

    Per instance the order is container first, then sidecar -- the same order
    `_async_destroyWorkloadLocked` uses, and for the weaker version of the same
    reason: the operator must not be left talking to a socket whose server has
    gone. On this path there is no ordered drain to protect, but keeping one
    teardown order in the package means there is one thing to remember.

    `emit` is a parameter rather than a module-level logger because the two
    callers have incompatible constraints: the signal path must not touch
    `logging` at all, and the `atexit` path should use nothing else.
    """
    global _watchdogExitSignalNumber, _reclaimInProgress

    # Set here and not only in the signal handler, so that a SIGTERM arriving
    # during an `atexit` sweep is treated as "give up" rather than as the start
    # of a second, nested sweep over a registry the first one is draining.
    _reclaimInProgress = True
    # The budget is module state and not a parameter. The signal handler calls
    # this with no arguments, so a per-call override would be a second seam that
    # the one caller that matters cannot reach -- and two ways to set one number
    # is one too many.
    budgetSeconds = _budgetSeconds
    containerGraceSeconds = _containerGraceSeconds
    deadline = time.monotonic() + budgetSeconds
    # Armed *first*, before the registry lock is taken. Taking a lock in a
    # signal handler can deadlock outright if the interrupted frame already
    # holds it, and this timer is the only thing that bounds that. Everything
    # after this line is therefore bounded even when it is not correct.
    watchdogArmed = _armWatchdog(budgetSeconds=budgetSeconds)
    try:
        instances = snapshotReclaimableInstances()
        # Discovery runs even when the registry is empty. That is the whole
        # point of it: the window it closes is a create that landed and a
        # registration that did not, and with one instance in flight -- the
        # ordinary shape -- there is no registry entry left to notice.
        instances.extend(_discoverUnregisteredInstances(instances=instances, emit=emit))
        if not instances:
            return []

        unreclaimed: list[str] = []
        for instance in instances:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                unreclaimed.append(instance.containerName)
                # The budget is spent, but a SIGTERM costs nothing to send and
                # the sidecar has no other reaper. Fired without waiting: the
                # deadline forbids blocking, not signalling.
                _signalSidecarBestEffort(instance)
                continue
            if not _reclaimContainerBlocking(
                instance=instance,
                deadline=deadline,
                containerGraceSeconds=containerGraceSeconds,
                emit=emit,
            ):
                unreclaimed.append(instance.containerName)
            _reclaimSidecarBlocking(instance=instance, deadline=deadline, emit=emit)
            deregisterReclaimableInstance(
                executorId=instance.executorId,
                containerName=instance.containerName,
            )

        if unreclaimed:
            emit(
                "lumeflow local cleanup: could not reclaim "
                f"{len(unreclaimed)} container(s): {','.join(unreclaimed)}"
            )
        return unreclaimed
    finally:
        if watchdogArmed:
            _disarmWatchdog()
        _watchdogExitSignalNumber = int(getattr(signal, "SIGALRM", 14))
        _reclaimInProgress = False


def _discoverUnregisteredInstances(
    *,
    instances: Sequence[ReclaimableInstance],
    emit: Callable[[str], None],
) -> list[ReclaimableInstance]:
    """Containers the backend attributes to *this run* that are not registered.

    The window this closes is a create that landed and a registration that did
    not, because the crash arrived between the two. The backends are taken from
    `snapshotReclaimApis` rather than from the instances, so the question is
    still asked when the registry holds nothing at all -- which is precisely the
    shape the window produces when there is one instance in flight.

    Still per run only: the backend is asked for `PROCESS_RUN_TOKEN` and nothing
    else, so a container belonging to a concurrent invocation cannot be
    returned. A backend that raises is skipped loudly rather than aborting the
    sweep -- the registered instances are the ones we are most sure about and
    they must still be reclaimed.
    """
    knownNames = {instance.containerName for instance in instances}
    discovered: list[ReclaimableInstance] = []
    for api in snapshotReclaimApis():
        try:
            names = list(api.listOwnedContainers(runToken=PROCESS_RUN_TOKEN))
        except Exception as exc:  # noqa: BLE001 - one backend must not stop the sweep
            emit(
                "lumeflow local cleanup: could not list containers for run "
                f"{PROCESS_RUN_TOKEN}: {exc!r}"
            )
            continue
        for name in names:
            if not name or name in knownNames:
                continue
            knownNames.add(name)
            discovered.append(
                ReclaimableInstance(
                    containerName=name,
                    executorId="",
                    instanceDir="",
                    reclaimApi=api,
                )
            )
    return discovered


def _reclaimContainerBlocking(
    *,
    instance: ReclaimableInstance,
    deadline: float,
    containerGraceSeconds: float,
    emit: Callable[[str], None],
) -> bool:
    """Stop and remove one container. True when it is gone.

    Once less than `CRASH_FORCE_RESERVE_SECONDS` of the budget is left the stop
    becomes a kill. Asking politely with no time to wait produces the worst of
    both: the grace is spent and the container survives.

    A *graceful* attempt that fails is retried once, forced. That retry is the
    difference between removed and leaked forever for the recoverable failures
    -- a removal already in progress, a daemon that declines to stop a container
    politely, a stop that raced something else -- and nothing else will ever ask
    again: the caller deregisters the instance whatever this returns, and the
    sweep makes one pass. Whether *anything* runs after the sweep is decided by
    `_reraiseSignal`'s three branches, and two of them leave the process alive:
    `SIG_DFL` terminates it, so `atexit` never runs, but `SIG_IGN` and a
    previously installed handler that returns both continue. Neither is a second
    chance. A later `_atexitReclaim` starts with a *fresh* budget, takes the
    graceful branch again, and without this retry leaks the container a second
    time. Without the retry the module's promise that a leak is "counted, not
    silent" is only half kept: it is counted, and it was avoidable.

    Three decisions, because each has a wrong answer that looks reasonable:

    **When to retry.** Only when the first attempt was not already forced, and
    only when budget remains *after* it -- measured against `deadline` again
    rather than reused from before the call, because a failing call consumes
    wall clock. Retrying a forced attempt with a second forced attempt asks the
    daemon the identical question and spends another round trip on the answer it
    just gave. The budget test is `> 0.0` and not a new threshold: it is the
    same test `reclaimAllBlocking` applies before starting any container's work
    at all, and the same one the force branch above implicitly accepts when it
    kills with whatever fraction of the reserve is left. A number invented here
    would be a third opinion about how much time a forced removal needs.

    **The exception type.** It is not consulted, and cannot be. A timeout is the
    one failure worth suppressing -- the daemon did not answer, so asking again
    immediately buys a second silence at the price of the rest of the budget --
    but this module talks only to `BlockingReclaimApi` and must not import a
    backend to name its exception classes (see the module docstring: the
    `docker_client_adapter` import is forbidden here, and the protocol exists so
    a backend is substitutable). So the discrimination is by cost rather than by
    class, and the budget test above is as close as this module can get: a
    timeout that consumed the *whole* remaining budget suppresses its own retry,
    without anything here knowing what a timeout looks like.

    That is a weaker guarantee than "cost and class agree", and the difference
    is worth naming because it is about to matter. It holds only while a
    backend's per-call timeout is longer than the budget -- true today, where
    `docker_client_adapter`'s 180s default request timeout cannot fit inside a
    10s `CRASH_RECLAIM_BUDGET_SECONDS` -- and that is a property of the backend,
    which this module can neither enforce nor check. A backend with deliberately
    short per-call timeouts produces a timeout that leaves budget on the table,
    and the retry fires anyway. The conclusion survives it: the retry is capped
    at one, so the worst case is a single wasted round trip, which is the same
    price already paid for a fast permanent failure like a permission denial.
    That is the cheap half of a trade whose other half is a container leaked
    forever.

    **What is emitted.** One container produces exactly one line, whether it
    took one attempt or two, and that line states the disposition the reader has
    to act on: removed, or may remain. Two lines per container would leave the
    reader of a stderr dump from a dying process to work out whether the second
    superseded the first. "May remain" and not "remains": a call that raised may
    have removed the container and failed to say so, and the honest report of an
    unacknowledged removal is that it is unknown -- which is also why it is
    still counted as unreclaimed, since a name that turns out to be already gone
    costs a reader one `docker ps` and a name that was omitted costs them the
    container.

    One cost, stated rather than left implied: the gate is "any budget left" and
    `stopAndRemoveContainer` carries no timeout of its own, so a container's
    worst case goes from one unbounded blocking call to two. The exposure is not
    new in kind -- the force branch above already starts an unbounded call with a
    fraction of a second left, and the SIGALRM watchdog is what actually bounds
    every blocking call in this module -- but it is now doubled, and the watchdog
    is doing the bounding for both.
    """
    remainingSeconds = deadline - time.monotonic()
    force = remainingSeconds <= CRASH_FORCE_RESERVE_SECONDS
    grace = 0.0
    if not force:
        grace = max(
            0.0,
            min(
                float(containerGraceSeconds),
                remainingSeconds - CRASH_FORCE_RESERVE_SECONDS,
            ),
        )
    try:
        instance.reclaimApi.stopAndRemoveContainer(
            containerName=instance.containerName,
            graceSeconds=grace,
            force=force,
        )
        return True
    except Exception as exc:  # noqa: BLE001 - one container must not stop the sweep
        firstFailure = exc

    where = instance.instanceDir or "<none>"
    if force:
        emit(
            "lumeflow local cleanup: failed to reclaim container "
            f"{instance.containerName} (logs: {where}): {firstFailure!r}; "
            "the stop was already forced; container may remain"
        )
        return False
    # Read again, not reused: a call that failed slowly -- a daemon that never
    # answered -- has spent the budget the retry would need.
    remainingAfterAttempt = deadline - time.monotonic()
    if remainingAfterAttempt <= 0.0:
        emit(
            "lumeflow local cleanup: failed to reclaim container "
            f"{instance.containerName} (logs: {where}): {firstFailure!r}; "
            "no budget left for a forced attempt; container may remain"
        )
        return False
    try:
        instance.reclaimApi.stopAndRemoveContainer(
            containerName=instance.containerName,
            graceSeconds=0.0,
            force=True,
        )
    except Exception as exc:  # noqa: BLE001 - one container must not stop the sweep
        emit(
            "lumeflow local cleanup: failed to reclaim container "
            f"{instance.containerName} (logs: {where}): graceful attempt "
            f"{firstFailure!r}; forced attempt {exc!r}; container may remain"
        )
        return False
    emit(
        "lumeflow local cleanup: container "
        f"{instance.containerName} refused a graceful stop ({firstFailure!r}); "
        "the forced retry removed it; container removed"
    )
    return True


def _reclaimSidecarBlocking(
    *,
    instance: ReclaimableInstance,
    deadline: float,
    emit: Callable[[str], None],
) -> None:
    """Stop the sidecar, then remove the node bind token it was given.

    The token goes whatever the stop concluded -- even a sidecar that survived
    SIGKILL read it at startup and needs it no more.
    """
    try:
        _stopSidecarBlocking(instance=instance, deadline=deadline, emit=emit)
    finally:
        _removeNodeBindTokenBlocking(instance=instance, emit=emit)


def _removeNodeBindTokenBlocking(
    *,
    instance: ReclaimableInstance,
    emit: Callable[[str], None],
) -> None:
    """Unlink the token file and `rmdir` its directory. Never raises."""
    tokenPath = instance.nodeBindTokenPath
    if not tokenPath:
        return
    for remove, path in (
        (os.unlink, tokenPath),
        (os.rmdir, os.path.dirname(tokenPath)),
    ):
        try:
            remove(path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            emit(f"lumeflow local cleanup: could not remove {path}: {exc!r}")


def _stopSidecarBlocking(
    *,
    instance: ReclaimableInstance,
    deadline: float,
    emit: Callable[[str], None],
) -> None:
    """SIGTERM the sidecar, wait briefly, then SIGKILL.

    Only a pid that is *still a live child of this process* is ever signalled,
    which is a stronger claim than "a pid this process recorded" and is the one
    that actually holds. Recording a pid does not survive reaping: `Popen.poll()`
    on the reconcile path reaps an exited sidecar, the kernel is then free to
    reissue the number, and a sweep that trusted the recorded integer would
    SIGKILL whatever inherited it. `_processHasExited` is what enforces the
    difference; see its docstring.
    """
    pid = int(instance.sidecarPid or 0)
    if pid <= 0 or _processHasExited(pid):
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except OSError as exc:
        emit(f"lumeflow local cleanup: could not SIGTERM sidecar pid={pid}: {exc!r}")
        return
    waitUntil = min(deadline, time.monotonic() + CRASH_SIDECAR_TERM_WAIT_SECONDS)
    while time.monotonic() < waitUntil:
        if _processHasExited(pid):
            return
        time.sleep(_POLL_SECONDS)
    if _processHasExited(pid):
        return
    try:
        os.kill(pid, signal.SIGKILL)
    except (ProcessLookupError, OSError):
        return
    # A brief reap, so the sidecar is not left a zombie on a process that is
    # about to exit anyway. Clamped by `deadline` like the TERM wait above -- an
    # unclamped second's wait here lands on the watchdog and turns a sweep that
    # was inside its budget into an `os._exit(143)` -- but floored, and checked
    # at least once, because the deadline is routinely already past by the time
    # a SIGKILL is sent. Without the floor the loop body never runs and the sweep
    # reports "survived SIGKILL" about a process the kernel had not yet had a
    # microsecond to reap, which is a false alarm in the one diagnostic a reader
    # would act on.
    reapUntil = max(
        min(deadline, time.monotonic() + CRASH_SIDECAR_TERM_WAIT_SECONDS),
        time.monotonic() + _SIGKILL_REAP_FLOOR_SECONDS,
    )
    while True:
        if _processHasExited(pid):
            return
        if time.monotonic() >= reapUntil:
            break
        time.sleep(_POLL_SECONDS)
    emit(f"lumeflow local cleanup: sidecar pid={pid} survived SIGKILL")


def _signalSidecarBestEffort(instance: ReclaimableInstance) -> None:
    """SIGTERM the sidecar and return immediately.

    For the instances the deadline stopped us reaching. They get no bounded wait
    and no SIGKILL escalation, because there is no time left to spend on either
    -- but a sidecar that honours SIGTERM still exits, and one signal is a
    syscall.

    It goes through `_processHasExited` first for the same reason the bounded
    path does. Being out of budget is not a licence to skip the ownership check:
    signalling a recycled pid kills a stranger just as dead when you are in a
    hurry.
    """
    pid = int(instance.sidecarPid or 0)
    if pid <= 0 or _processHasExited(pid):
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        pass


def _processHasExited(pid: int) -> bool:
    """Whether `pid` is safe to stop signalling. `waitpid` is the whole answer.

    Deliberately **not** `os.kill(pid, 0)`. That probe asks "does some process
    have this pid", which is a different question from "is this still our
    sidecar", and the two diverge exactly where it is dangerous:
    `_observeSidecar` calls `Popen.poll()` on every reconcile tick, which reaps
    an exited sidecar and frees its pid for the kernel to hand to somebody else.
    A registry entry outliving its pid is therefore the ordinary case, not an
    exotic one, and a `kill(0)` probe against a recycled pid answers "alive" for
    a stranger's process, which the sweep then SIGTERMs and SIGKILLs.

    `ChildProcessError` is the definitive negative: the pid is not our child, or
    is no longer our child because something already reaped it. Either way it is
    not ours to signal, so it is reported as exited. The only case that returns
    `False` is `waitpid` reporting a live child of this process -- which is the
    per-run property the container half gets from the run token, and which a
    recorded integer cannot supply on its own.
    """
    try:
        waitedPid, _status = os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        # Not ours, or already reaped. Never signal it.
        return True
    except OSError:
        return True
    # (0, 0) means "our child, still running"; anything else means it is done.
    return waitedPid != 0


# ------------------------------------------------------------------- hooks


def installCrashCleanupHooks() -> None:
    """Install the signal and `atexit` hooks, idempotently.

    Public so a process that wants the net before it has launched anything can
    ask for it. Ordinary callers get it from `registerReclaimableInstance`.
    """
    with _registryLock:
        _installLifetimeHooksLocked()


def _installLifetimeHooksLocked() -> None:
    global _hooksInstalled
    if _hooksInstalled:
        return
    _hooksInstalled = True
    # Registered first, so that a failure to install the signal handlers below
    # still leaves the process with the net that covers the disjoint case.
    atexit.register(_atexitReclaim)
    for signalName in _RECLAIM_SIGNAL_NAMES:
        signalNumber = getattr(signal, signalName, None)
        if signalNumber is None:
            continue
        try:
            previous = signal.getsignal(signalNumber)
            signal.signal(signalNumber, _handleReclaimSignal)
        except (ValueError, OSError) as exc:
            # `signal.signal` refuses to run off the main thread. Say so once,
            # then carry on: `atexit` is still installed and still covers a
            # normal exit, so degrading is strictly better than refusing to
            # register the instance.
            LOG.warning(
                "local cleanup could not install a %s handler (not the main "
                "thread?); crash cleanup degrades to atexit only: %r",
                signalName,
                exc,
            )
            continue
        _previousSignalHandlers[int(signalNumber)] = previous


def _handleReclaimSignal(signalNumber: int, frame: object) -> None:
    """Sweep, then re-raise so the process's exit status stays honest.

    `signal.signal` and not `loop.add_signal_handler`, and that is not a style
    choice. `IsolatedAsyncioTestCase` builds a fresh event loop per test method,
    so a loop-bound handler exists only while a test body is running and is dead
    during `setUpClass` and `tearDownClass` -- which are the longest
    Docker-heavy windows in `flow_job_lifecycle_test` and therefore the windows
    a timeout is most likely to land in. A `signal.signal` handler is a property
    of the process and covers all of them.
    """
    global _reclaimInProgress, _watchdogExitSignalNumber

    if _reclaimInProgress:
        # Second signal while sweeping: give up, exactly as a second Ctrl-C
        # abandons a slow teardown. Restarting the sweep would reset the budget
        # and make an impatient operator's SIGTERM *extend* the shutdown.
        writeStderrDiagnostic(
            f"lumeflow local cleanup: signal {signalNumber} during reclaim; "
            "abandoning cleanup"
        )
        _raiseWithDefaultDisposition(signalNumber)
        return

    _reclaimInProgress = True
    _watchdogExitSignalNumber = int(signalNumber)
    try:
        reclaimAllBlocking(emit=writeStderrDiagnostic)
    finally:
        _reclaimInProgress = False
        _reraiseSignal(signalNumber=signalNumber, frame=frame)


def _atexitReclaim() -> None:
    """The `atexit` half of the net, which is not redundant with the signal half.

    The two cover disjoint cases. A SIGTERM whose default disposition runs never
    reaches `atexit` at all -- the process is terminated by the kernel -- so the
    signal handler is the only cover there. Conversely a second Ctrl-C that
    aborts a slow `finally`, a `sys.exit` from a harness that decided to stop,
    and an unhandled exception unwinding to the top all reach `atexit` without
    any signal being delivered.
    """
    if _reclaimInProgress:
        # The signal path is already sweeping, or has just abandoned one.
        return
    if not snapshotReclaimApis():
        # Nothing was ever registered, so there is no backend to ask and nothing
        # this process could have created. Gated on the backends rather than on
        # the registry, because an empty registry is one of the states discovery
        # exists to handle.
        return
    reclaimAllBlocking(emit=logDiagnostic)


def _reraiseSignal(*, signalNumber: int, frame: object) -> None:
    """Hand the signal on to whoever had it before we did.

    A harness that was timed out must not exit looking like one that passed, so
    the sweep never swallows the signal. Three cases, and each is a different
    exit status:

    * a previously installed Python handler is *called*, so whatever cleanup it
      performs still happens;
    * `SIG_IGN` is honoured, because a process that asked to ignore SIGTERM
      meant it;
    * `SIG_DFL`, the usual case, is restored and the signal re-sent to
      ourselves, which terminates the process with status `-SIGTERM` rather than
      with a zero that says the run succeeded.
    """
    previous = _previousSignalHandlers.get(int(signalNumber), signal.SIG_DFL)
    if previous is signal.SIG_IGN:
        return
    if previous is not None and previous is not signal.SIG_DFL and callable(previous):
        try:
            signal.signal(signalNumber, previous)
        except (ValueError, OSError):
            pass
        previous(signalNumber, frame)
        return
    _raiseWithDefaultDisposition(signalNumber)


def _raiseWithDefaultDisposition(signalNumber: int) -> None:
    try:
        signal.signal(signalNumber, signal.SIG_DFL)
    except (ValueError, OSError):
        pass
    try:
        os.kill(os.getpid(), signalNumber)
    except OSError:
        os._exit(128 + int(signalNumber))


# ---------------------------------------------------------------- watchdog


def _armWatchdog(*, budgetSeconds: float) -> bool:
    """SIGALRM at budget + 1s, whose handler exits the process outright.

    Not a fallback so much as the reason every other bound in this module is
    allowed to be approximate. Docker calls block, `logging` can deadlock, a
    lock taken in a signal handler can deadlock -- none of those are bounded by
    the budget arithmetic, because that arithmetic is only consulted *between*
    operations. This timer is the one bound that holds regardless, and it fires
    inside bazel's 15s window so the process's own exit status is the one
    observed rather than a SIGKILL's.

    The previous SIGALRM handler and any pending `ITIMER_REAL` are saved for
    `_disarmWatchdog` to put back. Keeping them would contradict this module's
    own rule about not changing a process's signal disposition as a side effect,
    and it is not academic: on the crash path the process is about to die and
    nothing notices, but the `atexit` path runs in a live, normally-exiting
    process whose SIGALRM would be silently stolen for the rest of its life.
    """
    global _watchdogPreviousHandler, _watchdogPreviousItimer, _watchdogArmedAt
    if not hasattr(signal, "SIGALRM") or not hasattr(signal, "setitimer"):
        return False
    try:
        previousHandler = signal.getsignal(signal.SIGALRM)
        signal.signal(signal.SIGALRM, _handleWatchdogAlarm)
        previousItimer = signal.setitimer(
            signal.ITIMER_REAL,
            max(float(budgetSeconds), 0.0) + _WATCHDOG_SLACK_SECONDS,
        )
    except (ValueError, OSError):
        return False
    _watchdogPreviousHandler = previousHandler
    _watchdogPreviousItimer = tuple(previousItimer or (0.0, 0.0))
    _watchdogArmedAt = time.monotonic()
    return True


def _disarmWatchdog() -> None:
    """Put SIGALRM back the way it was, timer included.

    A timer's remaining delay is reinstated minus the time the sweep took, which
    is the closest the kernel interface allows: `setitimer` reports how long the
    old timer had left but offers no way to restore its exact phase. An alarm
    that was already due is re-armed at the smallest positive delay rather than
    dropped, because `0.0` means "cancelled" and silently cancelling somebody's
    overdue alarm is the failure this function exists to prevent.
    """
    try:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        previousDelay, previousInterval = _watchdogPreviousItimer
        if previousDelay > 0.0:
            remaining = previousDelay - (time.monotonic() - _watchdogArmedAt)
            signal.setitimer(
                signal.ITIMER_REAL,
                max(remaining, _SMALLEST_ITIMER_SECONDS),
                previousInterval,
            )
        if _watchdogPreviousHandler is not None:
            signal.signal(signal.SIGALRM, _watchdogPreviousHandler)
    except (ValueError, OSError, TypeError):
        pass


def _handleWatchdogAlarm(signalNumber: int, frame: object) -> None:
    """Exit now, with a status shaped like the signal that started the sweep.

    `os._exit` and not `sys.exit`: the reason the watchdog fired is that
    something is wedged, and a normal exit would run `atexit` -- including this
    module's own callback -- straight back into it.
    """
    writeStderrDiagnostic(
        "lumeflow local cleanup: reclaim exceeded its budget; exiting without "
        "finishing. Containers from run "
        f"{PROCESS_RUN_TOKEN} may remain."
    )
    os._exit(128 + int(_watchdogExitSignalNumber))
