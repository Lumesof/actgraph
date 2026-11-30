"""The local operator executor: a native sidecar subprocess and a Docker operator.

This is a **development and test backend only**. It is not a deployment option,
not a fallback, and not a rollback target: no cluster can select it, no rendered
manifest references it, and it is constructed in-process by
`StandaloneGraphTestDriver`. Its entire purpose is to let an operator be
developed on one machine against the *same contract a Pod gives it*, which means
agreement with the Kubernetes backend is the design constraint rather than a
convenience.

What is the same as a Pod:

* the **same `sidecar_main` binary**, launched as a native subprocess instead
  of pulled as a container;
* the **same `OperatorWorkload`** message, with `kubernetes_placement` the only
  part ignored, and ignored wholesale;
* the operator's **argv and environment byte for byte**, and the **same socket
  path** -- the instance directory is bind-mounted at the Pod-contract mount
  point so the operator resolves `unix:///var/run/lumeflow/opnet/sidecar.sock`
  unchanged;
* the same permission model: the socket is `0660` and the operator container
  joins its owning group, which is what a Pod's `fsGroup` does. `--user` is
  never passed, because forcing a uid would override a customer image's own
  `USER` -- something Kubernetes never does -- and would produce an image that
  works in exactly one of the two places.

The differences are two flags only the sidecar sees. `--braft_opnet_sidecar_bind`
names a host path here and a shared `emptyDir` path in a Pod.
`--braft_opnet_sidecar_node_bind_token_path` names a `0400` host file in a `0700`
directory beside the instance directory here -- outside every path mounted into
the operator container -- and a Secret mounted into the sidecar container alone
in a Pod (design §5, §10.6). Everything the *operator* observes is identical.

What this backend deliberately does **not** claim: it is not evidence about the
platform. It says nothing about scheduling, anti-affinity, NetworkPolicy,
gVisor, or probe timing, each of which is a property of a cluster.

**Instance directories, and why there is no sweep for them.** One instance is
one directory under `LocalExecutorConfig.instanceRoot` -- `/tmp` by default --
named `<jobId[:8]>-<executorId[:8]>` and holding the socket, `instance.json`,
`sidecar.log`, `operator.log` and `sidecar.pid`. A Destroy that completed and
produced no evidence removes it; see `_removeInstanceDirectoryAfterDestroy` for
the full policy, for which operators it reaches in practice, and for why every
other teardown path keeps it.

Everything else accumulates, on purpose, and is reclaimed by a human. The
command is in `//docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md` §1 and is
deliberately spelled in exactly one place -- a reclaim loop copied into two
files is a reclaim loop that will be corrected in one of them.

There is deliberately **no age-based sweep in this process**. A concurrent job's
live directory is indistinguishable from a stale one -- the name carries no
timestamp and the mtime of a directory whose sidecar has not logged yet is
minutes old within seconds -- and this backend is used by CI jobs sharing a
host, where the run that loses that guess loses its socket.

The three lifecycle methods are the same as `KubernetesExecutor`'s -- same
names, same keyword arguments, and now literally the same argument and outcome
types, imported from `executor/workload_lifecycle.py` -- so
`ExecutorControlService._requireWorkloadExecutor`, which dispatches by
duck-typing exactly those three names, drives both backends through one code
path. Structural look-alikes are what this backend carried while those types
lived in the Kubernetes package, because nothing here may import from
`executor/kubernetes/`: that package's adapter pulls in the `kubernetes` wheel,
which has no business in a dev-only backend. The shared module carries no wheel,
so the look-alikes are gone and a drift between the two backends is now a build
error rather than an `AttributeError` on a launch path.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import subprocess
import time
from dataclasses import dataclass
from typing import Any, Mapping, Protocol

from grpclib.client import Channel

from lumecode.base.proto.grpc_health import health_grpc, health_pb2
from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.executor_types_pb2 import JobResult
from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import (
    DestroyOutcome,
    LaunchOutcome,
    ReconcileSnapshot,
    ReconcileStateWriter,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.executor.local import (
    docker_failure,
    local_cleanup,
    local_launch_spec,
    local_workload_status,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    DockerApi,
    DockerApiError,
    DockerApiTimeoutError,  # noqa: F401  re-exported for the control service
    ObservedContainer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    IntendedLocalWorkload,
    LocalExecutorConfig,
    LocalWorkloadValidationError,  # noqa: F401  re-exported; a ValueError subclass
)
from lumecode.actgraph.runtime.v1.executor.local.local_workload_status import (
    LocalWorkloadStatus,
    SidecarObservation,
)

LOG = logging.getLogger(__name__)
structuredLogger = lumesof_logging.getLogger(__name__)

#: The gRPC health service the sidecar reports its cold-path completion on. The
#: readiness gate is this check and **not** the socket file's existence: the
#: socket appears at `BuildAndStart` while Startup stays NOT_SERVING until
#: `markColdPathComplete()`, a window a network round trip wide. The sidecar
#: deliberately carries no tolerance for an operator that connects early, because
#: in a Pod the kubelet's startup probe removes that case; gating on the file
#: would manufacture the race locally and find it intermittently.
SIDECAR_STARTUP_HEALTH_SERVICE = "lumeflow.opnet.sidecar.Startup"

DEFAULT_SIDECAR_READY_TIMEOUT_SECONDS = 60.0
DEFAULT_SIDECAR_READY_POLL_SECONDS = 0.1
#: Docker's own default is 10s. The operator has to finish in-flight acks before
#: the sidecar goes away, so it is given twice that.
DEFAULT_CONTAINER_STOP_GRACE_SECONDS = 20.0
#: Slack added to the sidecar's own `--braft_opnet_sidecar_shutdown_grace_ms`
#: before escalating to SIGKILL, covering process exit and log flush.
SIDECAR_SIGKILL_SLACK_SECONDS = 5.0
#: The stop grace the *rollback* of a failed launch uses, deliberately not the
#: 20s above. That 20s exists so the operator can finish in-flight acks before
#: the sidecar goes away; a container being rolled back never reached a state
#: where an operator could hold any -- it either failed to start or was created
#: and never started -- so there is nothing to drain. The other half of the
#: argument is the failure that produces this path most often: a create that
#: timed out means the daemon is slow, and waiting 20s per container on a slow
#: daemon is how a rollback outlives the request that triggered it. Sized to
#: match `local_cleanup.CRASH_CONTAINER_STOP_GRACE_SECONDS`, which reaches the
#: same number from the same reasoning on the crash path.
FAILED_LAUNCH_CONTAINER_STOP_GRACE_SECONDS = 2.0
#: The stop grace `async_close` gives the operator container, and deliberately
#: not the 20s above either. The 20s buys the operator time to finish in-flight
#: acks *against a sidecar that is about to go away but a substrate that is
#: not*; a close is the whole process going down -- the sidecar, the OpNet node
#: it heartbeats to and the harness that owns both -- so there is nowhere for a
#: drained ack to land and nothing that would read it. The other half is cost:
#: `LocalExecutorController.async_close` runs one of these per operator in a
#: DAG, and 20s each is how a Ctrl-C comes to take a minute. Sized to match
#: `FAILED_LAUNCH_CONTAINER_STOP_GRACE_SECONDS` above and
#: `local_cleanup.CRASH_CONTAINER_STOP_GRACE_SECONDS`, which reach the same
#: number from the same reasoning on the other two teardown paths.
CLOSE_CONTAINER_STOP_GRACE_SECONDS = 2.0
#: How much of `sidecar.log` goes into a failure message.
_LOG_TAIL_BYTES = 4096

# --- Instance-directory reclamation -----------------------------------------
# Why an instance directory is kept, as a token in the retention log line.
#
# Named constants rather than inline strings because they are the *only* thing
# that distinguishes one retention from another to a reader or a test: the
# filesystem outcome is identical in every one of these cases -- the directory
# is still there -- so a test that asserted only "it survived" would pass for
# every guard including a guard that had been deleted. Asserting the token
# alongside the directory is what makes the individual guards separable.
RETAINED_LAUNCH_FAILURE = "launch_failure_recorded"
RETAINED_DIRECTORY_NOT_CREATED_HERE = "directory_not_created_by_this_launch"
RETAINED_NO_CONTAINER_OBSERVED = "no_container_observed"
RETAINED_CONTAINER_OOM_KILLED = "container_oom_killed"
RETAINED_CONTAINER_EXIT_NOT_CLEAN = "container_exit_not_clean"
RETAINED_OPERATOR_LOG_CAPTURE_FAILED = "operator_log_capture_failed"
RETAINED_OPERATOR_LOG_STILL_STREAMING = "operator_log_still_streaming"
RETAINED_SIDECAR_LOG_NOT_EMPTY = "sidecar_log_not_empty"
RETAINED_OPERATOR_LOG_NOT_EMPTY = "operator_log_not_empty"
RETAINED_UNEXPECTED_DIRECTORY_CONTENT = "unexpected_directory_content"

#: How long a Destroy waits for the operator's log follower to finish before it
#: measures the file. The container has already been removed by then, so the
#: daemon's stream is closed and the follower's remaining work is whatever is
#: still in flight -- milliseconds. The bound is generous because overrunning it
#: costs a retained directory and nothing else, while cutting it short costs the
#: last thing the operator ever said.
OPERATOR_LOG_DRAIN_SECONDS = 5.0

_KNOWN_RECONCILE_STATES = frozenset(
    (
        executor_control_service_pb2.RECONCILE_UNKNOWN,
        executor_control_service_pb2.RECONCILE_INTENDED,
        executor_control_service_pb2.RECONCILE_OBSERVED,
        executor_control_service_pb2.RECONCILE_DESTROYING,
    )
)


class LocalSpecConflictError(RuntimeError):
    """A container at the managed name diverges from the intended workload.

    Terminal by design and the exact counterpart of
    `KubernetesSpecConflictError`: the executor does not patch, does not delete
    and recreate, and does not adopt a divergent container. Adopting one would
    mean a job runs something other than what it asked for.
    """


class LocalTerminalWorkloadError(RuntimeError):
    """A managed container that had been observed is gone.

    Somebody ran `docker rm`. Treated as job failure rather than as a signal to
    recreate, because recreating would resurrect a workload a human deliberately
    removed. The direct analogue of `KubernetesTerminalWorkloadError`.
    """


class LocalReconcileStateError(RuntimeError):
    """The durable reconciliation state forbids the requested operation."""


class LocalSidecarStartupError(RuntimeError):
    """The sidecar process did not reach startup health."""


@dataclass
class _SidecarProcess:
    """The sidecar subprocess plus the file its output goes to."""

    process: subprocess.Popen
    logPath: str
    argv: tuple[str, ...]
    shutdownGraceMs: int


class LocalExecutor(Executor):
    """Runs one operator instance as a sidecar subprocess plus a container."""

    def __init__(
        self,
        node_name: str,
        *,
        sidecarBinaryPath: str,
        api: DockerApi,
        reclaimApi: local_cleanup.BlockingReclaimApi | None = None,
        config: LocalExecutorConfig | None = None,
        sidecarReadyTimeoutSeconds: float = DEFAULT_SIDECAR_READY_TIMEOUT_SECONDS,
        sidecarReadyPollSeconds: float = DEFAULT_SIDECAR_READY_POLL_SECONDS,
        containerStopGraceSeconds: float = DEFAULT_CONTAINER_STOP_GRACE_SECONDS,
        monotonic: Any = time.monotonic,
        async_sleep: Any = asyncio.sleep,
    ) -> None:
        super().__init__(node_name)
        normalizedBinary = (sidecarBinaryPath or "").strip()
        if not normalizedBinary:
            raise ValueError("sidecarBinaryPath must be provided.")
        if api is None:
            raise ValueError("api must be provided.")
        self._sidecarBinaryPath = normalizedBinary
        self._api = api
        # Injected, never sniffed off `api`. `BlockingReclaimApi` is a separate
        # protocol from `DockerApi` on purpose -- its calls run on the calling
        # thread, from a signal handler, with no event loop to schedule a
        # coroutine on -- and the two are not the same object in production:
        # `DockerClientAdapter` talks to the daemon over a shared client and a
        # thread pool, while `DockerCliReclaimer` shells out to the `docker` CLI
        # precisely so the crash path shares nothing with a client that may be
        # wedged.
        #
        # An earlier version asked `isinstance(api, BlockingReclaimApi)`. That
        # cannot work: `runtime_checkable` protocols match method *names* and
        # never signatures, so a `DockerApi` that one day grew an unrelated
        # `listOwnedContainers` would be silently treated as sweepable and then
        # fail as an `AttributeError` inside a signal handler -- the exact hole
        # the check existed to prevent.
        #
        # `None` is not a silent degradation; it is the honest answer for a
        # backend that cannot reclaim. `_registerForCrashReclaim` then registers
        # nothing and installs no hooks, rather than filling the registry with
        # entries promising a reclamation that cannot happen.
        self._reclaimApi = reclaimApi
        self._config = config or LocalExecutorConfig()
        self._sidecarReadyTimeoutSeconds = float(sidecarReadyTimeoutSeconds)
        self._sidecarReadyPollSeconds = max(float(sidecarReadyPollSeconds), 0.01)
        self._containerStopGraceSeconds = float(containerStopGraceSeconds)
        self._monotonic = monotonic
        self._async_sleep = async_sleep
        # Serializes Launch against Destroy for this executor, exactly as the
        # Kubernetes backend does: the deterministic name makes a second Launch
        # address the same container, but the lock is what keeps two from racing
        # the same create, and what keeps a Launch from racing a teardown.
        self._launchLock = asyncio.Lock()
        self._intended: IntendedLocalWorkload | None = None
        self._sidecar: _SidecarProcess | None = None
        self._containerId: str = ""
        #: "we created it once", which is what separates a pre-launch absence
        #: (PENDING) from a container somebody removed (FAILED, never recreated).
        self._hasObservedContainer = False
        self._destroyRequested = False
        self._failureReason = ""
        self._failureMessage = ""
        #: Whether *this* launch created the instance directory. Only a
        #: directory this process made is one this process may remove: the
        #: adoption paths return before `_prepareInstanceDirectory` and leave a
        #: directory that belongs to whichever run did create it, whose logs are
        #: that run's account and not ours to judge empty.
        self._instanceDirectoryPrepared = False
        #: Whether the operator log follower failed to attach. Distinct from
        #: `operator.log` being empty, and the distinction is the whole point:
        #: a file that was never written to is not evidence that the operator
        #: wrote nothing, which is exactly what `_async_attachOperatorLogs`'s
        #: docstring refuses to let an empty file mean.
        self._operatorLogCaptureFailed = False

    def getSidecarBinaryPath(self) -> str:
        return self._sidecarBinaryPath

    def getReclaimApi(self) -> local_cleanup.BlockingReclaimApi | None:
        """The crash reclaimer this executor registers against, or `None`.

        Read-only. It exists so the controller's wiring can be asserted without
        a launch, which needs a daemon, an image and a live sidecar; the launch
        path's own registration is asserted through the registry instead.
        """
        return self._reclaimApi

    def getConfig(self) -> LocalExecutorConfig:
        return self._config

    def getInstanceRoot(self) -> str:
        return self._config.instanceRoot

    def getIntendedWorkload(self) -> IntendedLocalWorkload | None:
        return self._intended

    def getSidecarProcessId(self) -> int:
        """The pid of the sidecar subprocess, or 0 when there is none.

        Read-only, and it exists because the crash-cleanup registry has to
        record a pid it can signal without an event loop. Reaching into
        `_sidecar.process.pid` from outside would make the crash path depend on
        a private field's shape, which is exactly the kind of coupling that
        breaks silently on the day it matters.
        """
        sidecar = self._sidecar
        return 0 if sidecar is None else int(sidecar.process.pid)

    # ---------------------------------------------------------------- Launch

    async def async_launchWorkload(
        self,
        *,
        workload: executor_control_service_pb2.OperatorWorkload,
        snapshot: ReconcileSnapshot,
        stateWriter: ReconcileStateWriter,
    ) -> LaunchOutcome:
        """Validate, then start the sidecar and the operator container.

        Never blocks on operator readiness: it returns once the container is
        started, and readiness is the caller's polling problem. It *does* block
        on the sidecar's startup health, because the operator container must not
        exist before the sidecar is serving.
        """
        async with self._launchLock:
            # Every validation runs before any side effect, so a bad workload
            # never creates a directory, never spawns a process, and never
            # advances the reconciliation state.
            # The run token is supplied *here* rather than read inside the
            # renderer, which takes it as an input and defaults it to empty. That
            # split is what keeps the renderer pure -- every test of it is a test
            # of its arguments and not of the interpreter it runs in -- and this
            # is the one place that knows the process it is rendering for. The
            # value ends up on the container as
            # `local_launch_spec.LABEL_MANAGED_BY_KEY`, which is the sole input
            # to what a crash sweep believes it is allowed to delete: without it
            # the sweep's discovery filter matches nothing this process created,
            # and a create that landed with its registration lost stays behind
            # forever.
            intended = local_launch_spec.buildIntendedLocalWorkload(
                workload,
                config=self._config,
                socketGroupId=self._resolveSocketGroupId(),
                managedByToken=local_cleanup.PROCESS_RUN_TOKEN,
            )

            if snapshot.reconcileState not in _KNOWN_RECONCILE_STATES:
                raise LocalReconcileStateError(
                    f"unknown reconcile state: {snapshot.reconcileState}"
                )
            if snapshot.reconcileState == executor_control_service_pb2.RECONCILE_DESTROYING:
                raise LocalReconcileStateError(
                    "executor is being destroyed; complete the Destroy before "
                    "launching again."
                )

            self._intended = intended
            self._destroyRequested = False
            self._instanceDirectoryPrepared = False
            self._operatorLogCaptureFailed = False

            if snapshot.reconcileState == executor_control_service_pb2.RECONCILE_OBSERVED:
                # A Launch on an already-observed row must not resurrect a
                # container that was removed after it existed, so the observation
                # is rechecked rather than assumed.
                existing = await self._api.async_findContainerByName(
                    name=intended.containerName
                )
                if existing is None:
                    raise LocalTerminalWorkloadError(
                        "the managed operator container was removed after it "
                        "existed; it is not recreated."
                    )
                self._requireMatchingContainer(existing=existing, intended=intended)
                self._adoptContainer(existing)
                await stateWriter.async_recordObserved()
                return self._buildLaunchOutcome(
                    intended=intended,
                    container=existing,
                    message="adopted the existing operator container",
                )

            # Durable before anything is spawned. A crash between this write and
            # the observation below resolves deterministically instead of leaving
            # a sidecar and a container nothing knows about.
            await stateWriter.async_recordIntended(
                namespace=local_launch_spec.LOCAL_NAMESPACE,
                deploymentName=intended.containerName,
                canonicalSpecHash=intended.canonicalSpecHash,
            )

            existing = await self._api.async_findContainerByName(
                name=intended.containerName
            )
            if existing is not None:
                # The duplicate-Launch signal. Resolved against ownership and the
                # canonical hash, never by deleting whatever is there.
                self._requireMatchingContainer(existing=existing, intended=intended)
                self._adoptContainer(existing)
                await stateWriter.async_recordObserved()
                return self._buildLaunchOutcome(
                    intended=intended,
                    container=existing,
                    message="resolved a name conflict against a matching container",
                )

            self._prepareInstanceDirectory(intended)
            # Before the sidecar exists, which reads it at startup. Removed by
            # every stop of the sidecar: `_async_stopSidecar` here, the crash
            # sweep through the registry entry's `nodeBindTokenPath`, and a
            # Destroy from a process that launched nothing, from the ids.
            try:
                self._writeNodeBindTokenFile(
                    intended=intended,
                    token=workload.node_bind_token,
                )
                await self._async_startSidecar(intended)
            except BaseException:
                # No sidecar to stop, so the stop below never runs for it.
                self._removeNodeBindTokenBestEffort(intended)
                raise
            try:
                await self._async_awaitSidecarStartupHealth(intended)
            except Exception:
                await self._async_stopSidecar(intended=intended, reason="startup failed")
                # The sidecar is gone and no container was ever created, so
                # nothing of this instance survives for a sweep to reclaim.
                # Deregistered only now, and only because that is true.
                self._deregisterFromCrashReclaim(intended)
                raise

            try:
                # Pulled before create so a missing or unauthorized image is
                # attributable to the pull, not to an opaque create failure.
                await self._api.async_pullImage(image=intended.operatorRunSpec.image)
            except DockerApiError as exc:
                await self._async_stopSidecar(
                    intended=intended,
                    reason="operator image pull failed",
                )
                self._deregisterFromCrashReclaim(intended)
                return self._recordImagePullFailure(intended=intended, exc=exc)

            # This instance is already in the crash registry, under this
            # container's name, and has been since the sidecar's pid existed --
            # see `_async_startSidecar`. Registering *before* the create is not a
            # detail of where the call sits: `DockerApiTimeoutError`'s own
            # docstring says a create that times out may have landed, so a
            # registration that happened after a successful create would be
            # exactly the one the failure skips, and the container it would have
            # named is the one nothing can then find. It is the same argument as
            # `recordIntended` before the create, applied to the in-process
            # registry rather than to the durable row.
            containerId = ""
            try:
                containerId = await self._api.async_createContainer(
                    spec=intended.operatorRunSpec
                )
                await self._api.async_startContainer(containerId=containerId)
            except BaseException as exc:
                # `BaseException`, so a cancelled Launch rolls back too. A
                # teardown that fires only for `Exception` leaves the container
                # and the sidecar behind on exactly the path -- Ctrl-C, a task
                # cancelled by a deadline -- where nothing else is going to
                # collect them either.
                await self._async_rollbackFailedLaunch(
                    intended=intended,
                    containerId=containerId,
                    reason=f"{type(exc).__name__}: {exc}",
                )
                raise
            # Attached *after* start, and that ordering is the whole point.
            # Following a container that is still `created` returns immediately
            # with zero bytes -- the daemon has no stream to give -- so attaching
            # in the create/start window captures nothing at all. Nothing is lost
            # by waiting: the json-file log driver retains the container's entire
            # output, so a follow that attaches after the first bytes were
            # written still replays them from the beginning.
            await self._async_attachOperatorLogs(
                containerId=containerId,
                logPath=intended.getOperatorLogPath(),
            )

            self._containerId = containerId
            self._hasObservedContainer = True
            self._failureReason = ""
            self._failureMessage = ""

            # Only now is the container known to exist. This write is what
            # separates a create that never landed from one removed afterwards.
            await stateWriter.async_recordObserved()
            observed = await self._async_tryInspect(containerId)
            return self._buildLaunchOutcome(
                intended=intended,
                container=observed,
                message="started the sidecar and the operator container",
            )

    async def _async_attachOperatorLogs(
        self,
        *,
        containerId: str,
        logPath: str,
    ) -> None:
        """Attach the operator log follower without letting it fail the launch.

        Log capture is not worth tearing down a container that started, so the
        Docker-layer failures are absorbed -- but they are absorbed *loudly* and
        by name. A blanket `suppress(Exception)` here would make a capture that
        never happened indistinguishable from an operator that printed nothing,
        and the empty file would then be read as evidence about the image. Any
        exception that is not a Docker failure is a bug in this executor and
        propagates.
        """
        try:
            await self._api.async_streamContainerLogs(
                containerId=containerId,
                logPath=logPath,
            )
        except (DockerApiError, DockerApiTimeoutError) as exc:
            # Recorded, not only logged. The sentence above -- an empty
            # `operator.log` must never be read as evidence about the image --
            # is a claim on every later reader of that file, and the
            # instance-directory reclamation is one: it deletes a directory
            # whose logs are empty, and a capture that never happened produces
            # exactly that emptiness while proving nothing. The flag is what
            # keeps this method's own docstring true downstream instead of only
            # here.
            self._operatorLogCaptureFailed = True
            structuredLogger.warning(
                "LocalExecutor could not attach the operator log follower; "
                f"{logPath} will stay empty and says nothing about the operator "
                f"container_id={containerId}: {exc}",
                event="lumeflow.executor.local.operator_log_attach_failed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )

    async def _async_rollbackFailedLaunch(
        self,
        *,
        intended: IntendedLocalWorkload,
        containerId: str,
        reason: str,
    ) -> None:
        """Undo a create/start that raised: container first, then the sidecar.

        The two steps between the pull and `recordObserved` were the only ones
        on this path with no rollback, while every step around them has one --
        the startup-health gate and the image pull both stop the sidecar before
        they give up. A raise from `async_createContainer` or
        `async_startContainer` therefore left a created container *and* a
        running sidecar behind, and the only thing that ever removed a container
        was Destroy, which this launch never reached.

        The order is the one the whole package uses: container, then sidecar.
        Here it is not about draining acks -- there are none, the operator never
        ran -- but keeping one teardown order means there is one to remember.

        **The sidecar stop is in a `finally`, and that is the whole shape of
        this method.** The container step is three awaits against the daemon --
        the lookup, the stop, the remove -- and the failure that produces this
        path most often is a create that timed out, which means that daemon is
        slow and will fail those three just as readily. Running the sidecar stop
        only when the container step succeeded would therefore skip it on the
        *likely* rollback rather than on an exotic one, leaking a process for
        the life of Executor Control every time a slow daemon failed a launch.

        Each step swallows its own failure and neither can suppress the other:
        this method runs inside an `except` block whose `raise` carries the
        diagnosis, and a rollback that raised would replace that diagnosis with
        a secondary failure about the cleanup -- which is how a launch failure
        comes to be reported as a Docker error nobody can trace back to the
        launch. What a failed step costs is stated in its own log line and in
        the registry entry it leaves behind, not in this one's return value.
        """
        # Read before anything is torn down: `_async_stopSidecar` lets go of the
        # process handle as its first act, so `getSidecarProcessId` answers 0
        # from inside the failure path below -- naming pid 0 in the one log line
        # a reader would use to go find the leaked process.
        sidecarPid = self.getSidecarProcessId()
        containerReclaimed = False
        try:
            await self._async_removeManagedContainer(
                intended=intended,
                containerId=containerId,
                stopGraceSeconds=FAILED_LAUNCH_CONTAINER_STOP_GRACE_SECONDS,
                refusalContext="a launch rollback",
                refusalEvent="lumeflow.executor.local.rollback_refused_not_owned",
            )
            containerReclaimed = True
        except BaseException as exc:  # noqa: BLE001 - see the docstring
            structuredLogger.error(
                "LocalExecutor could not remove the container a failed launch "
                "left behind; it remains on the daemon and only the crash "
                f"sweep will now reclaim it name={intended.containerName} "
                f"container_id={containerId} launch_failure={reason}: {exc!r}",
                event="lumeflow.executor.local.launch_rollback_container_failed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
        finally:
            try:
                await self._async_stopSidecar(
                    intended=intended,
                    reason=f"launch failed: {reason}",
                )
            except BaseException as exc:  # noqa: BLE001 - see the docstring
                structuredLogger.error(
                    "LocalExecutor could not stop the sidecar of a failed "
                    f"launch; pid={sidecarPid} may still be running "
                    f"name={intended.containerName} "
                    f"launch_failure={reason}: {exc!r}",
                    event="lumeflow.executor.local.launch_rollback_sidecar_failed",
                    attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
                )
        if containerReclaimed:
            # Only when the container step ran to completion. It raises when the
            # container is still on the daemon, and that container is precisely
            # the one the crash sweep still has to try -- so its entry stays.
            self._deregisterFromCrashReclaim(intended)

    async def _async_removeManagedContainer(
        self,
        *,
        intended: IntendedLocalWorkload,
        containerId: str,
        stopGraceSeconds: float,
        refusalContext: str,
        refusalEvent: str,
    ) -> None:
        """Remove the container at the managed name, if it is ours.

        The one spelling of stop-then-remove for the two teardowns that are not
        Destroy -- the rollback of a failed launch and `async_close` -- because
        the three questions it answers are the same on both: is there a
        container at all, is it ours, and can we say it is gone. What differs
        between the callers is the stop grace and which teardown the refusal
        names, so those are arguments; `refusalEvent` is passed as a literal
        from each call site rather than built here by interpolation, so every
        event name this module emits stays greppable as a string.

        Returns nothing and says everything by raising. An earlier version
        returned a bool, and every one of its `return` statements returned
        `True` -- absent container, refused stranger, successful removal -- so
        the caller's check on it was unconditional and the comment beside that
        check described a path the value could not produce. The condition that
        actually matters is "did this run to the end", which is what the absence
        of an exception already means.

        `containerId` is empty whenever `async_createContainer` raised, and that
        is not the same as "no container exists": a create that times out may
        have landed, which `DockerApiTimeoutError`'s docstring says outright.
        Resolving by the deterministic name is what finds that container, and it
        is the whole reason this method does not simply return when it has no id.
        The same fallback is what makes this usable from `async_close`, where an
        `Executor Control` that adopted a container it did not create in this
        process has a name and no id at all.

        The ownership gate is the same one Destroy uses, against the same label,
        and for the same reason: a container at the managed name that this
        executor did not create is never removed, because nothing here can tell
        an orphan from something a human deliberately put there. A stranger is a
        *successful* teardown -- container names are unique, so a stranger at
        the name proves our own container does not exist, and the registry entry
        the caller then drops is naming a container that will never be there.
        """
        observed: ObservedContainer | None = None
        if containerId:
            observed = await self._async_tryInspect(containerId)
        if observed is None:
            observed = await self._api.async_findContainerByName(
                name=intended.containerName
            )
        if observed is None:
            # Nothing to remove, and the caller deregisters. There is one window
            # that leaves open: a create that timed out, landed, and had not yet
            # become visible to the lookup, whose container appears after the
            # entry is gone. `local_cleanup._discoverUnregisteredInstances`
            # exists for exactly that -- it asks the backend for every container
            # carrying this run's token, registered or not -- so the container is
            # still reclaimed, provided a `reclaimApi` was supplied. A run with
            # none leaves this window uncovered, which is the price of being
            # honest about a backend that cannot reclaim.
            return
        if not self._containerIsOwned(
            container=observed,
            executorId=intended.executorId,
        ):
            structuredLogger.error(
                "LocalExecutor refused to remove a container it does not own "
                f"during {refusalContext} name={intended.containerName} "
                f"labels={dict(observed.labels)}",
                event=refusalEvent,
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
            return
        await self._api.async_stopContainer(
            containerId=observed.containerId,
            timeoutSeconds=stopGraceSeconds,
        )
        await self._api.async_removeContainer(containerId=observed.containerId)

    def _registerForCrashReclaim(
        self,
        intended: IntendedLocalWorkload,
        *,
        sidecarPid: int,
    ) -> None:
        """Record this instance with `local_cleanup`, installing its hooks.

        A no-op when this executor was built without a `reclaimApi`. That is
        the honest outcome and not a degraded one: the registry is what a crash
        sweep reclaims *from*, so an entry naming a backend that cannot perform
        a blocking stop-and-remove would promise a reclamation that ends as an
        `AttributeError` inside a signal handler.
        """
        if self._reclaimApi is None:
            return
        local_cleanup.registerReclaimableInstance(
            local_cleanup.ReclaimableInstance(
                containerName=intended.containerName,
                executorId=intended.executorId,
                instanceDir=intended.instanceDir,
                reclaimApi=self._reclaimApi,
                sidecarPid=int(sidecarPid),
                nodeBindTokenPath=intended.nodeBindTokenPath,
            )
        )

    def _deregisterFromCrashReclaim(self, intended: IntendedLocalWorkload) -> None:
        """Forget an instance whose resources are confirmed gone.

        Never called speculatively. The registry is what a crash sweep reclaims
        from, so an entry dropped while its container is still on the daemon is
        a container nothing will ever remove.
        """
        self._deregisterReclaimEntry(
            executorId=intended.executorId,
            containerName=intended.containerName,
        )

    def _deregisterReclaimEntry(
        self,
        *,
        executorId: str,
        containerName: str,
    ) -> None:
        """The same by key, for Destroy, which has ids and a container name but
        no rendered workload to take them off."""
        local_cleanup.deregisterReclaimableInstance(
            executorId=executorId,
            containerName=containerName,
        )

    def _recordImagePullFailure(
        self,
        *,
        intended: IntendedLocalWorkload,
        exc: DockerApiError,
    ) -> LaunchOutcome:
        """Record an image-pull failure the way a kubelet reports one.

        `ErrImagePull` is not an arbitrary string: it is a member of
        `workload_status.IMAGE_PULL_FAILURE_REASONS`, so Flow Server bounds a
        local pull failure across consecutive polls and then fails the job naming
        the image -- identical to the cluster path. Reporting a generic failure
        here would classify as a terminal container failure and lose the cause.
        """
        self._failureReason = local_workload_status.REASON_IMAGE_PULL_FAILURE
        self._failureMessage = (
            f"failed to pull operator image {intended.operatorRunSpec.image}: "
            f"{docker_failure.formatDockerFailureDetails(exc.details)}"
        )
        structuredLogger.warning(
            "LocalExecutor operator image pull failed "
            f"image={intended.operatorRunSpec.image} "
            f"category={exc.details.category} message={exc.details.message}",
            event="lumeflow.executor.local.image_pull_failed",
            attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
        )
        return LaunchOutcome(
            # PENDING rather than FAILED, so the caller keeps polling and the
            # image-pull bound is what fails the job. See the docstring.
            launchStatus=executor_control_service_pb2.LAUNCH_STATUS_PENDING,
            namespace=local_launch_spec.LOCAL_NAMESPACE,
            deploymentName=intended.containerName,
            canonicalSpecHash=intended.canonicalSpecHash,
            message=self._failureMessage,
        )

    def _buildLaunchOutcome(
        self,
        *,
        intended: IntendedLocalWorkload,
        container: ObservedContainer | None,
        message: str,
    ) -> LaunchOutcome:
        running = container is not None and (
            container.running or (container.status or "").lower() == "running"
        )
        return LaunchOutcome(
            launchStatus=(
                executor_control_service_pb2.LAUNCH_STATUS_RUNNING
                if running
                else executor_control_service_pb2.LAUNCH_STATUS_PENDING
            ),
            namespace=local_launch_spec.LOCAL_NAMESPACE,
            deploymentName=intended.containerName,
            canonicalSpecHash=intended.canonicalSpecHash,
            message=message,
        )

    def _adoptContainer(self, container: ObservedContainer) -> None:
        self._containerId = container.containerId
        self._hasObservedContainer = True

    def _requireMatchingContainer(
        self,
        *,
        existing: ObservedContainer,
        intended: IntendedLocalWorkload,
    ) -> None:
        if not self._containerIsOwned(
            container=existing,
            executorId=intended.executorId,
        ):
            structuredLogger.warning(
                "LocalExecutor observed a container it does not own at a managed "
                f"name name={intended.containerName} labels={dict(existing.labels)}",
                event="lumeflow.executor.local.orphan_observed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
            raise LocalSpecConflictError(
                "a container at the managed name is not owned by this executor "
                f"name={intended.containerName}"
            )
        observedHash = existing.getLabel(local_launch_spec.LABEL_SPEC_HASH_KEY)
        if observedHash != intended.canonicalSpecHash:
            raise LocalSpecConflictError(
                "the container at the managed name does not match the intended "
                f"workload name={intended.containerName} "
                f"intended_hash={intended.canonicalSpecHash} "
                f"observed_hash={observedHash}"
            )

    @staticmethod
    def _containerIsOwned(*, container: ObservedContainer, executorId: str) -> bool:
        """Whether this executor created this container.

        Ownership, and nothing about the spec. Only this backend writes
        `lumeflow-executor-id`, and only with the id of the executor the container
        is created for, so the label is sufficient and it is derivable from the
        metadata row alone -- no workload and no recorded hash required.

        Kept separate from the hash comparison because the two questions have
        different answers for Destroy: a container of ours whose spec has drifted
        is still ours to reap, while a container that is not ours must not be
        touched no matter what its spec says.
        """
        return container.getLabel(local_launch_spec.LABEL_EXECUTOR_ID_KEY) == executorId

    # ------------------------------------------------------------- GetStatus

    async def async_getWorkloadStatus(
        self,
        *,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
    ) -> LocalWorkloadStatus:
        """Read-only inspection of the sidecar process and the container.

        No side effects, safe for polling, and it never repairs anything.
        Repairing on read would make the polling frequency a correctness input.
        """
        containerName = snapshot.deploymentName or self._resolveContainerName(identity)
        container: ObservedContainer | None = None
        if containerName:
            container = await self._api.async_findContainerByName(name=containerName)
            if container is not None and not self._containerIsOwned(
                container=container,
                executorId=identity.executorId,
            ):
                return LocalWorkloadStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                    message=(
                        "the container at the managed name is not owned by this "
                        f"executor name={containerName}"
                    ),
                    detail=None,
                )
        hasObserved = self._hasObservedContainer or (
            snapshot.reconcileState == executor_control_service_pb2.RECONCILE_OBSERVED
        )
        return local_workload_status.mapLocalWorkloadStatus(
            container=container,
            sidecar=self._observeSidecar(),
            hasObservedContainer=hasObserved,
            destroyRequested=self._destroyRequested,
            failureReason=self._failureReason,
            failureMessage=self._failureMessage,
        )

    def _observeSidecar(self) -> SidecarObservation:
        sidecar = self._sidecar
        if sidecar is None:
            # `alive=None` on purpose. An Executor Control that restarted has an
            # orphaned sidecar it did not spawn and cannot poll; guessing "dead"
            # would report a healthy job as failed on every restart.
            return SidecarObservation()
        exitCode = sidecar.process.poll()
        if exitCode is None:
            return SidecarObservation(alive=True)
        return SidecarObservation(
            alive=False,
            exitCode=int(exitCode),
            logTail=self._readLogTail(sidecar.logPath),
        )

    # --------------------------------------------------------------- Destroy

    async def async_destroyWorkload(
        self,
        *,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
        stateWriter: ReconcileStateWriter,
    ) -> DestroyOutcome:
        """Tear the container down first, then the sidecar.

        The order is not a preference. The sidecar's SIGTERM handler runs an
        ordered shutdown -- stop the delivery pumps, `nackAll` every consumer
        handle, drain -- that assumes the operator has stopped producing, which is
        exactly what native-sidecar termination ordering guarantees in a Pod.
        Reversing it cuts acks off mid-flight, so messages that should nack
        cleanly instead wait out the substrate visibility timeout: intermittent
        redelivery delays that the cluster never produces and that would be
        blamed on the operator.

        Every step treats "already gone" as success, which is what makes Destroy
        idempotent. Serialized against Launch on the same lock.
        """
        async with self._launchLock:
            try:
                return await self._async_destroyWorkloadLocked(
                    identity=identity,
                    snapshot=snapshot,
                    stateWriter=stateWriter,
                )
            finally:
                if self._intended is None:
                    # This process launched nothing for the executor, so no
                    # sidecar stop removed a token file a previous process may
                    # have left. Its location is a function of the ids alone.
                    self._removeNodeBindTokenFilesBestEffort(
                        *local_launch_spec.buildNodeBindTokenPaths(
                            instanceRoot=self._config.instanceRoot,
                            jobId=identity.jobId,
                            executorId=identity.executorId,
                        )
                    )

    async def _async_destroyWorkloadLocked(
        self,
        *,
        identity: WorkloadIdentity,
        snapshot: ReconcileSnapshot,
        stateWriter: ReconcileStateWriter,
    ) -> DestroyOutcome:
        self._destroyRequested = True
        # Read before the clear below, not after: the instance-directory policy
        # asks "did this instance ever record a launch failure", and the very
        # next statement is the one that erases the answer.
        launchFailureRecorded = bool(self._failureReason)
        # A recorded launch failure describes a launch, and this executor is no
        # longer launching. Left set it would outrank every later observation in
        # the status mapper and report a torn-down executor as still pending on
        # an image pull.
        self._failureReason = ""
        self._failureMessage = ""
        containerName = snapshot.deploymentName or self._resolveContainerName(identity)
        # The registry is keyed by the id the entry was registered under, which
        # is the rendered workload's. The identity's id is the fallback for a
        # Destroy reaching an executor that launched nothing in this process --
        # where there is no entry to remove and the call is a no-op anyway.
        registeredExecutorId = (
            self._intended.executorId
            if self._intended is not None
            else identity.executorId
        )
        if not containerName:
            await self._async_stopSidecar(intended=self._intended, reason="destroy")
            if self._intended is not None:
                self._deregisterFromCrashReclaim(self._intended)
            return DestroyOutcome(
                completed=True,
                message="no local resource was ever recorded for this executor",
            )

        container = await self._api.async_findContainerByName(name=containerName)
        if container is not None and not self._containerIsOwned(
            container=container,
            executorId=identity.executorId,
        ):
            # Ownership only, deliberately not the spec hash: our own container
            # with a drifted hash is still ours to reap, and refusing it would
            # leak a running container forever, since the metadata is retained
            # and every retry would refuse again. A container that is not ours is
            # never deleted -- the executor cannot tell an orphan from something
            # a human deliberately preserved.
            structuredLogger.error(
                "LocalExecutor refused to destroy a container it does not own "
                f"name={containerName} labels={dict(container.labels)}",
                event="lumeflow.executor.local.destroy_refused_not_owned",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
            # The container is refused; the *sidecar* is still ours and is torn
            # down. This refusal is terminal -- every retry re-reads the same
            # foreign container and refuses identically -- so a sidecar left
            # running here is a process leaked for the life of Executor Control.
            # It also has nothing left to serve: container names are unique, so a
            # stranger at the managed name means this executor's own operator
            # container does not exist.
            await self._async_stopSidecar(
                intended=self._intended,
                reason="destroy refused: a container this executor does not own "
                "is at the managed name",
            )
            # Deregistered even though this Destroy failed, and *because* of what
            # it found. A registry entry is a container *name*, and the crash
            # sweep stops and removes what that name resolves to. Container names
            # are unique, so a stranger at the managed name means our own
            # container does not exist -- and leaving the entry registered would
            # point the sweep at the very container this branch just refused to
            # delete, reaching by SIGTERM what the ownership gate forbade.
            self._deregisterReclaimEntry(
                executorId=registeredExecutorId,
                containerName=containerName,
            )
            return DestroyOutcome(
                completed=False,
                orphanAtManagedName=True,
                message=(
                    "refusing to delete the container at the managed name: it is "
                    f"not owned by this executor name={containerName}"
                ),
            )

        # Written before any deletion, so a restart mid-Destroy resumes the
        # Destroy rather than misreading it as a launch that never landed.
        await stateWriter.async_recordDestroying()

        if container is not None:
            try:
                await self._api.async_stopContainer(
                    containerId=container.containerId,
                    timeoutSeconds=self._containerStopGraceSeconds,
                )
                await self._api.async_removeContainer(containerId=container.containerId)
            except DockerApiTimeoutError as exc:
                return DestroyOutcome(
                    completed=False,
                    message=f"operator container teardown timed out: {exc}",
                )
            except DockerApiError as exc:
                LOG.warning(
                    f"LocalExecutor destroy container teardown failed "
                    f"name={containerName}: {exc}"
                )
                return DestroyOutcome(
                    completed=False,
                    message=f"operator container teardown failed: {exc}",
                )

        await self._async_stopSidecar(intended=self._intended, reason="destroy")
        self._containerId = ""
        # Last, after the container was removed and the sidecar terminated. Both
        # resources are confirmed gone -- the early returns above are the paths
        # where they are not -- so the entry has nothing left to describe.
        self._deregisterReclaimEntry(
            executorId=registeredExecutorId,
            containerName=containerName,
        )
        # Last of all, and only here.
        #
        # Both writers of the two log files have to be *finished* before their
        # sizes mean anything, and only one of the two is finished by the steps
        # above. The sidecar is a subprocess this method waited on. The operator
        # log is written by a follower thread inside the Docker adapter, which
        # `async_streamContainerLogs` started and left running -- it lives for
        # the container's lifetime -- so removing the container ends its stream
        # but does not end the thread. `async_drainContainerLogs` is what closes
        # that gap, and a drain that does not finish is itself a reason to keep
        # the directory: an undrained follower makes `operator.log` measure zero
        # while the operator's last words are still in flight, and zero is the
        # size that permits a delete.
        operatorLogDrained = await self._async_drainOperatorLogs(container)
        try:
            # `container` is the observation from *before* the stop,
            # deliberately; see the method's docstring.
            self._removeInstanceDirectoryAfterDestroy(
                intended=self._intended,
                container=container,
                launchFailureRecorded=launchFailureRecorded,
                operatorLogDrained=operatorLogDrained,
            )
        except Exception as exc:  # noqa: BLE001 - see below
            # "A failed cleanup must never fail a Destroy" is a property of the
            # method's body today and of nothing that enforces it. Every path in
            # it is a guarded return or a suppressed `unlink`, which is true
            # right up until somebody adds an eighth guard that dereferences
            # something absent -- and then a Destroy that removed the container
            # and terminated the sidecar reports failure, and the caller retries
            # a teardown that has already happened. The container is gone by
            # this line; nothing after it may change that answer.
            structuredLogger.error(
                "LocalExecutor instance-directory cleanup raised; the Destroy "
                f"itself completed dir={self._intended.instanceDir if self._intended else ''}: "
                f"{exc!r}",
                event="lumeflow.executor.local.instance_dir_cleanup_raised",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
        return DestroyOutcome(
            completed=True,
            message="operator container removed and the sidecar was terminated",
        )

    # -------------------------------------------------------- sidecar process

    def _prepareInstanceDirectory(self, intended: IntendedLocalWorkload) -> None:
        """Create the instance directory with the mode the socket needs.

        `0750`, not `mkdtemp`'s `0700`: the socket is created `0660` and the
        operator container reaches it by supplementary group, so the added group
        needs the directory's execute bit. `os.makedirs`'s mode argument is
        filtered by the umask, so the mode is set explicitly afterwards.
        """
        mode = self._config.resolveInstanceDirMode()
        os.makedirs(intended.instanceDir, exist_ok=True)
        os.chmod(intended.instanceDir, mode)
        if self._config.worldWritableSocketDir:
            structuredLogger.warning(
                "LocalExecutor is using the WORLD-WRITABLE socket-directory "
                "fallback: every process on this machine can reach the operator's "
                f"transport dir={intended.instanceDir} mode={mode:o}. This exists "
                "only for topologies where docker --group-add cannot work (a "
                "rootless or remote daemon that does not share the host group "
                "namespace) and is not the Pod's permission model.",
                event="lumeflow.executor.local.world_writable_socket_dir",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
        # A stale socket from a previous run would make the sidecar's bind fail.
        # The sidecar removes it itself, but only when it is a socket; removing a
        # leftover here keeps the two behaviors from disagreeing about a
        # directory left at that path.
        with contextlib.suppress(FileNotFoundError, IsADirectoryError, PermissionError):
            os.unlink(intended.hostSocketPath)
        with open(intended.getInstanceFilePath(), "w", encoding="utf-8") as instanceFile:
            instanceFile.write(intended.renderInstanceRecord())
        # Set last, so it means "this launch built the whole directory" and not
        # "this launch got partway into building one".
        self._instanceDirectoryPrepared = True

    @staticmethod
    def _writeNodeBindTokenFile(
        *,
        intended: IntendedLocalWorkload,
        token: str,
    ) -> None:
        """Write the node bind token where only the sidecar is pointed at it.

        In a directory beside the instance directory -- never inside it, since
        that one is bind-mounted into the operator container -- with the
        directory `0700` and the file `0400`, both set explicitly because the
        umask filters the modes `mkdir` and `open` take. A file left by an
        earlier run is unlinked and created afresh with `O_EXCL`, which is also
        what refuses to follow a link planted at the path.
        """
        os.makedirs(intended.nodeBindTokenDir, exist_ok=True)
        os.chmod(intended.nodeBindTokenDir, local_launch_spec.NODE_BIND_TOKEN_DIR_MODE)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(intended.nodeBindTokenPath)
        descriptor = os.open(
            intended.nodeBindTokenPath,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            local_launch_spec.NODE_BIND_TOKEN_FILE_MODE,
        )
        try:
            os.fchmod(descriptor, local_launch_spec.NODE_BIND_TOKEN_FILE_MODE)
            os.write(descriptor, token.encode("utf-8"))
        finally:
            os.close(descriptor)

    @staticmethod
    def _removeNodeBindTokenBestEffort(intended: IntendedLocalWorkload | None) -> None:
        """Remove the token file and its directory once no sidecar needs them.

        A secret has no debugging value, so unlike the instance directory it
        is never kept as evidence.
        """
        if intended is None:
            return
        LocalExecutor._removeNodeBindTokenFilesBestEffort(
            intended.nodeBindTokenDir, intended.nodeBindTokenPath
        )

    @staticmethod
    def _removeNodeBindTokenFilesBestEffort(tokenDir: str, tokenPath: str) -> None:
        if not tokenDir or not tokenPath:
            return
        with contextlib.suppress(FileNotFoundError, OSError):
            os.unlink(tokenPath)
        with contextlib.suppress(FileNotFoundError, OSError):
            os.rmdir(tokenDir)

    async def _async_drainOperatorLogs(
        self,
        container: ObservedContainer | None,
    ) -> bool:
        """Wait for the operator log follower to finish. `True` when it has.

        Best effort in the sense that it never raises -- a Destroy that removed
        the container has succeeded, and a daemon that will not answer a join
        does not undo that -- but *not* best effort in what it reports. A drain
        that failed or timed out returns `False`, and the caller keeps the
        directory rather than measuring a file something may still be writing.
        """
        containerId = container.containerId if container is not None else self._containerId
        if not containerId:
            return True
        try:
            return bool(
                await self._api.async_drainContainerLogs(
                    containerId=containerId,
                    timeoutSeconds=OPERATOR_LOG_DRAIN_SECONDS,
                )
            )
        except Exception as exc:  # noqa: BLE001 - reported as "not drained"
            structuredLogger.warning(
                "LocalExecutor could not drain the operator log follower; the "
                f"instance directory is kept container_id={containerId}: {exc!r}",
                event="lumeflow.executor.local.operator_log_drain_failed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
            return False

    def _removeInstanceDirectoryAfterDestroy(
        self,
        *,
        intended: IntendedLocalWorkload | None,
        container: ObservedContainer | None,
        launchFailureRecorded: bool,
        operatorLogDrained: bool,
    ) -> None:
        """Remove the instance directory of a completed, uneventful Destroy.

        Called from exactly one place -- the end of the Destroy path that
        removed the container and terminated the sidecar -- and from nowhere
        else. Not from `async_close`, not from `_async_rollbackFailedLaunch`,
        not from `local_cleanup`'s sweep, its signal handlers or its `atexit`
        hook. Every one of those runs *because* something went wrong, and the
        instance directory is the only account of what: `ReclaimableInstance`
        carries `instanceDir` so a crash diagnostic can name it, and a sweep
        that deleted it would be deleting the thing the diagnostic points at.

        **The policy is deliberately narrow, and the last condition carries it.**
        Every one of these must hold:

        * this Destroy completed -- the container is confirmed gone,
        * no launch failure was recorded,
        * *this* launch created the directory, rather than adopting a container
          somebody else's run had already started,
        * a container was observed, and it was neither OOM-killed nor dead nor
          exited non-zero,
        * the operator log follower attached, and has finished writing,
        * and `sidecar.log` and `operator.log` are **both zero bytes**.

        That last one is what makes this structurally incapable of deleting
        evidence: the presence of evidence is its own guard. See
        `//docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md` §2.

        **An empty `operator.log` used to be the normal case, and is not any
        more.** `Operator.runMain` configures structured JSON logging on the
        container's stdout and binds the operator's service identity to it, so
        an operator that calls `runMain` writes its own lifecycle records --
        sidecar connect, stream open, publish outcomes -- on every healthy run.
        The follower captures them. `operator.log` is therefore non-empty for
        every such operator, and this reclaims nothing for them.

        That inverts what was measured before the change, and the earlier
        numbers are recorded here because the reversal is the point rather than
        a footnote: `scatter_gather_standalone_driver_test` created 8 directories
        and this removed **all 8**, because its four operators
        (`entrypoint_operator`, `gcd_`/`lcm_`/`product_calculator_operator`)
        went through `runMain` when `runMain` configured no logging at all.
        Those same four are now the ones that always write, so the same run
        keeps all 8 on `RETAINED_OPERATOR_LOG_NOT_EMPTY`. The even-odd
        operators under `//lumecode/actgraph/runtime/v1/operator/tests` were
        always kept and still are, but for the opposite reason: they bypass
        `runMain`, drive `async_runUntilStopped` directly, and configure
        `logging.basicConfig(level=INFO)` in their own `main`.

        **The guard is deliberately left as it is, and the automatic reclaim is
        allowed to become almost unreachable.** Loosening it means teaching an
        automatic deleter to classify some operator output as *not* evidence,
        and every form of that rule -- a severity threshold, a known-record
        allowlist, a byte count -- is a guess about the stdout of a
        customer-supplied image, made by the one reader with the power to act
        on it. This function already refuses exactly that inference below, for
        a missing file; it would be incoherent to make it here for a present
        one. The cost of keeping the guard is visible but *not* bounded:
        directories accumulate, each one saying
        `reason=operator_log_not_empty`, and nothing in this process will ever
        remove them. That matters most on the CI hosts this backend shares.
        The cost of relaxing it is deleting the only account of a run, which is
        worse, so the growth is accepted and handed to somebody who can judge
        it.

        **Which makes the remedy explicit rather than implied.** Reclaiming
        disk now means deleting directories that *do* hold logs -- no rule on
        emptiness reaches a healthy run any more, by hand or otherwise -- so
        the manual path is age-scoped rather than a hand-run copy of this
        guard. The command is in the cheatsheet this module's docstring points
        to, `//docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md` §1, and it is the
        normal path now rather than the fallback.

        The container is judged on the observation taken **before** the stop,
        and that is not an oversight. A Destroy stops a running container by
        signal, so re-inspecting afterwards reports an exit code that says only
        "we killed it" -- and reading *that* would classify every healthy
        teardown as a crash and retain every directory forever.

        **A missing `operator.log` is not one fact but two, and only one of them
        permits a delete.** Missing because the operator wrote nothing is
        emptiness. Missing because the follower never attached is a fault in
        this harness, and `_async_attachOperatorLogs` -- which absorbs that
        fault so it cannot fail a launch -- says in its own docstring that the
        resulting empty file must never be read as evidence about the image.
        Reading it as "no evidence, safe to delete" would be that exact
        inference, made by the one reader with the power to act on it. So the
        capture failure is recorded at the point it happens and guarded here,
        and only genuine emptiness reaches the size check.

        The removal itself unlinks exactly the names this executor writes and
        then `rmdir`s. Never `shutil.rmtree`. A file nothing here created makes
        the `rmdir` fail, which is the *correct* outcome -- something is in
        there that this code does not understand -- and it is logged and
        dropped. A failed cleanup must never fail a Destroy, which is why this
        returns `None` and raises nothing.
        """
        if intended is None:
            return
        if launchFailureRecorded:
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_LAUNCH_FAILURE,
            )
            return
        if not self._instanceDirectoryPrepared:
            # An adopted container: `async_launchWorkload` returned before
            # `_prepareInstanceDirectory` ran, so whatever is at this path was
            # built by the run that actually launched the instance -- possibly a
            # previous process. Its logs are that run's account, and their being
            # empty says nothing this executor observed.
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_DIRECTORY_NOT_CREATED_HERE,
            )
            return
        if container is None:
            # Either the container was never created -- the launch died before
            # it, and the sidecar log says how -- or somebody removed it behind
            # this executor's back. Both are events worth keeping the directory
            # for, and neither offers an exit code to judge.
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_NO_CONTAINER_OBSERVED,
            )
            return
        if container.oomKilled:
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_CONTAINER_OOM_KILLED,
            )
            return
        if not self._containerExitWasClean(container):
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_CONTAINER_EXIT_NOT_CLEAN,
            )
            return
        if self._operatorLogCaptureFailed:
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_OPERATOR_LOG_CAPTURE_FAILED,
            )
            return
        if not operatorLogDrained:
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_OPERATOR_LOG_STILL_STREAMING,
            )
            return
        if self._fileHasBytes(intended.getSidecarLogPath()):
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_SIDECAR_LOG_NOT_EMPTY,
            )
            return
        if self._fileHasBytes(intended.getOperatorLogPath()):
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_OPERATOR_LOG_NOT_EMPTY,
            )
            return

        for path in intended.getManagedInstanceFilePaths():
            with contextlib.suppress(OSError):
                os.unlink(path)
        try:
            os.rmdir(intended.instanceDir)
        except OSError as exc:
            # Not a failure of the Destroy, and not escalated to one. `rmdir`
            # refusing a non-empty directory is this policy working: the
            # directory holds something the unlink list does not name.
            self._logInstanceDirectoryRetained(
                intended=intended,
                reason=RETAINED_UNEXPECTED_DIRECTORY_CONTENT,
                detail=f"{exc}",
            )
            return
        structuredLogger.info(
            "LocalExecutor removed the instance directory of a completed "
            f"Destroy that produced no evidence dir={intended.instanceDir}",
            event="lumeflow.executor.local.instance_dir_removed",
            attrs={lumesof_logging.EVENT_OUTCOME: "success"},
        )

    @staticmethod
    def _logInstanceDirectoryRetained(
        *,
        intended: IntendedLocalWorkload,
        reason: str,
        detail: str = "",
    ) -> None:
        """One line naming which guard kept the directory, and where it is."""
        suffix = f": {detail}" if detail else ""
        structuredLogger.info(
            "LocalExecutor kept the instance directory "
            f"reason={reason} dir={intended.instanceDir}{suffix}",
            event="lumeflow.executor.local.instance_dir_retained",
            attrs={lumesof_logging.EVENT_OUTCOME: "success"},
        )

    @staticmethod
    def _containerExitWasClean(container: ObservedContainer) -> bool:
        """Whether the pre-stop observation shows a container in good standing.

        `dead` is a daemon-level failure and never clean. An `exited` container
        is clean only at status 0. Everything else -- `running`, `created`,
        `paused`, `restarting` -- had not terminated when the Destroy found it,
        so there is no failed exit to read, and the Destroy's own stop is what
        ends it. That is the ordinary healthy teardown of an operator, which is
        a long-lived service and does not exit on its own.
        """
        status = (container.status or "").strip().lower()
        if status == "dead":
            return False
        if status in ("exited", "removing"):
            return int(container.exitCode) == 0
        return True

    @staticmethod
    def _fileHasBytes(path: str) -> bool:
        """Whether `path` holds anything. A missing file holds nothing.

        `OSError` reads as "holds something": a file this executor cannot even
        size is not one it may then delete a directory over.
        """
        try:
            return os.path.getsize(path) > 0
        except FileNotFoundError:
            return False
        except OSError:
            return True

    async def _async_startSidecar(self, intended: IntendedLocalWorkload) -> None:
        """Spawn `sidecar_main` with file-backed output.

        `stdout` is a file and `stderr` is folded into it, never `subprocess.PIPE`.
        A pipe nobody drains blocks the child as soon as it fills, and a sidecar
        that logs at INFO fills one during startup, so the failure would look like
        a readiness timeout rather than like a full pipe. A file also survives the
        process, which is what makes the log tail in a failure message possible.
        """
        argv = [self._sidecarBinaryPath, *intended.sidecarArgv]
        env = os.environ.copy()
        env.update(intended.sidecarEnv)
        logFile = open(intended.getSidecarLogPath(), "ab", buffering=0)
        try:
            # `start_new_session` is deliberately **not** passed, and its absence
            # is load-bearing rather than an omission. The sidecar stays in this
            # process's group, which is what makes it reachable by the signals
            # nothing in Python gets to handle:
            #
            # * bazel's test timeout sends SIGTERM to the whole process group and
            #   SIGKILLs it 15 seconds later. The group SIGTERM is what the
            #   sidecar's own C++ handler acts on, and the group SIGKILL is the
            #   backstop for the case where our handler is wedged or never ran.
            #   A detached sidecar receives neither and survives its harness.
            # * Ctrl-C sends SIGINT to the foreground process group, so the
            #   sidecar hears it at the same instant we do.
            #
            # It also covers the one window the crash registry cannot: between
            # the fork and `Popen` returning there is a live child and no pid
            # here to record, and a signal arriving in it finds nothing in the
            # registry -- but it finds the process group.
            #
            # The cost is real and is accepted. On the abort path our SIGTERM to
            # the sidecar races the group's, so the crash sweep cannot guarantee
            # the container is stopped before the sidecar goes -- and it does not
            # claim to. That ordering exists to let the operator finish in-flight
            # acks, which matters when the substrate survives the operator; on an
            # abort the substrate is going away in the same breath, so there are
            # no redeliveries left to delay. The sharper cost is in a long-lived
            # Executor Control: a graceful SIGTERM to that service's group is
            # delivered to every sidecar in it at once, so every still-live
            # workload's sidecar begins shutting down immediately rather than
            # after its own Destroy, drain window or not. That is acceptable
            # here only because this backend is development-and-test only and
            # its process is the harness; it is one more reason it is not a
            # deployment option. `local_provisioner.py`'s socat
            # bridge does pass `start_new_session`, and that is not a precedent
            # in the other direction: it is a cluster-scoped daemon that must
            # *outlive* the command that started it. A sidecar must never outlive
            # its run.
            process = subprocess.Popen(
                argv,
                stdout=logFile,
                stderr=subprocess.STDOUT,
                env=env,
            )
        finally:
            # The child holds its own duplicate of the descriptor.
            logFile.close()
        # Registered at the earliest instant there is a pid to register, which is
        # here -- before the startup-health wait, which can run for the whole
        # readiness timeout, and before the image pull. A registration deferred
        # to the end of Launch would leave both of those windows uncovered, and
        # they are the two longest windows in the launch. The entry also carries
        # this container's name, so by the time `async_createContainer` is called
        # the sweep already knows what to look for; see the comment there.
        self._registerForCrashReclaim(intended, sidecarPid=process.pid)
        self._writeSidecarPidFile(intended=intended, sidecarPid=process.pid)
        self._sidecar = _SidecarProcess(
            process=process,
            logPath=intended.getSidecarLogPath(),
            argv=tuple(argv),
            shutdownGraceMs=intended.sidecarShutdownGraceMs,
        )
        LOG.info(
            f"LocalExecutor started sidecar pid={process.pid} "
            f"bind={intended.hostSocketPath} log={intended.getSidecarLogPath()}"
        )

    @staticmethod
    def _writeSidecarPidFile(
        *,
        intended: IntendedLocalWorkload,
        sidecarPid: int,
    ) -> None:
        """Record the sidecar's pid beside its log, for a human. Write only.

        A person debugging a wedged run wants to `gdb` or `kill -QUIT` the
        sidecar, and the pid is otherwise only in this process's memory and in
        whatever the log happens to have flushed. One file removes the grep.

        **Nothing in this package reads it back, and nothing may start.** A pid
        file survives the process that wrote it, so reading one is reading
        cross-run state about a pid the kernel may have handed to a stranger --
        the exact hazard `local_cleanup._processHasExited` exists to close, and
        the reason that function answers `waitpid` rather than `kill(pid, 0)`.

        Best effort, and deliberately not fatal: the launch has already spawned
        the sidecar by the time this runs, and failing it here would tear down a
        working instance over a convenience file. `_prepareInstanceDirectory`
        already proved the directory is writable, so a failure here is exotic
        and is reported rather than absorbed.
        """
        try:
            with open(intended.getSidecarPidPath(), "w", encoding="utf-8") as pidFile:
                pidFile.write(f"{sidecarPid}\n")
        except OSError as exc:
            structuredLogger.warning(
                "LocalExecutor could not write the sidecar pid file; the pid is "
                f"only in this process's memory pid={sidecarPid} "
                f"path={intended.getSidecarPidPath()}: {exc}",
                event="lumeflow.executor.local.sidecar_pid_file_write_failed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )

    async def _async_awaitSidecarStartupHealth(
        self,
        intended: IntendedLocalWorkload,
    ) -> None:
        """Poll the sidecar's Startup health service until it reports SERVING.

        Unary polling rather than `Watch`, because the sidecar answers `Watch`
        with UNIMPLEMENTED by design.

        The subprocess is polled on every iteration, so a sidecar that died on a
        bad flag fails in milliseconds with its log tail attached rather than at
        the readiness deadline with nothing to show.
        """
        sidecar = self._sidecar
        if sidecar is None:
            raise LocalSidecarStartupError("sidecar was not started.")
        deadline = self._monotonic() + self._sidecarReadyTimeoutSeconds
        request = health_pb2.HealthCheckRequest(service=SIDECAR_STARTUP_HEALTH_SERVICE)
        while True:
            exitCode = sidecar.process.poll()
            if exitCode is not None:
                raise LocalSidecarStartupError(
                    f"the sidecar exited before reporting startup health "
                    f"exit_code={exitCode} argv={list(sidecar.argv)} "
                    f"log_tail={self._readLogTail(sidecar.logPath)!r}"
                )
            if os.path.exists(intended.hostSocketPath):
                status = await self._async_checkStartupHealth(
                    socketPath=intended.hostSocketPath,
                    request=request,
                )
                if status == health_pb2.HealthCheckResponse.SERVING:
                    self._applySocketPermissions(intended)
                    LOG.info(
                        "LocalExecutor sidecar reported startup health "
                        f"socket={intended.hostSocketPath}"
                    )
                    return
            if self._monotonic() >= deadline:
                raise LocalSidecarStartupError(
                    "timed out waiting for the sidecar to report startup health "
                    f"service={SIDECAR_STARTUP_HEALTH_SERVICE} "
                    f"socket={intended.hostSocketPath} "
                    f"timeout_seconds={self._sidecarReadyTimeoutSeconds} "
                    f"log_tail={self._readLogTail(sidecar.logPath)!r}"
                )
            await self._async_sleep(self._sidecarReadyPollSeconds)

    @staticmethod
    async def _async_checkStartupHealth(*, socketPath: str, request: Any) -> int:
        """One unary health `Check`, returning SERVICE_UNKNOWN on any fault.

        A refused connection and an unimplemented service are both ordinary
        during the cold path, so they are answers rather than errors; the caller's
        deadline is what turns a persistent one into a failure.
        """
        channel = Channel(path=socketPath)
        try:
            response = await health_grpc.HealthStub(channel).Check(request)
            return int(response.status)
        except Exception:  # noqa: BLE001 - a not-yet-serving sidecar is normal
            return int(health_pb2.HealthCheckResponse.SERVICE_UNKNOWN)
        finally:
            channel.close()

    def _applySocketPermissions(self, intended: IntendedLocalWorkload) -> None:
        """Verify the socket's group, or widen it in the fallback.

        The sidecar creates the socket `0660` owned by its own gid, which is this
        process's gid because the sidecar is this process's child -- and that gid
        is what was rendered into `--group-add`. The check is here so a mismatch
        (a setgid directory, a changed egid) is reported rather than discovered as
        a permission-denied connect inside a container.
        """
        if self._config.worldWritableSocketDir:
            with contextlib.suppress(OSError):
                os.chmod(intended.hostSocketPath, 0o666)
            return
        expectedGid = self._resolveSocketGroupId()
        try:
            actualGid = str(os.stat(intended.hostSocketPath).st_gid)
        except OSError:
            return
        if expectedGid and actualGid != expectedGid:
            structuredLogger.warning(
                "LocalExecutor sidecar socket group differs from the group added "
                f"to the operator container socket={intended.hostSocketPath} "
                f"socket_gid={actualGid} added_gid={expectedGid}; the operator "
                "will not be able to connect",
                event="lumeflow.executor.local.socket_group_mismatch",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )

    def _resolveSocketGroupId(self) -> str:
        """The gid `docker run --group-add` receives.

        This process's gid, because the sidecar is this process's child and
        creates the socket under it. Known before the socket exists, which is
        what lets the run spec -- and therefore the canonical spec hash -- be
        rendered deterministically before anything is spawned.

        Empty in the world-writable fallback, where there is no group to join.
        """
        return self._config.resolveSocketGroupId(os.getgid())

    async def _async_stopSidecar(
        self,
        *,
        intended: IntendedLocalWorkload | None,
        reason: str,
    ) -> None:
        """SIGTERM the sidecar, wait out its own grace window, then SIGKILL.

        SIGTERM and not SIGKILL: the handler is what runs the ordered shutdown --
        mark not-serving, stop pumps, `nackAll`, drain, remove the socket -- and
        killing outright strands every in-flight message on the substrate
        visibility timeout. The wait is the sidecar's own
        `--braft_opnet_sidecar_shutdown_grace_ms` plus slack, read off the argv
        rather than assumed, so raising the flag raises the wait.
        """
        try:
            await self._async_stopSidecarProcess(intended=intended, reason=reason)
        finally:
            self._removeNodeBindTokenBestEffort(intended)

    async def _async_stopSidecarProcess(
        self,
        *,
        intended: IntendedLocalWorkload | None,
        reason: str,
    ) -> None:
        sidecar = self._sidecar
        if sidecar is None:
            return
        self._sidecar = None
        if sidecar.process.poll() is not None:
            self._unlinkSocketBestEffort(intended)
            return
        LOG.info(
            f"LocalExecutor terminating sidecar pid={sidecar.process.pid} reason={reason}"
        )
        with contextlib.suppress(ProcessLookupError, OSError):
            sidecar.process.send_signal(signal.SIGTERM)
        deadline = self._monotonic() + (
            sidecar.shutdownGraceMs / 1000.0 + SIDECAR_SIGKILL_SLACK_SECONDS
        )
        while sidecar.process.poll() is None:
            if self._monotonic() >= deadline:
                LOG.warning(
                    "LocalExecutor sidecar did not exit within its shutdown grace "
                    f"window pid={sidecar.process.pid} "
                    f"grace_ms={sidecar.shutdownGraceMs}; escalating to SIGKILL"
                )
                with contextlib.suppress(ProcessLookupError, OSError):
                    sidecar.process.kill()
                break
            await self._async_sleep(self._sidecarReadyPollSeconds)
        with contextlib.suppress(Exception):
            sidecar.process.wait(timeout=SIDECAR_SIGKILL_SLACK_SECONDS)
        self._unlinkSocketBestEffort(intended)

    @staticmethod
    def _unlinkSocketBestEffort(intended: IntendedLocalWorkload | None) -> None:
        """Remove the socket the sidecar owned, if it outlived the process.

        The sidecar removes it itself on a clean shutdown; this covers the
        SIGKILL path, so the next Launch at the same deterministic path does not
        find a stale inode. The rest of the instance directory is kept on
        purpose: `sidecar.log` and `operator.log` are the reason it exists.
        """
        if intended is None:
            return
        with contextlib.suppress(FileNotFoundError, OSError):
            os.unlink(intended.hostSocketPath)

    # ----------------------------------------------------------------- Utils

    async def _async_tryInspect(self, containerId: str) -> ObservedContainer | None:
        if not containerId:
            return None
        try:
            return await self._api.async_inspectContainer(containerId=containerId)
        except DockerApiError:
            return None

    @staticmethod
    def _resolveContainerName(identity: WorkloadIdentity) -> str:
        if not identity.jobId or not identity.executorId:
            return ""
        return local_launch_spec.buildContainerName(
            jobId=identity.jobId,
            executorId=identity.executorId,
        )

    @staticmethod
    def _readLogTail(logPath: str, *, maxBytes: int = _LOG_TAIL_BYTES) -> str:
        try:
            size = os.path.getsize(logPath)
            with open(logPath, "rb") as logFile:
                if size > maxBytes:
                    logFile.seek(size - maxBytes)
                return logFile.read().decode("utf-8", errors="replace")
        except OSError:
            return ""

    # --------------------------------------- Executor base-class compatibility

    async def async_getAppStatus(self, appId: str) -> JobResult:
        """Not supported on this backend.

        The CAS-shaped `appId` surface cannot express the reconciliation snapshot
        that every status read needs, so the control service calls
        `async_getWorkloadStatus` instead. Raising rather than returning a
        plausible empty `JobResult` keeps a mis-wired caller loud.
        """
        raise NotImplementedError(
            "LocalExecutor status is read through async_getWorkloadStatus; "
            f"appId={appId!r} has no meaning on this backend."
        )

    async def async_launchApp(self, *args: Any, **kwargs: Any) -> JobResult:
        """Not supported: use async_launchWorkload with the typed workload."""
        raise NotImplementedError("LocalExecutor launches through async_launchWorkload.")

    async def async_killProcess(self, job_id: str) -> None:
        """Not supported: teardown is async_destroyWorkload, not signalling."""
        raise NotImplementedError(
            "LocalExecutor teardown runs through async_destroyWorkload; "
            f"job_id={job_id!r} has no process to signal here."
        )

    async def async_close(self) -> None:
        """Tear the container down first, then the sidecar.

        Unlike the Kubernetes backend, whose `async_close` is a no-op because the
        API client is shared, this executor owns two things nothing else will
        collect: an OS process and a Docker container. The ordinary teardown is
        Destroy, and this runs when Destroy never did -- a harness killed by a
        bazel timeout, a second Ctrl-C, a driver that raised before it cancelled
        its jobs. An earlier version stopped only the sidecar, which fixed half
        of exactly that scenario: the process went and the operator container
        stayed running, indefinitely, with no job left to poll it.

        The ordering is the same one `async_destroyWorkload`,
        `_async_rollbackFailedLaunch` and `local_cleanup`'s crash sweep use, and
        the reason here is *not* Destroy's ack-draining argument. Draining
        assumes somewhere for the drained messages to go; on this path the whole
        substrate is going away with us -- the sidecar, the OpNet node it
        heartbeats to, the harness that owns both -- so there is nothing to
        drain to. What is left is the reason the order should still be one
        order: four teardown paths that agree are one thing to remember and one
        thing to test, and the one that disagreed is the one that shipped a
        leak. `CLOSE_CONTAINER_STOP_GRACE_SECONDS` is where the difference
        between the two arguments is actually spent.

        **No reconcile state is written, and that is deliberate.** This method
        takes no `ReconcileStateWriter` and must not acquire one. A close is not
        a Destroy: the job was not torn down on purpose, it was interrupted, and
        the durable row is the only thing that still says so. Left at
        `RECONCILE_OBSERVED` with no container, `async_getWorkloadStatus` maps
        the pair onto `RUNTIME_STATUS_FAILED` / `ContainerRemoved` -- which is
        the correct reading of "the harness was killed", and the reading a later
        `GetStatus` from a restarted Executor Control gets too, since that
        process has no `_hasObservedContainer` of its own and takes the same
        conclusion off the row. A close that tidied the row to `DESTROYING`
        would report a job that never finished as a clean teardown.

        Not serialized against Launch on `_launchLock`, unlike Destroy. A close
        that waited out a wedged launch's 60s readiness gate would hold up the
        shutdown of every other executor behind it, and the caller is already
        past the point of caring what that launch produces.

        That does open one window the old sidecar-only close did not have,
        because this one deregisters. `_registerForCrashReclaim` runs inside
        `_async_startSidecar`, *before* `async_createContainer`, so a close
        racing a launch in between finds no container, takes the success path
        and drops an entry for a container that is about to exist. It is the
        same window `_async_removeManagedContainer` already names for the
        create-that-timed-out case, and it is covered the same way:
        `local_cleanup._discoverUnregisteredInstances` asks the backend for
        every container carrying this run's token, registered or not. So the
        real exposure is a run built without a `reclaimApi`, which has no
        discovery and no sweep either -- the price already paid for a backend
        that is honest about not being able to reclaim.

        Neither step re-raises: they are best effort and independent, and the
        caller is `LocalExecutorController.async_close`, which is closing every
        other executor and then the shared client. An exception from here buys
        nobody a retry and costs the log line its context.

        The Docker client is *not* closed here: it is owned by the controller
        and shared across executors.
        """
        intended = self._intended
        if intended is None:
            # Nothing was ever rendered, so there is no managed name to resolve
            # and no registry entry to drop. The sidecar cannot exist either --
            # it is spawned from `intended` -- but the call is kept so the one
            # thing this method promises is unconditional.
            await self._async_stopSidecar(intended=None, reason="executor close")
            return
        # Read before anything is torn down, for the same reason the rollback
        # reads it: `_async_stopSidecar` drops the process handle as its first
        # act, so `getSidecarProcessId` answers 0 from inside the failure log
        # that a reader would use to go find the leaked process.
        sidecarPid = self.getSidecarProcessId()
        containerReclaimed = False
        try:
            await self._async_removeManagedContainer(
                intended=intended,
                containerId=self._containerId,
                stopGraceSeconds=CLOSE_CONTAINER_STOP_GRACE_SECONDS,
                refusalContext="an executor close",
                refusalEvent="lumeflow.executor.local.close_refused_not_owned",
            )
            containerReclaimed = True
            self._containerId = ""
        except BaseException as exc:  # noqa: BLE001 - see the docstring
            structuredLogger.error(
                "LocalExecutor could not remove the operator container while "
                "closing; it remains on the daemon and only the crash sweep "
                f"will now reclaim it name={intended.containerName}: {exc!r}",
                event="lumeflow.executor.local.close_container_failed",
                attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
            )
        finally:
            # In a `finally` for the reason the rollback puts it in one: the
            # container step is three awaits against a daemon, and the daemon
            # being unreachable is a perfectly ordinary way for a harness to end
            # up being closed. Running the sidecar stop only when the container
            # step succeeded would skip it on the likeliest close there is.
            try:
                await self._async_stopSidecar(
                    intended=intended,
                    reason="executor close",
                )
            except BaseException as exc:  # noqa: BLE001 - see the docstring
                structuredLogger.error(
                    "LocalExecutor could not stop the sidecar while closing; "
                    f"pid={sidecarPid} may still be running "
                    f"name={intended.containerName}: {exc!r}",
                    event="lumeflow.executor.local.close_sidecar_failed",
                    attrs={lumesof_logging.EVENT_OUTCOME: "failure"},
                )
        if containerReclaimed:
            # Only when the container step ran to the end -- it raises while the
            # container is still on the daemon, and that container is precisely
            # the one the crash sweep still has to try, so its entry stays. The
            # refusal branch is not an exception and deliberately lands here:
            # container names are unique, so a stranger at the managed name
            # proves our own container does not exist, and an entry left behind
            # would point the sweep -- which stops and removes by *name*, with
            # no ownership gate of its own -- at the container the gate just
            # protected.
            self._deregisterFromCrashReclaim(intended)


def summarizeContainer(container: ObservedContainer | None) -> str:
    """One-line rendering for logs, tolerating absence."""
    if container is None:
        return "<none>"
    return (
        f"name={container.name} id={container.containerId[:12]} "
        f"status={container.status} exit_code={container.exitCode}"
    )


def buildEnvironmentSummary(env: Mapping[str, str]) -> str:
    """Environment keys only. Values can carry credentials."""
    return ",".join(sorted(env.keys()))
