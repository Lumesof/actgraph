"""Runs one operator container against a sidecar hosted in *this* process.

The driver binds one Unix socket here and runs the operator container
against it. `InProcessOperatorSidecar` owns the socket and wires
`FileBackedOpNetProxy`, `OperatorStatusTracker` and `SimpleOperatorSidecar`
together in this interpreter; `buildStandaloneOperatorLaunchSpec` renders the
container; `DockerClientAdapter` runs it. **The only thing that crosses into the
container is the sidecar's socket**, through one bind mount, at the path a Pod
provides.

Three consequences are worth stating because a reader who knows the old shape
will look for them.

*The ingress and egress files were never a transport.* The operator container has
always spoken gRPC over a socket and has never read them, so with the sidecar
here they are ordinary local files in this process's temp directory and are not
mounted anywhere. Only the instance directory -- the socket's directory -- is.

*The ack report is a callback.* `FileBackedOpNetProxy`'s `ackReportSink` is
awaited with a frozen `AckReport`; the UDS listener that used to serialize a
report, frame it and parse it back for a reader in this same process is gone.
`_drainAckReports` below is unchanged, down to its message strings, because the
*checking* was never the part that needed a socket.

*Nothing is packaged or uploaded.* Two optional parameters customize the driver
and both default correctly: `instanceRoot=`
(where the socket's directory is created, `/tmp` by default) and `config=`
(`LocalExecutorConfig`, for the world-writable-socket fallback).

**The Docker client is built lazily, on the first operation that needs it.**
Never at import and never in `__init__`. This module is reachable from
`//lumesof:actgraph_lib` and therefore ships in the published `lumesof-actgraph`
wheel; a `requirements` attribute anywhere in its closure would put
`Requires-Dist: docker` into that wheel's METADATA, and importing the SDK would
then require a Docker daemon to be installed. `executor/local/BUILD.bazel` sets
this out at length for `docker_client_adapter_lib`, and
`lumesof/wheel_requirements.golden.txt` is the test that keeps it true.
"""

from __future__ import annotations

import abc
import asyncio
import contextlib
import logging
import os
import re
import shutil
import stat
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    DockerApi,
    DockerApiError,
    DockerApiTimeoutError,
    ObservedContainer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import AckReport
from lumecode.actgraph.runtime.v1.test_utils.in_process_operator_sidecar import (
    OPERATOR_SOCKET_MODE,
    WORLD_WRITABLE_SOCKET_MODE,
    InProcessOperatorSidecar,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_launch_spec import (
    DEFAULT_CONTAINER_SOCKET_TARGET,
    StandaloneOperatorLaunchSpec,
    buildStandaloneOperatorLaunchSpec,
    parseSocketTarget,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_sidecar_runtime import (
    OPERATOR_CONNECT_BACKOFF_MS_ENV,
    OPERATOR_CONNECT_MAX_ATTEMPTS_ENV,
)

LOG = logging.getLogger(__name__)

_DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS = 80
_DEFAULT_OPERATOR_CONNECT_BACKOFF_MS = 250
_DEFAULT_DOCKER_LAUNCH_MAX_ATTEMPTS = 5
_DEFAULT_DOCKER_LAUNCH_BACKOFF_MS = 1000
_DEFAULT_TIMEOUT_SECONDS = 180.0
_DEFAULT_STATUS_POLL_SECONDS = 0.5
_DEFAULT_LOG_DUMP_SECONDS = 1.0
_ACK_STATUS_ACK = "ack"
_ACK_STATUS_NACK = "nack"

#: Where the operator container's stdout and stderr are streamed, inside the
#: instance directory. The same name the local executor uses, so one habit reads
#: both harnesses.
OPERATOR_LOG_FILE_NAME = "operator.log"

#: How long `docker stop` waits for SIGTERM before SIGKILL during teardown.
_CONTAINER_STOP_TIMEOUT_SECONDS = 10.0
#: How long teardown waits for the log follower to finish writing `operator.log`
#: before giving up on it. A report, never an error: a slow follower is not a
#: failed teardown.
_LOG_DRAIN_TIMEOUT_SECONDS = 5.0

#: Container labels, for a human reading `docker ps` after a run that wedged.
_LABEL_OPERATOR_NAME = "lumesof.operator_name"
_LABEL_RUN_ID = "lumesof.run_id"
_LABEL_HARNESS = "lumesof.harness"
_HARNESS_LABEL_VALUE = "standalone-operator-test-driver"


class IngressGenerator(abc.ABC):
    @abc.abstractmethod
    def generate(self, *, writableFilePath: Path) -> Sequence[tuple[str, str]]:
        """Write ingress data and return expected (message_id, ack/nack) outcomes."""


class EgressVerifier(abc.ABC):
    @abc.abstractmethod
    def verify(self, *, readableFilePath: Path) -> None:
        """Raise while output is incomplete/invalid; return once verification passes."""


@dataclass(frozen=True)
class _IngressBinding:
    port: opnet_types_pb2.OpNetPort
    generator: Optional[IngressGenerator]


@dataclass(frozen=True)
class _EgressBinding:
    port: opnet_types_pb2.OpNetPort
    verifier: Optional[EgressVerifier]


@dataclass(frozen=True)
class _AckEvent:
    port: str
    messageId: str
    status: str


class StandaloneOperatorTestDriver:
    def __init__(
        self,
        *,
        operatorDockerImage: str,
        operatorName: str,
        opnetNodeId: str,
        timeoutSeconds: float = _DEFAULT_TIMEOUT_SECONDS,
        statusPollSeconds: float = _DEFAULT_STATUS_POLL_SECONDS,
        logDumpSeconds: float = _DEFAULT_LOG_DUMP_SECONDS,
        operatorConnectMaxAttempts: int = _DEFAULT_OPERATOR_CONNECT_MAX_ATTEMPTS,
        operatorConnectBackoffMs: int = _DEFAULT_OPERATOR_CONNECT_BACKOFF_MS,
        dockerLaunchMaxAttempts: int = _DEFAULT_DOCKER_LAUNCH_MAX_ATTEMPTS,
        dockerLaunchBackoffMs: int = _DEFAULT_DOCKER_LAUNCH_BACKOFF_MS,
        instanceRoot: str = "",
        operatorInitArgs: Sequence[str] = (),
        config: Optional[LocalExecutorConfig] = None,
        dockerApi: Optional[DockerApi] = None,
    ) -> None:
        """Configure one run. Nothing is created and no daemon is contacted here.

        `instanceRoot` is where the per-run instance directory -- the socket and
        `operator.log` -- is created. It defaults to `LocalExecutorConfig`'s
        `/tmp` and must **not** point inside a Bazel sandbox: the directory is
        bind-mounted into a container, so the *Docker daemon* has to be able to
        resolve the path, and it does not run inside the sandbox.

        `operatorInitArgs` are the operator's own `defineInitArgs` flags, passed
        through to the container byte for byte. The standalone harness is where
        an operator's init args are worth exercising end to end, and
        `StandaloneGraphTestDriver` has had the equivalent
        (`operatorInitArgsOverrides`) since it was written.

        `dockerApi` is an injection seam for tests, exactly as
        `LocalExecutorController` takes one. When it is `None` -- which is every
        production caller -- the real `DockerClientAdapter` is built on the first
        operation that needs it and not before. See `_requireDockerApi`.
        """
        image = operatorDockerImage.strip()
        if not image:
            raise ValueError("operatorDockerImage must be set")
        nodeId = opnetNodeId.strip()
        if not nodeId:
            raise ValueError("opnetNodeId must be set")
        normalizedOperatorName = operatorName.strip()
        if not normalizedOperatorName:
            raise ValueError("operatorName must be set")

        self._operatorDockerImage = image
        self._operatorName = normalizedOperatorName
        self._opnetNodeId = nodeId
        self._timeoutSeconds = max(float(timeoutSeconds), 1.0)
        self._statusPollSeconds = max(float(statusPollSeconds), 0.1)
        self._logDumpSeconds = max(float(logDumpSeconds), 0.1)
        self._operatorConnectMaxAttempts = max(int(operatorConnectMaxAttempts), 1)
        self._operatorConnectBackoffMs = max(int(operatorConnectBackoffMs), 0)
        self._dockerLaunchMaxAttempts = max(int(dockerLaunchMaxAttempts), 1)
        self._dockerLaunchBackoffMs = max(int(dockerLaunchBackoffMs), 0)
        # Appended *after* the launcher's own `--sidecar-uri`, by
        # `renderOperatorCommand`. `operator/init_args.RESERVED_INIT_ARG_FLAGS`
        # rejects `--sidecar-uri` as an init-arg key and that ordering is the
        # second half of the same defence, so nothing passed here can redirect
        # the operator at a different socket.
        self._operatorInitArgs = list(operatorInitArgs)

        baseConfig = config or LocalExecutorConfig()
        normalizedInstanceRoot = (instanceRoot or "").strip()
        self._config = (
            baseConfig
            if not normalizedInstanceRoot
            else LocalExecutorConfig(
                instanceRoot=normalizedInstanceRoot,
                worldWritableSocketDir=baseConfig.worldWritableSocketDir,
                hostGatewayAlias=baseConfig.hostGatewayAlias,
            )
        )

        # Deliberately *not* a `DockerClientAdapter`, and deliberately not even
        # an import of one. See `_requireDockerApi`.
        self._api: Optional[DockerApi] = dockerApi
        self._ownsApi = dockerApi is None

        self._ingressByName: dict[str, _IngressBinding] = {}
        self._egressByName: dict[str, _EgressBinding] = {}

        #: How much of `operator.log` has already been printed. Offset-based so
        #: a long run does not reprint its whole history on every tick.
        self._operatorLogOffset = 0

    def getConfig(self) -> LocalExecutorConfig:
        return self._config

    def addIngressGenerator(
        self,
        *,
        port: opnet_types_pb2.OpNetPort,
        generator: Optional[IngressGenerator] = None,
    ) -> None:
        self._validatePort(port=port, expectedDirection="INGRESS")
        self._ingressByName[port.port_name] = _IngressBinding(port=port, generator=generator)

    def addEgressVerifier(
        self,
        *,
        port: opnet_types_pb2.OpNetPort,
        verifier: Optional[EgressVerifier] = None,
    ) -> None:
        self._validatePort(port=port, expectedDirection="EGRESS")
        self._egressByName[port.port_name] = _EgressBinding(port=port, verifier=verifier)

    async def async_run(self) -> None:
        if len(self._ingressByName) == 0 and len(self._egressByName) == 0:
            raise RuntimeError("No ingress generators or egress verifiers were configured.")

        # Reset per run, not per driver: a driver reused for a second run writes
        # a new `operator.log`, and a stale offset would suppress every line of
        # it.
        self._operatorLogOffset = 0
        appId = f"standalone-op-test-{uuid.uuid4().hex[:12]}"
        containerName = self._buildDockerContainerName(appId=appId)
        instanceDir = os.path.join(self._config.instanceRoot, containerName)

        ackReportQueue: asyncio.Queue[_AckEvent] = asyncio.Queue()

        async def _async_ackReportSink(report: AckReport) -> None:
            # The whole ack transport, in three lines. `AckReport` is already a
            # frozen, typed value, so this restates it as the driver's own
            # `_AckEvent` rather than re-parsing a JSON envelope off a socket.
            await ackReportQueue.put(
                _AckEvent(
                    port=report.port,
                    messageId=report.messageId,
                    status=report.status,
                )
            )

        with tempfile.TemporaryDirectory(prefix="standalone_operator_test_driver_") as tempDir:
            # Not mounted anywhere. The ingress and egress files are read and
            # written by the proxy in *this* process; the container never sees
            # them, and it never did.
            dataDir = Path(tempDir)
            ingressFiles, expectedAckByMessage = self._generateIngressFiles(
                sharedHostDir=dataDir
            )
            egressFiles = self._createEgressFiles(sharedHostDir=dataDir)

            instanceDirMode = self._prepareInstanceDirectory(instanceDir=instanceDir)
            operatorLogPath = os.path.join(instanceDir, OPERATOR_LOG_FILE_NAME)
            retainInstanceDir = False
            try:
                host = InProcessOperatorSidecar(
                    bindTarget=f"unix://{self._resolveHostSocketPath(instanceDir=instanceDir)}",
                    ingressFilesByPort={
                        portName: str(path) for portName, path in ingressFiles.items()
                    },
                    egressFilesByPort={
                        portName: str(path) for portName, path in egressFiles.items()
                    },
                    ingressPortOrder=list(self._ingressByName.keys()),
                    ackReportSink=_async_ackReportSink,
                    socketMode=self._resolveSocketMode(),
                )
                # `async_start` is *inside* the `try`, not above it. The bind is
                # two steps -- the stdlib starts the server, then `withUdsMode`
                # chmods it -- and a failure in the second leaves a listening
                # server behind. Starting outside the `try` would skip
                # `async_close` on exactly that path. `async_close` after a
                # refused start is safe by construction: it only unlinks a
                # socket this host actually bound.
                try:
                    await host.async_start()
                    # **After the bind, and that order is the point.** The gid
                    # rendered into `--group-add` is read off the socket the
                    # kernel actually created -- `getSocketGroupId()` -- and
                    # never predicted as `os.getgid()`. Under a setgid instance
                    # root the two differ, and the wrong one adds a group with
                    # no access to a 0660 socket: the operator then fails
                    # `connect()` with EACCES from inside the container, which is
                    # the least inspectable place for it to fail.
                    spec = self._buildLaunchSpec(
                        containerName=containerName,
                        instanceDir=instanceDir,
                        socketOwnerGid=host.getSocketGroupId(),
                    )
                    self._verifySpecMatchesTheBoundSocket(
                        spec=spec,
                        host=host,
                        instanceDirMode=instanceDirMode,
                    )
                    await self._async_runOperatorContainer(
                        spec=spec,
                        host=host,
                        operatorLogPath=operatorLogPath,
                        egressFiles=egressFiles,
                        expectedAckByMessage=expectedAckByMessage,
                        ackReportQueue=ackReportQueue,
                    )
                finally:
                    # Container first, sidecar second -- the ordering Destroy,
                    # rollback, crash reclaim and close all use throughout this
                    # stack. The container's teardown lives in the `try` above,
                    # so by the time this runs the operator has stopped
                    # producing and no in-flight ack is cut off. Inverting the
                    # two would unlink the socket underneath a container still
                    # publishing into it.
                    await host.async_close()
            except BaseException:
                # Evidence survives a failure. A run that raised is exactly the
                # run whose `operator.log`, socket and directory modes someone
                # is about to want.
                retainInstanceDir = True
                raise
            finally:
                await self._async_dumpOperatorLog(
                    operatorLogPath=operatorLogPath,
                    label="teardown-final",
                )
                self._reclaimInstanceDirectory(
                    instanceDir=instanceDir,
                    operatorLogPath=operatorLogPath,
                    retain=retainInstanceDir,
                )

    # ------------------------------------------------------------------ docker

    def _requireDockerApi(self) -> DockerApi:
        """Build the Docker client on first use, never at import or in `__init__`.

        Two separate reasons, and only the first is about convenience.

        **The wheel.** A `requirements` attribute on a library propagates
        transitively through every `lumesof_deps` edge, and this module is
        reachable from `//lumesof:actgraph_lib`. Declaring one for the Docker SDK
        anywhere in that closure puts `Requires-Dist: docker` into the published
        `lumesof-actgraph` wheel's METADATA, and every consumer of the SDK then
        installs a Docker client whether or not they will ever run a container.
        `executor/local/BUILD.bazel` spells this out for
        `docker_client_adapter_lib`; `lumesof/wheel_requirements.golden.txt` is
        what keeps it from drifting back.

        **The import.** A module-scope `import docker` would make *importing the
        SDK* fail on a machine with no Docker client installed -- a machine that
        may only ever want `Graph`, `Operator` and the flow-server client. The
        adapter's own `_importDocker` is deferred for the same reason, and this
        function-local import is the second half of it: constructing a driver,
        adding ports, and validating everything it validates all happen with no
        daemon and no wheel.

        The daemon therefore surfaces at the first Docker operation, which is
        `async_imageExists` -- a read-only inspect of one named image, and the
        cheapest possible place to discover it.
        """
        if self._api is None:
            from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (  # noqa: PLC0415
                DockerClientAdapter,
            )

            self._api = DockerClientAdapter.buildFromEnvironment()
        return self._api

    async def _async_runOperatorContainer(
        self,
        *,
        spec: StandaloneOperatorLaunchSpec,
        host: InProcessOperatorSidecar,
        operatorLogPath: str,
        egressFiles: dict[str, Path],
        expectedAckByMessage: dict[tuple[str, str], str],
        ackReportQueue: "asyncio.Queue[_AckEvent]",
    ) -> None:
        api = self._requireDockerApi()
        try:
            await self._async_ensureOperatorImage(
                api=api,
                image=spec.operatorRunSpec.image,
            )
            containerId = await self._async_startOperatorContainer(api=api, spec=spec)
            logDumpTask: Optional[asyncio.Task[None]] = None
            try:
                await self._async_attachOperatorLogs(
                    api=api,
                    containerId=containerId,
                    operatorLogPath=operatorLogPath,
                )
                logDumpStopEvent = asyncio.Event()
                logDumpTask = asyncio.create_task(
                    self._async_periodicDumpOperatorLog(
                        stopEvent=logDumpStopEvent,
                        operatorLogPath=operatorLogPath,
                    ),
                    name="standalone-operator-test-operator-log-dump",
                )
                try:
                    await self._async_waitForCompletion(
                        api=api,
                        containerId=containerId,
                        containerName=spec.containerName,
                        host=host,
                        spec=spec,
                        egressFiles=egressFiles,
                        expectedAckByMessage=expectedAckByMessage,
                        ackReportQueue=ackReportQueue,
                    )
                finally:
                    logDumpStopEvent.set()
            finally:
                if logDumpTask is not None:
                    logDumpTask.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await logDumpTask
                await self._async_teardownOperatorContainer(
                    api=api,
                    containerId=containerId,
                    containerName=spec.containerName,
                )
        finally:
            if self._ownsApi and self._api is not None:
                apiToClose = self._api
                self._api = None
                with contextlib.suppress(Exception):
                    await apiToClose.async_close()

    async def _async_ensureOperatorImage(self, *, api: DockerApi, image: str) -> None:
        """Ask whether the daemon already has the image, and pull only if not.

        **Not an unconditional pull, and that is the reason the existence check
        exists at all.** This driver's ordinary input is a Bazel `oci_load` tag
        -- `localhost/lumeflow-<operator>:latest` -- which is on the local daemon
        and which *no registry serves*. A pull of one fails every single time,
        with `pull access denied ... repository does not exist`, about an image
        that was on the disk throughout.

        `async_imageExists` has three outcomes and this consumes all three
        faithfully: `True` skips the pull, `False` pulls, and a **raise
        propagates**. The failure to avoid here is the tempting
        `except Exception: pass` that collapses "the daemon could not be asked"
        into "the image is absent": the pull would then fail for the same
        underlying reason, and the daemon outage would reach the caller
        disguised as a registry error about an image that was never missing.
        """
        if await api.async_imageExists(image=image):
            LOG.info(
                "Operator image is already present on the local daemon; not "
                "pulling image=%s",
                image,
            )
            return
        LOG.info("Operator image is not present on the local daemon; pulling image=%s", image)
        await api.async_pullImage(image=image)

    async def _async_startOperatorContainer(
        self,
        *,
        api: DockerApi,
        spec: StandaloneOperatorLaunchSpec,
    ) -> str:
        """Create and start the operator, retrying a bounded number of times.

        `create` and `start` are separate operations on the protocol, so a start
        that fails leaves a named, created container behind. It is removed before
        the next attempt: otherwise the retry would meet its own leftover as a
        name conflict and report that instead of the original failure.

        Only a `DockerApiError` is retried. A `DockerApiTimeoutError` ends the
        launch at once, for two reasons. Each call is already bounded by the
        adapter's request timeout -- 180 s by default -- so five attempts of a
        create that the daemon never answers would take about fifteen minutes,
        past this test's own Bazel timeout: Bazel would kill the test before this
        method raised, and the run would show TIMEOUT instead of the Docker
        error. And a create that timed out on the client side may still have
        landed, leaving a container under the deterministic name that the retry
        would meet as a name conflict and report in place of the timeout.

        On a timeout the container is removed only by the id this method holds,
        if any: a timed-out create returned no id, so a container the daemon
        finished creating after the client gave up is left behind for the CI
        host's cleanup rather than looked up by name, which can collide.
        """
        lastError: Optional[BaseException] = None
        for attempt in range(1, self._dockerLaunchMaxAttempts + 1):
            containerId = ""
            try:
                containerId = await api.async_createContainer(spec=spec.operatorRunSpec)
                await api.async_startContainer(containerId=containerId)
                LOG.info(
                    "Started operator container name=%s id=%s image=%s attempt=%d",
                    spec.containerName,
                    containerId,
                    spec.operatorRunSpec.image,
                    attempt,
                )
                return containerId
            except DockerApiTimeoutError as exc:
                if containerId:
                    with contextlib.suppress(Exception):
                        await api.async_removeContainer(containerId=containerId)
                raise RuntimeError(
                    f"Failed to launch the operator container name={spec.containerName} "
                    f"image={spec.operatorRunSpec.image}: Docker {exc.operation} timed "
                    f"out after {exc.timeoutSeconds}s; the Docker daemon did not "
                    f"answer, and a timeout is not retried (attempt {attempt}/"
                    f"{self._dockerLaunchMaxAttempts})"
                ) from exc
            except DockerApiError as exc:
                lastError = exc
                if containerId:
                    with contextlib.suppress(Exception):
                        await api.async_removeContainer(containerId=containerId)
                LOG.warning(
                    "Operator container launch failed name=%s attempt=%d/%d: %s",
                    spec.containerName,
                    attempt,
                    self._dockerLaunchMaxAttempts,
                    exc,
                )
                if attempt >= self._dockerLaunchMaxAttempts:
                    break
                await asyncio.sleep(self._dockerLaunchBackoffMs / 1000.0)
        raise RuntimeError(
            f"Failed to launch the operator container name={spec.containerName} "
            f"image={spec.operatorRunSpec.image} after "
            f"{self._dockerLaunchMaxAttempts} attempts: {lastError}"
        ) from lastError

    async def _async_attachOperatorLogs(
        self,
        *,
        api: DockerApi,
        containerId: str,
        operatorLogPath: str,
    ) -> None:
        """Follow the container's stdout and stderr into `operator.log`.

        Best effort, and loud about it when it fails. An empty `operator.log` means
        two very different things depending on whether the follower attached: an
        operator that wrote nothing, or a harness that was never listening.
        Saying which is the whole value of the warning.
        """
        try:
            await api.async_streamContainerLogs(
                containerId=containerId,
                logPath=operatorLogPath,
            )
        except Exception as exc:  # noqa: BLE001 - a missing log must not fail the run
            LOG.warning(
                "Could not attach the operator log follower container=%s path=%s: "
                "%s: %s. An empty %s says nothing about the operator from here on.",
                containerId,
                operatorLogPath,
                type(exc).__name__,
                exc,
                OPERATOR_LOG_FILE_NAME,
            )

    async def _async_teardownOperatorContainer(
        self,
        *,
        api: DockerApi,
        containerId: str,
        containerName: str,
    ) -> None:
        """Stop, inspect, drain and remove -- in that order, best effort.

        The inspect sits between the stop and the remove on purpose.
        `ContainerRunSpec` has no `autoRemove` field by decision, so the exited
        container is still on the daemon here and its exit code, OOM flag and
        daemon error string are all still readable. Once it is removed they are
        gone, and "the operator exited 137" becomes indistinguishable from
        "someone ran `docker rm`".
        """
        with contextlib.suppress(Exception):
            await api.async_stopContainer(
                containerId=containerId,
                timeoutSeconds=_CONTAINER_STOP_TIMEOUT_SECONDS,
            )
        observed: Optional[ObservedContainer] = None
        with contextlib.suppress(Exception):
            observed = await api.async_inspectContainer(containerId=containerId)
        if observed is None:
            LOG.warning(
                "Operator container could not be inspected at teardown name=%s id=%s; "
                "its exit code is not available",
                containerName,
                containerId,
            )
        else:
            LOG.info(
                "Operator container exited name=%s id=%s status=%s exit_code=%d "
                "oom_killed=%s error=%s",
                containerName,
                containerId,
                observed.status or "<none>",
                observed.exitCode,
                observed.oomKilled,
                observed.error or "<none>",
            )
        drained = False
        with contextlib.suppress(Exception):
            drained = await api.async_drainContainerLogs(
                containerId=containerId,
                timeoutSeconds=_LOG_DRAIN_TIMEOUT_SECONDS,
            )
        if not drained:
            LOG.warning(
                "The operator log follower had not finished writing at teardown "
                "name=%s id=%s; %s may be short of its final content",
                containerName,
                containerId,
                OPERATOR_LOG_FILE_NAME,
            )
        with contextlib.suppress(Exception):
            await api.async_removeContainer(containerId=containerId)

    # ------------------------------------------------------------------ layout

    def _buildLaunchSpec(
        self,
        *,
        containerName: str,
        instanceDir: str,
        socketOwnerGid: int,
    ) -> StandaloneOperatorLaunchSpec:
        return buildStandaloneOperatorLaunchSpec(
            image=self._operatorDockerImage,
            containerName=containerName,
            instanceDir=instanceDir,
            operatorEnv={
                lumesof_logging.LOG_LEVEL_ENV: "INFO",
                # The two knobs this driver has always exposed, arriving where
                # the operator actually reads them. `operator.py` reads both from
                # the environment; the packaged sidecar used to inject them as
                # `docker run --env`, and the launch spec renders them now.
                OPERATOR_CONNECT_MAX_ATTEMPTS_ENV: str(self._operatorConnectMaxAttempts),
                OPERATOR_CONNECT_BACKOFF_MS_ENV: str(self._operatorConnectBackoffMs),
            },
            operatorInitArgs=self._operatorInitArgs,
            containerSocketTarget=DEFAULT_CONTAINER_SOCKET_TARGET,
            socketOwnerGid=socketOwnerGid,
            labels={
                _LABEL_HARNESS: _HARNESS_LABEL_VALUE,
                _LABEL_OPERATOR_NAME: self._operatorName,
                _LABEL_RUN_ID: self._opnetNodeId,
            },
            config=self._config,
        )

    @staticmethod
    def _resolveHostSocketPath(*, instanceDir: str) -> str:
        """Where the sidecar binds, derived the same way the renderer derives it.

        The host has to bind *before* the renderer can be called at all -- the
        renderer's `socketOwnerGid` is read off the bound socket -- so the path
        is derived here and cross-checked against the rendered spec by
        `_verifySpecMatchesTheBoundSocket`. Two derivations that must agree, with
        an assertion that they do, rather than one derivation and a hope.
        """
        containerSocketPath = parseSocketTarget(
            DEFAULT_CONTAINER_SOCKET_TARGET,
            fieldName="containerSocketTarget",
        )
        return os.path.join(instanceDir, os.path.basename(containerSocketPath))

    @staticmethod
    def _verifySpecMatchesTheBoundSocket(
        *,
        spec: StandaloneOperatorLaunchSpec,
        host: InProcessOperatorSidecar,
        instanceDirMode: int,
    ) -> None:
        if spec.hostSocketPath != host.getSocketPath():
            raise RuntimeError(
                "The rendered launch spec names a different socket than the one "
                f"the sidecar bound: rendered={spec.hostSocketPath} "
                f"bound={host.getSocketPath()}. The container would be mounted "
                "onto a path with no listener behind it."
            )
        if spec.instanceDirMode != instanceDirMode:
            raise RuntimeError(
                "The rendered launch spec expects a different instance-directory "
                f"mode than the one created: rendered=0{spec.instanceDirMode:o} "
                f"created=0{instanceDirMode:o}."
            )

    def _resolveSocketMode(self) -> int:
        """The mode `InProcessOperatorSidecar` binds the socket at.

        `0660` unless the caller selected the world-writable fallback, in which
        case `0666`. Widening the *directory* alone is not enough and never was:
        the operator connects to the socket, so a `0777` directory holding a
        `0660` socket still fails `connect()` with EACCES for any uid that is
        neither the owner nor in the owning group -- which is every operator
        image that declares its own `USER`. `LocalExecutor._applySocketPermissions`
        carries the same widening for the same reason; this driver threads it
        into the bind instead of chmod-ing afterwards, so no second window opens
        between creation and the final mode.
        """
        return (
            WORLD_WRITABLE_SOCKET_MODE
            if self._config.worldWritableSocketDir
            else OPERATOR_SOCKET_MODE
        )

    def _prepareInstanceDirectory(self, *, instanceDir: str) -> int:
        """Create the socket's directory at the mode the socket needs.

        `0750`, not `mkdtemp`'s `0700`: the socket is `0660` and the operator
        container reaches it by supplementary group, so the added group needs the
        directory's execute bit. `os.makedirs`'s mode argument is filtered by the
        umask, so it is set explicitly afterwards.

        **The setgid bit is preserved, and that is a deliberate difference from
        `LocalExecutor._prepareInstanceDirectory`, which clears it.** The reason
        is not that clearing it would make a test vacuous. It is that clearing it
        would make this driver *broken* under a setgid instance root, and the
        mechanism is worth stating exactly, because it is not the obvious one.

        `chmod` cannot change a directory's group. So on a setgid root the new
        directory's gid is inherited and stays inherited whatever the mode is;
        what clearing setgid changes is only the gid of files created *inside*
        it, which reverts to the creating process's. The two then desynchronize
        -- and the operator needs **both**: `r-x` on the directory to traverse to
        the socket, and membership of the socket's group to open a `0660` socket.
        One `--group-add` cannot satisfy two different gids. Measured on a real
        setgid root:

            [executor_style] dir_gid=988 mode=0750  setgid=False
                             socket_gid=1005  --group-add=1005  -> connect FAILS
            [driver_style]   dir_gid=988 mode=02750 setgid=True
                             socket_gid=988   --group-add=988   -> connect WORKS

        The executor gets away with it only because its default `instanceRoot` is
        `/tmp`, which is not setgid. Nothing is widened by keeping the bit: the
        permission bits are identical (`0750` vs `02750`), and setgid on a
        directory grants no access at all -- it controls group inheritance and
        nothing else.

        Returns the mode the directory was given, so the caller can check the
        renderer agrees.
        """
        mode = self._config.resolveInstanceDirMode()
        os.makedirs(instanceDir, exist_ok=True)
        inheritedSetgid = stat.S_IMODE(os.stat(instanceDir).st_mode) & stat.S_ISGID
        os.chmod(instanceDir, mode | inheritedSetgid)
        if self._config.worldWritableSocketDir:
            LOG.warning(
                "StandaloneOperatorTestDriver is using the WORLD-WRITABLE "
                "socket-directory fallback: every process on this machine can "
                "reach the operator's transport dir=%s mode=0%o. This exists only "
                "for topologies where docker --group-add cannot work (a rootless "
                "or remote daemon that does not share the host group namespace) "
                "and is not the Pod's permission model.",
                instanceDir,
                mode,
            )
        return mode

    def _reclaimInstanceDirectory(
        self,
        *,
        instanceDir: str,
        operatorLogPath: str,
        retain: bool,
    ) -> None:
        """Delete the instance directory unless it holds evidence.

        Evidence is a non-empty `operator.log` or a run that raised. Deleting
        either is deleting the only account of what the operator did, and this
        harness exists to produce that account. Everything else is litter under
        `/tmp` and goes.
        """
        holdsLogs = False
        with contextlib.suppress(OSError):
            holdsLogs = os.path.getsize(operatorLogPath) > 0
        if retain or holdsLogs:
            LOG.info(
                "Retaining the operator instance directory dir=%s (raised=%s "
                "operator_log_bytes=%s)",
                instanceDir,
                retain,
                os.path.getsize(operatorLogPath) if holdsLogs else 0,
            )
            return
        shutil.rmtree(instanceDir, ignore_errors=True)

    # ------------------------------------------------------------------- files

    def _generateIngressFiles(
        self,
        *,
        sharedHostDir: Path,
    ) -> tuple[dict[str, Path], dict[tuple[str, str], str]]:
        ingressFiles: dict[str, Path] = {}
        expectedAckByMessage: dict[tuple[str, str], str] = {}
        for portName, binding in self._ingressByName.items():
            filePath = sharedHostDir / f"ingress_{portName}.bin"
            expectations: Sequence[tuple[str, str]] = ()
            if binding.generator is None:
                filePath.write_bytes(b"")
            else:
                expectations = binding.generator.generate(writableFilePath=filePath)
                if not filePath.exists():
                    raise RuntimeError(
                        f"Ingress generator did not create file for port={portName}: {filePath}"
                    )
            for messageId, status in expectations:
                normalizedMessageId = (messageId or "").strip()
                if not normalizedMessageId:
                    raise RuntimeError(f"Ingress plan has empty message_id for port={portName}")
                normalizedStatus = self._normalizeAckStatus(
                    status=status,
                    portName=portName,
                    messageId=normalizedMessageId,
                )
                key = (portName, normalizedMessageId)
                if key in expectedAckByMessage:
                    raise RuntimeError(
                        f"Duplicate ingress ack plan for port={portName} message_id={normalizedMessageId}"
                    )
                expectedAckByMessage[key] = normalizedStatus
            # 0644, not 0666: nothing outside this process reads it any more.
            filePath.chmod(0o644)
            ingressFiles[portName] = filePath
        return ingressFiles, expectedAckByMessage

    def _createEgressFiles(self, *, sharedHostDir: Path) -> dict[str, Path]:
        egressFiles: dict[str, Path] = {}
        for portName in self._egressByName.keys():
            filePath = sharedHostDir / f"egress_{portName}.bin"
            filePath.write_bytes(b"")
            # 0644, not 0666. The writer is `FileBackedOpNetProxy` in this
            # process; the container never had a reason to write here and now
            # cannot even see it.
            filePath.chmod(0o644)
            egressFiles[portName] = filePath
        return egressFiles

    def _buildDockerContainerName(self, *, appId: str) -> str:
        sanitizedOperatorName = re.sub(r"[^A-Za-z0-9_.-]+", "-", self._operatorName).strip("._-").lower()
        if not sanitizedOperatorName:
            sanitizedOperatorName = "operator"
        sanitizedAppId = re.sub(r"[^A-Za-z0-9_.-]+", "-", appId).strip("._-").lower()
        if not sanitizedAppId:
            sanitizedAppId = "app"
        return f"lumesof-{sanitizedOperatorName}-{sanitizedAppId}"

    # -------------------------------------------------------------- completion

    async def _async_waitForCompletion(
        self,
        *,
        api: DockerApi,
        containerId: str,
        containerName: str,
        host: InProcessOperatorSidecar,
        spec: StandaloneOperatorLaunchSpec,
        egressFiles: dict[str, Path],
        expectedAckByMessage: dict[tuple[str, str], str],
        ackReportQueue: "asyncio.Queue[_AckEvent]",
    ) -> None:
        deadline = time.monotonic() + self._timeoutSeconds
        completedPorts: set[str] = {
            portName
            for portName, binding in self._egressByName.items()
            if binding.verifier is None
        }
        lastErrorsByPort: dict[str, str] = {}
        observedAckByMessage: dict[tuple[str, str], str] = {}

        while True:
            self._drainAckReports(
                ackReportQueue=ackReportQueue,
                expectedAckByMessage=expectedAckByMessage,
                observedAckByMessage=observedAckByMessage,
            )

            for portName, binding in self._egressByName.items():
                if portName in completedPorts:
                    continue
                if binding.verifier is None:
                    completedPorts.add(portName)
                    lastErrorsByPort.pop(portName, None)
                    continue
                try:
                    binding.verifier.verify(readableFilePath=egressFiles[portName])
                except Exception as exc:
                    lastErrorsByPort[portName] = f"{type(exc).__name__}: {exc}"
                else:
                    completedPorts.add(portName)
                    lastErrorsByPort.pop(portName, None)

            if (
                len(completedPorts) == len(self._egressByName)
                and len(observedAckByMessage) == len(expectedAckByMessage)
            ):
                return

            # The sidecar's *server*, and nothing finer. `raiseIfFailed` reports
            # only that the grpclib server stopped serving; a
            # `SimpleOperatorSidecar` handler that raises is caught by grpclib
            # and turned into a stream error with the server still up, so this
            # is not a liveness check and must not be read as one. What it does
            # buy is that a dead server is reported at the next poll instead of
            # at the 180-second deadline.
            host.raiseIfFailed()

            observed = await api.async_inspectContainer(containerId=containerId)
            if self._hasContainerExited(observed):
                pendingPorts = sorted(set(self._egressByName.keys()) - completedPorts)
                missingAck = sorted(set(expectedAckByMessage.keys()) - set(observedAckByMessage.keys()))
                diagnostic = await self._async_describeOperatorConnection(host=host, spec=spec)
                raise RuntimeError(
                    f"Operator container exited before checks passed "
                    f"container={containerName} status={observed.status} "
                    f"exit_code={observed.exitCode} oom_killed={observed.oomKilled} "
                    f"pending_ports={pendingPorts} "
                    f"missing_ack={missingAck} last_errors={lastErrorsByPort}. "
                    f"{diagnostic}"
                )

            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                pendingPorts = sorted(set(self._egressByName.keys()) - completedPorts)
                missingAck = sorted(set(expectedAckByMessage.keys()) - set(observedAckByMessage.keys()))
                diagnostic = await self._async_describeOperatorConnection(host=host, spec=spec)
                LOG.error(
                    "Standalone operator test timed out container=%s status=%s "
                    "exit_code=%s pending_ports=%s missing_ack=%s last_errors=%s. %s",
                    containerName,
                    observed.status,
                    observed.exitCode,
                    pendingPorts,
                    missingAck,
                    lastErrorsByPort,
                    diagnostic,
                )
                raise TimeoutError(
                    f"Timed out waiting for completion container={containerName} "
                    f"pending_ports={pendingPorts} "
                    f"missing_ack={missingAck} "
                    f"last_errors={lastErrorsByPort}. {diagnostic}"
                )

            await asyncio.sleep(self._statusPollSeconds)

    @staticmethod
    def _hasContainerExited(observed: ObservedContainer) -> bool:
        """Whether the operator is finished, as opposed to merely not running yet.

        `created` is not an exit and neither is `restarting`: both are states a
        container passes through on its way up. Only Docker's two terminal
        strings are, and a container that reports neither `running` nor one of
        them is still in motion.
        """
        return (not observed.running) and observed.status in ("exited", "dead")

    async def _async_describeOperatorConnection(
        self,
        *,
        host: InProcessOperatorSidecar,
        spec: StandaloneOperatorLaunchSpec,
    ) -> str:
        """Say whether the operator ever reached the sidecar, and what to check.

        This is the single most valuable line in a failed run, and it is why
        `OperatorStatusTracker` survives the rebuild. Without it a failure is a
        bare timeout: the harness knows only that the egress files never filled.
        With it the failure separates the two questions that need entirely
        different answers -- *the operator never connected* (a permission or an
        image problem, and the socket's gid is right here in the message) from
        *the operator connected and then did the wrong thing* (an operator
        problem, and `operator.log` is where to look).
        """
        snapshot = await host.getStatusTracker().async_snapshot()
        statusName = opnet_types_pb2.OperatorStatus.Name(snapshot.status)
        if snapshot.status != opnet_types_pb2.OperatorStatus.NOT_STARTED:
            return (
                f"The operator DID reach the sidecar (operator_status={statusName} "
                f"last_contact={snapshot.last_contact_ts} "
                f"message={snapshot.message or '<none>'}), so this is not a socket "
                f"permission problem: read {OPERATOR_LOG_FILE_NAME} in "
                f"{spec.instanceDir}."
            )
        groupAdd = list(spec.operatorRunSpec.groupAdd)
        observedSocketMode = host.getObservedSocketMode()
        # Keyed off the mode the socket **settled at**, never off the config
        # that asked for it. A remedy derived from the request would contradict
        # the mode printed two clauses earlier on the one path where the request
        # did not take -- which is exactly the path somebody is reading this on.
        socketIsWorldAccessible = (observedSocketMode & 0o006) == 0o006
        if socketIsWorldAccessible and not groupAdd:
            # Already in the fallback and the fallback took. Recommending it
            # would be advice the reader has followed, and no permission is
            # denying anything.
            remedy = (
                "The world-writable fallback is ON and it took: both the "
                "directory and the socket are open to every uid on this machine "
                "and no permission can be denying the connect. Look at the "
                "operator instead."
            )
        elif self._config.worldWritableSocketDir:
            remedy = (
                "The world-writable fallback was REQUESTED but the socket did "
                f"not settle world-accessible (mode 0{observedSocketMode:o}), and "
                "no group was added either -- so nothing outside this process's "
                "own uid and group can open it. The bind's chmod did not take; "
                "that is a harness bug, not an operator one."
            )
        else:
            remedy = (
                "If its connect() failed with EACCES then the added gid is not "
                "the gid that owns the socket. On a rootless or remote daemon "
                "that does not share this host's group namespace no gid can "
                "work, and the fallback is "
                "LocalExecutorConfig(worldWritableSocketDir=True), which widens "
                "the directory to 0777 and the socket to 0666 instead."
            )
        return (
            f"The operator NEVER reached the sidecar (operator_status={statusName}): "
            f"nothing ever opened a stream on {spec.hostSocketPath}. The socket is "
            f"mode 0{host.getObservedSocketMode():o} owned by "
            f"gid={spec.socketGroupId or '<none>'} in a directory "
            f"at mode 0{spec.instanceDirMode:o}, and the container was told to join "
            f"group_add={groupAdd}; the operator resolves it at "
            f"{spec.operatorSidecarUri} through the bind mount "
            f"{spec.instanceDir} -> {spec.containerMountPath}. {remedy} Otherwise "
            f"the operator never started at all: read {OPERATOR_LOG_FILE_NAME} in "
            f"{spec.instanceDir}."
        )

    def _drainAckReports(
        self,
        *,
        ackReportQueue: "asyncio.Queue[_AckEvent]",
        expectedAckByMessage: dict[tuple[str, str], str],
        observedAckByMessage: dict[tuple[str, str], str],
    ) -> None:
        while True:
            try:
                event = ackReportQueue.get_nowait()
            except asyncio.QueueEmpty:
                return

            key = (event.port, event.messageId)
            expectedStatus = expectedAckByMessage.get(key)
            if expectedStatus is None:
                raise RuntimeError(
                    f"Received unexpected ack report port={event.port} "
                    f"message_id={event.messageId} status={event.status}"
                )

            previousStatus = observedAckByMessage.get(key)
            if previousStatus is not None and previousStatus != event.status:
                raise RuntimeError(
                    f"Received conflicting ack reports port={event.port} message_id={event.messageId} "
                    f"statuses={previousStatus},{event.status}"
                )
            observedAckByMessage[key] = event.status

            if event.status != expectedStatus:
                raise RuntimeError(
                    f"Ack status mismatch port={event.port} message_id={event.messageId} "
                    f"expected={expectedStatus} actual={event.status}"
                )

    # -------------------------------------------------------------------- logs

    async def _async_periodicDumpOperatorLog(
        self,
        *,
        stopEvent: asyncio.Event,
        operatorLogPath: str,
    ) -> None:
        while not stopEvent.is_set():
            await self._async_dumpOperatorLog(
                operatorLogPath=operatorLogPath,
                label="periodic",
            )
            try:
                await asyncio.wait_for(stopEvent.wait(), timeout=self._logDumpSeconds)
            except asyncio.TimeoutError:
                pass

    async def _async_dumpOperatorLog(self, *, operatorLogPath: str, label: str) -> None:
        """Print whatever `operator.log` has gained since the last dump.

        The replacement for the two log collectors this driver used to run. The
        sidecar's logs no longer need one at all -- it runs in this process, so
        its records go to this process's logging -- and the operator's arrive
        through the container log follower.

        Offset-based rather than re-reading the file, so a long run does not
        reprint its whole history on every tick.
        """
        offset = getattr(self, "_operatorLogOffset", 0)
        try:
            size = os.path.getsize(operatorLogPath)
        except OSError:
            return
        if size <= offset:
            return
        try:
            with open(operatorLogPath, "rb") as logFile:
                logFile.seek(offset)
                chunk = logFile.read()
        except OSError:
            return
        self._operatorLogOffset = offset + len(chunk)
        text = chunk.decode("utf-8", errors="replace").rstrip("\n")
        if not text:
            return
        for line in text.split("\n"):
            LOG.info("[operator %s] %s", label, line)

    # ---------------------------------------------------------------- checking

    @staticmethod
    def _normalizeAckStatus(*, status: str, portName: str, messageId: str) -> str:
        normalized = (status or "").strip().lower()
        if normalized not in (_ACK_STATUS_ACK, _ACK_STATUS_NACK):
            raise RuntimeError(
                f"Ingress plan has invalid status for port={portName} message_id={messageId}: {status!r}"
            )
        return normalized

    @staticmethod
    def _validatePort(
        *,
        port: opnet_types_pb2.OpNetPort,
        expectedDirection: str,
    ) -> None:
        if not port.port_name:
            raise ValueError("port.port_name must be set")
        if not port.payload_type.type_url:
            raise ValueError(f"port.payload_type.type_url must be set for port={port.port_name}")

        ingressPortKinds = {
            opnet_types_pb2.OpNetPort.PortType.INGRESS,
            opnet_types_pb2.OpNetPort.PortType.INGRESS_BRIDGE,
        }
        egressPortKinds = {
            opnet_types_pb2.OpNetPort.PortType.EGRESS,
            opnet_types_pb2.OpNetPort.PortType.EGRESS_BRIDGE,
        }
        if expectedDirection == "INGRESS" and port.port_type not in ingressPortKinds:
            raise ValueError(
                f"Port {port.port_name} must be ingress; got {opnet_types_pb2.OpNetPort.PortType.Name(port.port_type)}"
            )
        if expectedDirection == "EGRESS" and port.port_type not in egressPortKinds:
            raise ValueError(
                f"Port {port.port_name} must be egress; got {opnet_types_pb2.OpNetPort.PortType.Name(port.port_type)}"
            )


__all__ = [
    "EgressVerifier",
    "IngressGenerator",
    "StandaloneOperatorTestDriver",
]
