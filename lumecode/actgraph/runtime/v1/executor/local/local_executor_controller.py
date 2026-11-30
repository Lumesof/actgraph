"""Controller for the local development operator backend.

Two things are resolved here, once, rather than per job:

1. **The sidecar binary path.** It is executor configuration, not a per-job
   input: `sidecar_container.image` is meaningless on a machine that runs the
   sidecar as a subprocess, and the workload carries no path. Resolving at
   construction means a missing binary fails when the harness starts, naming the
   Bazel label to build, instead of failing inside the first Launch as a
   `FileNotFoundError` from `Popen` with no context.
2. **The Docker client.** One client and one bounded thread pool shared by every
   executor in the process, for the same reason the Kubernetes controller shares
   one API client: a pool per executor would make the thread bound a function of
   how many operators a DAG happens to have.

The advertised executor type is `LOCAL_EXECUTOR`, and it is the honest one:
this is not a Kubernetes executor and must never say it is. A local run that
reported `KUBERNETES_EXECUTOR` would carry that lie into
`GetStatusResponse.executor_type`, into every structured log line, and into the
`ExecutorMetadata` persisted in CRDB -- and the person reading those at 2am,
wondering why a Kubernetes executor has no Pods, is not helped by a docstring
somewhere explaining that the type names a contract.

What this backend shares with the Kubernetes one is the *contract*, not the
type, and `ExecutorControlService` maps both types onto one
`_BACKEND_WORKLOAD_EXECUTOR` dispatch branch for exactly that reason. Nothing
reads the type to choose a payload: there is one payload shape and no
capability negotiation left to advertise it through (executor design §14.2).
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.controller import ExecutorController
from lumecode.actgraph.runtime.v1.executor.executor import Executor
from lumecode.actgraph.runtime.v1.executor.local import local_cleanup
from lumecode.actgraph.runtime.v1.executor.local.docker_api import DockerApi
from lumecode.actgraph.runtime.v1.executor.local.docker_cli_reclaim import (
    DockerCliReclaimer,
)
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.executor.local.local_executor import (
    DEFAULT_CONTAINER_STOP_GRACE_SECONDS,
    DEFAULT_SIDECAR_READY_TIMEOUT_SECONDS,
    LocalExecutor,
)

LOG = logging.getLogger(__name__)

#: Named in the failure message so a developer is told what to build rather than
#: left to guess which target produces `sidecar_main`.
SIDECAR_BAZEL_LABEL = (
    "//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:sidecar_main"
)


class LocalSidecarBinaryNotFoundError(RuntimeError):
    """The configured `sidecar_main` path does not exist or is not executable."""


def requireSidecarBinaryPath(candidate: str) -> str:
    """Validate the sidecar binary path, loudly, at construction.

    Executable-bit checked as well as existence: a runfiles path that resolves to
    a non-executable stub is a real outcome of a partially-built tree, and the
    failure it produces at `Popen` time is a bare `PermissionError`.
    """
    normalized = (candidate or "").strip()
    if not normalized:
        raise LocalSidecarBinaryNotFoundError(
            "a sidecar_main binary path must be configured for the local operator "
            f"backend; build {SIDECAR_BAZEL_LABEL} and pass its path."
        )
    if not os.path.isfile(normalized):
        raise LocalSidecarBinaryNotFoundError(
            f"the configured sidecar_main binary does not exist: {normalized}. "
            f"Build {SIDECAR_BAZEL_LABEL} and pass its path, or add it to the "
            "test target's data."
        )
    if not os.access(normalized, os.X_OK):
        raise LocalSidecarBinaryNotFoundError(
            f"the configured sidecar_main binary is not executable: {normalized}. "
            f"It should be the binary produced by {SIDECAR_BAZEL_LABEL}."
        )
    return normalized


class LocalExecutorController(ExecutorController):
    """Creates `LocalExecutor` instances over one shared Docker client."""

    def __init__(
        self,
        *,
        sidecarBinaryPath: str,
        api: DockerApi | None = None,
        reclaimApi: local_cleanup.BlockingReclaimApi | None = None,
        config: LocalExecutorConfig | None = None,
        sidecarReadyTimeoutSeconds: float = DEFAULT_SIDECAR_READY_TIMEOUT_SECONDS,
        containerStopGraceSeconds: float = DEFAULT_CONTAINER_STOP_GRACE_SECONDS,
    ) -> None:
        self._sidecarBinaryPath = requireSidecarBinaryPath(sidecarBinaryPath)
        self._config = config or LocalExecutorConfig()
        self._sidecarReadyTimeoutSeconds = float(sidecarReadyTimeoutSeconds)
        self._containerStopGraceSeconds = float(containerStopGraceSeconds)
        # Built lazily so that constructing the controller -- which the driver
        # does before it knows whether a job will launch anything -- does not
        # require a reachable Docker daemon.
        self._api = api
        # Resolved next to the api, and never independently of it. A
        # `DockerCliReclaimer` talks to whatever daemon `DOCKER_HOST` names; an
        # injected `api` may be a fake that talks to nothing, and pairing the
        # two would let a sweep issue `docker rm` against real containers on
        # behalf of a backend that never created any. So an injected api brings
        # its own reclaimer or gets none, and only the adapter this controller
        # builds itself gets the CLI one. See `_requireApi`.
        self._reclaimApi = reclaimApi
        self._executorsByName: dict[str, LocalExecutor] = {}
        if self._config.hostGatewayAlias:
            # INFO rather than silence: it is a deliberate departure from cluster
            # parity, and the run it applies to should say so once.
            LOG.info(
                "LocalExecutorController host-gateway alias is ENABLED: operator "
                "containers resolve host.docker.internal. A Pod provides no such "
                "name, so an operator that depends on it will not work on a "
                "cluster. This is for test fixtures that call back into the "
                "harness."
            )

    def getExecutorType(self) -> int:
        return executor_control_service_pb2.LOCAL_EXECUTOR

    def getSidecarBinaryPath(self) -> str:
        return self._sidecarBinaryPath

    def getConfig(self) -> LocalExecutorConfig:
        return self._config

    def getInstanceRoot(self) -> str:
        return self._config.instanceRoot

    def _requireApi(self) -> DockerApi:
        """Build the shared Docker client on first use, and its crash reclaimer.

        The reclaimer is resolved here and nowhere else, because this is the one
        place that knows the api is the real daemon rather than a test double.
        Without it `LocalExecutor` registers nothing, installs no SIGTERM hook,
        and a harness killed mid-run leaves every operator container behind --
        which was the state of every real-daemon run before this method built
        one.

        `buildIfAvailable` and not the constructor: a machine with no `docker`
        CLI is unusual but not broken, and refusing to start the harness over a
        crash that has not happened would be the wrong trade. The absence is
        logged once, loudly enough to explain a later leak.
        """
        if self._api is None:
            # Imported here rather than at module scope so the controller can be
            # constructed, and its configuration validated, without the docker
            # wheel present.
            from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (  # noqa: PLC0415
                DockerClientAdapter,
            )

            self._api = DockerClientAdapter.buildFromEnvironment()
            if self._reclaimApi is None:
                reclaimer = DockerCliReclaimer.buildIfAvailable()
                self._reclaimApi = reclaimer
                if reclaimer is None:
                    LOG.warning(
                        "LocalExecutorController found no `docker` CLI on PATH, so "
                        "crash reclamation is OFF for this run: a harness killed by "
                        "a bazel timeout or a second Ctrl-C will leave its operator "
                        "containers on the daemon. Install the Docker CLI to enable "
                        "it."
                    )
                else:
                    LOG.info(
                        "LocalExecutorController crash reclamation is enabled via "
                        f"{reclaimer.getDockerBinaryPath()} run_token="
                        f"{local_cleanup.getProcessRunToken()}"
                    )
        return self._api

    def getReclaimApi(self) -> local_cleanup.BlockingReclaimApi | None:
        """The crash reclaimer handed to every executor, or `None`.

        Read-only, and it exists because the wiring is otherwise observable only
        from inside a launch -- and a launch needs a daemon, an image and a
        sidecar. The thing that was inert before this PR is precisely that this
        returns an object on a real-daemon run.
        """
        return self._reclaimApi

    async def async_createExecutor(
        self,
        name: str,
        executor_config: dict[str, Any] | None = None,
    ) -> Executor:
        normalizedName = self._normalizeExecutorName(name)
        normalizedConfig = self._normalizeLocalConfig(executor_config)
        jobId = str(normalizedConfig.get("job_id", "")).strip()
        if not jobId:
            raise ValueError("job_id must be provided in executor_config.")
        # Ordered, not folded into the argument list: `_requireApi` is what
        # resolves `_reclaimApi` on the lazy path, so reading the reclaimer
        # first would hand every executor a `None` on exactly the runs where it
        # matters most.
        api = self._requireApi()
        executor = LocalExecutor(
            normalizedName,
            sidecarBinaryPath=self._sidecarBinaryPath,
            api=api,
            reclaimApi=self._reclaimApi,
            config=self._config,
            sidecarReadyTimeoutSeconds=self._sidecarReadyTimeoutSeconds,
            containerStopGraceSeconds=self._containerStopGraceSeconds,
        )
        self._executorsByName[normalizedName] = executor
        LOG.info(
            f"LocalExecutorController create done name={normalizedName} job_id={jobId} "
            f"sidecar_binary={self._sidecarBinaryPath} "
            f"instance_root={self._config.instanceRoot}"
        )
        return executor

    def _normalizeLocalConfig(
        self,
        executor_config: dict[str, Any] | None,
    ) -> dict[str, Any]:
        normalized = self._normalizeExecutorConfig(executor_config)
        executorType = normalized.get("type")
        if executorType not in (None, "local"):
            raise ValueError(f"Unsupported executor type '{executorType}'.")
        normalized["type"] = "local"
        return normalized

    async def async_close(self) -> None:
        """Close every executor concurrently, then release the Docker client.

        The ordinary teardown is a Destroy per executor, and this is the net
        underneath it: a harness that was interrupted before its jobs were
        cancelled would otherwise leave a `sidecar_main` process *and an
        operator container* per operator behind -- the process still
        heartbeating node ids that no longer belong to any job, which is what
        produces the "unknown consumer" noise a later run has to be told to
        ignore, and the container simply running forever. Reclaiming both is
        `LocalExecutor.async_close`'s job; this method's is to reach every
        executor and then the shared client.

        **Concurrently, and bounded by nothing here.** Each close spends its
        `CLOSE_CONTAINER_STOP_GRACE_SECONDS` waiting on the daemon, so a
        sequential loop costs one DAG's worth of operators times that grace,
        serialized, at the moment a developer has just pressed Ctrl-C. The bound
        that matters is on concurrent work against the *daemon*, and it already
        exists exactly once: `DockerClientAdapter._inFlight` is a semaphore
        sized to the same number as its thread pool and held across every call
        that goes through `_async_call` -- which is every call a teardown makes,
        the lookup, the stop and the remove -- and this controller hands every
        executor the one shared adapter. A second
        limit here would be a second opinion about one resource, and the wrong
        one -- it would be expressed in executors while the thing being
        protected is counted in daemon calls. So `asyncio.gather` with no
        explicit bound, and the semaphore does the queueing.

        Every teardown stays best effort and independent: `_async_closeOne`
        cannot raise, so no sibling is cancelled by a failure, and the client is
        released in a `finally` so it is closed last whatever happens above --
        including a cancellation of the gather itself.
        """
        executors = list(self._executorsByName.values())
        self._executorsByName.clear()
        try:
            await asyncio.gather(
                *(self._async_closeOne(executor) for executor in executors)
            )
        finally:
            api = self._api
            self._api = None
            if api is not None:
                await api.async_close()

    async def _async_closeOne(self, executor: LocalExecutor) -> None:
        """One executor's close, absorbing its failure.

        Absorbed here rather than through `gather(return_exceptions=True)`
        because the log line has to name the executor, and a list of results
        alongside a list of executors is a correspondence a reader has to
        reconstruct. It also means `gather` sees no exception at all, so the
        "one failure strands nobody" guarantee does not rest on remembering a
        keyword argument.
        """
        try:
            await executor.async_close()
        except Exception:  # noqa: BLE001 - one failure must not strand the rest
            LOG.warning(
                "LocalExecutorController failed to close an executor "
                f"name={executor.node_name}",
                exc_info=True,
            )
