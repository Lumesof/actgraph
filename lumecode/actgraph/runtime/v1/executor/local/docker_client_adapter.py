"""Adapter from the narrow Docker protocol onto the official Docker SDK.

The Docker SDK is synchronous and talks HTTP to a daemon socket. Calling it from
the event loop would block every other executor operation for the duration of a
round trip -- and an image pull is a round trip measured in minutes -- so every
call runs in a **bounded** thread pool, exactly as
`kubernetes/kubernetes_client_adapter.py` does and for the same two reasons:

1. `max_workers` caps threads, so a burst of Launches cannot answer itself by
   spawning a thread per call;
2. a semaphore of the same size caps *submissions in flight*, so callers wait on
   the semaphore instead of piling unbounded futures into the pool's queue, and
   backpressure shows up as awaiting rather than as memory growth.

Every call carries a timeout, so a wedged daemon cannot hold a pool slot
forever, which is what would otherwise turn a bound on threads back into an
unbounded wait. The pull timeout is separate and much larger: a cold pull of a
multi-gigabyte operator image is a normal event, not a hang.

There is no `time.sleep` anywhere in this module. Retries are the caller's, and
they await.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import functools
import logging
import threading
from typing import Any, Callable, Mapping, Sequence, TypeVar

from lumecode.actgraph.runtime.v1.executor.local import docker_failure
from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import ciSlotLabels
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    ContainerRunSpec,
    DockerApiError,
    DockerApiNotFoundError,
    DockerApiTimeoutError,
    ObservedContainer,
    buildLabelFilterTerms,
)

LOG = logging.getLogger(__name__)

#: Docker calls are latency-bound. Four is enough to keep a create, an inspect
#: and a teardown overlapping on the handful of executors one local run drives,
#: and small enough that a stalled daemon parks four threads rather than forty.
DEFAULT_MAX_WORKERS = 4
#: A hang guard, not a latency budget. The Docker daemon on a loaded machine --
#: a CI host running several suites that each start operator containers -- can
#: take minutes to answer a create, start or inspect, and 30 seconds failed every
#: operator of a healthy run that way (`DockerApiTimeoutError: Docker
#: create_container timed out after 30.0s`). This bounds one call, and only one:
#: a caller that retries timed-out calls multiplies it, which is why the
#: standalone operator test driver does not retry a timeout.
DEFAULT_REQUEST_TIMEOUT_SECONDS = 180.0
#: A cold pull of an operator image is minutes, not seconds. Kept separate from
#: the request timeout so that raising it does not also let an inspect hang.
DEFAULT_PULL_TIMEOUT_SECONDS = 600.0
_THREAD_NAME_PREFIX = "docker-api"

_ResultT = TypeVar("_ResultT")


def _importDocker() -> Any:
    """Import the Docker SDK on first use, naming the missing lock entry.

    Deferred rather than imported at module scope so that constructing the
    executor's pure pieces -- argv building, status mapping -- does not require
    the wheel. A genuinely missing dependency still fails loudly, at the first
    call, naming what to add.
    """
    try:
        import docker  # noqa: PLC0415
    except ImportError as exc:  # pragma: no cover - exercised by the lock wiring
        raise RuntimeError(
            "the docker package is required by the local operator executor; add "
            "it to the target's lumesof_req_lock requirements. Listing a library "
            "in std_deps links it but contributes nothing to the lock."
        ) from exc
    return docker


class DockerClientAdapter:
    """Implements `DockerApi` over `docker.DockerClient`."""

    def __init__(
        self,
        *,
        client: Any,
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
        pullTimeoutSeconds: float = DEFAULT_PULL_TIMEOUT_SECONDS,
    ) -> None:
        if client is None:
            raise ValueError("client must be provided.")
        normalizedMaxWorkers = int(maxWorkers)
        if normalizedMaxWorkers < 1:
            raise ValueError("maxWorkers must be at least 1.")
        normalizedTimeout = float(requestTimeoutSeconds)
        if normalizedTimeout <= 0:
            raise ValueError("requestTimeoutSeconds must be positive.")
        normalizedPullTimeout = float(pullTimeoutSeconds)
        if normalizedPullTimeout <= 0:
            raise ValueError("pullTimeoutSeconds must be positive.")
        self._client = client
        self._maxWorkers = normalizedMaxWorkers
        self._requestTimeoutSeconds = normalizedTimeout
        self._pullTimeoutSeconds = normalizedPullTimeout
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=normalizedMaxWorkers,
            thread_name_prefix=_THREAD_NAME_PREFIX,
        )
        self._inFlight = asyncio.Semaphore(normalizedMaxWorkers)
        #: containerId -> the follower thread appending to that container's
        #: log file. A dict and not a list because the one thing anybody needs
        #: from this is "is *that* container's follower finished", which
        #: `async_drainContainerLogs` answers; the list this replaced was only
        #: ever appended to and could answer nothing.
        self._logStreamThreadsByContainerId: dict[str, threading.Thread] = {}
        self._closed = False

    @classmethod
    def buildFromEnvironment(
        cls,
        *,
        maxWorkers: int = DEFAULT_MAX_WORKERS,
        requestTimeoutSeconds: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
        pullTimeoutSeconds: float = DEFAULT_PULL_TIMEOUT_SECONDS,
    ) -> "DockerClientAdapter":
        """Build an adapter from `DOCKER_HOST` and the usual environment.

        Raises `ValueError` when `pullTimeoutSeconds` is below
        `requestTimeoutSeconds`: the pull timeout is also the SDK client's HTTP
        timeout, which has to outlast every call (see below).
        """
        if float(pullTimeoutSeconds) < float(requestTimeoutSeconds):
            raise ValueError(
                f"pullTimeoutSeconds={pullTimeoutSeconds} must be at least "
                f"requestTimeoutSeconds={requestTimeoutSeconds}: it is also the SDK "
                "client's HTTP timeout, which must outlast every request."
            )
        docker = _importDocker()
        return cls(
            # The SDK's timeout is a per-HTTP-request read timeout on a *blocking*
            # call, so it is what bounds how long a pool thread can live. It is
            # therefore set to the longest legitimate call -- an image pull -- and
            # not to the short request timeout: a cold pull of a multi-gigabyte
            # operator image takes minutes, and a client timeout at the request
            # timeout would abort every one of them. The pull timeout must stay
            # at or above the request timeout -- refused above otherwise -- for
            # the same reason: this one
            # HTTP-level timeout has to outlast every per-call timeout, or the
            # SDK would cut short a call `_async_call` is still waiting on.
            #
            # The short operations are still bounded for the *caller* by
            # `_async_call`'s own `asyncio.wait_for`. A wedged daemon can hold a
            # pool thread for up to the pull timeout; that is the cost of a
            # blocking SDK, and four threads is the bound on how much of it there
            # can be.
            client=docker.from_env(timeout=int(pullTimeoutSeconds)),
            maxWorkers=maxWorkers,
            requestTimeoutSeconds=requestTimeoutSeconds,
            pullTimeoutSeconds=pullTimeoutSeconds,
        )

    def getMaxWorkers(self) -> int:
        return self._maxWorkers

    def getRequestTimeoutSeconds(self) -> float:
        return self._requestTimeoutSeconds

    # ------------------------------------------------------------------ calls

    async def _async_call(
        self,
        blockingCall: Callable[..., _ResultT],
        *,
        operation: str,
        timeoutSeconds: float | None = None,
        **kwargs: Any,
    ) -> _ResultT:
        if self._closed:
            raise RuntimeError("DockerClientAdapter is closed.")
        effectiveTimeout = (
            self._requestTimeoutSeconds if timeoutSeconds is None else float(timeoutSeconds)
        )
        boundCall = functools.partial(blockingCall, **kwargs)
        loop = asyncio.get_running_loop()
        async with self._inFlight:
            try:
                return await asyncio.wait_for(
                    loop.run_in_executor(self._pool, boundCall),
                    timeout=effectiveTimeout,
                )
            except asyncio.TimeoutError as exc:
                LOG.warning(
                    f"DockerClientAdapter timeout operation={operation} "
                    f"timeout_seconds={effectiveTimeout}"
                )
                raise DockerApiTimeoutError(
                    operation=operation,
                    timeoutSeconds=effectiveTimeout,
                ) from exc
            except DockerApiError:
                raise
            except Exception as exc:  # noqa: BLE001 - classified, then re-raised
                raise self._buildApiError(operation=operation, exc=exc) from exc

    def _buildApiError(self, *, operation: str, exc: BaseException) -> DockerApiError:
        details = docker_failure.classifyDockerFailure(phase=operation, exc=exc)
        if self._isNotFound(exc):
            return DockerApiNotFoundError(details)
        return DockerApiError(details)

    def _isNotFound(self, exc: BaseException) -> bool:
        docker = _importDocker()
        notFound = getattr(docker.errors, "NotFound", None)
        return notFound is not None and isinstance(exc, notFound)

    def _isImageNotFound(self, exc: BaseException | None) -> bool:
        """Whether `exc` is the SDK's *image*-absent 404, not merely a 404.

        `_isNotFound` above tests `docker.errors.NotFound`, which is the parent
        class, and the SDK reaches for it far more widely than the name
        suggests. `create_api_error_from_http_exception`
        (docker 7.2.0, `docker/errors.py:22-38`) picks `ImageNotFound` only when
        the 404's explanation contains one of four phrases -- `no such image`,
        `not found: does not exist or no pull access`, `repository does not
        exist`, `was found but does not match the specified platform` -- and
        falls back to a bare `NotFound` for **every other 404 body**.

        Measured, per row, by building the daemon's own wire format and running
        the SDK's factory over it:

            404 {"message": "No such image: ..."}  -> ImageNotFound
            404 {"message": "page not found"}      -> NotFound
            404 <html>404 Not Found</html>         -> NotFound
            403 / 400 / 500                        -> APIError

        Rows two and three are what a `DOCKER_HOST` pointed at something that is
        not a Docker daemon produces: a stale port-forward, an ingress, a
        reverse proxy, a socket proxy that 404s an unpermitted route rather than
        403ing it. Treating those as "the image is absent" is the same
        absence-of-evidence error one level below the broad `except` that
        `async_imageExists` already refuses, so that method tests this predicate
        and not `_isNotFound`.

        **The four container methods below are deliberately not changed to use
        this, and that asymmetry is correct rather than an oversight.**
        `async_findContainerByName`, `async_stopContainer` and
        `async_removeContainer` catch `DockerApiNotFoundError` -- the parent
        form -- and treat it as absence. They are exposed to the same proxy 404,
        but there is no narrowing available to them and none that would be
        right: docker-py has no `ContainerNotFound` class, so for a container
        the bare `NotFound` **is** the daemon's absence signal, and a predicate
        demanding a subclass that does not exist would make every genuinely
        absent container raise instead. Images are the special case here, not
        the rule -- they are the one resource the SDK gives a distinct
        not-found class for, and this method exists only because that class is
        available to be asked for.
        """
        if exc is None:
            return False
        docker = _importDocker()
        imageNotFound = getattr(docker.errors, "ImageNotFound", None)
        return imageNotFound is not None and isinstance(exc, imageNotFound)

    # -------------------------------------------------------------- DockerApi

    async def async_imageExists(self, *, image: str) -> bool:
        """Ask the daemon whether `image` is on disk. See the protocol.

        `images.get` is `GET /images/{name}/json` -- an inspect of one named
        image. It contacts no registry and enumerates nothing, which is what
        makes a read-only existence check defensible on a protocol that says it
        is the only set of Docker operations this backend may perform.

        The narrowness of the test is the whole point of the method, so it is
        worth spelling out exactly how narrow it is. `False` is returned when
        the SDK exception underneath was `docker.errors.ImageNotFound`, and for
        no other reason. Two conditions have to hold, and they are checked in
        two different places:

        1. `_async_call` classified the failure as a 404 at all, which is what
           makes it a `DockerApiNotFoundError` rather than a plain
           `DockerApiError` or a `DockerApiTimeoutError`; and
        2. `_isImageNotFound` confirms the SDK chose the *image*-specific
           subclass, which it does only for a 404 whose body says the image is
           absent.

        Step 2 is not redundant, and testing only `DockerApiNotFoundError` --
        that is, only `_isNotFound`, which matches the `NotFound` **parent** --
        is a real bug. See `_isImageNotFound`: a `DOCKER_HOST` pointing at a
        proxy, an ingress or a stale port-forward answers 404 with a body that
        has nothing to do with images, the SDK renders that as a bare
        `NotFound`, and a check written against the parent would report "the
        image is not here" about a server that was never asked about an image.

        Everything else propagates. An unreachable socket, a permission error
        and a malformed reply arrive as `DockerApiError`; a call that never came
        back arrives as `DockerApiTimeoutError` from `_async_call`'s own
        `asyncio.wait_for`. A broad `except Exception: return False` here would
        collapse all of them into "missing": the caller would pull, the pull
        would fail for the same underlying reason, and the cause would have been
        overwritten by a registry error about an image that was never missing.

        The non-image 404 is re-raised as a plain `DockerApiError`, and its
        **classification is rebuilt**. Both halves matter, and the second one is
        easy to miss.

        The type first. `DockerApiNotFoundError` means "the named container or
        image does not exist", which is precisely the claim this branch has just
        established it cannot make; propagating it would invite a caller to
        write the `except DockerApiNotFoundError: return False` this method
        exists to refuse.

        The category second, for exactly the same reason one field lower.
        `classifyDockerFailure` matches the bare substring `"not found"` from
        `MISSING_IMAGE_MARKERS`, and every 404 body contains it -- a proxy's
        `page not found`, an nginx error page's `<title>404 Not Found</title>`
        -- so the details arrive here saying `category=image_not_found
        retryable=true`. That is the identical lie the type carried, written
        into the one field an operator actually reads (`local_executor` logs
        `category={exc.details.category}`) and the one a future caller is most
        likely to branch on. Measured on this exact code before the rebuild:

            404 {"message": "page not found"}  -> category=image_not_found retryable=True
            404 <html>404 Not Found</html>     -> category=image_not_found retryable=True

        So the category is reset to `CATEGORY_UNKNOWN` and `retryable` to
        `False`. `CATEGORY_UNKNOWN` rather than a new "undeterminable" constant
        because it already means "nothing could be concluded", which is the
        truth here, and because a new constant in a module shared with the
        standalone sidecar would widen a vocabulary no consumer branches on yet;
        if one ever needs to tell "unclassified" from "undeterminable", adding
        it then is cheap and adding it now is speculation. `retryable=False`
        because a 404 from something that does not route the Docker API is not
        fixed by asking it again -- the `True` it arrived with was inherited
        from "pull the missing image", advice about an image nobody established
        anything about.

        `causeType`, `statusCode` and `message` are carried through untouched,
        so the daemon's own words and the HTTP status still reach the log; only
        the two derived fields that were derived wrongly are replaced.
        """
        try:
            await self._async_call(
                self._client.images.get,
                operation="image_exists",
                name=image,
            )
        except DockerApiNotFoundError as exc:
            if self._isImageNotFound(exc.__cause__):
                return False
            # `_async_call` re-raises `from exc`, so `__cause__` is the SDK
            # exception itself; a 404 that got here without being an
            # `ImageNotFound` is a 404 from something that is not answering
            # about images. A `__cause__` of `None` -- which is what the
            # `except DockerApiError: raise` passthrough in `_async_call`
            # produces when a client hands up an already-classified error --
            # also lands here, and raising is the safe direction: an absence
            # this method could not confirm must never become `False`.
            raise DockerApiError(
                dataclasses.replace(
                    exc.details,
                    category=docker_failure.CATEGORY_UNKNOWN,
                    retryable=False,
                )
            ) from exc
        return True

    async def async_pullImage(self, *, image: str) -> None:
        await self._async_call(
            self._client.images.pull,
            operation="pull_image",
            timeoutSeconds=self._pullTimeoutSeconds,
            repository=image,
        )

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        container = await self._async_call(
            self._client.containers.create,
            operation="create_container",
            **self._buildCreateKwargs(spec),
        )
        return str(getattr(container, "id", "") or "")

    @staticmethod
    def _buildCreateKwargs(spec: ContainerRunSpec) -> dict[str, Any]:
        """Render the run spec as Docker SDK keyword arguments.

        Every field is passed explicitly. This is deliberately *not* a parser for
        a CLI-flag string: the sidecar test runtime has one of those, and it
        silently drops any flag it does not recognize -- including the bind
        mount, the supplementary group, and the labels, which are this backend's
        entire Docker contract. A dropped flag there is a socket the operator
        cannot reach here.
        """
        kwargs: dict[str, Any] = {
            "name": spec.name,
            "image": spec.image,
            # `command`, never `entrypoint`: the customer image's ENTRYPOINT is
            # preserved and Lumeflow's argv appended to it. `None` rather than
            # `[]` for an empty argv, because an empty list is a Docker `Cmd`
            # override that blanks the image's own CMD, while `None` leaves it
            # alone -- and "append nothing" is what an empty argv means.
            "command": list(spec.command) or None,
            "environment": dict(spec.env),
            "labels": _withCiSlotLabels(spec.labels),
            # Never true. A self-removing container destroys the exit code, the
            # OOM flag and the termination time at the instant they matter.
            "auto_remove": False,
            # No restart policy: this backend restarts nothing, and a Docker
            # restart would make the reported restart count a lie.
            "restart_policy": {"Name": "no"},
            # Deliberately absent: `network_mode`. The operator reaches the
            # sidecar over the bind-mounted UDS, exactly as it does in a Pod, so
            # host networking would grant it reachability a Pod never does.
            #
            # Also absent: `detach`. It is a `containers.run` argument, not a
            # `containers.create` one, and the SDK rejects unknown create kwargs.
            # Create never starts anything, so there is nothing to detach from.
        }
        if spec.binds:
            kwargs["volumes"] = {
                hostPath: {"bind": containerPath, "mode": "rw"}
                for hostPath, containerPath in spec.binds.items()
            }
        if spec.groupAdd:
            kwargs["group_add"] = [str(gid) for gid in spec.groupAdd]
        if spec.extraHosts:
            kwargs["extra_hosts"] = dict(spec.extraHosts)
        return kwargs

    async def async_startContainer(self, *, containerId: str) -> None:
        container = await self._async_call(
            self._client.containers.get,
            operation="start_container_lookup",
            container_id=containerId,
        )
        await self._async_call(
            container.start,
            operation="start_container",
        )

    async def async_inspectContainer(self, *, containerId: str) -> ObservedContainer:
        container = await self._async_call(
            self._client.containers.get,
            operation="inspect_container",
            container_id=containerId,
        )
        return buildObservedContainer(container)

    async def async_findContainerByName(self, *, name: str) -> ObservedContainer | None:
        try:
            container = await self._async_call(
                self._client.containers.get,
                operation="find_container_by_name",
                container_id=name,
            )
        except DockerApiNotFoundError:
            return None
        return buildObservedContainer(container)

    async def async_listContainersByLabels(
        self,
        *,
        labels: Mapping[str, str],
    ) -> Sequence[ObservedContainer]:
        """List containers carrying every label in `labels`, stopped included.

        `all=True` is the whole reason this is not `containers.list()` with a
        filter bolted on: the default listing is running containers only, and
        the containers this backend most needs to find are the ones that have
        already exited and are sitting on the daemon because `auto_remove` is
        false.

        `buildLabelFilterTerms` raises before anything is submitted to the pool,
        so an empty mapping never reaches the daemon at all.
        """
        filterTerms = buildLabelFilterTerms(labels)
        containers = await self._async_call(
            self._client.containers.list,
            operation="list_containers_by_labels",
            # Stopped containers included. See the docstring; this flag is the
            # operation.
            all=True,
            filters={"label": filterTerms},
        )
        return [buildObservedContainer(container) for container in (containers or ())]

    async def async_stopContainer(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> None:
        try:
            container = await self._async_call(
                self._client.containers.get,
                operation="stop_container_lookup",
                container_id=containerId,
            )
        except DockerApiNotFoundError:
            return
        # The daemon's own wait is what enforces the grace period, so the request
        # timeout has to sit above it or the call would time out on a container
        # that is stopping exactly as asked.
        await self._async_call(
            container.stop,
            operation="stop_container",
            timeoutSeconds=float(timeoutSeconds) + self._requestTimeoutSeconds,
            timeout=int(timeoutSeconds),
        )

    async def async_removeContainer(self, *, containerId: str) -> None:
        try:
            container = await self._async_call(
                self._client.containers.get,
                operation="remove_container_lookup",
                container_id=containerId,
            )
        except DockerApiNotFoundError:
            return
        try:
            await self._async_call(
                container.remove,
                operation="remove_container",
                force=True,
            )
        except DockerApiNotFoundError:
            return

    async def async_streamContainerLogs(self, *, containerId: str, logPath: str) -> None:
        """Attach a follower thread that appends the container's output to a file.

        A thread rather than a task because the SDK's log stream is a blocking
        generator over a chunked HTTP response, and it must not be given a pool
        slot: it lives for the container's whole lifetime and would starve every
        other call.

        Every way this can fail to capture anything is reported to the caller
        rather than only logged here. An attach that silently did not happen
        leaves an empty `operator.log`, and an empty `operator.log` reads as "the
        image's entrypoint wrote nothing" -- a diagnosis about the operator drawn
        from a fault in the harness.
        """
        container = await self._async_call(
            self._client.containers.get,
            operation="stream_logs_lookup",
            container_id=containerId,
        )
        # Opened here, not in the thread: a path that cannot be written is a
        # capture failure the caller must hear about, and there is no reason to
        # discover it asynchronously.
        try:
            logFile = open(logPath, "ab", buffering=0)  # noqa: SIM115 - closed by the thread
        except OSError as exc:
            raise DockerApiError(
                docker_failure.classifyDockerFailure(phase="stream_logs", exc=exc)
            ) from exc

        started = threading.Event()
        attachFailures: list[BaseException] = []

        def _followLogs() -> None:
            try:
                stream = container.logs(stream=True, follow=True, stdout=True, stderr=True)
            except Exception as exc:  # noqa: BLE001 - reported, not swallowed
                attachFailures.append(exc)
                logFile.close()
                started.set()
                return
            started.set()
            try:
                with logFile:
                    for chunk in stream:
                        if not chunk:
                            continue
                        logFile.write(chunk if isinstance(chunk, bytes) else str(chunk).encode())
            except Exception:  # noqa: BLE001 - the container outliving the stream is normal
                LOG.debug(
                    f"DockerClientAdapter log stream ended container_id={containerId}",
                    exc_info=True,
                )

        thread = threading.Thread(
            target=_followLogs,
            name=f"docker-logs-{containerId[:12]}",
            daemon=True,
        )
        self._logStreamThreadsByContainerId[containerId] = thread
        thread.start()
        # Wait for the generator to exist rather than for output. Bounded,
        # because a daemon that will not answer must not hold up the launch it is
        # only observing -- but the timeout is reported, because a follower that
        # never attached is the empty-log case again.
        attached = await asyncio.get_running_loop().run_in_executor(
            None,
            functools.partial(started.wait, self._requestTimeoutSeconds),
        )
        if attachFailures:
            raise DockerApiError(
                docker_failure.classifyDockerFailure(
                    phase="stream_logs",
                    exc=attachFailures[0],
                )
            )
        if not attached:
            raise DockerApiTimeoutError(
                operation="stream_container_logs",
                timeoutSeconds=self._requestTimeoutSeconds,
            )

    async def async_drainContainerLogs(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> bool:
        """Join this container's follower thread, bounded. See the protocol.

        The thread is dropped only when the join succeeded, so a registered
        entry always means "a follower that may still be writing" and a caller
        that got `False` and can afford a longer bound may ask again. Dropping
        on failure would make the second call answer `True` -- "nothing is still
        writing" -- about the very follower the first call proved was.

        The join runs on the default executor rather than a pool slot: the pool
        is sized for daemon calls, and a join that took one would be a thread
        waiting on a thread for as long as the bound.
        """
        thread = self._logStreamThreadsByContainerId.get(containerId)
        if thread is None:
            return True
        await asyncio.get_running_loop().run_in_executor(
            None,
            functools.partial(thread.join, max(float(timeoutSeconds), 0.0)),
        )
        if thread.is_alive():
            return False
        self._logStreamThreadsByContainerId.pop(containerId, None)
        return True

    async def async_close(self) -> None:
        if self._closed:
            return
        self._closed = True
        # wait=False keeps the loop from blocking on threads that are mid-request;
        # the per-call timeout is what bounds how long they live.
        self._pool.shutdown(wait=False, cancel_futures=True)
        closer = getattr(self._client, "close", None)
        if callable(closer):
            try:
                closer()
            except Exception:  # noqa: BLE001 - close is best effort
                LOG.debug("DockerClientAdapter client close failed", exc_info=True)


def _withCiSlotLabels(labels: Mapping[str, str]) -> dict[str, str]:
    """`labels` plus the CI-slot label, so the slot's cleanup can reclaim it.

    Every container this adapter creates carries the label when a CI slot is
    derivable (see `ci_slot_label`); outside CI there is none and `labels` pass
    through unchanged. A spec that already names a *different* slot is refused
    rather than overwritten: either value would hide the container from one
    slot's cleanup, and a silent choice would hide the bug that set it.
    """
    merged = dict(labels)
    for key, value in ciSlotLabels().items():
        existing = merged.get(key)
        if existing is not None and existing != value:
            raise ValueError(
                f"container label {key}={existing!r} conflicts with this CI slot's "
                f"{value!r}; the CI-slot label is set by DockerClientAdapter, not by callers."
            )
        merged[key] = value
    return merged


def buildObservedContainer(container: Any) -> ObservedContainer:
    """Flatten the SDK's nested `attrs` into the fields this backend reads."""
    attrs = getattr(container, "attrs", None)
    attrs = attrs if isinstance(attrs, dict) else {}
    state = attrs.get("State")
    state = state if isinstance(state, dict) else {}
    config = attrs.get("Config")
    config = config if isinstance(config, dict) else {}
    labels = config.get("Labels")
    labels = {str(key): str(value) for key, value in labels.items()} if isinstance(labels, dict) else {}
    rawName = str(attrs.get("Name", "") or getattr(container, "name", "") or "")
    return ObservedContainer(
        containerId=str(getattr(container, "id", "") or ""),
        name=rawName[1:] if rawName.startswith("/") else rawName,
        labels=labels,
        status=str(state.get("Status", "") or getattr(container, "status", "") or ""),
        running=bool(state.get("Running", False)),
        exitCode=_asInt(state.get("ExitCode", 0)),
        oomKilled=bool(state.get("OOMKilled", False)),
        restartCount=_asInt(attrs.get("RestartCount", 0)),
        startedAt=str(state.get("StartedAt", "") or ""),
        finishedAt=str(state.get("FinishedAt", "") or ""),
        error=str(state.get("Error", "") or ""),
    )


def _asInt(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0
