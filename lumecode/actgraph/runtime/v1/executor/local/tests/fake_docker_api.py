"""A failing-capable, call-recording fake of the narrow Docker protocol.

Modelled on `kubernetes/tests/fake_kubernetes_api.py`, and for the same reason:
a `MagicMock` of the Docker SDK answers every attribute, so a test written
against one proves that the code ran rather than that it is right. This fake
knows what a container is, refuses a duplicate name the way the daemon does, and
can be told to fail any single operation with a *classified* failure -- which is
what lets an image-pull test assert the reason string Flow Server will actually
branch on.

It also records every call in order. That is not a convenience: the write
orderings this backend depends on -- `recordIntended` before the container
exists, `recordObserved` after, `recordDestroying` before any deletion, and the
container torn down before the sidecar -- are only assertable if both the Docker
calls and the state writes land in one comparable sequence.

And it goes *closed* the way the adapter does, refusing every later call. The
shared client outliving every teardown that needs it is a real ordering
constraint of `LocalExecutorController.async_close`, and a fake that kept
answering after `async_close` would hold that constraint's violation and its
satisfaction indistinguishable.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Mapping, Sequence

from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    ContainerRunSpec,
    DockerApiError,
    DockerApiNotFoundError,
    DockerApiTimeoutError,
    ObservedContainer,
    buildLabelFilterTerms,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_failure import (
    DockerFailureDetails,
    classifyDockerFailure,
)


def buildFailure(*, phase: str, message: str) -> DockerApiError:
    """A `DockerApiError` classified from a real message, not a hand-set field.

    Routed through `classifyDockerFailure` so a test that says "the registry
    said `pull access denied`" gets the category the production classifier
    assigns, rather than one the test asserted into existence.
    """
    return DockerApiError(classifyDockerFailure(phase=phase, exc=RuntimeError(message)))


@dataclass
class _FakeContainer:
    spec: ContainerRunSpec
    containerId: str
    status: str = "created"
    running: bool = False
    exitCode: int = 0
    oomKilled: bool = False
    restartCount: int = 0
    startedAt: str = ""
    finishedAt: str = ""
    error: str = ""


@dataclass
class FakeDockerApi:
    """An in-memory Docker daemon with exactly the protocol's operations."""

    #: Images the *registry* will serve. `None` means every pull succeeds.
    #: Governs `async_pullImage` only.
    availableImages: set[str] | None = None
    #: Images already on the *local daemon*. Governs `async_imageExists` only.
    #:
    #: Deliberately a second field rather than a reading of `availableImages`,
    #: because the two are independent in the case this whole capability exists
    #: for. A Bazel `oci_load` image is tagged `localhost/<name>:latest`: it is
    #: present locally and **no registry serves it**, so it is simultaneously
    #: `async_imageExists` -> `True` and `async_pullImage` -> failure. One set
    #: cannot express that combination in either direction -- in it, both
    #: succeed; out of it, both fail -- so a fake with one set could not host a
    #: test of the behaviour the check was added to enable.
    #:
    #: Defaults to empty, not to "everything", and that default is load-bearing.
    #: Every existing construction site in this package omits it, and an empty
    #: set means those fakes answer `False` and their callers still pull --
    #: which is what they assert today. A default of "present" would silently
    #: switch off the pull path under, among others, the ordering assertion in
    #: `local_executor_sidecar_test`.
    locallyPresentImages: set[str] = field(default_factory=set)
    #: operation name -> exception to raise on the next call to it.
    failures: dict[str, BaseException] = field(default_factory=dict)
    #: Ordered log of `(operation, detail)` pairs.
    calls: list[tuple[str, str]] = field(default_factory=list)
    containersByName: dict[str, _FakeContainer] = field(default_factory=dict)
    logStreamsByContainerId: dict[str, str] = field(default_factory=dict)
    #: containerId -> whether that container's follower is still draining. The
    #: real adapter's follower is a thread, and `async_drainContainerLogs`
    #: answers whether it finished; a fake that always answered "finished"
    #: could not exercise the guard that exists for the case where it has not.
    undrainedLogStreams: set[str] = field(default_factory=set)
    closed: bool = False
    _nextId: int = 0

    # ------------------------------------------------------------- test hooks

    def failNext(self, operation: str, exc: BaseException) -> None:
        self.failures[operation] = exc

    def setContainerState(
        self,
        name: str,
        **fields: Any,
    ) -> None:
        """Force a container into a state, so the mapper can be exercised."""
        container = self.containersByName[name]
        for key, value in fields.items():
            setattr(container, key, value)

    def removeContainerByName(self, name: str) -> None:
        """Simulate somebody running `docker rm` behind the executor's back."""
        self.containersByName.pop(name, None)

    def putForeignContainer(self, *, name: str, labels: dict[str, str]) -> None:
        """Put a container this executor did not create at a managed name."""
        self._nextId += 1
        self.containersByName[name] = _FakeContainer(
            spec=ContainerRunSpec(name=name, image="someone-else:latest", labels=labels),
            containerId=f"foreign{self._nextId:08d}",
            status="running",
            running=True,
        )

    def getOperations(self) -> list[str]:
        return [operation for operation, _ in self.calls]

    def recordSidecarStop(self, reason: str = "") -> None:
        """Record that the sidecar was stopped, into the shared call log.

        The sidecar is a subprocess, not a Docker object, so nothing about it
        would otherwise appear in this sequence -- and a teardown-ordering
        assertion written only over Docker calls therefore cannot tell
        container-then-sidecar from sidecar-then-container. It is recorded here,
        beside the Docker calls and the state writes, because the claim under
        test is about the interleaving of all three.
        """
        self.calls.append(("stop_sidecar", reason))

    # --------------------------------------------------------------- internal

    def _record(self, operation: str, detail: str = "") -> None:
        self.calls.append((operation, detail))
        if self.closed:
            # The real adapter refuses every call after `async_close`:
            # `DockerClientAdapter._async_call` checks `self._closed` first and
            # raises before it touches the client. A fake that kept serving
            # requests against a closed adapter is a fake with a *different
            # contract on the exact dimension a teardown ordering test is about*
            # -- it makes "the client was released first" indistinguishable from
            # "the client was released last", because every removal succeeds
            # either way. That divergence is why a controller mutated to close
            # the client before the executors left
            # `test_closeRemovesEveryExecutorsContainer` green.
            #
            # Recorded before raising, exactly as an injected failure is: the
            # call log is what an ordering assertion reads, and a refused call
            # that left no trace would make a teardown that ran after the close
            # look like one that never ran at all.
            raise RuntimeError("FakeDockerApi is closed.")
        pending = self.failures.pop(operation, None)
        if pending is not None:
            raise pending

    @staticmethod
    def _observe(container: _FakeContainer) -> ObservedContainer:
        return ObservedContainer(
            containerId=container.containerId,
            name=container.spec.name,
            labels=dict(container.spec.labels),
            status=container.status,
            running=container.running,
            exitCode=container.exitCode,
            oomKilled=container.oomKilled,
            restartCount=container.restartCount,
            startedAt=container.startedAt,
            finishedAt=container.finishedAt,
            error=container.error,
        )

    def _findById(self, containerId: str) -> _FakeContainer | None:
        for container in self.containersByName.values():
            if container.containerId == containerId:
                return container
        return None

    # -------------------------------------------------------------- DockerApi

    async def async_imageExists(self, *, image: str) -> bool:
        """Whether the *local daemon* has `image`. See `locallyPresentImages`.

        Reads local presence, never `availableImages`: what a registry would
        serve is a different fact from what is on the disk, and the image this
        capability exists for -- a locally loaded `localhost/...` tag -- is on
        the disk and in no registry.

        Recorded like every other call, so a test can assert that a caller
        checked *before* it pulled rather than only that it did both.

        The third outcome -- "the daemon could not be asked" -- is reachable the
        way every other failure on this fake is: `failNext("image_exists", exc)`
        makes `_record` raise it. What this method must never do is answer it
        with `False`, and `RaisingDockerApi` below is the object that stands for
        a backend where every call ends that way.
        """
        self._record("image_exists", image)
        return image in self.locallyPresentImages

    async def async_pullImage(self, *, image: str) -> None:
        self._record("pull_image", image)
        if self.availableImages is not None and image not in self.availableImages:
            raise buildFailure(
                phase="pull_image",
                message=(
                    f"pull access denied for {image}, repository does not exist "
                    "or may require 'docker login'"
                ),
            )
        # A pull that succeeded put the image on the local daemon, so a check
        # after it must say so. Without this the fake could describe a sequence
        # -- check, pull, check -- that no real daemon can produce, and a caller
        # that pulls once and skips thereafter would look like one that pulls
        # forever.
        self.locallyPresentImages.add(image)

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        self._record("create_container", spec.name)
        if spec.name in self.containersByName:
            raise buildFailure(
                phase="create_container",
                message=(
                    f'Conflict. The container name "/{spec.name}" is already in '
                    'use by container "deadbeef".'
                ),
            )
        self._nextId += 1
        containerId = f"container{self._nextId:08d}"
        self.containersByName[spec.name] = _FakeContainer(
            spec=replace(spec, labels=dict(spec.labels)),
            containerId=containerId,
        )
        return containerId

    async def async_startContainer(self, *, containerId: str) -> None:
        self._record("start_container", containerId)
        container = self._findById(containerId)
        if container is None:
            raise DockerApiNotFoundError(
                DockerFailureDetails(
                    phase="start_container",
                    category="unknown",
                    retryable=False,
                    message=f"No such container: {containerId}",
                )
            )
        container.status = "running"
        container.running = True

    async def async_inspectContainer(self, *, containerId: str) -> ObservedContainer:
        self._record("inspect_container", containerId)
        container = self._findById(containerId)
        if container is None:
            raise DockerApiNotFoundError(
                DockerFailureDetails(
                    phase="inspect_container",
                    category="unknown",
                    retryable=False,
                    message=f"No such container: {containerId}",
                )
            )
        return self._observe(container)

    async def async_findContainerByName(self, *, name: str) -> ObservedContainer | None:
        self._record("find_container_by_name", name)
        container = self.containersByName.get(name)
        return None if container is None else self._observe(container)

    async def async_listContainersByLabels(
        self,
        *,
        labels: Mapping[str, str],
    ) -> Sequence[ObservedContainer]:
        """Every container matching all of `labels`, running or not.

        The rendered filter is what gets recorded, not the mapping, so a test
        can assert both the scoping and its position in the call sequence -- a
        sweep that listed before it stopped anything and a sweep that listed
        after are different sweeps.

        Matching goes through those same rendered terms rather than through
        `labels` directly, and that is not a stylistic choice. `buildLabelFilterTerms`
        strips, so a padded token renders the term that matches what
        `buildIdentityLabels` actually wrote; the daemon then compares that term
        against the stored label byte for byte. A fake that matched the raw
        mapping would answer "nothing" for a padded token where the adapter
        answers with the container -- a different contract on the exact
        dimension the renderer governs, in the one object every other test in
        this package reconciles against.

        Deliberately does *not* skip stopped containers. The real listing passes
        `all=True`, and a fake that quietly dropped exited containers would hide
        the failure that flag exists to prevent.
        """
        filterTerms = buildLabelFilterTerms(labels)
        self._record("list_containers_by_labels", ",".join(filterTerms))
        return [
            self._observe(container)
            for container in self.containersByName.values()
            # Subset, not equality: matching is conjunctive, so a container may
            # carry labels the filter never mentions.
            if set(filterTerms).issubset(
                f"{key}={value}" for key, value in container.spec.labels.items()
            )
        ]

    async def async_stopContainer(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> None:
        self._record("stop_container", f"{containerId} timeout={timeoutSeconds}")
        container = self._findById(containerId)
        if container is None:
            return
        container.status = "exited"
        container.running = False

    async def async_removeContainer(self, *, containerId: str) -> None:
        self._record("remove_container", containerId)
        container = self._findById(containerId)
        if container is None:
            return
        self.containersByName.pop(container.spec.name, None)

    async def async_streamContainerLogs(self, *, containerId: str, logPath: str) -> None:
        self._record("stream_container_logs", containerId)
        self.logStreamsByContainerId[containerId] = logPath

    async def async_drainContainerLogs(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> bool:
        self._record("drain_container_logs", containerId)
        return containerId not in self.undrainedLogStreams

    async def async_close(self) -> None:
        # Idempotent, and the flag is set *after* the record so closing does not
        # refuse itself. `DockerClientAdapter.async_close` returns early on a
        # second call the same way.
        if self.closed:
            return
        self._record("close")
        self.closed = True


@dataclass
class RecordingStateWriter:
    """A `ReconcileStateWriter` that records the ordering it is driven in.

    Appended into a *shared* call log with the Docker calls, so an assertion can
    be about the interleaving rather than about two independent sequences that
    happen to be individually correct.
    """

    calls: list[tuple[str, str]]
    intended: tuple[str, str, str] | None = None
    observedCount: int = 0
    destroyingCount: int = 0

    async def async_recordIntended(
        self,
        *,
        namespace: str,
        deploymentName: str,
        canonicalSpecHash: str,
    ) -> None:
        self.intended = (namespace, deploymentName, canonicalSpecHash)
        self.calls.append(("record_intended", deploymentName))

    async def async_recordObserved(self) -> None:
        self.observedCount += 1
        self.calls.append(("record_observed", ""))

    async def async_recordDestroying(self) -> None:
        self.destroyingCount += 1
        self.calls.append(("record_destroying", ""))


class RaisingDockerApi:
    """A `DockerApi` whose every method raises. For negative wiring tests."""

    async def async_imageExists(self, *, image: str) -> bool:
        # A raise, and never `False`. `False` is the protocol's word for "a
        # daemon answered and the image is not there"; this fake stands for a
        # daemon that answered nothing at all, and the two must not arrive at
        # the caller wearing the same value.
        raise DockerApiTimeoutError(operation="image_exists", timeoutSeconds=1.0)

    async def async_pullImage(self, *, image: str) -> None:
        raise DockerApiTimeoutError(operation="pull_image", timeoutSeconds=1.0)

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        raise DockerApiTimeoutError(operation="create_container", timeoutSeconds=1.0)

    async def async_startContainer(self, *, containerId: str) -> None:
        raise DockerApiTimeoutError(operation="start_container", timeoutSeconds=1.0)

    async def async_inspectContainer(self, *, containerId: str) -> ObservedContainer:
        raise DockerApiTimeoutError(operation="inspect_container", timeoutSeconds=1.0)

    async def async_findContainerByName(self, *, name: str) -> ObservedContainer | None:
        raise DockerApiTimeoutError(
            operation="find_container_by_name", timeoutSeconds=1.0
        )

    async def async_listContainersByLabels(
        self,
        *,
        labels: Mapping[str, str],
    ) -> Sequence[ObservedContainer]:
        # The empty-mapping guard first, so this fake refuses the same call the
        # real one refuses rather than reporting a daemon timeout for it.
        buildLabelFilterTerms(labels)
        raise DockerApiTimeoutError(
            operation="list_containers_by_labels", timeoutSeconds=1.0
        )

    async def async_stopContainer(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> None:
        raise DockerApiTimeoutError(operation="stop_container", timeoutSeconds=1.0)

    async def async_removeContainer(self, *, containerId: str) -> None:
        raise DockerApiTimeoutError(operation="remove_container", timeoutSeconds=1.0)

    async def async_streamContainerLogs(self, *, containerId: str, logPath: str) -> None:
        raise DockerApiTimeoutError(
            operation="stream_container_logs", timeoutSeconds=1.0
        )

    async def async_drainContainerLogs(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> bool:
        raise DockerApiTimeoutError(
            operation="drain_container_logs", timeoutSeconds=1.0
        )

    async def async_close(self) -> None:
        return
