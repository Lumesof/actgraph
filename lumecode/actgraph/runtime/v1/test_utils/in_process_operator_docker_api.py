"""A `DockerApi` whose containers are real operators running in this process.

`InProcessOperatorDockerApi` stands in for the Docker daemon and nothing else.
Every protocol call is delegated to a `FakeDockerApi`
(`executor/local/tests/fake_docker_api.py`), which keeps the daemon's
bookkeeping -- names, ids, states, the ordered call log. On top of that, when
a container is started it does what the daemon and the container would: it
reads the run spec the executor actually rendered, translates the
container-side `--sidecar-uri` socket path back to the host path through the
spec's own `binds` (exactly the translation a bind mount performs), and
connects a real `Operator` -- built by the factory registered for the
container's image -- to the real sidecar listening on that socket. Stopping
the container shuts that operator down.

If the executor rendered the wrong mount, socket name or uri, no operator
connects and the job never becomes ready: nothing here passes on a spec a
real container could not have used.

Written from `_OperatorRunningDockerApi` in
`tests/standalone_operator_driver_test.py`, with the same resolution and the
same composition-not-subclassing rule (every delegated method is written out,
so this class cannot silently acquire a behaviour the fake grows later),
minus that test's socket and mode probes.

The factories are keyed by image because a graph runs one container per
operator, and each operator's image names the class to run; a container
started for an image with no factory fails loudly rather than running the
wrong operator.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping, Sequence

from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    ContainerRunSpec,
    ObservedContainer,
)
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import FakeDockerApi
from lumecode.actgraph.runtime.v1.operator.operator import Operator

__all__ = ["InProcessOperatorDockerApi", "resolveHostSocketPath"]

LOG = logging.getLogger(__name__)

_SIDECAR_URI_FLAG = "--sidecar-uri="


def resolveHostSocketPath(spec: ContainerRunSpec) -> str:
    """The host path of the socket the container was pointed at.

    Find the `--sidecar-uri` rendered into `command`, find the bind mount whose
    container path is a prefix of it, and rebase onto the host path.
    """
    sidecarUri = ""
    for token in spec.command:
        if token.startswith(_SIDECAR_URI_FLAG):
            sidecarUri = token.split("=", 1)[1]
    if not sidecarUri:
        raise AssertionError(
            f"the rendered command carries no --sidecar-uri: {list(spec.command)}"
        )
    containerSocketPath = sidecarUri.replace("unix://", "", 1)
    for hostPath, containerPath in spec.binds.items():
        prefix = containerPath.rstrip("/") + "/"
        if containerSocketPath.startswith(prefix):
            return os.path.join(hostPath, containerSocketPath[len(prefix) :])
    raise AssertionError(
        f"no bind mount publishes {containerSocketPath}: binds={dict(spec.binds)}"
    )


class InProcessOperatorDockerApi:
    """`FakeDockerApi`'s bookkeeping, with each started container a real operator here."""

    def __init__(
        self,
        delegate: FakeDockerApi,
        operatorFactories: Mapping[str, Callable[[], Operator]],
    ) -> None:
        self._delegate = delegate
        self._operatorFactories = dict(operatorFactories)
        self._operatorsByContainerId: dict[str, Operator] = {}
        self._nameByContainerId: dict[str, str] = {}
        #: The image of every container started, in order.
        self.startedImages: list[str] = []

    # ------------------------------------------------------------- inspection

    @property
    def delegate(self) -> FakeDockerApi:
        return self._delegate

    def getOperations(self) -> list[str]:
        return self._delegate.getOperations()

    def runningOperators(self) -> list[Operator]:
        return list(self._operatorsByContainerId.values())

    # -------------------------------------------------------------- DockerApi

    async def async_imageExists(self, *, image: str) -> bool:
        return await self._delegate.async_imageExists(image=image)

    async def async_pullImage(self, *, image: str) -> None:
        await self._delegate.async_pullImage(image=image)

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        containerId = await self._delegate.async_createContainer(spec=spec)
        self._nameByContainerId[containerId] = spec.name
        return containerId

    async def async_startContainer(self, *, containerId: str) -> None:
        await self._delegate.async_startContainer(containerId=containerId)
        spec = self._delegate.containersByName[self._nameByContainerId[containerId]].spec
        factory = self._operatorFactories.get(spec.image)
        if factory is None:
            raise AssertionError(
                f"no in-process operator registered for image {spec.image!r}; "
                f"registered: {sorted(self._operatorFactories)}"
            )
        hostSocketPath = resolveHostSocketPath(spec)
        operator = factory()
        await operator.async_connect(f"unix://{hostSocketPath}")
        self._operatorsByContainerId[containerId] = operator
        self.startedImages.append(spec.image)
        LOG.info(
            f"in-process operator {type(operator).__name__} connected for "
            f"image={spec.image} container={containerId}"
        )

    async def async_inspectContainer(self, *, containerId: str) -> ObservedContainer:
        return await self._delegate.async_inspectContainer(containerId=containerId)

    async def async_findContainerByName(self, *, name: str) -> ObservedContainer | None:
        return await self._delegate.async_findContainerByName(name=name)

    async def async_listContainersByLabels(
        self,
        *,
        labels: Mapping[str, str],
    ) -> Sequence[ObservedContainer]:
        return await self._delegate.async_listContainersByLabels(labels=labels)

    async def async_stopContainer(self, *, containerId: str, timeoutSeconds: float) -> None:
        operator = self._operatorsByContainerId.pop(containerId, None)
        if operator is not None:
            await operator.async_shutdown()
        await self._delegate.async_stopContainer(
            containerId=containerId,
            timeoutSeconds=timeoutSeconds,
        )

    async def async_removeContainer(self, *, containerId: str) -> None:
        await self._delegate.async_removeContainer(containerId=containerId)

    async def async_streamContainerLogs(self, *, containerId: str, logPath: str) -> None:
        await self._delegate.async_streamContainerLogs(
            containerId=containerId,
            logPath=logPath,
        )

    async def async_drainContainerLogs(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> bool:
        return await self._delegate.async_drainContainerLogs(
            containerId=containerId,
            timeoutSeconds=timeoutSeconds,
        )

    async def async_close(self) -> None:
        # The operators of containers never stopped (a run torn down early)
        # are shut down here, as the daemon going away would kill them.
        operators = list(self._operatorsByContainerId.values())
        self._operatorsByContainerId.clear()
        for operator in operators:
            await operator.async_shutdown()
        await self._delegate.async_close()
